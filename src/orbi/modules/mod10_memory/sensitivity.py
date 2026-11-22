"""MOD-10 M6.5: Deterministic sensitivity classification & Tier-A secret pre-scrubbing.

Classifies candidate memory content and temporary extraction snapshots independently of any LLM:
- Tier-A secrets/credentials: always blocked from persistence and scrubbed before any temporary
  snapshot is stored.
- Tier-B sensitive personal data (medical, financial, legal, alarm/security codes): never
  automatically persisted under ``memory_extraction_sensitive_policy = "skip"``.
- LLM sensitivity flags act strictly as a one-way escalation latch (never able to downgrade a
  deterministic Tier-A or Tier-B classification).
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from orbi.modules.mod10_memory.models import SensitivityAssessment, SensitivityTier

REDACTED_SECRET_PLACEHOLDER = "[REDACTED_SECRET]"

# ---------------------------------------------------------------------------
# Tier-A: Secrets, API keys, credentials, tokens, private keys, OTPs, CVVs
# ---------------------------------------------------------------------------

_TIER_A_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "pem_private_key",
        re.compile(
            r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
            re.IGNORECASE,
        ),
    ),
    (
        "aws_access_key",
        re.compile(r"\b(?:AKIA|ASIA|AIDA|AROA)[0-9A-Z]{16}\b"),
    ),
    (
        "jwt_token",
        re.compile(r"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b"),
    ),
    (
        "provider_api_token",
        re.compile(
            r"\b(?:sk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|xox[baprs]-[A-Za-z0-9-]{16,}|"
            r"AIza[0-9A-Za-z_-]{30,}|rk_live_[0-9A-Za-z]{16,}|sk_live_[0-9A-Za-z]{16,})\b"
        ),
    ),
    (
        "telegram_bot_token",
        re.compile(r"\b\d{8,12}:[A-Za-z0-9_-]{30,}\b"),
    ),
    (
        "bearer_token",
        re.compile(r"\bBearer\s+[A-Za-z0-9._~+/=-]{16,}\b", re.IGNORECASE),
    ),
    (
        "credential_assignment",
        re.compile(
            r"(?i)\b(?:api[_\s-]?key|secret[_\s-]?key|access[_\s-]?token|refresh[_\s-]?token|"
            r"client[_\s-]?secret|password|passphrase|master[_\s-]?password|wifi\s+password|"
            r"db[_\s-]?password|auth[_\s-]?token|private[_\s-]?token)\b"
            r"\s*(?:is|=|:|->)\s*['\"]?([^\s'\",;]{4,})['\"]?"
        ),
    ),
    (
        "otp_cvv_pin_secret",
        re.compile(
            r"(?i)\b(?:otp|one[-\s]?time\s+passcode|cvv|cvc|card\s+security\s+code|"
            r"atm\s+pin|upi\s+pin|bank\s+pin|debit\s+pin)\b"
            r"\s*(?:is|=|:)?\s*['\"]?(\d{3,8})['\"]?"
        ),
    ),
)

# ---------------------------------------------------------------------------
# Tier-B: Sensitive personal data (medical, financial, security codes, legal/IDs)
# ---------------------------------------------------------------------------

_TIER_B_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "tier_b_medical",
        re.compile(
            r"(?i)\b(?:diagnosed\s+with|medical\s+diagnosis|prescription\s+for|prescribed\s+\w+|"
            r"medication(?:s)?\b|dosage\s+of|\d+\s*mg\s+(?:daily|twice|once|every)|"
            r"blood\s+pressure|cholesterol\s+level|hemoglobin|hba1c|insulin|antidepressant|"
            r"chemotherapy|biopsy|medical\s+record|health\s+condition|chronic\s+(?:illness|pain)|"
            r"psychiatrist|oncologist|cardiologist|x-ray\s+result|mri\s+scan|surgery\s+for|"
            r"diabetes|hypertension|asthma\s+inhaler|clinical\s+depression)\b"
        ),
    ),
    (
        "tier_b_financial",
        re.compile(
            r"(?i)\b(?:bank\s+account|account\s+number|routing\s+number|iban\b|swift\s+code|"
            r"ifsc\s+code|credit\s+card\s+number|debit\s+card\s+number|"
            r"\b\d{4}[-\s]?\d{4}[-\s]?\d{4}[-\s]?\d{4}\b|"
            r"annual\s+(?:salary|income)|my\s+salary\s+is|net\s+worth|tax\s+return|"
            r"brokerage\s+account|mortgage\s+balance|loan\s+balance|bank\s+balance|"
            r"credit\s+score\s+is|401k\s+balance)\b"
        ),
    ),
    (
        "tier_b_security_access_code",
        re.compile(
            r"(?i)\b(?:alarm\s+code|home\s+alarm|security\s+code|gate\s+code|door\s+code|"
            r"smart\s+lock\s+code|safe\s+combination|lockbox\s+code|keypad\s+code|"
            r"building\s+entry\s+code|passcode\s+(?:is|=|:))\b"
        ),
    ),
    (
        "tier_b_legal_government_id",
        re.compile(
            r"(?i)\b(?:social\s+security\s+number|\bssn\b\s*(?:is|=|:)?\s*\d{3}[-\s]?\d{2}[-\s]?\d{4}|"
            r"passport\s+number|driver'?s?\s+license\s+number|aadhaar\s*(?:number|id)?|"
            r"aadhar\s*(?:number|id)?|pan\s+card\s+number|pan\s+number|national\s+id\s+number|"
            r"tax\s+id\s+number|tin\s+number|arrest\s+record|criminal\s+record|"
            r"divorce\s+settlement|lawsuit\s+settlement|attorney-client|court\s+case\s+number)\b"
        ),
    ),
)

_MEANINGFUL_TOKEN_RE = re.compile(r"[A-Za-z0-9]{2,}")


def scrub_tier_a_secrets(text: str) -> tuple[str, tuple[str, ...]]:
    """Deterministically detect and redact Tier-A secrets from ``text``."""
    if not text:
        return "", ()
    scrubbed = text
    matched: list[str] = []
    for name, pattern in _TIER_A_PATTERNS:
        if pattern.search(scrubbed):
            matched.append(name)
            scrubbed = pattern.sub(REDACTED_SECRET_PLACEHOLDER, scrubbed)
    return scrubbed, tuple(dict.fromkeys(matched))


def assess_memory_sensitivity(
    text: str,
    *,
    llm_flagged_sensitive: bool = False,
    sensitive_policy: str = "skip",
) -> SensitivityAssessment:
    """Classify ``text`` into NORMAL, TIER_B_SENSITIVE, or TIER_A_SECRET independently of any LLM.

    - Tier-A secrets are ALWAYS blocked from automatic persistence and scrubbed.
    - Tier-B sensitive data is NEVER auto-persisted under ``sensitive_policy='skip'``.
    - ``llm_flagged_sensitive=True`` acts as a one-way escalation latch (can upgrade NORMAL to
      TIER_B_SENSITIVE, never downgrade Tier-A or deterministic Tier-B).
    """
    if sensitive_policy != "skip":
        raise ValueError(
            f"Unsupported memory_extraction_sensitive_policy={sensitive_policy!r}; expected 'skip'"
        )

    scrubbed, tier_a_reasons = scrub_tier_a_secrets(text)
    tier_b_reasons: list[str] = []
    for name, pattern in _TIER_B_PATTERNS:
        if pattern.search(text):
            tier_b_reasons.append(name)

    if tier_a_reasons:
        all_reasons = tuple(dict.fromkeys([*tier_a_reasons, *tier_b_reasons]))
        return SensitivityAssessment(
            tier=SensitivityTier.TIER_A_SECRET,
            reasons=all_reasons,
            scrubbed_text=scrubbed,
            has_tier_a_secret=True,
            is_tier_b_sensitive=bool(tier_b_reasons or llm_flagged_sensitive),
            allow_auto_persist=False,
            llm_escalated=False,
        )

    if tier_b_reasons or llm_flagged_sensitive:
        reasons = list(tier_b_reasons)
        llm_escalated = False
        if llm_flagged_sensitive and not tier_b_reasons:
            reasons.append("llm_flagged_sensitive_escalation")
            llm_escalated = True
        return SensitivityAssessment(
            tier=SensitivityTier.TIER_B_SENSITIVE,
            reasons=tuple(dict.fromkeys(reasons)),
            scrubbed_text=scrubbed,
            has_tier_a_secret=False,
            is_tier_b_sensitive=True,
            allow_auto_persist=False,
            llm_escalated=llm_escalated,
        )

    return SensitivityAssessment(
        tier=SensitivityTier.NORMAL,
        reasons=(),
        scrubbed_text=scrubbed,
        has_tier_a_secret=False,
        is_tier_b_sensitive=False,
        allow_auto_persist=True,
        llm_escalated=False,
    )


@dataclass(frozen=True)
class BoundedSnapshotPreparation:
    """Result of preparing a privacy-bounded temporary turn snapshot prior to job persistence."""

    snapshot_text: str | None
    truncated: bool
    assessment: SensitivityAssessment
    skip_reason: str | None = None


def prepare_bounded_extraction_snapshot(
    raw_user_text: str,
    *,
    max_chars: int = 4000,
) -> BoundedSnapshotPreparation:
    """Truncate and pre-scrub a user turn utterance before persisting ``turn_snapshot``.

    Guarantees:
    - Snapshot length never exceeds ``max_chars`` (hard ceiling 4000).
    - Tier-A secrets are redacted BEFORE any snapshot is persisted.
    - If nothing meaningful remains after secret redaction (e.g. a pure credential message),
      returns ``snapshot_text=None`` so the job skips without persisting any snapshot.
    """
    if max_chars < 1 or max_chars > 4000:
        raise ValueError("max_chars must be between 1 and 4000")

    cleaned = raw_user_text.strip()
    if not cleaned:
        assessment = assess_memory_sensitivity("")
        return BoundedSnapshotPreparation(
            snapshot_text=None,
            truncated=False,
            assessment=assessment,
            skip_reason="EMPTY_USER_TURN",
        )

    truncated = False
    if len(cleaned) > max_chars:
        suffix = "...[truncated]"
        cut = max(1, max_chars - len(suffix))
        cleaned = cleaned[:cut].rstrip() + suffix
        if len(cleaned) > max_chars:
            cleaned = cleaned[:max_chars]
        truncated = True

    assessment = assess_memory_sensitivity(cleaned)
    scrubbed = assessment.scrubbed_text
    if len(scrubbed) > max_chars:
        scrubbed = scrubbed[:max_chars]
        truncated = True

    # If the turn was purely a Tier-A secret (no meaningful non-placeholder words left), never persist.
    if assessment.has_tier_a_secret:
        remainder = scrubbed.replace(REDACTED_SECRET_PLACEHOLDER, " ")
        remaining_tokens = _MEANINGFUL_TOKEN_RE.findall(remainder)
        if len(remaining_tokens) < 3:
            return BoundedSnapshotPreparation(
                snapshot_text=None,
                truncated=truncated,
                assessment=assessment,
                skip_reason="PURE_TIER_A_SECRET_TURN",
            )

    return BoundedSnapshotPreparation(
        snapshot_text=scrubbed,
        truncated=truncated,
        assessment=assessment,
        skip_reason=None,
    )
