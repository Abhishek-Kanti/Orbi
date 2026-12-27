"""MOD-11 M9.2: Feedback-Based Learning Contracts, Store & Signal Extraction.

Feedback is treated strictly as evidence, never as authorization. It never bypasses
MOD-10 governance, trust-tier rules, or M9.3 temporal gating, and never directly
mutates authoritative memory.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from enum import StrEnum
import hashlib
import json
import threading
from typing import Any, Protocol, runtime_checkable
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.db.pool import DatabasePools
from orbi.modules.mod10_memory.models import MemoryAuthContext, MemoryCategory, TrustTier
from orbi.modules.mod10_memory.sensitivity import scrub_tier_a_secrets
from orbi.modules.mod11_dreaming.contracts import MemoryCandidate
from orbi.modules.mod11_dreaming.review_service import ProposalReviewRecord, ReviewDecisionState
from orbi.modules.mod11_dreaming.temporal import compute_half_life_decay


class FeedbackType(StrEnum):
    """Supported feedback classifications."""

    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    CORRECTED = "CORRECTED"
    POST_APPROVAL_CORRECTION = "POST_APPROVAL_CORRECTION"
    CLARIFIED = "CLARIFIED"
    WITHDRAWN = "WITHDRAWN"


class FeedbackSource(StrEnum):
    """Origin of a feedback event."""

    M8_PROPOSAL_REVIEW = "m8_proposal_review"
    USER_EXPLICIT_FEEDBACK = "user_explicit_feedback"
    USER_CLARIFICATION = "user_clarification"
    SYNTHETIC_BENCHMARK = "synthetic_benchmark"


class FeedbackLifecycleStatus(StrEnum):
    """Audit-preserving lifecycle status of a ``FeedbackEvent``."""

    ACTIVE = "ACTIVE"
    SUPERSEDED = "SUPERSEDED"
    WITHDRAWN = "WITHDRAWN"
    STALE = "STALE"


class CorrectionKind(StrEnum):
    """Semantic reason for a user correction."""

    INCORRECT_INTERPRETATION = "incorrect_interpretation"
    INCORRECT_VALUE = "incorrect_value"
    MISSING_CONTEXT = "missing_context"
    OUTDATED_INFO = "outdated_info"
    INCORRECT_TEMPORAL_SCOPE = "incorrect_temporal_scope"
    INCORRECT_CATEGORIZATION = "incorrect_categorization"
    AMBIGUOUS = "ambiguous"


class FeedbackError(RuntimeError):
    """Base error for M9.2 feedback operations."""


class FeedbackAuthorizationError(FeedbackError):
    """Raised when feedback fails tenant/user ownership validation."""


class FeedbackValidationError(FeedbackError):
    """Raised when feedback violates proposal association, trust, or privacy rules."""


class FeedbackConflictError(FeedbackError):
    """Raised when an idempotency key is reused with conflicting payload."""


def compute_claim_content_hash(content: str) -> str:
    """Canonical normalized hash of a candidate/pattern claim for cooldown matching."""
    normalized = " ".join(content.lower().split())
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:24]


@dataclass(frozen=True)
class FeedbackEvent:
    """Immutable, provenance-preserving feedback record bound to a proposal version."""

    feedback_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    actor_principal: str
    proposal_id: UUID
    feedback_type: FeedbackType
    feedback_source: FeedbackSource
    occurred_at: datetime
    idempotency_key: str
    proposal_snapshot_hash: str
    category: MemoryCategory
    content_hash: str
    contextual_scope: str | None = None
    original_value: str | None = None
    corrected_value: str | None = None
    correction_kind: CorrectionKind | None = None
    is_temporary: bool = False
    explanation: str = ""
    trust_tier: TrustTier = TrustTier.USER_EXPLICIT
    is_sensitive: bool = False
    lifecycle_status: FeedbackLifecycleStatus = FeedbackLifecycleStatus.ACTIVE
    superseded_by_feedback_id: UUID | None = None
    session_id: str | None = None

    def __post_init__(self) -> None:
        if self.occurred_at.tzinfo is None or self.occurred_at.utcoffset() is None:
            raise ValueError("FeedbackEvent.occurred_at must be timezone-aware")
        if not self.actor_principal.strip():
            raise ValueError("FeedbackEvent.actor_principal must not be empty")
        if not self.idempotency_key.strip():
            raise ValueError("FeedbackEvent.idempotency_key must not be empty")
        if not self.proposal_snapshot_hash.strip():
            raise ValueError("FeedbackEvent.proposal_snapshot_hash must not be empty")
        if not self.content_hash.strip():
            raise ValueError("FeedbackEvent.content_hash must not be empty")
        if self.trust_tier == TrustTier.UNTRUSTED_EXTERNAL:
            raise FeedbackValidationError(
                "Feedback cannot originate from UNTRUSTED_EXTERNAL sources"
            )
        if self.feedback_type in (
            FeedbackType.CORRECTED,
            FeedbackType.POST_APPROVAL_CORRECTION,
        ) and self.correction_kind != CorrectionKind.AMBIGUOUS:
            if not (self.corrected_value and self.corrected_value.strip()) and not self.is_sensitive:
                raise FeedbackValidationError(
                    f"{self.feedback_type.value} requires corrected_value unless sensitive or ambiguous"
                )
        for fld_name, val in (
            ("explanation", self.explanation),
            ("original_value", self.original_value),
            ("corrected_value", self.corrected_value),
        ):
            if val:
                if self.is_sensitive and val != "[REDACTED_SENSITIVE]":
                    raise FeedbackValidationError(
                        f"Sensitive FeedbackEvent.{fld_name} must be redacted"
                    )
                scrubbed, detected = scrub_tier_a_secrets(val)
                if detected or scrubbed != val:
                    raise FeedbackValidationError(
                        f"FeedbackEvent.{fld_name} must not contain unredacted Tier-A secrets"
                    )

    def payload_fingerprint(self) -> str:
        payload = {
            "proposal_id": str(self.proposal_id),
            "feedback_type": self.feedback_type.value,
            "proposal_snapshot_hash": self.proposal_snapshot_hash,
            "corrected_value": self.corrected_value,
            "correction_kind": self.correction_kind.value if self.correction_kind else None,
            "contextual_scope": self.contextual_scope,
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

    def to_dict(self) -> dict[str, Any]:
        return {
            "feedback_id": str(self.feedback_id),
            "tenant_id": str(self.tenant_id),
            "actor_user_id": str(self.actor_user_id),
            "actor_principal": self.actor_principal,
            "proposal_id": str(self.proposal_id),
            "feedback_type": self.feedback_type.value,
            "feedback_source": self.feedback_source.value,
            "occurred_at": self.occurred_at.isoformat(),
            "idempotency_key": self.idempotency_key,
            "proposal_snapshot_hash": self.proposal_snapshot_hash,
            "category": self.category.value,
            "content_hash": self.content_hash,
            "contextual_scope": self.contextual_scope,
            "original_value": self.original_value,
            "corrected_value": self.corrected_value,
            "correction_kind": self.correction_kind.value if self.correction_kind else None,
            "is_temporary": self.is_temporary,
            "explanation": self.explanation,
            "trust_tier": self.trust_tier.value,
            "is_sensitive": self.is_sensitive,
            "lifecycle_status": self.lifecycle_status.value,
            "superseded_by_feedback_id": (
                str(self.superseded_by_feedback_id) if self.superseded_by_feedback_id else None
            ),
            "session_id": self.session_id,
        }


@dataclass(frozen=True)
class FeedbackIngestionResult:
    """Outcome of recording a ``FeedbackEvent``."""

    event: FeedbackEvent
    is_duplicate: bool = False
    superseded_feedback_ids: tuple[UUID, ...] = ()


@runtime_checkable
class FeedbackStorePort(Protocol):
    """Tenant- and user-scoped durable persistence port for M9.2 feedback events."""

    def record_feedback(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        event: FeedbackEvent,
        expected_snapshot_hash: str | None = None,
    ) -> FeedbackIngestionResult:
        """Persist ``event`` idempotently while preserving supersession audit history."""
        ...

    def list_feedback(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        proposal_id: UUID | None = None,
        category: MemoryCategory | None = None,
        include_superseded: bool = False,
        limit: int = 500,
    ) -> tuple[FeedbackEvent, ...]:
        """Return authorized feedback events scoped to ``auth_ctx``."""
        ...


class InMemoryFeedbackStore:
    """Thread-safe in-memory ``FeedbackStorePort`` for deterministic tests & benchmarks."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._events: dict[UUID, FeedbackEvent] = {}
        self._idempotency: dict[tuple[UUID, str], UUID] = {}

    def record_feedback(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        event: FeedbackEvent,
        expected_snapshot_hash: str | None = None,
    ) -> FeedbackIngestionResult:
        if (
            event.tenant_id != auth_ctx.tenant_id
            or event.actor_user_id != auth_ctx.actor_user_id
            or event.actor_principal != auth_ctx.actor_principal
        ):
            raise FeedbackAuthorizationError("FeedbackEvent ownership does not match auth_ctx")
        if expected_snapshot_hash is not None and event.proposal_snapshot_hash != expected_snapshot_hash:
            raise FeedbackValidationError("Feedback targets outdated or mismatched proposal snapshot")

        with self._lock:
            key = (event.tenant_id, event.idempotency_key)
            existing_id = self._idempotency.get(key)
            if existing_id is not None:
                existing = self._events[existing_id]
                if existing.payload_fingerprint() != event.payload_fingerprint():
                    raise FeedbackConflictError(
                        f"Idempotency key '{event.idempotency_key}' reused with conflicting payload"
                    )
                return FeedbackIngestionResult(event=existing, is_duplicate=True)

            superseded: list[UUID] = []
            if event.feedback_type in (
                FeedbackType.POST_APPROVAL_CORRECTION,
                FeedbackType.CORRECTED,
                FeedbackType.WITHDRAWN,
            ):
                new_status = (
                    FeedbackLifecycleStatus.WITHDRAWN
                    if event.feedback_type == FeedbackType.WITHDRAWN
                    else FeedbackLifecycleStatus.SUPERSEDED
                )
                for fid, prev in list(self._events.items()):
                    if (
                        prev.tenant_id == event.tenant_id
                        and prev.actor_user_id == event.actor_user_id
                        and prev.proposal_id == event.proposal_id
                        and prev.lifecycle_status == FeedbackLifecycleStatus.ACTIVE
                    ):
                        self._events[fid] = replace(
                            prev,
                            lifecycle_status=new_status,
                            superseded_by_feedback_id=event.feedback_id,
                        )
                        superseded.append(fid)

            self._events[event.feedback_id] = event
            self._idempotency[key] = event.feedback_id
            return FeedbackIngestionResult(
                event=event,
                is_duplicate=False,
                superseded_feedback_ids=tuple(superseded),
            )

    def list_feedback(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        proposal_id: UUID | None = None,
        category: MemoryCategory | None = None,
        include_superseded: bool = False,
        limit: int = 500,
    ) -> tuple[FeedbackEvent, ...]:
        with self._lock:
            items = [
                ev
                for ev in self._events.values()
                if ev.tenant_id == auth_ctx.tenant_id
                and ev.actor_user_id == auth_ctx.actor_user_id
                and (proposal_id is None or ev.proposal_id == proposal_id)
                and (category is None or ev.category == category)
                and (include_superseded or ev.lifecycle_status == FeedbackLifecycleStatus.ACTIVE)
            ]
        items.sort(key=lambda e: (e.occurred_at, str(e.feedback_id)))
        return tuple(items[:limit])


class PostgresFeedbackStore:
    """PostgreSQL-backed ``FeedbackStorePort`` using ``orbi_memory.dreaming_feedback_events``."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def record_feedback(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        event: FeedbackEvent,
        expected_snapshot_hash: str | None = None,
    ) -> FeedbackIngestionResult:
        if (
            event.tenant_id != auth_ctx.tenant_id
            or event.actor_user_id != auth_ctx.actor_user_id
            or event.actor_principal != auth_ctx.actor_principal
        ):
            raise FeedbackAuthorizationError("FeedbackEvent ownership does not match auth_ctx")
        if expected_snapshot_hash is not None and event.proposal_snapshot_hash != expected_snapshot_hash:
            raise FeedbackValidationError("Feedback targets outdated or mismatched proposal snapshot")

        with self._pools.memory_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT feedback_id, proposal_id, feedback_type, proposal_snapshot_hash,
                           corrected_value, correction_kind, contextual_scope, lifecycle_status
                    FROM orbi_memory.dreaming_feedback_events
                    WHERE tenant_id = %s AND idempotency_key = %s
                    """,
                    (str(event.tenant_id), event.idempotency_key),
                )
                row = cur.fetchone()
                if row is not None:
                    existing_fp = hashlib.sha256(
                        json.dumps(
                            {
                                "proposal_id": str(row["proposal_id"]),
                                "feedback_type": str(row["feedback_type"]),
                                "proposal_snapshot_hash": str(row["proposal_snapshot_hash"]),
                                "corrected_value": row["corrected_value"],
                                "correction_kind": row["correction_kind"],
                                "contextual_scope": row["contextual_scope"],
                            },
                            sort_keys=True,
                            separators=(",", ":"),
                        ).encode("utf-8")
                    ).hexdigest()
                    if existing_fp != event.payload_fingerprint():
                        raise FeedbackConflictError(
                            f"Idempotency key '{event.idempotency_key}' reused with conflicting payload"
                        )
                    return FeedbackIngestionResult(
                        event=replace(event, feedback_id=row["feedback_id"]),
                        is_duplicate=True,
                    )

                superseded: list[UUID] = []
                if event.feedback_type in (
                    FeedbackType.POST_APPROVAL_CORRECTION,
                    FeedbackType.CORRECTED,
                    FeedbackType.WITHDRAWN,
                ):
                    new_status = (
                        FeedbackLifecycleStatus.WITHDRAWN.value
                        if event.feedback_type == FeedbackType.WITHDRAWN
                        else FeedbackLifecycleStatus.SUPERSEDED.value
                    )
                    cur.execute(
                        """
                        UPDATE orbi_memory.dreaming_feedback_events
                        SET lifecycle_status = %s,
                            superseded_by_feedback_id = %s
                        WHERE tenant_id = %s
                          AND actor_user_id = %s
                          AND proposal_id = %s
                          AND lifecycle_status = 'ACTIVE'
                        RETURNING feedback_id
                        """,
                        (
                            new_status,
                            str(event.feedback_id),
                            str(event.tenant_id),
                            str(event.actor_user_id),
                            str(event.proposal_id),
                        ),
                    )
                    superseded = [r["feedback_id"] for r in cur.fetchall()]

                cur.execute(
                    """
                    INSERT INTO orbi_memory.dreaming_feedback_events (
                        feedback_id, tenant_id, actor_user_id, actor_principal, proposal_id,
                        feedback_type, feedback_source, occurred_at, idempotency_key,
                        proposal_snapshot_hash, category, content_hash, contextual_scope,
                        original_value, corrected_value, correction_kind, is_temporary,
                        explanation, trust_tier, is_sensitive, lifecycle_status,
                        superseded_by_feedback_id, session_id
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    """,
                    (
                        str(event.feedback_id),
                        str(event.tenant_id),
                        str(event.actor_user_id),
                        event.actor_principal,
                        str(event.proposal_id),
                        event.feedback_type.value,
                        event.feedback_source.value,
                        event.occurred_at,
                        event.idempotency_key,
                        event.proposal_snapshot_hash,
                        event.category.value,
                        event.content_hash,
                        event.contextual_scope,
                        event.original_value,
                        event.corrected_value,
                        event.correction_kind.value if event.correction_kind else None,
                        event.is_temporary,
                        event.explanation,
                        event.trust_tier.value,
                        event.is_sensitive,
                        event.lifecycle_status.value,
                        str(event.superseded_by_feedback_id) if event.superseded_by_feedback_id else None,
                        event.session_id,
                    ),
                )
            conn.commit()
        return FeedbackIngestionResult(
            event=event,
            is_duplicate=False,
            superseded_feedback_ids=tuple(superseded),
        )

    def list_feedback(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        proposal_id: UUID | None = None,
        category: MemoryCategory | None = None,
        include_superseded: bool = False,
        limit: int = 500,
    ) -> tuple[FeedbackEvent, ...]:
        clauses = ["tenant_id = %s", "actor_user_id = %s"]
        params: list[Any] = [str(auth_ctx.tenant_id), str(auth_ctx.actor_user_id)]
        if proposal_id is not None:
            clauses.append("proposal_id = %s")
            params.append(str(proposal_id))
        if category is not None:
            clauses.append("category = %s")
            params.append(category.value)
        if not include_superseded:
            clauses.append("lifecycle_status = 'ACTIVE'")
        params.append(limit)
        sql = f"""
            SELECT * FROM orbi_memory.dreaming_feedback_events
            WHERE {' AND '.join(clauses)}
            ORDER BY occurred_at ASC, feedback_id ASC
            LIMIT %s
        """
        with self._pools.memory_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, tuple(params))
                rows = cur.fetchall()
        return tuple(
            FeedbackEvent(
                feedback_id=r["feedback_id"],
                tenant_id=r["tenant_id"],
                actor_user_id=r["actor_user_id"],
                actor_principal=str(r["actor_principal"]),
                proposal_id=r["proposal_id"],
                feedback_type=FeedbackType(str(r["feedback_type"])),
                feedback_source=FeedbackSource(str(r["feedback_source"])),
                occurred_at=r["occurred_at"],
                idempotency_key=str(r["idempotency_key"]),
                proposal_snapshot_hash=str(r["proposal_snapshot_hash"]),
                category=MemoryCategory(str(r["category"])),
                content_hash=str(r["content_hash"]),
                contextual_scope=r["contextual_scope"],
                original_value=r["original_value"],
                corrected_value=r["corrected_value"],
                correction_kind=CorrectionKind(str(r["correction_kind"])) if r["correction_kind"] else None,
                is_temporary=bool(r["is_temporary"]),
                explanation=str(r["explanation"] or ""),
                trust_tier=TrustTier(str(r["trust_tier"])),
                is_sensitive=bool(r["is_sensitive"]),
                lifecycle_status=FeedbackLifecycleStatus(str(r["lifecycle_status"])),
                superseded_by_feedback_id=r["superseded_by_feedback_id"],
                session_id=r["session_id"],
            )
            for r in rows
        )


# ---------------------------------------------------------------------------
# M9.2 Feedback Signal Extraction & Explainable Candidate Influence
# ---------------------------------------------------------------------------


class FeedbackSignalKind(StrEnum):
    """Explainable learning signal derived from historical feedback."""

    EXACT_CLAIM_COOLDOWN = "exact_claim_cooldown"
    REPEATED_SCOPE_DAMPENING = "repeated_scope_dampening"
    POST_APPROVAL_CORRECTION_PENALTY = "post_approval_correction_penalty"
    EXPLICIT_CORRECTION_GUIDANCE = "explicit_correction_guidance"
    INDEPENDENT_APPROVAL_CORROBORATION = "independent_approval_corroboration"
    AMBIGUOUS_FEEDBACK_HOLD = "ambiguous_feedback_hold"
    INSUFFICIENT_FEEDBACK = "insufficient_feedback"


@dataclass(frozen=True)
class FeedbackInfluence:
    """Explainable record of how feedback influenced (or did not influence) a candidate."""

    candidate_id: UUID
    tenant_id: UUID
    actor_user_id: UUID
    signal_kind: FeedbackSignalKind
    polarity: str  # "positive" | "negative" | "inconclusive" | "neutral"
    contributing_feedback_ids: tuple[UUID, ...]
    affected_characteristic: str
    is_stale_or_superseded: bool
    requires_clarification: bool
    should_suppress_create: bool
    reason: str


@dataclass(frozen=True)
class FeedbackExtractorConfig:
    """Configurable thresholds for M9.2 feedback signal extraction."""

    claim_cooldown_days: float = 30.0
    feedback_half_life_days: float = 60.0
    repeated_rejection_min_proposals: int = 3
    repeated_rejection_min_sessions: int = 2
    min_recency_weight: float = 0.25


def events_from_m8_review_records(
    review_records: Sequence[ProposalReviewRecord],
) -> tuple[FeedbackEvent, ...]:
    """Convert decided M8 ``ProposalReviewRecord``s into ``FeedbackEvent``s."""
    events: list[FeedbackEvent] = []
    for rec in review_records:
        if rec.review_state == ReviewDecisionState.APPROVED:
            ftype = FeedbackType.APPROVED
        elif rec.review_state == ReviewDecisionState.REJECTED:
            ftype = FeedbackType.REJECTED
        else:
            continue

        snap = rec.audit_snapshot or {}
        cat_raw = snap.get("category", MemoryCategory.GENERAL.value)
        try:
            category = MemoryCategory(str(cat_raw))
        except ValueError:
            category = MemoryCategory.GENERAL
        preview = str(snap.get("content_preview") or rec.candidate_id)
        is_sens = bool(snap.get("is_sensitive", False))
        scope = snap.get("contextual_scope")
        occurred_at = rec.decided_at or rec.updated_at

        events.append(
            FeedbackEvent(
                feedback_id=uuid5(
                    NAMESPACE_URL,
                    f"orbi:m9:feedback:m8:{rec.candidate_id}:{ftype.value}",
                ),
                tenant_id=rec.tenant_id,
                actor_user_id=rec.actor_user_id,
                actor_principal=rec.decided_by_principal or f"user:{rec.actor_user_id}",
                proposal_id=rec.candidate_id,
                feedback_type=ftype,
                feedback_source=FeedbackSource.M8_PROPOSAL_REVIEW,
                occurred_at=occurred_at,
                idempotency_key=f"m8-review:{rec.candidate_id}:{ftype.value}",
                proposal_snapshot_hash=rec.candidate_snapshot_hash,
                category=category,
                content_hash=compute_claim_content_hash(preview),
                contextual_scope=str(scope) if scope else None,
                explanation="" if is_sens else rec.decision_reason[:240],
                trust_tier=TrustTier.USER_EXPLICIT,
                is_sensitive=is_sens,
                lifecycle_status=FeedbackLifecycleStatus.ACTIVE,
            )
        )
    return tuple(events)


class FeedbackSignalExtractor:
    """Derives scoped, temporally-aware, explainable learning signals from ``FeedbackEvent``s."""

    def __init__(self, config: FeedbackExtractorConfig | None = None) -> None:
        self._config = config or FeedbackExtractorConfig()

    def evaluate_candidate_feedback(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate: MemoryCandidate,
        feedback_events: Sequence[FeedbackEvent],
        now_utc: datetime | None = None,
    ) -> FeedbackInfluence:
        """Compute explainable feedback influence for ``candidate`` within ``auth_ctx`` scope."""
        resolved_now = now_utc or datetime.now(timezone.utc)
        claim_hash = compute_claim_content_hash(candidate.content)

        # 1. Strict tenant + actor + active/relevant filtering
        scoped = [
            ev
            for ev in feedback_events
            if ev.tenant_id == auth_ctx.tenant_id
            and ev.actor_user_id == auth_ctx.actor_user_id
            and ev.trust_tier != TrustTier.UNTRUSTED_EXTERNAL
            and ev.lifecycle_status != FeedbackLifecycleStatus.WITHDRAWN
        ]
        if not scoped:
            return FeedbackInfluence(
                candidate_id=candidate.candidate_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                signal_kind=FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
                polarity="neutral",
                contributing_feedback_ids=(),
                affected_characteristic="none",
                is_stale_or_superseded=False,
                requires_clarification=False,
                should_suppress_create=False,
                reason="no_scoped_feedback_available",
            )

        # Deduplicate repeated feedback for the same (proposal_id, feedback_type)
        deduped_by_prop: dict[tuple[UUID, FeedbackType], FeedbackEvent] = {}
        for ev in sorted(scoped, key=lambda e: e.occurred_at):
            deduped_by_prop[(ev.proposal_id, ev.feedback_type)] = ev
        unique_events = list(deduped_by_prop.values())

        # Filter to temporally relevant (non-stale) events via M9-B half-life decay
        fresh_events: list[FeedbackEvent] = []
        stale_only = True
        for ev in unique_events:
            age_days = max(0.0, (resolved_now - ev.occurred_at).total_seconds() / 86400.0)
            weight = compute_half_life_decay(age_days, self._config.feedback_half_life_days)
            if weight >= self._config.min_recency_weight:
                fresh_events.append(ev)
                if ev.lifecycle_status == FeedbackLifecycleStatus.ACTIVE:
                    stale_only = False

        if not fresh_events:
            return FeedbackInfluence(
                candidate_id=candidate.candidate_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                signal_kind=FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
                polarity="neutral",
                contributing_feedback_ids=tuple(e.feedback_id for e in unique_events),
                affected_characteristic="temporal_recency",
                is_stale_or_superseded=True,
                requires_clarification=False,
                should_suppress_create=False,
                reason="feedback_stale_past_half_life_window",
            )

        # 2. Check exact claim + scope matches
        exact_matches = [
            ev
            for ev in fresh_events
            if ev.content_hash == claim_hash and ev.contextual_scope == candidate.contextual_scope
        ]
        exact_active = [ev for ev in exact_matches if ev.lifecycle_status == FeedbackLifecycleStatus.ACTIVE]

        # Ambiguous or conflicting active feedback on the same claim/scope
        exact_types = {ev.feedback_type for ev in exact_active}
        if (
            (FeedbackType.APPROVED in exact_types and FeedbackType.REJECTED in exact_types)
            or any(ev.correction_kind == CorrectionKind.AMBIGUOUS for ev in exact_active)
        ):
            return FeedbackInfluence(
                candidate_id=candidate.candidate_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                signal_kind=FeedbackSignalKind.AMBIGUOUS_FEEDBACK_HOLD,
                polarity="inconclusive",
                contributing_feedback_ids=tuple(e.feedback_id for e in exact_active),
                affected_characteristic="claim_ambiguity",
                is_stale_or_superseded=False,
                requires_clarification=True,
                should_suppress_create=False,
                reason="conflicting_or_ambiguous_feedback_requires_clarification",
            )

        # Post-approval correction on the exact claim
        post_corr = [
            ev
            for ev in exact_active
            if ev.feedback_type == FeedbackType.POST_APPROVAL_CORRECTION and not ev.is_temporary
        ]
        if post_corr:
            return FeedbackInfluence(
                candidate_id=candidate.candidate_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                signal_kind=FeedbackSignalKind.POST_APPROVAL_CORRECTION_PENALTY,
                polarity="negative",
                contributing_feedback_ids=tuple(e.feedback_id for e in post_corr),
                affected_characteristic="post_approval_validity",
                is_stale_or_superseded=False,
                requires_clarification=True,
                should_suppress_create=True,
                reason="claim_invalidated_by_post_approval_correction",
            )

        # Exact claim rejection within cooldown window
        recent_rejects = [
            ev
            for ev in exact_active
            if ev.feedback_type == FeedbackType.REJECTED
            and (resolved_now - ev.occurred_at) <= timedelta(days=self._config.claim_cooldown_days)
        ]
        if recent_rejects and not candidate.explicit_user_confirmation:
            return FeedbackInfluence(
                candidate_id=candidate.candidate_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                signal_kind=FeedbackSignalKind.EXACT_CLAIM_COOLDOWN,
                polarity="negative",
                contributing_feedback_ids=tuple(e.feedback_id for e in recent_rejects),
                affected_characteristic="exact_claim_cooldown",
                is_stale_or_superseded=False,
                requires_clarification=False,
                should_suppress_create=True,
                reason="rejected_claim_within_cooldown_window",
            )

        # 3. Repeated independent rejections in same (category, contextual_scope)
        scope_rejects = [
            ev
            for ev in fresh_events
            if ev.lifecycle_status == FeedbackLifecycleStatus.ACTIVE
            and ev.feedback_type == FeedbackType.REJECTED
            and ev.category == candidate.category
            and ev.contextual_scope == candidate.contextual_scope
        ]
        distinct_props = {ev.proposal_id for ev in scope_rejects}
        distinct_sessions = {
            ev.session_id or str(ev.occurred_at.date()) for ev in scope_rejects
        }
        if (
            len(distinct_props) >= self._config.repeated_rejection_min_proposals
            and len(distinct_sessions) >= self._config.repeated_rejection_min_sessions
            and not candidate.explicit_user_confirmation
        ):
            return FeedbackInfluence(
                candidate_id=candidate.candidate_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                signal_kind=FeedbackSignalKind.REPEATED_SCOPE_DAMPENING,
                polarity="negative",
                contributing_feedback_ids=tuple(e.feedback_id for e in scope_rejects),
                affected_characteristic="category_scope_threshold",
                is_stale_or_superseded=False,
                requires_clarification=False,
                should_suppress_create=False,
                reason="repeated_independent_rejections_in_scope",
            )

        # 4. Independent approvals distributed across proposals (informational corroboration only)
        scope_approvals = [
            ev
            for ev in fresh_events
            if ev.lifecycle_status == FeedbackLifecycleStatus.ACTIVE
            and ev.feedback_type == FeedbackType.APPROVED
            and ev.category == candidate.category
            and ev.contextual_scope == candidate.contextual_scope
        ]
        distinct_app_props = {ev.proposal_id for ev in scope_approvals}
        distinct_app_days = {ev.occurred_at.date() for ev in scope_approvals}
        if len(distinct_app_props) >= 2 and len(distinct_app_days) >= 2:
            return FeedbackInfluence(
                candidate_id=candidate.candidate_id,
                tenant_id=auth_ctx.tenant_id,
                actor_user_id=auth_ctx.actor_user_id,
                signal_kind=FeedbackSignalKind.INDEPENDENT_APPROVAL_CORROBORATION,
                polarity="positive",
                contributing_feedback_ids=tuple(e.feedback_id for e in scope_approvals),
                affected_characteristic="proposal_usefulness",
                is_stale_or_superseded=False,
                requires_clarification=False,
                should_suppress_create=False,
                reason="independent_distributed_approvals_in_scope",
            )

        return FeedbackInfluence(
            candidate_id=candidate.candidate_id,
            tenant_id=auth_ctx.tenant_id,
            actor_user_id=auth_ctx.actor_user_id,
            signal_kind=FeedbackSignalKind.INSUFFICIENT_FEEDBACK,
            polarity="neutral",
            contributing_feedback_ids=tuple(e.feedback_id for e in fresh_events),
            affected_characteristic="none",
            is_stale_or_superseded=stale_only,
            requires_clarification=False,
            should_suppress_create=False,
            reason="insufficient_independent_feedback_for_signal",
        )
