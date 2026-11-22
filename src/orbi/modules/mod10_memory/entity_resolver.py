"""MOD-10 M6.5 Stage 1: Authorization-scoped Entity Resolution Engine.

Resolves provisional entity mentions produced by an extractor into canonical MOD-10 entity IDs
strictly inside MOD-10:
- The extraction LLM NEVER receives or assigns existing canonical ``entity_id``s.
- Candidate generation only inspects active, actor-authorized assertions (via ``BranchAuthzFilter``)
  within ``auth_ctx.tenant_id`` (fail-closed if OpenFGA is unavailable).
- Attributes are separated into three categories:
  1. ``STABLE_IDENTITY`` (surname, email, handle, username, phone_last4, external_id, dob)
  2. ``TIME_VARYING`` (organization, role, location, city, country, address, department)
  3. ``CONTEXTUAL`` (relationship, project, college, school, team, domain)
- Never treats an organization/employer (time-varying) mismatch alone as automatic proof of a
  different person, and never silently merges on bare first names or generic relationships.
- Uses temporal evidence & explicit transition cues to recognize job/attribute changes on the same
  person, and routes genuinely uncertain or ambiguous identities to ``AMBIGUOUS_NEEDS_CLARIFICATION``.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from orbi.db.pool import DatabasePools
from orbi.modules.mod10_memory.authz_gate import BranchAuthzFilter
from orbi.modules.mod10_memory.errors import MemoryAuthorizationUnavailableError
from orbi.modules.mod10_memory.models import (
    EntityAttributeCategory,
    EntityCandidateOption,
    EntityResolutionBatchResult,
    EntityResolutionEvidence,
    EntityResolutionOutcome,
    MemoryAuthContext,
    ProvisionalEntityMention,
    ResolvedEntityMention,
)

# ---------------------------------------------------------------------------
# 3-Tier Identity Attribute Taxonomy
# ---------------------------------------------------------------------------

_ATTRIBUTE_ALIASES: dict[str, str] = {
    "last_name": "surname",
    "family_name": "surname",
    "mail": "email",
    "email_address": "email",
    "user_handle": "handle",
    "employer": "organization",
    "company": "organization",
    "org": "organization",
    "workplace": "organization",
    "job_title": "role",
    "title": "role",
    "position": "role",
    "relation": "relationship",
    "university": "college",
}

STABLE_IDENTITY_ATTRIBUTES: frozenset[str] = frozenset(
    {
        "surname",
        "email",
        "handle",
        "username",
        "phone_last4",
        "external_id",
        "dob",
        "birth_year",
    }
)

UNIQUE_STABLE_IDENTIFIERS: frozenset[str] = frozenset(
    {
        "email",
        "handle",
        "username",
        "external_id",
    }
)

TIME_VARYING_ATTRIBUTES: frozenset[str] = frozenset(
    {
        "organization",
        "role",
        "location",
        "city",
        "country",
        "address",
        "department",
    }
)

CONTEXTUAL_ATTRIBUTES: frozenset[str] = frozenset(
    {
        "relationship",
        "project",
        "college",
        "school",
        "team",
        "domain",
        "context",
    }
)

# Generic relationship labels that are too broad to disambiguate a bare first name on their own.
_GENERIC_RELATIONSHIP_VALUES: frozenset[str] = frozenset(
    {
        "friend",
        "person",
        "contact",
        "acquaintance",
        "someone",
    }
)

_SLUG_RE = re.compile(r"[^a-z0-9]+")
_TOKEN_RE = re.compile(r"[a-z0-9]+")
_STOPWORDS: frozenset[str] = frozenset(
    {
        "a",
        "an",
        "and",
        "at",
        "by",
        "for",
        "from",
        "in",
        "is",
        "my",
        "of",
        "on",
        "or",
        "she",
        "he",
        "the",
        "they",
        "to",
        "was",
        "with",
        "who",
    }
)

# Explicit temporal transition patterns linking a prior time-varying value to a new one.
_TRANSITION_FROM_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"(?i)\b(?:left|leaving|quit|departed|resigned\s+from)\s+"
        r"([A-Za-z0-9][A-Za-z0-9&.\-\s]{1,50}?)"
        r"(?=\s+(?:and|to|for|last|this|recently|in|after)\b|[.,;!?]|$)"
    ),
    re.compile(
        r"(?i)\b(?:changed\s+jobs?|moved|switched|transitioned|transferred)\s+from\s+"
        r"([A-Za-z0-9][A-Za-z0-9&.\-\s]{1,50}?)"
        r"(?=\s+to\b|[.,;!?]|$)"
    ),
    re.compile(
        r"(?i)\b(?:formerly|previously|used\s+to\s+work|no\s+longer\s+(?:works?|at))\s+"
        r"(?:at|with|in|for)?\s*"
        r"([A-Za-z0-9][A-Za-z0-9&.\-\s]{1,50}?)"
        r"(?=\s+(?:and|now|but|before|until)\b|[.,;!?]|$)"
    ),
)

_TRANSITION_CUE_RE = re.compile(
    r"(?i)\b(?:changed\s+jobs?|switched\s+jobs?|left\s+\w+|moved\s+from|switched\s+from|"
    r"joined\s+\w+\s+from|formerly\s+at|previously\s+at|used\s+to\s+work|no\s+longer\s+(?:at|works?)|"
    r"relocated\s+from|promoted\s+from)\b"
)


def classify_attribute_category(attr_name: str) -> EntityAttributeCategory:
    """Classify an entity attribute into STABLE_IDENTITY, TIME_VARYING, or CONTEXTUAL."""
    canonical = canonicalize_attribute_key(attr_name)
    if canonical in STABLE_IDENTITY_ATTRIBUTES:
        return EntityAttributeCategory.STABLE_IDENTITY
    if canonical in TIME_VARYING_ATTRIBUTES:
        return EntityAttributeCategory.TIME_VARYING
    return EntityAttributeCategory.CONTEXTUAL


def canonicalize_attribute_key(attr_name: str) -> str:
    """Normalize synonym attribute keys to canonical MOD-10 identity slot names."""
    norm = _SLUG_RE.sub("_", attr_name.strip().lower()).strip("_")
    return _ATTRIBUTE_ALIASES.get(norm, norm)


def _normalize_text(value: str) -> str:
    return " ".join(value.strip().lower().split())


def _normalize_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return _normalize_text(value)
    return _normalize_text(str(value))


def _name_tokens(value: str) -> tuple[str, ...]:
    return tuple(_TOKEN_RE.findall(value.lower()))


def _slugify(value: str) -> str:
    slug = _SLUG_RE.sub("_", value.strip().lower()).strip("_")
    return slug or "entity"


def _extract_person_surname(name: str) -> str:
    tokens = _name_tokens(name)
    if len(tokens) >= 2:
        return tokens[-1]
    return ""


def _canonicalize_attributes(
    raw_attrs: Mapping[str, Any],
    *,
    entity_type: str,
    names: Sequence[str],
) -> dict[str, set[str]]:
    """Build canonical ``{slot: {normalized_values}}`` including derived surname for persons."""
    out: dict[str, set[str]] = {}
    for k, v in raw_attrs.items():
        if not isinstance(k, str) or not k.strip():
            continue
        key = canonicalize_attribute_key(k)
        if key in ("aliases", "alias"):
            continue
        if isinstance(v, (list, tuple, set)):
            vals = [_normalize_value(item) for item in v if _normalize_value(item)]
        else:
            norm = _normalize_value(v)
            vals = [norm] if norm else []
        if vals:
            out.setdefault(key, set()).update(vals)

    if entity_type.strip().lower() == "person" and "surname" not in out:
        for nm in names:
            surname = _extract_person_surname(nm)
            if surname:
                out.setdefault("surname", set()).add(surname)
    return out


def _extract_prior_values_from_context(
    mention: ProvisionalEntityMention,
) -> tuple[bool, set[str]]:
    """Detect explicit temporal transition cues and referenced prior time-varying values."""
    prior_vals: set[str] = set()
    has_cue = bool(mention.temporal_transition_cue)

    for v in mention.previous_attributes.values():
        if isinstance(v, (list, tuple, set)):
            for item in v:
                norm = _normalize_value(item)
                if norm:
                    prior_vals.add(norm)
                    has_cue = True
        else:
            norm = _normalize_value(v)
            if norm:
                prior_vals.add(norm)
                has_cue = True

    snippet = mention.context_snippet.strip()
    if snippet:
        if _TRANSITION_CUE_RE.search(snippet):
            has_cue = True
        for pattern in _TRANSITION_FROM_PATTERNS:
            for match in pattern.finditer(snippet):
                captured = _normalize_text(match.group(1))
                if captured:
                    prior_vals.add(captured)
                    has_cue = True

    return has_cue, prior_vals


@dataclass
class _AuthorizedEntityProfile:
    """Authorized-only aggregate profile for one existing ``memory_entities`` row."""

    entity_id: str
    entity_type: str
    canonical_key: str
    labels: list[str] = field(default_factory=list)
    aliases: set[str] = field(default_factory=set)
    attributes: dict[str, set[str]] = field(default_factory=dict)
    context_tokens: set[str] = field(default_factory=set)
    source_memory_unit_ids: list[UUID] = field(default_factory=list)

    @property
    def display_label(self) -> str:
        for lbl in self.labels:
            if lbl.strip():
                return lbl.strip()
        return self.canonical_key

    def all_normalized_names(self) -> set[str]:
        names: set[str] = set()
        if self.canonical_key.strip():
            names.add(_normalize_text(self.canonical_key.replace("_", " ")))
        for lbl in self.labels:
            norm = _normalize_text(lbl)
            if norm:
                names.add(norm)
        for al in self.aliases:
            norm = _normalize_text(al)
            if norm:
                names.add(norm)
        return names

    def build_distinguishing_summary(self) -> str:
        parts: list[str] = []
        for slot in ("organization", "relationship", "role", "location", "project", "college", "email"):
            vals = sorted(self.attributes.get(slot) or ())
            if vals:
                parts.append(f"{slot}={', '.join(vals[:2])}")
        if not parts:
            return self.display_label
        return f"{self.display_label} ({'; '.join(parts)})"

    def to_candidate_option(self) -> EntityCandidateOption:
        return EntityCandidateOption(
            entity_id=self.entity_id,
            entity_type=self.entity_type,
            display_label=self.display_label,
            distinguishing_summary=self.build_distinguishing_summary(),
            authorized_source_unit_ids=tuple(dict.fromkeys(self.source_memory_unit_ids)),
        )


class EntityResolver:
    """Authorization-scoped deterministic entity resolver inside MOD-10."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        authz_filter: BranchAuthzFilter,
    ) -> None:
        self._pools = pools
        self._authz_filter = authz_filter

    def resolve_mentions(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        mentions: Sequence[ProvisionalEntityMention],
    ) -> EntityResolutionBatchResult:
        """Resolve a batch of provisional entity mentions against authorized active entities."""
        if not mentions:
            return EntityResolutionBatchResult(
                mentions=(),
                has_ambiguous=False,
                resolved_entity_map={},
                ambiguous_mentions=(),
            )

        entity_types = tuple(dict.fromkeys(m.entity_type.strip().lower() for m in mentions))
        profiles_by_type, existing_entity_ids = self._load_authorized_entity_profiles(
            auth_ctx=auth_ctx,
            entity_types=entity_types,
        )

        allocated_ids: set[str] = set(existing_entity_ids)
        results: list[ResolvedEntityMention] = []
        resolved_map: dict[str, str] = {}
        ambiguous: list[ResolvedEntityMention] = []

        for mention in mentions:
            resolved = self._resolve_single_mention(
                mention=mention,
                candidates=profiles_by_type.get(mention.entity_type.strip().lower(), ()),
                allocated_ids=allocated_ids,
            )
            results.append(resolved)
            if resolved.outcome == EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION:
                ambiguous.append(resolved)
            elif resolved.resolved_entity_id is not None:
                resolved_map[mention.mention_ref] = resolved.resolved_entity_id
                allocated_ids.add(resolved.resolved_entity_id)

        return EntityResolutionBatchResult(
            mentions=tuple(results),
            has_ambiguous=bool(ambiguous),
            resolved_entity_map=resolved_map,
            ambiguous_mentions=tuple(ambiguous),
        )

    def allocate_new_entity_id(
        self,
        *,
        tenant_id: UUID,
        entity_type: str,
        surface_name: str,
        distinguishing_hint: str = "",
    ) -> tuple[str, str]:
        """Allocate a collision-free canonical ``(entity_id, canonical_key)`` within ``tenant_id``."""
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                """
                SELECT entity_id
                FROM orbi_memory.memory_entities
                WHERE tenant_id = %s AND lower(entity_type) = lower(%s)
                """,
                (tenant_id, entity_type.strip()),
            ).fetchall()
        existing = {str(r["entity_id"]) for r in rows}
        return self._allocate_entity_id_from_set(
            entity_type=entity_type,
            surface_name=surface_name,
            allocated_ids=existing,
            distinguishing_hint=distinguishing_hint,
        )

    # ------------------------------------------------------------------
    # Authorized candidate loading (fail-closed via BranchAuthzFilter)
    # ------------------------------------------------------------------

    def _load_authorized_entity_profiles(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        entity_types: Sequence[str],
    ) -> tuple[dict[str, list[_AuthorizedEntityProfile]], set[str]]:
        """Load active entity profiles strictly filtered by ``BranchAuthzFilter``."""
        with self._pools.memory_connection() as conn:
            # Fetch existing entity IDs (names only, used strictly to avoid PK collisions on CREATE_NEW).
            id_rows = conn.execute(
                """
                SELECT entity_id
                FROM orbi_memory.memory_entities
                WHERE tenant_id = %s
                """,
                (auth_ctx.tenant_id,),
            ).fetchall()
            existing_ids = {str(r["entity_id"]) for r in id_rows}

            assertion_rows = conn.execute(
                """
                SELECT
                    e.entity_id,
                    e.entity_type,
                    e.canonical_key,
                    a.memory_unit_id,
                    a.label,
                    a.attributes,
                    u.summary,
                    u.content
                FROM orbi_memory.memory_entities e
                JOIN orbi_memory.memory_entity_assertions a
                  ON a.tenant_id = e.tenant_id AND a.entity_id = e.entity_id
                JOIN orbi_memory.memory_units u
                  ON u.tenant_id = a.tenant_id AND u.memory_unit_id = a.memory_unit_id
                WHERE e.tenant_id = %s
                  AND lower(e.entity_type) = ANY(%s)
                  AND u.deletion_state = 'ACTIVE'
                  AND u.recorded_to IS NULL
                ORDER BY e.entity_id ASC, a.created_at ASC
                """,
                (auth_ctx.tenant_id, [et.lower() for et in entity_types]),
            ).fetchall()

        if not assertion_rows:
            return {}, existing_ids

        source_unit_ids = list(dict.fromkeys(r["memory_unit_id"] for r in assertion_rows))
        authz_result = self._authz_filter.filter_authorized_active_ids(
            auth_ctx=auth_ctx,
            candidate_ids=source_unit_ids,
            active_belief_only=True,
        )
        if authz_result.failed_closed:
            raise MemoryAuthorizationUnavailableError(
                f"Cannot authorize entity-resolution candidates fail-closed: {authz_result.reason}"
            )
        authorized_ids = set(authz_result.authorized_ids)
        if not authorized_ids:
            return {}, existing_ids

        by_entity: dict[str, _AuthorizedEntityProfile] = {}
        for row in assertion_rows:
            unit_id = row["memory_unit_id"]
            if unit_id not in authorized_ids:
                continue
            eid = str(row["entity_id"])
            etype = str(row["entity_type"]).strip().lower()
            ckey = str(row["canonical_key"]).strip()
            profile = by_entity.get(eid)
            if profile is None:
                profile = _AuthorizedEntityProfile(
                    entity_id=eid,
                    entity_type=etype,
                    canonical_key=ckey,
                )
                by_entity[eid] = profile

            profile.source_memory_unit_ids.append(unit_id)
            label = str(row["label"] or "").strip()
            if label and label not in profile.labels:
                profile.labels.append(label)

            raw_attrs = dict(row["attributes"] or {})
            raw_aliases = raw_attrs.get("aliases") or raw_attrs.get("alias")
            if isinstance(raw_aliases, str) and raw_aliases.strip():
                profile.aliases.add(raw_aliases.strip())
            elif isinstance(raw_aliases, list):
                for item in raw_aliases:
                    if isinstance(item, str) and item.strip():
                        profile.aliases.add(item.strip())

            canonical_attrs = _canonicalize_attributes(
                raw_attrs,
                entity_type=etype,
                names=[label, ckey.replace("_", " ")],
            )
            for slot, vals in canonical_attrs.items():
                profile.attributes.setdefault(slot, set()).update(vals)

            context_source = f"{label} {row['summary'] or ''} {row['content'] or ''}"
            for tok in _TOKEN_RE.findall(context_source.lower()):
                if len(tok) >= 3 and tok not in _STOPWORDS:
                    profile.context_tokens.add(tok)

        profiles_by_type: dict[str, list[_AuthorizedEntityProfile]] = {}
        for profile in by_entity.values():
            profiles_by_type.setdefault(profile.entity_type, []).append(profile)
        return profiles_by_type, existing_ids

    # ------------------------------------------------------------------
    # Single-mention deterministic scoring & decision logic
    # ------------------------------------------------------------------

    def _resolve_single_mention(
        self,
        *,
        mention: ProvisionalEntityMention,
        candidates: Sequence[_AuthorizedEntityProfile],
        allocated_ids: set[str],
    ) -> ResolvedEntityMention:
        etype = mention.entity_type.strip().lower()
        mention_names = [mention.surface_name, *mention.aliases]
        mention_norm_names = {_normalize_text(n) for n in mention_names if _normalize_text(n)}
        mention_tokens_set = {tok for n in mention_norm_names for tok in _name_tokens(n)}
        mention_attrs = _canonicalize_attributes(
            mention.attributes,
            entity_type=etype,
            names=mention_names,
        )
        has_transition_cue, prior_values = _extract_prior_values_from_context(mention)
        mention_context_tokens = {
            tok
            for tok in _TOKEN_RE.findall(mention.context_snippet.lower())
            if len(tok) >= 3 and tok not in _STOPWORDS
        }

        if not candidates:
            new_id, ckey = self._allocate_entity_id_from_set(
                entity_type=etype,
                surface_name=mention.surface_name,
                allocated_ids=allocated_ids,
                distinguishing_hint=mention.context_snippet,
            )
            return ResolvedEntityMention(
                mention_ref=mention.mention_ref,
                entity_type=etype,
                surface_name=mention.surface_name,
                outcome=EntityResolutionOutcome.CREATE_NEW,
                resolved_entity_id=new_id,
                canonical_key=ckey,
                reason="NO_EXISTING_AUTHORIZED_CANDIDATES",
            )

        evaluated: list[tuple[_AuthorizedEntityProfile, EntityResolutionEvidence]] = []
        for profile in candidates:
            ev = self._evaluate_candidate_evidence(
                profile=profile,
                mention_norm_names=mention_norm_names,
                mention_tokens_set=mention_tokens_set,
                mention_attrs=mention_attrs,
                has_transition_cue=has_transition_cue,
                prior_values=prior_values,
                mention_context_tokens=mention_context_tokens,
            )
            # Keep candidates that match by name OR by a unique stable identifier.
            has_unique_stable_match = any(
                slot in UNIQUE_STABLE_IDENTIFIERS for slot in ev.matching_stable_attrs
            )
            if ev.name_match_kind != "NO_NAME_MATCH" or has_unique_stable_match:
                evaluated.append((profile, ev))

        if not evaluated:
            new_id, ckey = self._allocate_entity_id_from_set(
                entity_type=etype,
                surface_name=mention.surface_name,
                allocated_ids=allocated_ids,
                distinguishing_hint=mention.context_snippet,
            )
            return ResolvedEntityMention(
                mention_ref=mention.mention_ref,
                entity_type=etype,
                surface_name=mention.surface_name,
                outcome=EntityResolutionOutcome.CREATE_NEW,
                resolved_entity_id=new_id,
                canonical_key=ckey,
                reason="NO_MATCHING_CANDIDATES",
            )

        all_evidences = tuple(ev for _, ev in evaluated)

        # 1. Unique stable identifier match (email, handle, username, external_id).
        unique_id_matches = [
            (p, ev)
            for p, ev in evaluated
            if any(slot in UNIQUE_STABLE_IDENTIFIERS for slot in ev.matching_stable_attrs)
        ]
        if unique_id_matches:
            if len(unique_id_matches) == 1 and not unique_id_matches[0][1].conflicting_stable_attrs:
                winner, win_ev = unique_id_matches[0]
                return ResolvedEntityMention(
                    mention_ref=mention.mention_ref,
                    entity_type=etype,
                    surface_name=mention.surface_name,
                    outcome=EntityResolutionOutcome.REUSE_EXISTING,
                    resolved_entity_id=winner.entity_id,
                    canonical_key=winner.canonical_key,
                    candidate_options=(winner.to_candidate_option(),),
                    evidence=all_evidences,
                    reason="UNIQUE_STABLE_IDENTIFIER_MATCH",
                    temporal_transition_detected=bool(
                        win_ev.conflicting_time_varying_attrs or win_ev.transition_cue_linked_prior_value
                    ),
                )
            return ResolvedEntityMention(
                mention_ref=mention.mention_ref,
                entity_type=etype,
                surface_name=mention.surface_name,
                outcome=EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION,
                resolved_entity_id=None,
                canonical_key=None,
                candidate_options=tuple(p.to_candidate_option() for p, _ in unique_id_matches),
                evidence=all_evidences,
                reason="UNIQUE_STABLE_IDENTIFIER_CONFLICT_OR_AMBIGUITY",
            )

        # 2. Full-name exact matches (multi-token normalized match).
        full_name_matches = [
            (p, ev) for p, ev in evaluated if ev.name_match_kind in ("FULL_NAME_EXACT", "FULL_ALIAS_EXACT")
        ]
        if full_name_matches:
            return self._decide_full_name_matches(
                mention=mention,
                etype=etype,
                full_name_matches=full_name_matches,
                all_evidences=all_evidences,
                has_transition_cue=has_transition_cue,
            )

        # 3. Partial / first-name matches.
        #    First rule out candidates with an explicit STABLE identity contradiction (e.g., different surname).
        non_stable_conflicting = [
            (p, ev) for p, ev in evaluated if not ev.conflicting_stable_attrs
        ]
        if not non_stable_conflicting:
            # Every candidate has a stable identity contradiction (e.g., Priya Nair vs Priya Sharma & Priya Verma).
            new_id, ckey = self._allocate_entity_id_from_set(
                entity_type=etype,
                surface_name=mention.surface_name,
                allocated_ids=allocated_ids,
                distinguishing_hint=mention.context_snippet,
            )
            return ResolvedEntityMention(
                mention_ref=mention.mention_ref,
                entity_type=etype,
                surface_name=mention.surface_name,
                outcome=EntityResolutionOutcome.CREATE_NEW,
                resolved_entity_id=new_id,
                canonical_key=ckey,
                evidence=all_evidences,
                reason="STABLE_IDENTITY_DISTINCT_FROM_ALL_CANDIDATES",
            )

        # 4. Check for explicit temporal transition cue linking a single partial-name candidate's prior org.
        transition_linked = [
            (p, ev)
            for p, ev in non_stable_conflicting
            if ev.transition_cue_linked_prior_value and not ev.conflicting_contextual_attrs
        ]
        if len(transition_linked) == 1:
            winner, _ = transition_linked[0]
            # Ensure no other candidate is also conflict-free & uncontradicted on time-varying/contextual attrs.
            others_uncontradicted = [
                p
                for p, ev in non_stable_conflicting
                if p.entity_id != winner.entity_id
                and not ev.conflicting_time_varying_attrs
                and not ev.conflicting_contextual_attrs
            ]
            if not others_uncontradicted:
                return ResolvedEntityMention(
                    mention_ref=mention.mention_ref,
                    entity_type=etype,
                    surface_name=mention.surface_name,
                    outcome=EntityResolutionOutcome.REUSE_EXISTING,
                    resolved_entity_id=winner.entity_id,
                    canonical_key=winner.canonical_key,
                    candidate_options=(winner.to_candidate_option(),),
                    evidence=all_evidences,
                    reason="PARTIAL_NAME_WITH_LINKED_TRANSITION_CUE",
                    temporal_transition_detected=True,
                )

        # 5. Partial name with strong corroborating attributes (e.g. "college friend Priya at XYZ Solutions").
        #    Hard rules:
        #    - Bare first name alone NEVER reuses an existing entity.
        #    - Bare generic relationship ("friend") alone NEVER reuses an existing entity.
        #    - Employer mismatch alone NEVER causes silent split OR silent merge.
        corroborated: list[tuple[_AuthorizedEntityProfile, EntityResolutionEvidence]] = []
        for p, ev in non_stable_conflicting:
            if (
                ev.conflicting_stable_attrs
                or ev.conflicting_time_varying_attrs
                or ev.conflicting_contextual_attrs
            ):
                continue
            strong_contextual = [
                slot
                for slot in ev.matching_contextual_attrs
                if not (
                    slot == "relationship"
                    and mention_attrs.get("relationship", set()).issubset(_GENERIC_RELATIONSHIP_VALUES)
                )
            ]
            has_strong_corroboration = bool(
                ev.matching_stable_attrs
                or ev.matching_time_varying_attrs
                or strong_contextual
            )
            if has_strong_corroboration:
                corroborated.append((p, ev))

        if len(corroborated) == 1:
            winner, _ = corroborated[0]
            # Confirm every competing non-stable-conflicting candidate is actually differentiated
            # (i.e. not also uncontradicted & compatible without distinguishing evidence).
            ambiguous_competitors = [
                p
                for p, ev in non_stable_conflicting
                if p.entity_id != winner.entity_id
                and not ev.conflicting_time_varying_attrs
                and not ev.conflicting_contextual_attrs
            ]
            if not ambiguous_competitors:
                return ResolvedEntityMention(
                    mention_ref=mention.mention_ref,
                    entity_type=etype,
                    surface_name=mention.surface_name,
                    outcome=EntityResolutionOutcome.REUSE_EXISTING,
                    resolved_entity_id=winner.entity_id,
                    canonical_key=winner.canonical_key,
                    candidate_options=(winner.to_candidate_option(),),
                    evidence=all_evidences,
                    reason="PARTIAL_NAME_UNIQUELY_CORROBORATED",
                )

        # 6. Otherwise ambiguous: includes bare first-name-only references, multi-match Priyas,
        #    and employer-mismatch-only cases where we cannot distinguish job change from new person!
        has_time_varying_mismatch = any(
            bool(ev.conflicting_time_varying_attrs) for _, ev in non_stable_conflicting
        )
        reason = (
            "TIME_VARYING_MISMATCH_CANNOT_DISTINGUISH_CHANGE_VS_NEW_ENTITY"
            if has_time_varying_mismatch
            else "AMBIGUOUS_PARTIAL_OR_UNCORROBORATED_IDENTITY"
        )
        return ResolvedEntityMention(
            mention_ref=mention.mention_ref,
            entity_type=etype,
            surface_name=mention.surface_name,
            outcome=EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION,
            resolved_entity_id=None,
            canonical_key=None,
            candidate_options=tuple(p.to_candidate_option() for p, _ in non_stable_conflicting),
            evidence=all_evidences,
            reason=reason,
        )

    def _decide_full_name_matches(
        self,
        *,
        mention: ProvisionalEntityMention,
        etype: str,
        full_name_matches: Sequence[tuple[_AuthorizedEntityProfile, EntityResolutionEvidence]],
        all_evidences: tuple[EntityResolutionEvidence, ...],
        has_transition_cue: bool,
    ) -> ResolvedEntityMention:
        if len(full_name_matches) > 1:
            # Multiple existing entities share the exact same full name!
            # Only reuse if exactly one is conflict-free & actively corroborated (or transition-linked)
            # AND every other full-name twin has explicit conflicts.
            clean_corroborated = [
                (p, ev)
                for p, ev in full_name_matches
                if not ev.conflicting_stable_attrs
                and not ev.conflicting_contextual_attrs
                and (
                    (not ev.conflicting_time_varying_attrs and bool(ev.matching_time_varying_attrs or ev.matching_contextual_attrs))
                    or (ev.transition_cue_linked_prior_value and has_transition_cue)
                )
            ]
            if len(clean_corroborated) == 1:
                winner, win_ev = clean_corroborated[0]
                others_all_conflicting = all(
                    bool(
                        ev.conflicting_stable_attrs
                        or ev.conflicting_time_varying_attrs
                        or ev.conflicting_contextual_attrs
                    )
                    for p, ev in full_name_matches
                    if p.entity_id != winner.entity_id
                )
                if others_all_conflicting:
                    return ResolvedEntityMention(
                        mention_ref=mention.mention_ref,
                        entity_type=etype,
                        surface_name=mention.surface_name,
                        outcome=EntityResolutionOutcome.REUSE_EXISTING,
                        resolved_entity_id=winner.entity_id,
                        canonical_key=winner.canonical_key,
                        candidate_options=(winner.to_candidate_option(),),
                        evidence=all_evidences,
                        reason="FULL_NAME_DISAMBIGUATED_BY_ATTRIBUTES",
                        temporal_transition_detected=bool(win_ev.transition_cue_linked_prior_value),
                    )
            return ResolvedEntityMention(
                mention_ref=mention.mention_ref,
                entity_type=etype,
                surface_name=mention.surface_name,
                outcome=EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION,
                resolved_entity_id=None,
                canonical_key=None,
                candidate_options=tuple(p.to_candidate_option() for p, _ in full_name_matches),
                evidence=all_evidences,
                reason="MULTIPLE_SAME_FULL_NAME_CANDIDATES",
            )

        # Exactly one full-name match.
        cand, ev = full_name_matches[0]

        # Same full name + conflicting STABLE identity attribute -> ALWAYS clarify.
        if ev.conflicting_stable_attrs:
            return ResolvedEntityMention(
                mention_ref=mention.mention_ref,
                entity_type=etype,
                surface_name=mention.surface_name,
                outcome=EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION,
                resolved_entity_id=None,
                canonical_key=None,
                candidate_options=(cand.to_candidate_option(),),
                evidence=all_evidences,
                reason="FULL_NAME_CONFLICTING_STABLE_IDENTITY",
            )

        # Same full name + conflicting TIME-VARYING attribute (e.g., organization ABC -> XYZ):
        # - With explicit temporal transition cue linking prior value -> same person changed jobs!
        # - Without explicit transition evidence -> ambiguous (job change vs different person).
        if ev.conflicting_time_varying_attrs:
            if has_transition_cue and ev.transition_cue_linked_prior_value and not ev.conflicting_contextual_attrs:
                return ResolvedEntityMention(
                    mention_ref=mention.mention_ref,
                    entity_type=etype,
                    surface_name=mention.surface_name,
                    outcome=EntityResolutionOutcome.REUSE_EXISTING,
                    resolved_entity_id=cand.entity_id,
                    canonical_key=cand.canonical_key,
                    candidate_options=(cand.to_candidate_option(),),
                    evidence=all_evidences,
                    reason="FULL_NAME_WITH_EXPLICIT_TEMPORAL_TRANSITION",
                    temporal_transition_detected=True,
                )
            return ResolvedEntityMention(
                mention_ref=mention.mention_ref,
                entity_type=etype,
                surface_name=mention.surface_name,
                outcome=EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION,
                resolved_entity_id=None,
                canonical_key=None,
                candidate_options=(cand.to_candidate_option(),),
                evidence=all_evidences,
                reason="FULL_NAME_TIME_VARYING_MISMATCH_UNCERTAIN",
            )

        # Same full name + conflicting contextual identity evidence (e.g. colleague vs college_friend)
        # without corroborating org/identifier -> clarify rather than guessing.
        if ev.conflicting_contextual_attrs and not ev.matching_time_varying_attrs:
            return ResolvedEntityMention(
                mention_ref=mention.mention_ref,
                entity_type=etype,
                surface_name=mention.surface_name,
                outcome=EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION,
                resolved_entity_id=None,
                canonical_key=None,
                candidate_options=(cand.to_candidate_option(),),
                evidence=all_evidences,
                reason="FULL_NAME_CONFLICTING_CONTEXTUAL_IDENTITY",
            )

        return ResolvedEntityMention(
            mention_ref=mention.mention_ref,
            entity_type=etype,
            surface_name=mention.surface_name,
            outcome=EntityResolutionOutcome.REUSE_EXISTING,
            resolved_entity_id=cand.entity_id,
            canonical_key=cand.canonical_key,
            candidate_options=(cand.to_candidate_option(),),
            evidence=all_evidences,
            reason="FULL_NAME_EXACT_UNCONTESTED",
        )

    def _evaluate_candidate_evidence(
        self,
        *,
        profile: _AuthorizedEntityProfile,
        mention_norm_names: set[str],
        mention_tokens_set: set[str],
        mention_attrs: Mapping[str, set[str]],
        has_transition_cue: bool,
        prior_values: set[str],
        mention_context_tokens: set[str],
    ) -> EntityResolutionEvidence:
        existing_names = profile.all_normalized_names()
        name_match_kind = self._classify_name_match(
            mention_norm_names=mention_norm_names,
            mention_tokens_set=mention_tokens_set,
            existing_names=existing_names,
        )

        match_stable: list[str] = []
        conflict_stable: list[str] = []
        match_tv: list[str] = []
        conflict_tv: list[str] = []
        match_ctx: list[str] = []
        conflict_ctx: list[str] = []

        for slot, m_vals in mention_attrs.items():
            e_vals = profile.attributes.get(slot)
            if not m_vals or not e_vals:
                continue
            category = classify_attribute_category(slot)
            overlaps = bool(m_vals & e_vals)
            if category == EntityAttributeCategory.STABLE_IDENTITY:
                if overlaps:
                    match_stable.append(slot)
                else:
                    conflict_stable.append(slot)
            elif category == EntityAttributeCategory.TIME_VARYING:
                if overlaps:
                    match_tv.append(slot)
                else:
                    conflict_tv.append(slot)
            else:
                if overlaps:
                    match_ctx.append(slot)
                else:
                    conflict_ctx.append(slot)

        transition_linked = False
        if has_transition_cue and prior_values:
            existing_tv_vals: set[str] = set()
            for slot in TIME_VARYING_ATTRIBUTES:
                existing_tv_vals.update(profile.attributes.get(slot, set()))
            for existing_val in existing_tv_vals:
                for pval in prior_values:
                    if existing_val == pval or existing_val in pval or pval in existing_val:
                        transition_linked = True
                        break
                if transition_linked:
                    break

        overlap_tokens = tuple(sorted(mention_context_tokens & profile.context_tokens)[:8])

        return EntityResolutionEvidence(
            candidate_entity_id=profile.entity_id,
            name_match_kind=name_match_kind,
            matching_stable_attrs=tuple(sorted(match_stable)),
            conflicting_stable_attrs=tuple(sorted(conflict_stable)),
            matching_time_varying_attrs=tuple(sorted(match_tv)),
            conflicting_time_varying_attrs=tuple(sorted(conflict_tv)),
            matching_contextual_attrs=tuple(sorted(match_ctx)),
            conflicting_contextual_attrs=tuple(sorted(conflict_ctx)),
            transition_cue_linked_prior_value=transition_linked,
            context_overlap_tokens=overlap_tokens,
        )

    @staticmethod
    def _classify_name_match(
        *,
        mention_norm_names: set[str],
        mention_tokens_set: set[str],
        existing_names: set[str],
    ) -> str:
        # Multi-token exact full name match first.
        for mn in mention_norm_names:
            m_toks = _name_tokens(mn)
            if len(m_toks) >= 2 and mn in existing_names:
                return "FULL_NAME_EXACT"

        # Single-token or partial token overlap (e.g. "priya" vs "priya sharma" or "priya" vs "priya").
        existing_tokens = {tok for en in existing_names for tok in _name_tokens(en)}
        # Require first token overlap (for person names) or any meaningful token overlap (>= 3 chars).
        mention_first_tokens = {_name_tokens(mn)[0] for mn in mention_norm_names if _name_tokens(mn)}
        existing_first_tokens = {_name_tokens(en)[0] for en in existing_names if _name_tokens(en)}

        if mention_first_tokens & existing_first_tokens:
            return "PARTIAL_NAME_ONLY"

        meaningful_overlap = {
            tok for tok in (mention_tokens_set & existing_tokens) if len(tok) >= 3 and tok not in _STOPWORDS
        }
        if meaningful_overlap:
            return "PARTIAL_NAME_ONLY"
        return "NO_NAME_MATCH"

    @staticmethod
    def _allocate_entity_id_from_set(
        *,
        entity_type: str,
        surface_name: str,
        allocated_ids: set[str],
        distinguishing_hint: str = "",
    ) -> tuple[str, str]:
        etype_slug = _slugify(entity_type)
        name_slug = _slugify(surface_name)
        base_id = f"{etype_slug}:{name_slug}"
        if base_id not in allocated_ids:
            return base_id, name_slug

        # Collision-free deterministic suffix when base slug is already occupied.
        seed = f"{etype_slug}:{name_slug}:{distinguishing_hint.strip().lower()}"
        digest = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:8]
        candidate_id = f"{base_id}_{digest}"
        counter = 1
        while candidate_id in allocated_ids:
            digest = hashlib.sha256(f"{seed}:{counter}".encode("utf-8")).hexdigest()[:8]
            candidate_id = f"{base_id}_{digest}"
            counter += 1
        return candidate_id, f"{name_slug}_{digest}"
