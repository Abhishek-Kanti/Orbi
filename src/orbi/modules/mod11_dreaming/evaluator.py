"""MOD-11 Milestone 4: Pattern Evaluation & Contradiction Handling."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
import re
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.modules.mod10_memory.models import (
    DeletionState,
    MemoryAuthContext,
    MemoryUnit,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod11_dreaming.contracts import (
    Contradiction,
    ContradictionType,
    EvaluationBatchResult,
    InterpretationStatus,
    MemoryComparison,
    MemoryRelationship,
    Pattern,
    PatternEvaluation,
    PatternKind,
)
from orbi.modules.mod11_dreaming.ports import MemoryGatewayPort

_TOKEN_RE = re.compile(r"[a-z0-9_]+")

_CONTEXT_KEYWORDS: frozenset[str] = frozenset(
    {
        "automation",
        "backend",
        "cli",
        "desktop",
        "devops",
        "documentation",
        "docs",
        "frontend",
        "mobile",
        "personal",
        "production",
        "scripting",
        "testing",
        "ui",
        "work",
    }
)

_CORRECTION_PHRASES: tuple[str, ...] = (
    "never preferred",
    "actually prefer",
    "i actually",
    "was wrong",
    "correction",
    "not true",
    "didn't prefer",
    "did not prefer",
)

_SHIFT_PHRASES: tuple[str, ...] = (
    "now prefer",
    "switched to",
    "previously preferred",
    "used to prefer",
    "moved to",
    "instead now",
)

_OPPOSING_CUE_PAIRS: tuple[tuple[str, str, str], ...] = (
    ("concise", "verbose", "output_verbosity"),
    ("brief", "detailed", "output_verbosity"),
    ("bullet", "prose", "output_format"),
    ("dark", "light", "ui_theme"),
    ("pytest", "unittest", "test_runner"),
    ("poetry", "uv", "package_manager"),
    ("tabs", "spaces", "indentation"),
    ("async", "sync", "execution_style"),
)

_MULTI_VALUE_DIMENSIONS: dict[str, tuple[str, ...]] = {
    "language_preference": ("python", "typescript", "rust", "java", "golang"),
}

_TRUST_RANK: dict[TrustTier, int] = {
    TrustTier.UNTRUSTED_EXTERNAL: 0,
    TrustTier.USER_INFERRED: 1,
    TrustTier.USER_EXPLICIT: 2,
    TrustTier.SYSTEM_VERIFIED: 3,
}


@dataclass(frozen=True)
class AuthorizedMemoryBundle:
    """Explicitly authorization-validated memory bundle for deterministic unit testing.

    Production evaluation retrieves memories via ``MemoryGatewayPort`` (MOD-10 OpenFGA).
    Raw ``MemoryUnit`` sequences passed without this wrapper or without ``MemoryGatewayPort``
    are rejected fail-closed so unverified records can never influence evaluation.
    """

    auth_ctx: MemoryAuthContext
    memories: tuple[MemoryUnit, ...]
    verified_by: str = "test_fixture"


@dataclass(frozen=True)
class EvaluatorConfig:
    """Configurable thresholds for M4 evaluation and contradiction handling."""

    min_recurrence_for_shift: int = 2
    min_confidence_for_current: float = 0.50

    def __post_init__(self) -> None:
        if self.min_recurrence_for_shift < 1:
            raise ValueError("min_recurrence_for_shift must be >= 1")
        if not (0.0 <= self.min_confidence_for_current <= 1.0):
            raise ValueError("min_confidence_for_current must be between 0.0 and 1.0")


def _extract_domain_contexts(
    *,
    text: str,
    contextual_scope: str | None,
    subject_entity_ids: Sequence[str],
) -> frozenset[str]:
    """Extract explicit situational/domain contexts (excluding bare project:* IDs)."""
    contexts: set[str] = set()
    tokens = set(_TOKEN_RE.findall(text.lower()))
    for kw in _CONTEXT_KEYWORDS:
        if kw in tokens:
            contexts.add(kw)
    if contextual_scope:
        scope_clean = contextual_scope.strip().lower()
        if scope_clean and not scope_clean.startswith("project:"):
            contexts.add(scope_clean)
    for subj in subject_entity_ids:
        s = subj.strip().lower()
        if s and not s.startswith("project:") and not s.startswith("user:"):
            contexts.add(s)
    return frozenset(contexts)


def _assess_context_compatibility(
    ctx_a: frozenset[str],
    ctx_b: frozenset[str],
) -> str:
    """Conservative context check: 'matched' | 'disjoint' | 'unknown'."""
    if not ctx_a or not ctx_b:
        return "unknown"
    if ctx_a & ctx_b:
        return "matched"
    return "disjoint"


def _extract_opposing_dimensions(text: str) -> dict[str, str]:
    lower = text.lower()
    tokens = set(_TOKEN_RE.findall(lower))
    dims: dict[str, str] = {}
    neg_cues = (
        "never preferred",
        "did not prefer",
        "didn't prefer",
        "previously preferred",
        "used to prefer",
        "instead of",
    )
    for pos, neg, dim in _OPPOSING_CUE_PAIRS:
        has_pos = pos in tokens
        has_neg = neg in tokens
        if has_pos and not has_neg:
            dims[dim] = pos
        elif has_neg and not has_pos:
            dims[dim] = neg
        elif has_pos and has_neg:
            pos_negated = any(f"{cue} {pos}" in lower for cue in neg_cues)
            neg_negated = any(f"{cue} {neg}" in lower for cue in neg_cues)
            if pos_negated and not neg_negated:
                dims[dim] = neg
            elif neg_negated and not pos_negated:
                dims[dim] = pos
    for dim, candidates in _MULTI_VALUE_DIMENSIONS.items():
        present = [c for c in candidates if c in tokens]
        if len(present) == 1:
            dims[dim] = present[0]
        elif len(present) > 1:
            non_negated = [
                c for c in present if not any(f"{cue} {c}" in lower for cue in neg_cues)
            ]
            if len(non_negated) == 1:
                dims[dim] = non_negated[0]
    return dims


def _is_factual_correction(pattern: Pattern) -> bool:
    if pattern.kind == PatternKind.REPEATED_CORRECTION:
        return True
    lower = pattern.statement.lower()
    return any(phrase in lower for phrase in _CORRECTION_PHRASES)


def _is_preference_shift_phrase(pattern: Pattern) -> bool:
    lower = pattern.statement.lower()
    return any(phrase in lower for phrase in _SHIFT_PHRASES)


class PatternEvaluator:
    """Evaluates M3 ``Pattern``s against peers and authorized MOD-10 memories (read-only)."""

    def __init__(self, config: EvaluatorConfig | None = None) -> None:
        self._config = config or EvaluatorConfig()

    def evaluate(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        patterns: Sequence[Pattern],
        memory_gateway: MemoryGatewayPort | None = None,
        authorized_memory_bundle: AuthorizedMemoryBundle | None = None,
        include_sensitive: bool = False,
        now_utc: datetime | None = None,
    ) -> EvaluationBatchResult:
        """Evaluate discovered patterns without mutating MOD-10 or erasing history."""
        resolved_now = now_utc or datetime.now(timezone.utc)
        if not patterns:
            return EvaluationBatchResult(evaluations=())

        # 1. Enforce strict tenant & user isolation on incoming patterns.
        auth_patterns: list[Pattern] = []
        filtered_unauth = 0
        filtered_sens = 0
        for p in patterns:
            if p.tenant_id != auth_ctx.tenant_id or p.actor_user_id != auth_ctx.actor_user_id:
                filtered_unauth += 1
                continue
            if p.is_sensitive and not include_sensitive:
                filtered_sens += 1
                continue
            auth_patterns.append(p)

        if not auth_patterns:
            return EvaluationBatchResult(
                evaluations=(),
                filtered_unauthorized_count=filtered_unauth,
                filtered_sensitive_count=filtered_sens,
            )

        # 2. Retrieve existing MOD-10 memories via authoritative boundary (fail-closed).
        memories: list[MemoryUnit] = []
        authz_failed_closed = False
        authz_reason = "OK"

        if memory_gateway is not None:
            subjects = tuple(sorted({s for p in auth_patterns for s in p.subject_entity_ids if s}))
            res = memory_gateway.search_existing_memories(
                auth_ctx=auth_ctx,
                subject_entity_ids=subjects,
                temporal_mode=TemporalQueryMode.CURRENT,
                limit=50,
            )
            if res.failed_closed:
                authz_failed_closed = True
                authz_reason = res.reason
            else:
                memories.extend(
                    m
                    for m in res.items
                    if m.tenant_id == auth_ctx.tenant_id
                    and m.deletion_state == DeletionState.ACTIVE
                    and m.recorded_to is None
                )
        elif authorized_memory_bundle is not None:
            # Test fixture path: must match auth_ctx and still pass fail-closed visibility/state checks.
            if authorized_memory_bundle.auth_ctx.tenant_id != auth_ctx.tenant_id or (
                authorized_memory_bundle.auth_ctx.actor_principal != auth_ctx.actor_principal
            ):
                authz_failed_closed = True
                authz_reason = "BUNDLE_AUTH_CTX_MISMATCH"
            else:
                for m in authorized_memory_bundle.memories:
                    if (
                        m.tenant_id == auth_ctx.tenant_id
                        and m.deletion_state == DeletionState.ACTIVE
                        and m.recorded_to is None
                        and (
                            m.visibility_scope == VisibilityScope.SHARED_TENANT
                            or m.owner_principal == auth_ctx.actor_principal
                        )
                    ):
                        memories.append(m)
                    else:
                        filtered_unauth += 1

        # 3. Pairwise pattern relationship analysis (never mutating patterns).
        n = len(auth_patterns)
        contexts = [
            _extract_domain_contexts(
                text=p.statement,
                contextual_scope=p.contextual_scope,
                subject_entity_ids=p.subject_entity_ids,
            )
            for p in auth_patterns
        ]
        dims_list = [_extract_opposing_dimensions(p.statement) for p in auth_patterns]

        statuses: list[InterpretationStatus] = [InterpretationStatus.CONFIRMED_CURRENT] * n
        superseded_by: list[UUID | None] = [None] * n
        historical_links: list[list[UUID]] = [[] for _ in range(n)]
        added_contradictions: list[list[Contradiction]] = [list(p.contradictions) for p in auth_patterns]
        requires_clarification: list[bool] = [False] * n
        compat_labels: list[str] = ["unknown"] * n
        reasons: list[list[str]] = [[] for _ in range(n)]

        for i in range(n):
            p_i = auth_patterns[i]
            if p_i.score.confidence < self._config.min_confidence_for_current and p_i.trust_tier != TrustTier.USER_EXPLICIT:
                statuses[i] = InterpretationStatus.INSUFFICIENT_EVIDENCE
                reasons[i].append("below_confidence_threshold")

            for j in range(i + 1, n):
                p_j = auth_patterns[j]
                compat = _assess_context_compatibility(contexts[i], contexts[j])

                # Check workflow regression (same subject/tokens, success -> failure)
                if (
                    {p_i.kind, p_j.kind} == {PatternKind.WORKFLOW_SUCCESS, PatternKind.WORKFLOW_FAILURE}
                    and (set(p_i.subject_entity_ids) & set(p_j.subject_entity_ids) or compat == "matched")
                ):
                    succ_idx, fail_idx = (
                        (i, j) if p_i.kind == PatternKind.WORKFLOW_SUCCESS else (j, i)
                    )
                    if auth_patterns[fail_idx].last_observed_at >= auth_patterns[succ_idx].last_observed_at:
                        statuses[fail_idx] = InterpretationStatus.WORKFLOW_REGRESSED
                        statuses[succ_idx] = InterpretationStatus.HISTORICAL_SUPERSEDED
                        superseded_by[succ_idx] = auth_patterns[fail_idx].pattern_id
                        historical_links[fail_idx].append(auth_patterns[succ_idx].pattern_id)
                        c = Contradiction(
                            contradiction_id=uuid5(
                                NAMESPACE_URL,
                                f"m4:reg:{auth_patterns[fail_idx].pattern_id}:{auth_patterns[succ_idx].pattern_id}",
                            ),
                            contradiction_type=ContradictionType.WORKFLOW_REGRESSION,
                            description="Previously successful workflow is now failing.",
                            severity=0.75,
                            detected_at=resolved_now,
                            conflicting_pattern_id=auth_patterns[succ_idx].pattern_id,
                            evidence_references=auth_patterns[fail_idx].evidence_references[:1],
                        )
                        added_contradictions[fail_idx].append(c)
                        reasons[fail_idx].append("workflow_regression")
                        reasons[succ_idx].append("superseded_by_regression")
                    continue

                # Check opposing dimensions
                shared_dims = set(dims_list[i].keys()) & set(dims_list[j].keys())
                conflicting_dims = [d for d in shared_dims if dims_list[i][d] != dims_list[j][d]]
                if not conflicting_dims:
                    continue

                # 1. Disjoint explicit contexts -> coexist as CONTEXT_DEPENDENT
                if compat == "disjoint":
                    if statuses[i] == InterpretationStatus.CONFIRMED_CURRENT:
                        statuses[i] = InterpretationStatus.CONTEXT_DEPENDENT
                    if statuses[j] == InterpretationStatus.CONFIRMED_CURRENT:
                        statuses[j] = InterpretationStatus.CONTEXT_DEPENDENT
                    compat_labels[i] = "disjoint"
                    compat_labels[j] = "disjoint"
                    reasons[i].append("coexisting_distinct_context")
                    reasons[j].append("coexisting_distinct_context")
                    continue

                compat_labels[i] = compat
                compat_labels[j] = compat

                # Order chronologically: older vs newer
                if p_i.last_observed_at <= p_j.last_observed_at:
                    old_idx, new_idx = i, j
                else:
                    old_idx, new_idx = j, i
                p_old, p_new = auth_patterns[old_idx], auth_patterns[new_idx]

                # 2. Temporary exception: low recurrence conflict against higher-recurrence explicit preference
                if (
                    p_new.score.recurrence_count < self._config.min_recurrence_for_shift
                    and p_old.trust_tier == TrustTier.USER_EXPLICIT
                    and p_old.score.recurrence_count >= self._config.min_recurrence_for_shift
                    and not _is_factual_correction(p_new)
                ):
                    statuses[new_idx] = InterpretationStatus.TEMPORARY_EXCEPTION
                    reasons[new_idx].append("temporary_exception_low_recurrence")
                    continue

                # 3. Factual correction: explicit correction overrides older claim (preserving old evidence)
                if _is_factual_correction(p_new) and _TRUST_RANK[p_new.trust_tier] >= _TRUST_RANK[p_old.trust_tier]:
                    statuses[new_idx] = InterpretationStatus.CONFIRMED_CURRENT
                    statuses[old_idx] = InterpretationStatus.HISTORICAL_SUPERSEDED
                    superseded_by[old_idx] = p_new.pattern_id
                    historical_links[new_idx].append(p_old.pattern_id)
                    c = Contradiction(
                        contradiction_id=uuid5(NAMESPACE_URL, f"m4:corr:{p_new.pattern_id}:{p_old.pattern_id}"),
                        contradiction_type=ContradictionType.FACTUAL_CORRECTION,
                        description=f"Explicit factual correction on '{conflicting_dims[0]}'.",
                        severity=0.80,
                        detected_at=resolved_now,
                        conflicting_pattern_id=p_old.pattern_id,
                        evidence_references=p_new.evidence_references[:1],
                    )
                    added_contradictions[new_idx].append(c)
                    reasons[new_idx].append("factual_correction_current")
                    reasons[old_idx].append("corrected_historical")
                    continue

                # 4. Explicit overrides older inferred
                if _TRUST_RANK[p_new.trust_tier] > _TRUST_RANK[p_old.trust_tier]:
                    statuses[new_idx] = InterpretationStatus.CONFIRMED_CURRENT
                    statuses[old_idx] = InterpretationStatus.HISTORICAL_SUPERSEDED
                    superseded_by[old_idx] = p_new.pattern_id
                    historical_links[new_idx].append(p_old.pattern_id)
                    ctype = (
                        ContradictionType.PREFERENCE_SHIFT
                        if _is_preference_shift_phrase(p_new) or p_old.last_observed_at < p_new.first_observed_at
                        else ContradictionType.FACTUAL_CORRECTION
                    )
                    c = Contradiction(
                        contradiction_id=uuid5(NAMESPACE_URL, f"m4:ovr:{p_new.pattern_id}:{p_old.pattern_id}"),
                        contradiction_type=ctype,
                        description=f"Explicit statement supersedes older inferred signal on '{conflicting_dims[0]}'.",
                        severity=0.70,
                        detected_at=resolved_now,
                        conflicting_pattern_id=p_old.pattern_id,
                        evidence_references=p_new.evidence_references[:1],
                    )
                    added_contradictions[new_idx].append(c)
                    reasons[new_idx].append("explicit_supersedes_inferred")
                    reasons[old_idx].append("historical_superseded")
                    continue

                # 5. Genuine preference shift (non-overlapping windows or explicit shift phrase, and matched context)
                non_overlapping = p_old.last_observed_at < p_new.first_observed_at
                if (non_overlapping and compat == "matched") or _is_preference_shift_phrase(p_new):
                    statuses[new_idx] = InterpretationStatus.CONFIRMED_CURRENT
                    statuses[old_idx] = InterpretationStatus.HISTORICAL_SUPERSEDED
                    superseded_by[old_idx] = p_new.pattern_id
                    historical_links[new_idx].append(p_old.pattern_id)
                    c = Contradiction(
                        contradiction_id=uuid5(NAMESPACE_URL, f"m4:shift:{p_new.pattern_id}:{p_old.pattern_id}"),
                        contradiction_type=ContradictionType.PREFERENCE_SHIFT,
                        description=f"Preference shifted over time on '{conflicting_dims[0]}'.",
                        severity=0.65,
                        detected_at=resolved_now,
                        conflicting_pattern_id=p_old.pattern_id,
                        evidence_references=p_new.evidence_references[:1],
                    )
                    added_contradictions[new_idx].append(c)
                    reasons[new_idx].append("preference_shift_current")
                    reasons[old_idx].append("preference_shift_historical")
                    continue

                # 6. Otherwise: Temporal overlap or missing/ambiguous context -> preserve both & require clarification
                ctype = (
                    ContradictionType.TEMPORAL_OVERLAP
                    if not non_overlapping
                    else ContradictionType.DIRECT_CONFLICT
                )
                statuses[i] = InterpretationStatus.AMBIGUOUS_CONFLICT
                statuses[j] = InterpretationStatus.AMBIGUOUS_CONFLICT
                requires_clarification[i] = True
                requires_clarification[j] = True
                for idx_a, idx_b in ((i, j), (j, i)):
                    added_contradictions[idx_a].append(
                        Contradiction(
                            contradiction_id=uuid5(
                                NAMESPACE_URL,
                                f"m4:amb:{auth_patterns[idx_a].pattern_id}:{auth_patterns[idx_b].pattern_id}",
                            ),
                            contradiction_type=ctype,
                            description=f"Unresolved conflict on '{conflicting_dims[0]}' (context={compat}).",
                            severity=0.80,
                            detected_at=resolved_now,
                            conflicting_pattern_id=auth_patterns[idx_b].pattern_id,
                            evidence_references=auth_patterns[idx_a].evidence_references[:1],
                        )
                    )
                    reasons[idx_a].append("ambiguous_conflict_clarification_required")

        # 4. Compare each pattern against authorized MOD-10 memories (read-only).
        evaluations: list[PatternEvaluation] = []
        for i, p in enumerate(auth_patterns):
            mem_comparisons = self._compare_with_memories(
                pattern=p,
                pattern_ctx=contexts[i],
                pattern_dims=dims_list[i],
                memories=memories,
            )
            # If pattern conflicts with an active higher/equal-trust MOD-10 memory and wasn't already resolved
            for mc in mem_comparisons:
                if mc.relationship == MemoryRelationship.CONTRADICTING:
                    if statuses[i] == InterpretationStatus.CONFIRMED_CURRENT:
                        statuses[i] = InterpretationStatus.AMBIGUOUS_CONFLICT
                    requires_clarification[i] = True
                    added_contradictions[i].append(
                        Contradiction(
                            contradiction_id=uuid5(NAMESPACE_URL, f"m4:mem:{p.pattern_id}:{mc.memory_unit_id}"),
                            contradiction_type=mc.contradiction_type or ContradictionType.DIRECT_CONFLICT,
                            description=mc.description,
                            severity=0.75,
                            detected_at=resolved_now,
                            conflicting_memory_unit_id=mc.memory_unit_id,
                            evidence_references=p.evidence_references[:1],
                        )
                    )
                    reasons[i].append("conflicts_with_mod10_memory")
                elif mc.relationship == MemoryRelationship.EXPLICIT_CORRECTION:
                    reasons[i].append("explicit_correction_of_mod10_memory")
                elif mc.relationship == MemoryRelationship.OUTDATED:
                    reasons[i].append("mod10_memory_potentially_outdated")

            unique_contradictions = tuple({c.contradiction_id: c for c in added_contradictions[i]}.values())
            existence_conf = p.score.confidence
            interp_conf, current_conf = self._compute_evaluation_confidences(
                pattern=p,
                status=statuses[i],
                contradictions=unique_contradictions,
                mem_comparisons=mem_comparisons,
            )

            expl = (
                f"status={statuses[i].value}; context={compat_labels[i]}; "
                f"reasons={','.join(reasons[i]) if reasons[i] else 'consistent'}; "
                f"memories_checked={len(mem_comparisons)}"
            )
            evaluations.append(
                PatternEvaluation(
                    pattern_id=p.pattern_id,
                    interpretation_status=statuses[i],
                    pattern_existence_confidence=existence_conf,
                    interpretation_confidence=interp_conf,
                    current_preference_confidence=current_conf,
                    recency=p.score.recency,
                    explanation=expl,
                    contradictions=unique_contradictions,
                    memory_comparisons=mem_comparisons,
                    historical_pattern_ids=tuple(dict.fromkeys(historical_links[i])),
                    superseded_by_pattern_id=superseded_by[i],
                    requires_clarification=requires_clarification[i],
                    context_compatibility=compat_labels[i],
                    provenance_experience_ids=p.supporting_experience_ids,
                    provenance_episode_ids=p.supporting_episode_ids,
                    evidence_references=p.evidence_references,
                )
            )

        return EvaluationBatchResult(
            evaluations=tuple(evaluations),
            filtered_unauthorized_count=filtered_unauth,
            filtered_sensitive_count=filtered_sens,
            memory_authz_failed_closed=authz_failed_closed,
            memory_authz_reason=authz_reason,
        )

    def _compare_with_memories(
        self,
        *,
        pattern: Pattern,
        pattern_ctx: frozenset[str],
        pattern_dims: dict[str, str],
        memories: Sequence[MemoryUnit],
    ) -> tuple[MemoryComparison, ...]:
        comparisons: list[MemoryComparison] = []
        for mem in memories:
            mem_text = mem.content or mem.summary or ""
            if not mem_text.strip():
                continue
            mem_ctx = _extract_domain_contexts(
                text=mem_text,
                contextual_scope=None,
                subject_entity_ids=mem.subject_entity_ids,
            )
            mem_dims = _extract_opposing_dimensions(mem_text)
            compat = _assess_context_compatibility(pattern_ctx, mem_ctx)

            shared_dims = set(pattern_dims.keys()) & set(mem_dims.keys())
            conflicting = [d for d in shared_dims if pattern_dims[d] != mem_dims[d]]
            matching = [d for d in shared_dims if pattern_dims[d] == mem_dims[d]]

            if matching and not conflicting:
                comparisons.append(
                    MemoryComparison(
                        memory_unit_id=mem.memory_unit_id,
                        relationship=MemoryRelationship.SUPPORTING,
                        description=f"Supports existing memory on '{matching[0]}'.",
                        confidence=min(1.0, (pattern.score.confidence + mem.confidence) / 2.0),
                    )
                )
                continue

            if not conflicting:
                continue

            if compat == "disjoint":
                comparisons.append(
                    MemoryComparison(
                        memory_unit_id=mem.memory_unit_id,
                        relationship=MemoryRelationship.CONTEXT_COMPLEMENT,
                        description="Distinct context from existing memory; coexists.",
                        confidence=pattern.score.confidence,
                    )
                )
            elif _is_factual_correction(pattern) and _TRUST_RANK[pattern.trust_tier] >= _TRUST_RANK[mem.trust_tier]:
                comparisons.append(
                    MemoryComparison(
                        memory_unit_id=mem.memory_unit_id,
                        relationship=MemoryRelationship.EXPLICIT_CORRECTION,
                        description=f"Explicit correction to existing memory on '{conflicting[0]}'.",
                        confidence=pattern.score.confidence,
                        contradiction_type=ContradictionType.FACTUAL_CORRECTION,
                    )
                )
            elif (
                _TRUST_RANK[pattern.trust_tier] > _TRUST_RANK[mem.trust_tier]
                or (
                    _is_preference_shift_phrase(pattern)
                    and compat == "matched"
                    and pattern.last_observed_at > mem.updated_at
                )
            ):
                comparisons.append(
                    MemoryComparison(
                        memory_unit_id=mem.memory_unit_id,
                        relationship=MemoryRelationship.OUTDATED,
                        description=f"Existing memory may be outdated on '{conflicting[0]}'.",
                        confidence=pattern.score.confidence,
                        contradiction_type=ContradictionType.PREFERENCE_SHIFT,
                    )
                )
            else:
                comparisons.append(
                    MemoryComparison(
                        memory_unit_id=mem.memory_unit_id,
                        relationship=MemoryRelationship.CONTRADICTING,
                        description=f"Conflicts with existing MOD-10 memory on '{conflicting[0]}'.",
                        confidence=pattern.score.confidence,
                        contradiction_type=ContradictionType.DIRECT_CONFLICT,
                    )
                )
        return tuple(comparisons)

    def _compute_evaluation_confidences(
        self,
        *,
        pattern: Pattern,
        status: InterpretationStatus,
        contradictions: tuple[Contradiction, ...],
        mem_comparisons: tuple[MemoryComparison, ...],
    ) -> tuple[float, float]:
        base = pattern.score.confidence
        supporting_bonus = 0.05 if any(
            mc.relationship == MemoryRelationship.SUPPORTING for mc in mem_comparisons
        ) else 0.0

        if status == InterpretationStatus.HISTORICAL_SUPERSEDED:
            return min(0.95, round(max(0.60, base), 4)), 0.10
        if status == InterpretationStatus.TEMPORARY_EXCEPTION:
            return 0.75, 0.15
        if status == InterpretationStatus.AMBIGUOUS_CONFLICT:
            return 0.45, round(max(0.10, base * 0.4), 4)
        if status == InterpretationStatus.INSUFFICIENT_EVIDENCE:
            return 0.40, round(base * 0.5, 4)
        if status == InterpretationStatus.WORKFLOW_REGRESSED:
            return min(0.95, round(max(0.70, base), 4)), min(0.95, round(base + supporting_bonus, 4))
        if status == InterpretationStatus.CONTEXT_DEPENDENT:
            return min(0.95, round(max(0.70, base), 4)), min(0.99, round(base + supporting_bonus, 4))

        # CONFIRMED_CURRENT
        max_sev = max((c.severity for c in contradictions), default=0.0)
        interp_conf = min(0.99, round(max(0.55, base + supporting_bonus - 0.1 * max_sev), 4))
        current_conf = min(0.99, round(base * pattern.score.recency * 0.3 + base * 0.7 + supporting_bonus, 4))
        return interp_conf, current_conf
