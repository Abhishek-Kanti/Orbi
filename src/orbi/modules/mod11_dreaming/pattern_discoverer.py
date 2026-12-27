"""MOD-11 Milestone 3: Deterministic and optional semantic Pattern Discovery."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import math
import re
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.modules.mod10_memory.embeddings import EmbeddingPort, validate_embedding_vector
from orbi.modules.mod10_memory.errors import EmbeddingError
from orbi.modules.mod10_memory.models import (
    DeletionState,
    MemoryAuthContext,
    MemoryCategory,
    MemoryUnit,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod10_memory.sensitivity import scrub_tier_a_secrets
from orbi.modules.mod11_dreaming.contracts import (
    Contradiction,
    ContradictionType,
    Episode,
    EvidenceReference,
    Experience,
    ExperienceSourceType,
    Pattern,
    PatternKind,
    ScoreBreakdown,
)
from orbi.modules.mod11_dreaming.ports import PatternExtractorPort

_TOKEN_RE = re.compile(r"[a-z0-9_]+")

# Generic words that must NEVER alone cause unrelated experiences to merge.
_GENERIC_STOPWORDS: frozenset[str] = frozenset(
    {
        "a", "an", "and", "are", "as", "at", "be", "been", "being", "but", "by",
        "can", "could", "did", "do", "does", "done", "for", "from", "get", "got",
        "had", "has", "have", "he", "help", "her", "here", "him", "his", "how",
        "i", "if", "in", "into", "is", "it", "its", "just", "like", "make", "may",
        "me", "more", "my", "need", "new", "no", "not", "now", "of", "on", "one",
        "or", "our", "out", "please", "run", "said", "same", "see", "she", "should",
        "so", "some", "still", "such", "take", "tell", "than", "that", "the",
        "their", "them", "then", "there", "these", "they", "thing", "things",
        "this", "those", "time", "to", "today", "try", "up", "us", "use", "used",
        "user", "using", "very", "want", "was", "way", "we", "were", "what",
        "when", "where", "which", "who", "will", "with", "work", "working",
        "would", "you", "your", "file", "files", "code", "task", "check", "note",
    }
)

_PREFERENCE_CUES: tuple[str, ...] = (
    "prefer", "prefers", "preferred", "always use", "never use", "switch to",
    "rather than", "instead of", "i like", "favorite", "default to",
)
_CORRECTION_CUES: tuple[str, ...] = (
    "don't", "do not", "stop ", "wrong", "correction", "actually,", "instead of",
    "not that", "fix ", "never do",
)
_EXPLICIT_CUES: tuple[str, ...] = (
    "i prefer", "i always", "remember that", "please always", "never ",
    "explicitly", "my preference",
)

# Pairs of mutually exclusive cues for contradiction / preference-shift detection.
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

_TRUST_RELIABILITY: dict[TrustTier, float] = {
    TrustTier.SYSTEM_VERIFIED: 0.95,
    TrustTier.USER_EXPLICIT: 0.90,
    TrustTier.USER_INFERRED: 0.60,
    TrustTier.UNTRUSTED_EXTERNAL: 0.30,
}

# Explicit trend classification precedence (highest to lowest):
# 1. "shifting"      -> contradictions or preference shifts detected
# 2. "weakening"     -> no contradictions, last observation older than weakening_age_days
# 3. "strengthening" -> no contradictions, recent (<= 7d) with >= 3 independent episodes
# 4. "stable"        -> default steady state
TREND_PRECEDENCE: tuple[str, ...] = ("shifting", "weakening", "strengthening", "stable")


def _domain_tokens(text: str) -> tuple[str, ...]:
    tokens = _TOKEN_RE.findall(text.lower())
    return tuple(t for t in tokens if len(t) > 2 and t not in _GENERIC_STOPWORDS)


def _cosine_similarity(a: Sequence[float], b: Sequence[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=False))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na <= 0.0 or nb <= 0.0:
        return 0.0
    return dot / (na * nb)


def _safe_excerpt(exp: Experience, *, include_sensitive: bool) -> str | None:
    if exp.is_sensitive:
        return None
    scrubbed, detected = scrub_tier_a_secrets(" ".join(exp.summary.split()))
    if detected:
        return None
    return scrubbed[:240] if len(scrubbed) > 240 else scrubbed


@dataclass(frozen=True)
class PatternDiscoveryConfig:
    """Configurable thresholds for M3 Pattern Discovery."""

    min_episodes_for_pattern: int = 2
    semantic_similarity_threshold: float = 0.82
    recency_half_life_days: float = 30.0
    weakening_age_days: float = 21.0
    min_domain_tokens_for_deterministic_match: int = 1

    def __post_init__(self) -> None:
        if self.min_episodes_for_pattern < 1:
            raise ValueError("min_episodes_for_pattern must be >= 1")
        if not (0.0 <= self.semantic_similarity_threshold <= 1.0):
            raise ValueError("semantic_similarity_threshold must be between 0.0 and 1.0")
        if self.recency_half_life_days <= 0.0:
            raise ValueError("recency_half_life_days must be > 0")


@dataclass(frozen=True)
class PatternDiscoveryResult:
    """Output of M3 Pattern Discovery with observability and safety metrics."""

    patterns: tuple[Pattern, ...]
    single_observation_count: int
    filtered_unauthorized_count: int
    filtered_sensitive_count: int
    duplicate_evidence_ignored: int
    semantic_status: str  # "not_configured" | "applied" | "unavailable_fallback"
    semantic_error: str | None = None


@dataclass
class _Observation:
    experience: Experience
    episode_id: UUID
    kind: PatternKind
    category: MemoryCategory
    trust_tier: TrustTier
    domain_tokens: tuple[str, ...]
    topic_key: str
    opposing_dimensions: tuple[tuple[str, str], ...]


class PatternDiscoverer:
    """Discovers recurring, explainable patterns across M2 ``Episode``s."""

    def __init__(
        self,
        config: PatternDiscoveryConfig | None = None,
        *,
        embedding_port: EmbeddingPort | None = None,
        pattern_extractor: PatternExtractorPort | None = None,
    ) -> None:
        self._config = config or PatternDiscoveryConfig()
        self._embedding_port = embedding_port
        self._pattern_extractor = pattern_extractor

    def discover_patterns(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        episodes: Sequence[Episode],
        experiences: Sequence[Experience],
        existing_memories: Sequence[MemoryUnit] = (),
        include_sensitive: bool = False,
        now_utc: datetime | None = None,
    ) -> PatternDiscoveryResult:
        """Discover recurring patterns from authorized episodes and experiences."""
        resolved_now = now_utc or datetime.now(timezone.utc)
        if not episodes or not experiences:
            return PatternDiscoveryResult(
                patterns=(),
                single_observation_count=0,
                filtered_unauthorized_count=0,
                filtered_sensitive_count=0,
                duplicate_evidence_ignored=0,
                semantic_status="not_configured" if self._embedding_port is None else "applied",
            )

        # 1. Enforce tenant/user authorization and sensitivity boundaries.
        filtered_unauth = 0
        filtered_sens = 0
        dup_ignored = 0

        auth_episodes: list[Episode] = []
        exp_to_ep: dict[UUID, UUID] = {}
        duplicate_exp_ids: set[UUID] = set()

        for ep in episodes:
            if ep.tenant_id != auth_ctx.tenant_id or (
                ep.visibility_scope == VisibilityScope.PRIVATE_USER
                and ep.actor_principal != auth_ctx.actor_principal
            ):
                filtered_unauth += 1
                continue
            if ep.is_sensitive and not include_sensitive:
                filtered_sens += 1
                continue
            auth_episodes.append(ep)
            duplicate_exp_ids.update(ep.duplicate_experience_ids)
            for eid in ep.experience_ids:
                exp_to_ep[eid] = ep.episode_id

        auth_experiences: list[Experience] = []
        for exp in experiences:
            if exp.tenant_id != auth_ctx.tenant_id or (
                exp.visibility_scope == VisibilityScope.PRIVATE_USER
                and exp.actor_principal != auth_ctx.actor_principal
            ):
                filtered_unauth += 1
                continue
            if exp.is_sensitive and not include_sensitive:
                filtered_sens += 1
                continue
            if exp.experience_id in duplicate_exp_ids:
                dup_ignored += 1
                continue
            if exp.experience_id not in exp_to_ep:
                # Malformed or unlinked experience not belonging to any authorized episode
                continue
            auth_experiences.append(exp)

        if not auth_experiences:
            return PatternDiscoveryResult(
                patterns=(),
                single_observation_count=0,
                filtered_unauthorized_count=filtered_unauth,
                filtered_sensitive_count=filtered_sens,
                duplicate_evidence_ignored=dup_ignored,
                semantic_status="not_configured" if self._embedding_port is None else "applied",
            )

        # 2. Classify each experience into a structured observation.
        observations = [
            self._classify_observation(exp, episode_id=exp_to_ep[exp.experience_id])
            for exp in sorted(auth_experiences, key=lambda e: (e.occurred_at, str(e.experience_id)))
        ]

        # 3. Deterministic grouping by (kind, topic_key).
        groups: dict[tuple[PatternKind, str], list[_Observation]] = defaultdict(list)
        for obs in observations:
            groups[(obs.kind, obs.topic_key)].append(obs)

        group_list: list[tuple[PatternKind, str, list[_Observation], str]] = [
            (kind, tkey, obs_list, "deterministic")
            for (kind, tkey), obs_list in sorted(groups.items(), key=lambda kv: (kv[0][0].value, kv[0][1]))
        ]

        # 4. Optional semantic embedding clustering for paraphrases (provider-independent).
        semantic_status = "not_configured"
        semantic_error: str | None = None
        if self._embedding_port is not None and len(group_list) > 1:
            try:
                group_list = self._merge_semantic_paraphrases(group_list)
                semantic_status = "applied"
            except (EmbeddingError, OSError, TimeoutError, ConnectionError, RuntimeError) as exc:
                semantic_status = "unavailable_fallback"
                semantic_error = type(exc).__name__

        # 5. Deduplicate per-episode evidence and filter single-observation noise.
        candidate_clusters: list[tuple[PatternKind, str, list[_Observation], str]] = []
        single_obs_count = 0
        for kind, tkey, obs_list, method in group_list:
            deduped_obs, ignored_in_group = self._dedupe_by_episode_and_hash(obs_list)
            dup_ignored += ignored_in_group
            distinct_episodes = {o.episode_id for o in deduped_obs}
            if len(distinct_episodes) < self._config.min_episodes_for_pattern:
                single_obs_count += 1
                continue
            candidate_clusters.append((kind, tkey, deduped_obs, method))

        # 6. Detect preference shifts & contradictions across clusters and existing memories.
        # Fail-closed: only active, non-superseded memories in SHARED_TENANT or owned by actor.
        authorized_memories = [
            m
            for m in existing_memories
            if m.tenant_id == auth_ctx.tenant_id
            and m.deletion_state == DeletionState.ACTIVE
            and m.recorded_to is None
            and (
                m.visibility_scope == VisibilityScope.SHARED_TENANT
                or m.owner_principal == auth_ctx.actor_principal
            )
        ]

        patterns = self._build_patterns(
            auth_ctx=auth_ctx,
            clusters=candidate_clusters,
            existing_memories=authorized_memories,
            include_sensitive=include_sensitive,
            now_utc=resolved_now,
        )

        # 7. Optional PatternExtractorPort augmentation (validates authz, provenance, & recurrence).
        if self._pattern_extractor is not None:
            auth_ep_ids = {ep.episode_id for ep in auth_episodes}
            auth_exp_ids = {exp.experience_id for exp in auth_experiences}
            try:
                ext_patterns = self._pattern_extractor.discover_patterns(
                    auth_ctx=auth_ctx,
                    episodes=auth_episodes,
                    existing_memories=authorized_memories,
                )
                for p in ext_patterns:
                    if (
                        p.tenant_id == auth_ctx.tenant_id
                        and p.actor_user_id == auth_ctx.actor_user_id
                        and (
                            p.visibility_scope == VisibilityScope.SHARED_TENANT
                            or any(
                                e.actor_principal == auth_ctx.actor_principal
                                for e in auth_experiences
                                if e.experience_id in p.supporting_experience_ids
                            )
                        )
                        and set(p.supporting_episode_ids).issubset(auth_ep_ids)
                        and set(p.supporting_experience_ids).issubset(auth_exp_ids)
                        and len(set(p.supporting_episode_ids)) >= self._config.min_episodes_for_pattern
                    ):
                        patterns.append(p)
                if semantic_status == "not_configured":
                    semantic_status = "applied"
            except (OSError, TimeoutError, ConnectionError, RuntimeError) as exc:
                semantic_status = "unavailable_fallback"
                semantic_error = type(exc).__name__

        ordered_patterns = tuple(
            sorted(patterns, key=lambda p: (-p.score.confidence, p.kind.value, str(p.pattern_id)))
        )
        return PatternDiscoveryResult(
            patterns=ordered_patterns,
            single_observation_count=single_obs_count,
            filtered_unauthorized_count=filtered_unauth,
            filtered_sensitive_count=filtered_sens,
            duplicate_evidence_ignored=dup_ignored,
            semantic_status=semantic_status,
            semantic_error=semantic_error,
        )

    def _classify_observation(self, exp: Experience, *, episode_id: UUID) -> _Observation:
        lower = exp.summary.lower()
        outcome = (exp.outcome_status or "").upper()

        if exp.source_type == ExperienceSourceType.USER_CORRECTION or any(
            cue in lower for cue in _CORRECTION_CUES
        ):
            kind = PatternKind.REPEATED_CORRECTION
            category = MemoryCategory.PREFERENCE
        elif exp.source_type in (
            ExperienceSourceType.TASK_EXECUTION,
            ExperienceSourceType.VERIFICATION_OUTCOME,
        ) and outcome in ("FAILED", "ERROR", "REJECTED", "FAILURE"):
            kind = PatternKind.WORKFLOW_FAILURE
            category = MemoryCategory.WORK
        elif exp.source_type in (
            ExperienceSourceType.TASK_EXECUTION,
            ExperienceSourceType.VERIFICATION_OUTCOME,
        ) and outcome in ("SUCCEEDED", "PASSED", "VERIFIED", "SUCCESS"):
            kind = PatternKind.WORKFLOW_SUCCESS
            category = MemoryCategory.WORK
        elif any(cue in lower for cue in _PREFERENCE_CUES):
            kind = PatternKind.PREFERENCE
            category = MemoryCategory.PREFERENCE
        elif any(s.startswith("project:") for s in exp.subject_entity_ids):
            kind = PatternKind.PROJECT_KNOWLEDGE
            category = MemoryCategory.PROJECT
        else:
            kind = PatternKind.BEHAVIOURAL
            category = MemoryCategory.GENERAL

        trust = exp.trust_tier
        if any(cue in lower for cue in _EXPLICIT_CUES) and trust == TrustTier.USER_INFERRED:
            trust = TrustTier.USER_EXPLICIT

        if exp.is_sensitive:
            subjects = sorted(s.strip().lower() for s in exp.subject_entity_ids if s.strip())
            topic_key = f"sensitive:{'|'.join(subjects) or exp.content_hash[:12]}"
            return _Observation(
                experience=exp,
                episode_id=episode_id,
                kind=kind,
                category=category,
                trust_tier=trust,
                domain_tokens=(),
                topic_key=topic_key,
                opposing_dimensions=(),
            )

        tokens = _domain_tokens(exp.summary)
        # Build canonical topic key: prefer subject entities + top domain tokens.
        subjects = sorted(s.strip().lower() for s in exp.subject_entity_ids if s.strip())
        # Exclude generic/cue verbs from topic key so "prefer X" and "use X" can align on X
        core_tokens = sorted(set(tokens) - {"prefer", "prefers", "preferred", "always", "never", "switch"})
        if subjects and core_tokens:
            topic_key = f"{'|'.join(subjects)}::{'_'.join(core_tokens[:4])}"
        elif subjects:
            # Never merge unrelated experiences solely on shared project/subject without domain tokens.
            topic_key = f"{'|'.join(subjects)}::exp:{exp.content_hash}"
        elif core_tokens:
            topic_key = "_".join(core_tokens[:4])
        else:
            topic_key = f"exp:{exp.content_hash}"

        opposing: list[tuple[str, str]] = []
        for pos, neg, dim in _OPPOSING_CUE_PAIRS:
            if pos in lower:
                opposing.append((dim, pos))
            elif neg in lower:
                opposing.append((dim, neg))

        return _Observation(
            experience=exp,
            episode_id=episode_id,
            kind=kind,
            category=category,
            trust_tier=trust,
            domain_tokens=tokens,
            topic_key=topic_key,
            opposing_dimensions=tuple(opposing),
        )

    def _merge_semantic_paraphrases(
        self,
        groups: list[tuple[PatternKind, str, list[_Observation], str]],
    ) -> list[tuple[PatternKind, str, list[_Observation], str]]:
        assert self._embedding_port is not None
        texts = [obs_list[0].experience.summary for _, _, obs_list, _ in groups]
        raw_vectors = self._embedding_port.embed_documents(texts)
        if len(raw_vectors) != len(texts):
            raise ValueError(
                f"EmbeddingPort returned {len(raw_vectors)} vectors for {len(texts)} texts"
            )
        expected_dim = self._embedding_port.identity.dimensions
        vectors = [validate_embedding_vector(v, expected_dim=expected_dim) for v in raw_vectors]

        merged: list[tuple[PatternKind, str, list[_Observation], str]] = []
        used = [False] * len(groups)

        for i in range(len(groups)):
            if used[i]:
                continue
            used[i] = True
            kind_i, tkey_i, obs_i, method_i = groups[i]
            combined_obs = list(obs_i)
            method = method_i
            subj_i = {s for o in obs_i for s in o.experience.subject_entity_ids}

            for j in range(i + 1, len(groups)):
                if used[j]:
                    continue
                kind_j, _, obs_j, _ = groups[j]
                if kind_j != kind_i:
                    continue
                subj_j = {s for o in obs_j for s in o.experience.subject_entity_ids}
                if subj_i and subj_j and not (subj_i & subj_j):
                    continue
                sim = _cosine_similarity(vectors[i], vectors[j])
                if sim >= self._config.semantic_similarity_threshold:
                    used[j] = True
                    combined_obs.extend(obs_j)
                    method = "semantic_embedding"

            merged.append((kind_i, tkey_i, combined_obs, method))
        return merged

    def _dedupe_by_episode_and_hash(
        self, obs_list: list[_Observation]
    ) -> tuple[list[_Observation], int]:
        seen_episode_hash: set[tuple[UUID, str]] = set()
        seen_episodes: set[UUID] = set()
        kept: list[_Observation] = []
        ignored = 0
        for obs in obs_list:
            key = (obs.episode_id, obs.experience.content_hash)
            if key in seen_episode_hash or obs.episode_id in seen_episodes:
                ignored += 1
                continue
            seen_episode_hash.add(key)
            seen_episodes.add(obs.episode_id)
            kept.append(obs)
        return kept, ignored

    def _build_patterns(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        clusters: list[tuple[PatternKind, str, list[_Observation], str]],
        existing_memories: Sequence[MemoryUnit],
        include_sensitive: bool,
        now_utc: datetime,
    ) -> list[Pattern]:
        # Pre-index opposing cue dimensions across clusters to detect preference shifts.
        dim_map: dict[str, list[tuple[int, str, datetime]]] = defaultdict(list)
        prelim_ids: list[UUID] = []
        for idx, (kind, tkey, obs_list, _) in enumerate(clusters):
            exp_ids = sorted(str(o.experience.experience_id) for o in obs_list)
            pid = uuid5(
                NAMESPACE_URL,
                f"orbi:dreaming:pattern:{auth_ctx.tenant_id}:{kind.value}:{tkey}:{','.join(exp_ids)}",
            )
            prelim_ids.append(pid)
            last_at = max(o.experience.occurred_at for o in obs_list)
            for o in obs_list:
                for dim, val in o.opposing_dimensions:
                    dim_map[dim].append((idx, val, last_at))

        patterns: list[Pattern] = []
        for idx, (kind, tkey, obs_list, method) in enumerate(clusters):
            pid = prelim_ids[idx]
            exp_ids = tuple(o.experience.experience_id for o in obs_list)
            ep_ids = tuple(dict.fromkeys(o.episode_id for o in obs_list))
            ev_refs = tuple(
                EvidenceReference(
                    experience_id=o.experience.experience_id,
                    episode_id=o.episode_id,
                    source_type=o.experience.source_type,
                    source_record_id=o.experience.source_record_id,
                    occurred_at=o.experience.occurred_at,
                    excerpt=_safe_excerpt(o.experience, include_sensitive=include_sensitive),
                    content_hash=o.experience.content_hash,
                )
                for o in obs_list
            )
            first_at = min(o.experience.occurred_at for o in obs_list)
            last_at = max(o.experience.occurred_at for o in obs_list)

            # Highest trust tier among observations only if explicitly present;
            # never let inferred observations outrank explicit user preferences.
            trust_tiers = {o.trust_tier for o in obs_list}
            if TrustTier.SYSTEM_VERIFIED in trust_tiers:
                trust = TrustTier.SYSTEM_VERIFIED
            elif TrustTier.USER_EXPLICIT in trust_tiers:
                trust = TrustTier.USER_EXPLICIT
            elif TrustTier.USER_INFERRED in trust_tiers:
                trust = TrustTier.USER_INFERRED
            else:
                trust = TrustTier.UNTRUSTED_EXTERNAL

            contradictions: list[Contradiction] = []
            # Cross-cluster preference shift / contradiction check
            for o in obs_list:
                for dim, val in o.opposing_dimensions:
                    for other_idx, other_val, _ in dim_map.get(dim, ()):
                        if other_idx != idx and other_val != val:
                            contradictions.append(
                                Contradiction(
                                    contradiction_id=uuid5(
                                        NAMESPACE_URL, f"contra:{pid}:{prelim_ids[other_idx]}:{dim}"
                                    ),
                                    contradiction_type=ContradictionType.PREFERENCE_SHIFT,
                                    description=f"Conflicting signals on '{dim}': '{val}' vs '{other_val}'.",
                                    severity=0.65,
                                    detected_at=now_utc,
                                    conflicting_pattern_id=prelim_ids[other_idx],
                                    evidence_references=ev_refs[:1],
                                )
                            )

            # Existing MOD-10 memory contradiction check
            for mem in existing_memories:
                mem_lower = (mem.content or "").lower()
                for o in obs_list:
                    for dim, val in o.opposing_dimensions:
                        for pos, neg, pair_dim in _OPPOSING_CUE_PAIRS:
                            if pair_dim != dim:
                                continue
                            opp = neg if val == pos else pos
                            if opp in mem_lower:
                                contradictions.append(
                                    Contradiction(
                                        contradiction_id=uuid5(
                                            NAMESPACE_URL, f"contra:{pid}:{mem.memory_unit_id}:{dim}"
                                        ),
                                        contradiction_type=ContradictionType.PREFERENCE_SHIFT,
                                        description=(
                                            f"Conflicts with existing memory on '{dim}' ('{val}' vs '{opp}')."
                                        ),
                                        severity=0.75,
                                        detected_at=now_utc,
                                        conflicting_memory_unit_id=mem.memory_unit_id,
                                        evidence_references=ev_refs[:1],
                                    )
                                )

            # Deduplicate contradictions by ID
            unique_contradictions = tuple(
                {c.contradiction_id: c for c in contradictions}.values()
            )

            resolved_kind = kind
            if unique_contradictions and kind == PatternKind.PREFERENCE:
                resolved_kind = PatternKind.PREFERENCE_SHIFT

            score = self._compute_score(
                obs_list=obs_list,
                trust=trust,
                first_at=first_at,
                last_at=last_at,
                now_utc=now_utc,
                contradictions=unique_contradictions,
                method=method,
            )

            # Determine trend
            age_days = max(0.0, (now_utc - last_at).total_seconds() / 86400.0)
            if unique_contradictions:
                trend = "shifting"
            elif age_days > self._config.weakening_age_days:
                trend = "weakening"
            elif len(ep_ids) >= 3 and age_days <= 7.0:
                trend = "strengthening"
            else:
                trend = "stable"

            vis = VisibilityScope.PRIVATE_USER
            if all(o.experience.visibility_scope == VisibilityScope.SHARED_TENANT for o in obs_list):
                vis = VisibilityScope.SHARED_TENANT

            subjects = tuple(sorted({s for o in obs_list for s in o.experience.subject_entity_ids if s}))
            is_sensitive_pattern = any(o.experience.is_sensitive for o in obs_list)
            rep_summary = _safe_excerpt(obs_list[-1].experience, include_sensitive=include_sensitive)
            if is_sensitive_pattern:
                statement = f"Recurring sensitive {resolved_kind.value} pattern"
            else:
                statement = rep_summary or f"Recurring {resolved_kind.value} pattern ({tkey})"

            patterns.append(
                Pattern(
                    pattern_id=pid,
                    tenant_id=auth_ctx.tenant_id,
                    actor_user_id=auth_ctx.actor_user_id,
                    kind=resolved_kind,
                    statement=statement,
                    supporting_experience_ids=exp_ids,
                    supporting_episode_ids=ep_ids,
                    evidence_references=ev_refs,
                    score=score,
                    first_observed_at=first_at,
                    last_observed_at=last_at,
                    category=obs_list[0].category,
                    trust_tier=trust,
                    visibility_scope=vis,
                    contextual_scope=subjects[0] if subjects else None,
                    subject_entity_ids=subjects,
                    contradictions=unique_contradictions,
                    discovery_method=method,
                    trend=trend,
                    is_sensitive=is_sensitive_pattern,
                )
            )
        return patterns

    def _compute_score(
        self,
        *,
        obs_list: list[_Observation],
        trust: TrustTier,
        first_at: datetime,
        last_at: datetime,
        now_utc: datetime,
        contradictions: tuple[Contradiction, ...],
        method: str,
    ) -> ScoreBreakdown:
        """Compute explainable evidence confidence, separate from recency and trend."""
        ep_count = len({o.episode_id for o in obs_list})
        # Conservative saturating curve: 2 episodes -> 0.55, 3 -> 0.70, 4 -> 0.85, 5+ -> 1.0
        episode_factor = min(1.0, 0.25 + 0.15 * ep_count)

        # Average source reliability + small bonus for multi-source corroboration
        avg_rel = sum(_TRUST_RELIABILITY[o.trust_tier] for o in obs_list) / len(obs_list)
        distinct_sources = len({o.experience.source_type for o in obs_list})
        source_bonus = 0.05 if distinct_sources >= 2 else 0.0
        source_reliability = min(1.0, avg_rel + source_bonus)

        # Recency is tracked independently and does NOT inflate or deflate evidential confidence.
        age_days = max(0.0, (now_utc - last_at).total_seconds() / 86400.0)
        recency = math.exp(-age_days / self._config.recency_half_life_days)

        # Small corroboration bonus for inferred patterns spanning >= 24h; explicit statements are not penalized.
        span_hours = max(0.0, (last_at - first_at).total_seconds() / 3600.0)
        spread_bonus = 0.05 if (trust == TrustTier.USER_INFERRED and span_hours >= 24.0) else 0.0

        penalty = min(0.55, max((c.severity for c in contradictions), default=0.0) * 0.50)

        raw_conf = (
            0.55 * episode_factor
            + 0.45 * source_reliability
            + spread_bonus
            - penalty
        )
        confidence = max(0.05, min(0.99, round(raw_conf, 4)))

        importance = min(
            1.0,
            round(
                0.45 * episode_factor
                + 0.35 * source_reliability
                + 0.20 * (1.0 if trust == TrustTier.USER_EXPLICIT else 0.6),
                4,
            ),
        )

        explanation = (
            f"method={method}; episodes={ep_count}; sources={distinct_sources}; "
            f"trust={trust.value}; recency={recency:.2f}; penalty={penalty:.2f}"
        )
        return ScoreBreakdown(
            importance=importance,
            confidence=confidence,
            recency=round(recency, 4),
            recurrence_count=ep_count,
            source_reliability=round(source_reliability, 4),
            contradiction_penalty=round(penalty, 4),
            explanation=explanation,
        )
