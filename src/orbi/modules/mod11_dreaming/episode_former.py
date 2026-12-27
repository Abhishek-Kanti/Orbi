"""MOD-11 Milestone 2: Deterministic, provider-independent Episode Formation."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
import re
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.modules.mod10_memory.models import MemoryAuthContext, VisibilityScope
from orbi.modules.mod10_memory.sensitivity import scrub_tier_a_secrets
from orbi.modules.mod11_dreaming.contracts import Episode, Experience
from orbi.modules.mod11_dreaming.ports import ExperienceSourcePort

_TOKEN_RE = re.compile(r"[a-z0-9_]+")
_STOPWORDS: frozenset[str] = frozenset(
    {
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "by",
        "for",
        "from",
        "has",
        "have",
        "he",
        "i",
        "in",
        "is",
        "it",
        "its",
        "me",
        "my",
        "of",
        "on",
        "or",
        "our",
        "she",
        "that",
        "the",
        "their",
        "they",
        "this",
        "to",
        "us",
        "was",
        "we",
        "were",
        "with",
        "you",
        "your",
    }
)


def _tokenize_semantic(text: str) -> frozenset[str]:
    tokens = _TOKEN_RE.findall(text.lower())
    filtered = {t for t in tokens if len(t) > 1 and t not in _STOPWORDS}
    return frozenset(filtered) if filtered else frozenset(tokens)


def _jaccard_similarity(a: frozenset[str], b: frozenset[str]) -> float:
    if not a or not b:
        return 0.0
    inter = len(a & b)
    union = len(a | b)
    return inter / union if union else 0.0


def _sanitize_text(text: str, *, max_len: int) -> str:
    scrubbed, _ = scrub_tier_a_secrets(" ".join(text.split()))
    if len(scrubbed) <= max_len:
        return scrubbed
    return scrubbed[: max_len - 3].rstrip() + "..."


@dataclass(frozen=True)
class EpisodeFormationConfig:
    """Configurable boundaries for deterministic episode clustering."""

    max_temporal_gap: timedelta = timedelta(minutes=30)
    duplicate_window: timedelta = timedelta(minutes=30)
    min_semantic_similarity: float = 0.2
    max_experiences_per_episode: int = 50
    split_on_subject_shift: bool = True

    def __post_init__(self) -> None:
        if self.max_temporal_gap < timedelta(0):
            raise ValueError("max_temporal_gap must be >= 0")
        if self.duplicate_window < timedelta(0):
            raise ValueError("duplicate_window must be >= 0")
        if not (0.0 <= self.min_semantic_similarity <= 1.0):
            raise ValueError("min_semantic_similarity must be between 0.0 and 1.0")
        if self.max_experiences_per_episode < 1:
            raise ValueError("max_experiences_per_episode must be >= 1")


@dataclass(frozen=True)
class EpisodeFormationResult:
    """Output of Episode Formation including observability counts."""

    episodes: tuple[Episode, ...]
    total_input_experiences: int
    accepted_experiences: int
    duplicate_experiences_detected: int
    filtered_unauthorized_count: int
    filtered_sensitive_count: int


class EpisodeFormer:
    """Deterministic engine that groups authorized ``Experience`` records into ``Episode``s."""

    def __init__(self, config: EpisodeFormationConfig | None = None) -> None:
        self._config = config or EpisodeFormationConfig()

    @property
    def config(self) -> EpisodeFormationConfig:
        return self._config

    def form_episodes_from_source(
        self,
        source: ExperienceSourcePort,
        *,
        auth_ctx: MemoryAuthContext,
        window_start: datetime,
        window_end: datetime,
        include_sensitive: bool = False,
        limit: int = 500,
    ) -> EpisodeFormationResult:
        """Fetch authorization-scoped experiences from ``source`` and cluster into episodes."""
        raw_experiences = source.fetch_experiences(
            auth_ctx=auth_ctx,
            window_start=window_start,
            window_end=window_end,
            include_sensitive=include_sensitive,
            limit=limit,
        )
        return self.form_episodes(
            raw_experiences,
            auth_ctx=auth_ctx,
            include_sensitive=include_sensitive,
        )

    def form_episodes(
        self,
        experiences: Sequence[Experience],
        *,
        auth_ctx: MemoryAuthContext,
        include_sensitive: bool = False,
    ) -> EpisodeFormationResult:
        """Cluster normalized experiences into deterministic, provenance-preserving ``Episode``s."""
        total_input = len(experiences)
        authorized: list[Experience] = []
        filtered_unauthorized = 0
        filtered_sensitive = 0

        for exp in experiences:
            if exp.tenant_id != auth_ctx.tenant_id:
                filtered_unauthorized += 1
                continue
            if (
                exp.visibility_scope == VisibilityScope.PRIVATE_USER
                and exp.actor_principal != auth_ctx.actor_principal
            ):
                filtered_unauthorized += 1
                continue
            if exp.is_sensitive and not include_sensitive:
                filtered_sensitive += 1
                continue
            authorized.append(exp)

        if not authorized:
            return EpisodeFormationResult(
                episodes=(),
                total_input_experiences=total_input,
                accepted_experiences=0,
                duplicate_experiences_detected=0,
                filtered_unauthorized_count=filtered_unauthorized,
                filtered_sensitive_count=filtered_sensitive,
            )

        # Deterministic chronological ordering (handles out-of-order timestamps).
        ordered = sorted(authorized, key=lambda e: (e.occurred_at, str(e.experience_id)))

        # Group into mutable cluster accumulators.
        clusters: list[_EpisodeCluster] = []
        seen_ids: set[UUID] = set()
        duplicate_total = 0

        for exp in ordered:
            if exp.experience_id in seen_ids:
                duplicate_total += 1
                continue
            seen_ids.add(exp.experience_id)

            exp_tokens = _tokenize_semantic(exp.summary)
            exp_subjects = frozenset(s.strip() for s in exp.subject_entity_ids if s.strip())

            # Check if duplicate of an experience in the most recent compatible cluster
            if clusters and self._is_duplicate_in_cluster(clusters[-1], exp, exp_tokens):
                clusters[-1].duplicate_ids.append(exp.experience_id)
                clusters[-1].last_at = max(clusters[-1].last_at, exp.occurred_at)
                duplicate_total += 1
                continue

            if not clusters:
                clusters.append(_EpisodeCluster.from_first(exp, exp_tokens, exp_subjects))
                continue

            current = clusters[-1]
            should_join, boundary_reason = self._can_join_cluster(
                current, exp, exp_tokens, exp_subjects
            )
            if should_join:
                current.add(exp, exp_tokens, exp_subjects)
            else:
                clusters.append(
                    _EpisodeCluster.from_first(
                        exp, exp_tokens, exp_subjects, boundary_reason=boundary_reason
                    )
                )

        episodes = tuple(self._finalize_cluster(c, auth_ctx=auth_ctx) for c in clusters)
        return EpisodeFormationResult(
            episodes=episodes,
            total_input_experiences=total_input,
            accepted_experiences=len(ordered),
            duplicate_experiences_detected=duplicate_total,
            filtered_unauthorized_count=filtered_unauthorized,
            filtered_sensitive_count=filtered_sensitive,
        )

    def _is_duplicate_in_cluster(
        self,
        cluster: _EpisodeCluster,
        exp: Experience,
        exp_tokens: frozenset[str],
    ) -> bool:
        if (exp.occurred_at - cluster.last_at) > self._config.duplicate_window:
            return False
        for existing in cluster.experiences:
            if existing.content_hash == exp.content_hash:
                return True
            if existing.summary.strip().lower() == exp.summary.strip().lower():
                return True
            if exp_tokens and _jaccard_similarity(_tokenize_semantic(existing.summary), exp_tokens) >= 0.92:
                return True
        return False

    def _can_join_cluster(
        self,
        cluster: _EpisodeCluster,
        exp: Experience,
        exp_tokens: frozenset[str],
        exp_subjects: frozenset[str],
    ) -> tuple[bool, str]:
        if len(cluster.experiences) >= self._config.max_experiences_per_episode:
            return False, "max_episode_size"

        gap = exp.occurred_at - cluster.last_at
        if gap > self._config.max_temporal_gap:
            return False, "temporal_gap"

        # Project / subject shift: if both have explicit subjects and they are completely disjoint,
        # split unless semantic similarity is very strong.
        if (
            self._config.split_on_subject_shift
            and cluster.subjects
            and exp_subjects
            and not (cluster.subjects & exp_subjects)
        ):
            sim = _jaccard_similarity(cluster.tokens, exp_tokens)
            if sim < 0.6:
                return False, "subject_shift"

        # Same task_id or shared subject entity -> related
        if exp.task_id is not None and exp.task_id in cluster.task_ids:
            return True, "same_task"
        if cluster.subjects and (cluster.subjects & exp_subjects):
            return True, "shared_subject"

        # Semantic similarity check
        sim = _jaccard_similarity(cluster.tokens, exp_tokens)
        if sim >= self._config.min_semantic_similarity:
            return True, "semantic_similarity"

        # Same conversation within tight temporal proximity (<= 5 min) and no subject conflict
        if (
            exp.conversation_id is not None
            and exp.conversation_id in cluster.conversation_ids
            and gap <= timedelta(minutes=5)
        ):
            return True, "conversation_continuity"

        return False, "topic_shift"

    def _finalize_cluster(
        self,
        cluster: _EpisodeCluster,
        *,
        auth_ctx: MemoryAuthContext,
    ) -> Episode:
        exp_ids = tuple(e.experience_id for e in cluster.experiences)
        dup_ids = tuple(cluster.duplicate_ids)
        seed = (
            f"orbi:dreaming:episode:{auth_ctx.tenant_id}:{auth_ctx.actor_principal}:"
            + ",".join(str(x) for x in exp_ids)
        )
        episode_id = uuid5(NAMESPACE_URL, seed)

        first = cluster.experiences[0]
        title = _sanitize_text(first.summary, max_len=96)
        combined = " | ".join(_sanitize_text(e.summary, max_len=160) for e in cluster.experiences[:5])
        if len(cluster.experiences) > 5:
            combined += f" (+{len(cluster.experiences) - 5} more)"

        # Visibility is the most restrictive scope among member experiences
        vis = VisibilityScope.PRIVATE_USER
        if all(e.visibility_scope == VisibilityScope.SHARED_TENANT for e in cluster.experiences):
            vis = VisibilityScope.SHARED_TENANT

        return Episode(
            episode_id=episode_id,
            tenant_id=auth_ctx.tenant_id,
            actor_user_id=auth_ctx.actor_user_id,
            actor_principal=auth_ctx.actor_principal,
            title=title,
            summary=combined,
            experience_ids=exp_ids,
            started_at=cluster.first_at,
            ended_at=cluster.last_at,
            visibility_scope=vis,
            is_sensitive=any(e.is_sensitive for e in cluster.experiences),
            subject_entity_ids=tuple(sorted(cluster.subjects)),
            duplicate_experience_ids=dup_ids,
            boundary_reason=cluster.boundary_reason,
        )


@dataclass
class _EpisodeCluster:
    experiences: list[Experience]
    duplicate_ids: list[UUID]
    tokens: set[str]
    subjects: set[str]
    conversation_ids: set[UUID]
    task_ids: set[UUID]
    first_at: datetime
    last_at: datetime
    boundary_reason: str = "initial"

    @classmethod
    def from_first(
        cls,
        exp: Experience,
        tokens: frozenset[str],
        subjects: frozenset[str],
        *,
        boundary_reason: str = "initial",
    ) -> _EpisodeCluster:
        return cls(
            experiences=[exp],
            duplicate_ids=[],
            tokens=set(tokens),
            subjects=set(subjects),
            conversation_ids={exp.conversation_id} if exp.conversation_id else set(),
            task_ids={exp.task_id} if exp.task_id else set(),
            first_at=exp.occurred_at,
            last_at=exp.occurred_at,
            boundary_reason=boundary_reason,
        )

    def add(
        self,
        exp: Experience,
        tokens: frozenset[str],
        subjects: frozenset[str],
    ) -> None:
        self.experiences.append(exp)
        self.tokens.update(tokens)
        self.subjects.update(subjects)
        if exp.conversation_id:
            self.conversation_ids.add(exp.conversation_id)
        if exp.task_id:
            self.task_ids.add(exp.task_id)
        if exp.occurred_at < self.first_at:
            self.first_at = exp.occurred_at
        if exp.occurred_at > self.last_at:
            self.last_at = exp.occurred_at
