"""Milestone 2: Unit tests for MOD-11 Episode Formation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import uuid4

from orbi.modules.mod10_memory.models import MemoryAuthContext, VisibilityScope
from orbi.modules.mod11_dreaming import (
    EpisodeFormationConfig,
    EpisodeFormer,
    Experience,
    ExperienceSourceType,
)


def _auth() -> MemoryAuthContext:
    return MemoryAuthContext(
        tenant_id=uuid4(),
        actor_user_id=uuid4(),
        actor_principal="user:alice",
    )


def _exp(
    auth: MemoryAuthContext,
    *,
    summary: str,
    offset_minutes: int = 0,
    content_hash: str | None = None,
    subject_entity_ids: tuple[str, ...] = (),
    conversation_id=None,
    task_id=None,
    is_sensitive: bool = False,
    visibility_scope: VisibilityScope = VisibilityScope.PRIVATE_USER,
    tenant_id=None,
    actor_principal: str | None = None,
) -> Experience:
    base = datetime(2026, 12, 25, 10, 0, 0, tzinfo=timezone.utc)
    return Experience(
        experience_id=uuid4(),
        tenant_id=tenant_id or auth.tenant_id,
        actor_user_id=auth.actor_user_id,
        actor_principal=actor_principal or auth.actor_principal,
        source_type=ExperienceSourceType.CONVERSATION_TURN,
        source_record_id=f"rec:{offset_minutes}:{uuid4()}",
        occurred_at=base + timedelta(minutes=offset_minutes),
        summary=summary,
        content_hash=content_hash or f"hash:{summary.lower().strip()}",
        visibility_scope=visibility_scope,
        is_sensitive=is_sensitive,
        subject_entity_ids=subject_entity_ids,
        conversation_id=conversation_id,
        task_id=task_id,
    )


def test_consecutive_related_interactions_group_into_one_episode() -> None:
    auth = _auth()
    conv_id = uuid4()
    e1 = _exp(auth, summary="Configure pytest runner for mod11_dreaming", offset_minutes=0, conversation_id=conv_id)
    e2 = _exp(auth, summary="Run pytest unit tests for mod11_dreaming contracts", offset_minutes=3, conversation_id=conv_id)
    e3 = _exp(auth, summary="Fix pytest assertion in mod11_dreaming", offset_minutes=6, conversation_id=conv_id)

    res = EpisodeFormer().form_episodes([e1, e2, e3], auth_ctx=auth)
    assert len(res.episodes) == 1
    ep = res.episodes[0]
    assert ep.experience_ids == (e1.experience_id, e2.experience_id, e3.experience_id)
    assert ep.started_at == e1.occurred_at
    assert ep.ended_at == e3.occurred_at


def test_unrelated_interactions_split_episodes() -> None:
    auth = _auth()
    e1 = _exp(auth, summary="Debug PostgreSQL bitemporal index migration", offset_minutes=0)
    e2 = _exp(auth, summary="Order grocery delivery for dinner tonight", offset_minutes=10)

    res = EpisodeFormer().form_episodes([e1, e2], auth_ctx=auth)
    assert len(res.episodes) == 2
    assert res.episodes[0].experience_ids == (e1.experience_id,)
    assert res.episodes[1].experience_ids == (e2.experience_id,)
    assert res.episodes[1].boundary_reason == "topic_shift"


def test_long_temporal_gap_splits_episodes() -> None:
    auth = _auth()
    e1 = _exp(auth, summary="Review Orbi dreaming contracts", offset_minutes=0)
    e2 = _exp(auth, summary="Review Orbi dreaming contracts Part 2", offset_minutes=90)

    former = EpisodeFormer(EpisodeFormationConfig(max_temporal_gap=timedelta(minutes=30)))
    res = former.form_episodes([e1, e2], auth_ctx=auth)
    assert len(res.episodes) == 2
    assert res.episodes[1].boundary_reason == "temporal_gap"


def test_multiple_projects_in_same_conversation_split_by_subject_shift() -> None:
    auth = _auth()
    conv_id = uuid4()
    e1 = _exp(
        auth,
        summary="Update database schema for billing service",
        offset_minutes=0,
        conversation_id=conv_id,
        subject_entity_ids=("project:billing",),
    )
    e2 = _exp(
        auth,
        summary="Design UI layout for mobile dashboard",
        offset_minutes=2,
        conversation_id=conv_id,
        subject_entity_ids=("project:mobile",),
    )

    res = EpisodeFormer().form_episodes([e1, e2], auth_ctx=auth)
    assert len(res.episodes) == 2
    assert res.episodes[0].subject_entity_ids == ("project:billing",)
    assert res.episodes[1].subject_entity_ids == ("project:mobile",)
    assert res.episodes[1].boundary_reason == "subject_shift"


def test_duplicate_experiences_detected_and_preserved_in_lineage() -> None:
    auth = _auth()
    e1 = _exp(auth, summary="User prefers concise diffs", offset_minutes=0, content_hash="sha256:same")
    e2 = _exp(auth, summary="User prefers concise diffs", offset_minutes=4, content_hash="sha256:same")

    res = EpisodeFormer().form_episodes([e1, e2], auth_ctx=auth)
    assert len(res.episodes) == 1
    ep = res.episodes[0]
    assert ep.experience_ids == (e1.experience_id,)
    assert ep.duplicate_experience_ids == (e2.experience_id,)
    assert res.duplicate_experiences_detected == 1


def test_out_of_order_timestamps_produce_chronological_episode() -> None:
    auth = _auth()
    e_late = _exp(auth, summary="Verify dreaming tests pass", offset_minutes=10, subject_entity_ids=("project:orbi",))
    e_early = _exp(auth, summary="Start dreaming tests", offset_minutes=0, subject_entity_ids=("project:orbi",))
    e_mid = _exp(auth, summary="Run dreaming tests", offset_minutes=5, subject_entity_ids=("project:orbi",))

    res = EpisodeFormer().form_episodes([e_late, e_early, e_mid], auth_ctx=auth)
    assert len(res.episodes) == 1
    ep = res.episodes[0]
    assert ep.experience_ids == (e_early.experience_id, e_mid.experience_id, e_late.experience_id)
    assert ep.started_at == e_early.occurred_at
    assert ep.ended_at == e_late.occurred_at


def test_empty_experience_set() -> None:
    auth = _auth()
    res = EpisodeFormer().form_episodes([], auth_ctx=auth)
    assert res.episodes == ()
    assert res.total_input_experiences == 0
    assert res.accepted_experiences == 0


def test_sensitive_and_unauthorized_experiences_are_filtered() -> None:
    auth = _auth()
    valid = _exp(auth, summary="Valid user workflow note", offset_minutes=0)
    sensitive = _exp(auth, summary="Bank account number 1234", offset_minutes=1, is_sensitive=True)
    other_user = _exp(auth, summary="Another user's private note", offset_minutes=2, actor_principal="user:bob")
    other_tenant = _exp(auth, summary="Other tenant note", offset_minutes=3, tenant_id=uuid4())

    res = EpisodeFormer().form_episodes([valid, sensitive, other_user, other_tenant], auth_ctx=auth)
    assert len(res.episodes) == 1
    assert res.episodes[0].experience_ids == (valid.experience_id,)
    assert res.filtered_sensitive_count == 1
    assert res.filtered_unauthorized_count == 2


def test_repeated_execution_with_identical_input_is_deterministic() -> None:
    auth = _auth()
    e1 = _exp(auth, summary="Orbi dreaming M2", offset_minutes=0, subject_entity_ids=("project:orbi",))
    e2 = _exp(auth, summary="Orbi dreaming tests", offset_minutes=5, subject_entity_ids=("project:orbi",))

    former = EpisodeFormer()
    res1 = former.form_episodes([e1, e2], auth_ctx=auth)
    res2 = former.form_episodes([e2, e1], auth_ctx=auth)
    assert res1.episodes == res2.episodes
