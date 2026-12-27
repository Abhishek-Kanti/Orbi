"""Milestone 6: Comprehensive tests for DreamingOrchestrator, CycleStorePort, checkpoints, leases, and provenance."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from orbi.modules.mod10_memory.models import (
    MemoryAuthContext,
    MemorySearchResult,
    TemporalQueryMode,
    TrustTier,
)
from orbi.modules.mod11_dreaming import (
    CandidateOperation,
    ConsolidationOutcomeStatus,
    CycleState,
    DreamingOrchestrator,
    DreamingOrchestratorConfig,
    DreamingStage,
    Experience,
    ExperienceSourceType,
    InMemoryCycleStore,
    PatternDiscoverer,
    StaleCycleVersionError,
)


def _auth(principal: str = "user:alice") -> MemoryAuthContext:
    return MemoryAuthContext(
        tenant_id=uuid4(),
        actor_user_id=uuid4(),
        actor_principal=principal,
    )


def _now() -> datetime:
    return datetime(2026, 12, 25, 12, 0, 0, tzinfo=timezone.utc)


def _experiences(auth: MemoryAuthContext, count: int = 3) -> list[Experience]:
    now = _now()
    return [
        Experience(
            experience_id=uuid4(),
            tenant_id=auth.tenant_id,
            actor_user_id=auth.actor_user_id,
            actor_principal=auth.actor_principal,
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id=f"conv:{i}",
            occurred_at=now - timedelta(days=count - i),
            summary="I prefer pytest with -ra",
            content_hash="h_pytest_ra",
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        for i in range(count)
    ]


class _CountingExperienceSource:
    def __init__(self, exps: list[Experience], *, fail_times: int = 0) -> None:
        self._exps = exps
        self._fail_times = fail_times
        self.calls = 0

    def fetch_experiences(self, *, auth_ctx, window_start, window_end, include_sensitive=False, limit=500):
        self.calls += 1
        if self.calls <= self._fail_times:
            raise ConnectionError("transient experience store outage")
        return tuple(e for e in self._exps if e.tenant_id == auth_ctx.tenant_id)


class _SpyMemoryGateway:
    def __init__(self, *, fail_closed: bool = False) -> None:
        self._fail_closed = fail_closed
        self.propose_calls = 0
        self.retire_calls = 0

    def search_existing_memories(
        self,
        *,
        auth_ctx,
        query=None,
        subject_entity_ids=(),
        temporal_mode=TemporalQueryMode.CURRENT,
        limit=20,
    ) -> MemorySearchResult:
        if self._fail_closed:
            return MemorySearchResult(
                items=(), temporal_mode=temporal_mode, failed_closed=True, reason="OPENFGA_DOWN"
            )
        return MemorySearchResult(items=(), temporal_mode=temporal_mode)

    def propose_candidate(self, *, auth_ctx, candidate, idempotency_key):
        self.propose_calls += 1
        raise AssertionError("M6 must never mutate MOD-10 autonomously")

    def retire_memory(self, *, auth_ctx, candidate, idempotency_key):
        self.retire_calls += 1
        raise AssertionError("M6 must never retire MOD-10 memories autonomously")


def test_complete_cycle_lifecycle_provenance_and_simulated_restart() -> None:
    auth = _auth()
    now = _now()
    store = InMemoryCycleStore()
    src = _CountingExperienceSource(_experiences(auth))
    gw = _SpyMemoryGateway()
    orch = DreamingOrchestrator(cycle_store=store, experience_source=src, memory_gateway=gw)

    report = orch.run_cycle(
        auth_ctx=auth,
        window_start=now - timedelta(days=7),
        window_end=now,
        idempotency_key="cycle-1",
        now_utc=now,
    )
    assert report.cycle.state == CycleState.COMPLETED
    assert report.cycle.completed_at == now
    assert len(report.proposals) == 1
    assert report.proposals[0].operation == CandidateOperation.CREATE
    assert report.consolidation_results[0].status == ConsolidationOutcomeStatus.PROPOSED_PENDING_MOD10
    assert gw.propose_calls == 0 and gw.retire_calls == 0

    # All 6 stage checkpoints persisted
    for stage in DreamingStage:
        assert store.get_stage_checkpoint(tenant_id=auth.tenant_id, cycle_id=report.cycle.cycle_id, stage=stage) is not None

    # Idempotent replay after completion (simulates caller missing confirmation)
    replay = orch.run_cycle(
        auth_ctx=auth,
        window_start=now - timedelta(days=7),
        window_end=now,
        idempotency_key="cycle-1",
        now_utc=now,
    )
    assert replay.idempotent_replay is True
    assert replay.proposals == report.proposals
    assert src.calls == 1  # Never re-executed

    # Simulated process restart via serialized state export/rehydrate + provenance resolution
    rehydrated_store = InMemoryCycleStore.from_state(store.export_state())
    cand = report.proposals[0]
    ref_key = cand.to_mod10_candidate_input().source_provenance
    resolved = rehydrated_store.resolve_provenance(tenant_id=auth.tenant_id, reference_key=ref_key)
    assert resolved is not None
    assert resolved.candidate_id == cand.candidate_id
    assert resolved.provenance.source_experience_ids == cand.provenance.source_experience_ids
    assert resolved.provenance.source_episode_ids == cand.provenance.source_episode_ids

    # Tenant isolation on provenance & cycle lookup
    other = _auth("user:bob")
    assert rehydrated_store.resolve_provenance(tenant_id=other.tenant_id, reference_key=ref_key) is None
    assert rehydrated_store.get_cycle(tenant_id=other.tenant_id, cycle_id=report.cycle.cycle_id) is None


def test_checkpoint_resume_skips_completed_stages_after_crash() -> None:
    auth = _auth()
    now = _now()
    store = InMemoryCycleStore()
    src = _CountingExperienceSource(_experiences(auth))

    class _FailOnceDiscoverer(PatternDiscoverer):
        def __init__(self) -> None:
            super().__init__()
            self.calls = 0

        def discover_patterns(self, **kwargs):
            self.calls += 1
            if self.calls == 1:
                raise TimeoutError("transient model timeout")
            return super().discover_patterns(**kwargs)

    disc = _FailOnceDiscoverer()
    orch = DreamingOrchestrator(
        cycle_store=store,
        experience_source=src,
        pattern_discoverer=disc,
    )

    with pytest.raises(TimeoutError):
        orch.run_cycle(
            auth_ctx=auth,
            window_start=now - timedelta(days=7),
            window_end=now,
            idempotency_key="crash-resume",
            now_utc=now,
        )

    interrupted = store.get_cycle_by_idempotency_key(tenant_id=auth.tenant_id, idempotency_key="crash-resume")
    assert interrupted is not None
    assert interrupted.state == CycleState.RECOVERABLE
    assert interrupted.checkpoint_stage == DreamingStage.EPISODE_FORMATION.value
    assert interrupted.lease_token is None

    # Resume via reconcile_interrupted_cycles -> skips EXPERIENCE_INGESTION and EPISODE_FORMATION!
    rec_summary = orch.reconcile_interrupted_cycles(worker_id="recovery-worker", now_utc=now + timedelta(minutes=1))
    assert rec_summary["cycles_resumed"] == 1
    assert src.calls == 1  # Ingestion was NOT re-run
    assert disc.calls == 2

    resumed = store.get_cycle(tenant_id=auth.tenant_id, cycle_id=interrupted.cycle_id)
    assert resumed is not None and resumed.state == CycleState.COMPLETED


def test_concurrency_stale_version_and_expired_lease_recovery() -> None:
    auth = _auth()
    now = _now()
    store = InMemoryCycleStore()
    src = _CountingExperienceSource(_experiences(auth))
    orch = DreamingOrchestrator(
        cycle_store=store,
        experience_source=src,
        config=DreamingOrchestratorConfig(lease_ttl_seconds=60),
    )

    cycle = orch.initialize_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=1), window_end=now, idempotency_key="lease-test", now_utc=now
    )
    leased_w1 = store.acquire_lease(
        tenant_id=auth.tenant_id, cycle_id=cycle.cycle_id, worker_id="w1", lease_ttl_seconds=60, now_utc=now
    )
    assert leased_w1 is not None

    # Worker 2 cannot acquire lease while active
    assert store.acquire_lease(
        tenant_id=auth.tenant_id, cycle_id=cycle.cycle_id, worker_id="w2", lease_ttl_seconds=60, now_utc=now + timedelta(seconds=10)
    ) is None

    # Stale optimistic concurrency update is rejected
    with pytest.raises(StaleCycleVersionError):
        store.update_cycle(cycle, expected_version=cycle.version)

    # Simulate w1 crash by transitioning to RUNNING and letting lease expire
    running = store.update_cycle(leased_w1.transition_to(CycleState.RUNNING, now_utc=now), expected_version=leased_w1.version)
    assert running.state == CycleState.RUNNING

    reclaimed = store.reclaim_expired_leases(now_utc=now + timedelta(seconds=120))
    assert reclaimed == (cycle.cycle_id,)
    rec_cycle = store.get_cycle(tenant_id=auth.tenant_id, cycle_id=cycle.cycle_id)
    assert rec_cycle is not None and rec_cycle.state == CycleState.RECOVERABLE

    # Worker 2 can now resume and complete the cycle
    resumed = orch.run_cycle(
        auth_ctx=auth,
        window_start=now - timedelta(days=1),
        window_end=now,
        worker_id="w2",
        idempotency_key="lease-test",
        now_utc=now + timedelta(seconds=121),
    )
    assert resumed.cycle.state == CycleState.COMPLETED


def test_cancellation_terminal_states_and_mod10_authz_fail_closed() -> None:
    auth = _auth()
    now = _now()
    store = InMemoryCycleStore()
    src = _CountingExperienceSource(_experiences(auth))
    gw_fail = _SpyMemoryGateway(fail_closed=True)
    orch = DreamingOrchestrator(cycle_store=store, experience_source=src, memory_gateway=gw_fail)

    # MOD-10 fail-closed halts cycle cleanly with zero candidates
    with pytest.raises(RuntimeError, match="MOD10_AUTHZ_FAILED_CLOSED"):
        orch.run_cycle(
            auth_ctx=auth,
            window_start=now - timedelta(days=7),
            window_end=now,
            idempotency_key="authz-fail",
            now_utc=now,
        )
    failed = store.get_cycle_by_idempotency_key(tenant_id=auth.tenant_id, idempotency_key="authz-fail")
    assert failed is not None
    assert failed.error_message == "MOD10_AUTHZ_FAILED_CLOSED"
    assert store.get_candidates(tenant_id=auth.tenant_id, cycle_id=failed.cycle_id) == ()

    # Cancellation prevents execution
    c2 = orch.initialize_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=1), window_end=now, idempotency_key="cancel-me", now_utc=now
    )
    cancelled = orch.cancel_cycle(tenant_id=auth.tenant_id, cycle_id=c2.cycle_id, now_utc=now)
    assert cancelled.state == CycleState.CANCELLED
    with pytest.raises(ValueError, match="Invalid dreaming cycle transition"):
        cancelled.transition_to(CycleState.RUNNING)

    replay_cancelled = orch.run_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=1), window_end=now, idempotency_key="cancel-me", now_utc=now
    )
    assert replay_cancelled.cycle.state == CycleState.CANCELLED
    assert replay_cancelled.proposals == ()


def test_runtime_container_reconcile_dreaming_once_integration() -> None:
    from orbi.app.container import OrbiRuntimeContainer
    from orbi.config import OrbiSettings

    auth = _auth()
    now = _now()
    store = InMemoryCycleStore()
    src = _CountingExperienceSource(_experiences(auth))
    orch = DreamingOrchestrator(cycle_store=store, experience_source=src)

    # Seed a PENDING cycle for background reconciliation
    orch.initialize_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=7), window_end=now, idempotency_key="bg-1", now_utc=now
    )

    container = OrbiRuntimeContainer(OrbiSettings())
    assert container.reconcile_dreaming_once() == {"enabled": False}
    container.dreaming_orchestrator = orch
    summary = container.reconcile_dreaming_once(max_cycles=5)
    assert summary["enabled"] is True
    assert summary["skipped_busy"] is False
    assert summary["durable"] is False
    assert summary["cycles_resumed"] == 1


def test_m61_crash_scenarios_a_through_f_and_stale_lease_rejection() -> None:
    """Fault-injection tests covering Crash Scenarios A-F and stale-worker lease rejection."""
    from orbi.modules.mod11_dreaming import CycleLeaseConflictError, CycleStageCheckpoint

    auth = _auth()
    now = _now()

    # Scenario A: Crash before a stage begins (PENDING cycle recovered by fresh orchestrator)
    store_a = InMemoryCycleStore()
    src_a = _CountingExperienceSource(_experiences(auth))
    orch_a1 = DreamingOrchestrator(cycle_store=store_a, experience_source=src_a)
    cyc_a = orch_a1.initialize_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=7), window_end=now, idempotency_key="crash-a", now_utc=now
    )
    store_a_restarted = InMemoryCycleStore.from_state(store_a.export_state())
    orch_a2 = DreamingOrchestrator(cycle_store=store_a_restarted, experience_source=src_a)
    rep_a = orch_a2.run_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=7), window_end=now, idempotency_key="crash-a", now_utc=now
    )
    assert rep_a.cycle.cycle_id == cyc_a.cycle_id
    assert rep_a.cycle.state == CycleState.COMPLETED
    assert src_a.calls == 1

    # Scenario B & C: Crash AFTER stage output is generated (CandidateBuilder runs)
    # but BEFORE checkpoint persistence, followed by NEW store + orchestrator instance.
    class _CrashBeforeCandidateCheckpointStore(InMemoryCycleStore):
        def __init__(self) -> None:
            super().__init__()
            self.crash_once = True

        def save_stage_checkpoint(self, checkpoint, *, lease_token=None):
            if self.crash_once and checkpoint.stage == DreamingStage.CANDIDATE_GENERATION:
                self.crash_once = False
                raise RuntimeError("simulated power loss before candidate checkpoint")
            return super().save_stage_checkpoint(checkpoint, lease_token=lease_token)

    store_c = _CrashBeforeCandidateCheckpointStore()
    src_c = _CountingExperienceSource(_experiences(auth))
    orch_c1 = DreamingOrchestrator(cycle_store=store_c, experience_source=src_c)
    with pytest.raises(RuntimeError, match="simulated power loss"):
        orch_c1.run_cycle(
            auth_ctx=auth, window_start=now - timedelta(days=7), window_end=now, idempotency_key="crash-c", now_utc=now
        )
    c_mid = store_c.get_cycle_by_idempotency_key(tenant_id=auth.tenant_id, idempotency_key="crash-c")
    assert c_mid is not None
    assert c_mid.state == CycleState.RECOVERABLE
    assert store_c.get_stage_checkpoint(tenant_id=auth.tenant_id, cycle_id=c_mid.cycle_id, stage=DreamingStage.CANDIDATE_GENERATION) is None
    assert store_c.get_stage_checkpoint(tenant_id=auth.tenant_id, cycle_id=c_mid.cycle_id, stage=DreamingStage.EVALUATION) is not None

    # Restart with brand new store & orchestrator instances from exported state
    store_c_restarted = InMemoryCycleStore.from_state(store_c.export_state())
    orch_c2 = DreamingOrchestrator(cycle_store=store_c_restarted, experience_source=src_c)
    rep_c = orch_c2.run_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=7), window_end=now, idempotency_key="crash-c", now_utc=now + timedelta(seconds=5)
    )
    assert rep_c.cycle.cycle_id == c_mid.cycle_id
    assert rep_c.cycle.state == CycleState.COMPLETED
    assert src_c.calls == 1  # Earlier stages were NOT re-run
    assert len(rep_c.proposals) == 1
    assert rep_c.cycle.experience_count == 3
    assert rep_c.cycle.candidate_count == 1
    ref_c = rep_c.proposals[0].to_mod10_candidate_input().source_provenance
    assert store_c_restarted.resolve_provenance(tenant_id=auth.tenant_id, reference_key=ref_c) is not None

    # Scenario D & E: Crash during candidate/provenance persistence -> atomic rollback, no orphan candidates
    class _CrashDuringCandSaveStore(InMemoryCycleStore):
        def save_candidates_and_provenance(self, **kwargs):
            raise RuntimeError("simulated disk error during candidate save")

    store_e = _CrashDuringCandSaveStore()
    orch_e = DreamingOrchestrator(cycle_store=store_e, experience_source=_CountingExperienceSource(_experiences(auth)))
    with pytest.raises(RuntimeError, match="simulated disk error"):
        orch_e.run_cycle(
            auth_ctx=auth, window_start=now - timedelta(days=7), window_end=now, idempotency_key="crash-e", now_utc=now
        )
    c_e = store_e.get_cycle_by_idempotency_key(tenant_id=auth.tenant_id, idempotency_key="crash-e")
    assert c_e is not None and c_e.state == CycleState.RECOVERABLE
    assert store_e.get_candidates(tenant_id=auth.tenant_id, cycle_id=c_e.cycle_id) == ()

    # Scenario F: Crash after completion before caller confirmation -> idempotent replay on new orchestrator
    store_f_restarted = InMemoryCycleStore.from_state(store_c_restarted.export_state())
    orch_f2 = DreamingOrchestrator(cycle_store=store_f_restarted, experience_source=src_c)
    rep_f = orch_f2.run_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=7), window_end=now, idempotency_key="crash-c", now_utc=now + timedelta(seconds=10)
    )
    assert rep_f.idempotent_replay is True
    assert rep_f.proposals == rep_c.proposals

    # Stale worker losing lease cannot write checkpoints or candidates
    store_lock = InMemoryCycleStore()
    orch_lock = DreamingOrchestrator(cycle_store=store_lock, experience_source=_CountingExperienceSource(_experiences(auth)))
    cyc_l = orch_lock.initialize_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=1), window_end=now, idempotency_key="stale-lock", now_utc=now
    )
    l1 = store_lock.acquire_lease(tenant_id=auth.tenant_id, cycle_id=cyc_l.cycle_id, worker_id="w1", lease_ttl_seconds=10, now_utc=now)
    assert l1 is not None and l1.lease_token is not None
    store_lock.update_cycle(l1.transition_to(CycleState.RUNNING, now_utc=now), expected_version=l1.version)
    store_lock.reclaim_expired_leases(now_utc=now + timedelta(seconds=20))
    l2 = store_lock.acquire_lease(tenant_id=auth.tenant_id, cycle_id=cyc_l.cycle_id, worker_id="w2", lease_ttl_seconds=60, now_utc=now + timedelta(seconds=21))
    assert l2 is not None
    with pytest.raises(CycleLeaseConflictError):
        store_lock.save_stage_checkpoint(
            CycleStageCheckpoint(
                cycle_id=cyc_l.cycle_id,
                tenant_id=auth.tenant_id,
                stage=DreamingStage.EXPERIENCE_INGESTION,
                stage_idempotency_key="stale",
                completed_at=now,
                output_payload={},
            ),
            lease_token=l1.lease_token,
        )
    with pytest.raises(CycleLeaseConflictError):
        store_lock.save_candidates_and_provenance(
            tenant_id=auth.tenant_id,
            cycle_id=cyc_l.cycle_id,
            candidates=(),
            provenance_records=(),
            consolidation_results=(),
            lease_token=l1.lease_token,
        )
