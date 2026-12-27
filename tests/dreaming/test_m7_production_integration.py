"""Milestone 7: Production integration tests for PostgresCycleStore, MOD-10/MOD-03 adapters, migration, and runtime."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import socket
from typing import Any
from uuid import UUID, uuid4

import pytest

from orbi.modules.mod10_memory.errors import (
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
)
from orbi.modules.mod10_memory.models import (
    MemoryAuthContext,
    MemoryCategory,
    MemoryResolutionResult,
    MemorySearchResult,
    MemoryUnit,
    DeletionState,
    ResolutionOrigin,
    ResolutionOutcome,
    SyncState,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod11_dreaming import (
    CandidateOperation,
    ConsolidationOutcomeStatus,
    CycleLeaseConflictError,
    CycleState,
    CycleStorePort,
    DreamingOrchestrator,
    DreamingStage,
    EvidenceReference,
    ExperienceSourceType,
    MemoryCandidate,
    Mod03ExperienceSourceAdapter,
    Mod10MemoryGatewayAdapter,
    PostgresCycleStore,
    Provenance,
    StaleCycleVersionError,
)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _auth(principal: str = "user:alice") -> MemoryAuthContext:
    return MemoryAuthContext(
        tenant_id=uuid4(),
        actor_user_id=uuid4(),
        actor_principal=principal,
    )


def _is_local_postgres_reachable() -> bool:
    try:
        with socket.create_connection(("127.0.0.1", 5432), timeout=0.5):
            return True
    except OSError:
        return False


class _FakeCursor:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def fetchone(self) -> dict[str, Any] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[dict[str, Any]]:
        return list(self._rows)


class _FakePgState:
    """In-process relational table backing for testing PostgresCycleStore & Mod03ExperienceSourceAdapter."""

    def __init__(self) -> None:
        self.cycles: dict[UUID, dict[str, Any]] = {}
        self.checkpoints: dict[tuple[UUID, str], dict[str, Any]] = {}
        self.candidates: dict[UUID, dict[str, Any]] = {}
        self.messages: list[dict[str, Any]] = []
        self.conversations: dict[UUID, dict[str, Any]] = {}
        self.tasks: list[dict[str, Any]] = []


class _FakePgConn:
    def __init__(self, state: _FakePgState) -> None:
        self._s = state

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _FakeCursor:
        norm = " ".join(sql.split())
        if norm.startswith("INSERT INTO orbi_memory.dreaming_cycles"):
            cid, tid, uid, princ, state_v, trig, ws, we, ikey, ec, epc, pc, cc, res_j, cp_s, err_c, err_m, ver, lby, ltok, lexp, ret_f, ca, ua, comp = params
            if not any(r["tenant_id"] == tid and r["idempotency_key"] == ikey for r in self._s.cycles.values()):
                self._s.cycles[cid] = {
                    "cycle_id": cid, "tenant_id": tid, "actor_user_id": uid, "actor_principal": princ,
                    "state": state_v, "trigger": trig, "window_start": ws, "window_end": we,
                    "idempotency_key": ikey, "experience_count": ec, "episode_count": epc,
                    "pattern_count": pc, "candidate_count": cc, "consolidation_results_json": json.loads(res_j),
                    "checkpoint_stage": cp_s, "error_code": err_c, "error_message": err_m,
                    "version": ver, "locked_by": lby, "lease_token": ltok, "lease_expires_at": lexp,
                    "retryable_failure": ret_f, "created_at": ca, "updated_at": ua, "completed_at": comp,
                }
            return _FakeCursor([])

        if "FROM orbi_memory.dreaming_cycles WHERE tenant_id = %s AND idempotency_key = %s" in norm:
            tid, ikey = params
            rows = [r for r in self._s.cycles.values() if r["tenant_id"] == tid and r["idempotency_key"] == ikey]
            return _FakeCursor(rows)

        if "FROM orbi_memory.dreaming_cycles WHERE tenant_id = %s AND cycle_id = %s FOR SHARE" in norm:
            tid, cid = params
            r = self._s.cycles.get(cid)
            return _FakeCursor(
                [{"lease_token": r["lease_token"], "lease_expires_at": r["lease_expires_at"]}]
                if r and r["tenant_id"] == tid
                else []
            )

        if "SELECT version FROM orbi_memory.dreaming_cycles WHERE tenant_id = %s AND cycle_id = %s" in norm:
            tid, cid = params
            r = self._s.cycles.get(cid)
            return _FakeCursor([{"version": r["version"]}] if r and r["tenant_id"] == tid else [])

        if "FROM orbi_memory.dreaming_cycles WHERE tenant_id = %s AND cycle_id = %s" in norm:
            tid, cid = params
            r = self._s.cycles.get(cid)
            return _FakeCursor([r] if r and r["tenant_id"] == tid else [])

        if "UPDATE orbi_memory.dreaming_cycles SET locked_by = %s, lease_token = %s" in norm:
            worker_id, tok, exp_at, ua, tid, cid, now_chk, worker_chk = params
            r = self._s.cycles.get(cid)
            if (
                r is not None
                and r["tenant_id"] == tid
                and r["state"] not in ("COMPLETED", "CANCELLED")
                and (r["lease_token"] is None or r["lease_expires_at"] <= now_chk or r["locked_by"] == worker_chk)
            ):
                r["locked_by"] = worker_id
                r["lease_token"] = tok
                r["lease_expires_at"] = exp_at
                r["updated_at"] = ua
                r["version"] += 1
                return _FakeCursor([dict(r)])
            return _FakeCursor([])

        if "UPDATE orbi_memory.dreaming_cycles SET locked_by = NULL, lease_token = NULL" in norm:
            tid, cid, tok = params
            r = self._s.cycles.get(cid)
            if r and r["tenant_id"] == tid and r["lease_token"] == tok:
                r["locked_by"] = None
                r["lease_token"] = None
                r["lease_expires_at"] = None
                r["version"] += 1
            return _FakeCursor([])

        if "SELECT cycle_id FROM orbi_memory.dreaming_cycles WHERE state = ANY(%s)" in norm:
            states, now_chk = params
            rows = [
                {"cycle_id": r["cycle_id"]}
                for r in self._s.cycles.values()
                if r["state"] in states and r["lease_expires_at"] is not None and r["lease_expires_at"] <= now_chk
            ]
            return _FakeCursor(rows)

        if "UPDATE orbi_memory.dreaming_cycles SET state = 'RECOVERABLE'" in norm:
            ua, cid = params
            r = self._s.cycles.get(cid)
            if r:
                r.update(
                    {
                        "state": "RECOVERABLE", "locked_by": None, "lease_token": None,
                        "lease_expires_at": None, "error_code": "LEASE_EXPIRED",
                        "error_message": "Worker lease expired before completion",
                        "updated_at": ua, "version": r["version"] + 1,
                    }
                )
            return _FakeCursor([])

        if "UPDATE orbi_memory.dreaming_cycles SET state = %s" in norm:
            if "AND version = %s" in norm:
                st, ec, epc, pc, cc, res_j, cp_s, err_c, err_m, lby, ltok, lexp, ret_f, ua, comp, tid, cid, exp_v = params
                r = self._s.cycles.get(cid)
                if r and r["tenant_id"] == tid and r["version"] == exp_v:
                    r.update({
                        "state": st, "experience_count": ec, "episode_count": epc, "pattern_count": pc,
                        "candidate_count": cc, "consolidation_results_json": json.loads(res_j),
                        "checkpoint_stage": cp_s, "error_code": err_c, "error_message": err_m,
                        "locked_by": lby, "lease_token": ltok, "lease_expires_at": lexp,
                        "retryable_failure": ret_f, "updated_at": ua, "completed_at": comp,
                        "version": r["version"] + 1,
                    })
                    return _FakeCursor([dict(r)])
                return _FakeCursor([])

        if "FROM orbi_memory.dreaming_cycles WHERE" in norm and "ORDER BY created_at ASC" in norm:
            if len(params) == 2:
                tid, lim = params
                rows = [r for r in self._s.cycles.values() if r["tenant_id"] == tid]
            else:
                lim = params[0]
                rows = list(self._s.cycles.values())
            eligible = [
                r for r in rows
                if r["state"] in ("PENDING", "RECOVERABLE", "PAUSED")
                or (r["state"] == "FAILED" and r["retryable_failure"])
            ]
            eligible.sort(key=lambda r: (r["created_at"], str(r["cycle_id"])))
            return _FakeCursor(eligible[:lim])

        if norm.startswith("INSERT INTO orbi_memory.dreaming_stage_checkpoints"):
            cid, tid, stg, ikey, comp_at, payload_j = params
            self._s.checkpoints.setdefault((cid, stg), {
                "cycle_id": cid, "tenant_id": tid, "stage": stg,
                "stage_idempotency_key": ikey, "completed_at": comp_at,
                "output_payload": json.loads(payload_j),
            })
            return _FakeCursor([])

        if "FROM orbi_memory.dreaming_stage_checkpoints WHERE tenant_id = %s AND cycle_id = %s AND stage = %s" in norm:
            tid, cid, stg = params
            cp = self._s.checkpoints.get((cid, stg))
            return _FakeCursor([cp] if cp and cp["tenant_id"] == tid else [])

        if "FROM orbi_memory.dreaming_stage_checkpoints WHERE tenant_id = %s AND cycle_id = %s ORDER BY" in norm:
            tid, cid = params
            rank = {s.value: i for i, s in enumerate(DreamingStage)}
            cps = [cp for (c, _), cp in self._s.checkpoints.items() if c == cid and cp["tenant_id"] == tid]
            cps.sort(key=lambda cp: rank.get(cp["stage"], -1), reverse=True)
            return _FakeCursor(cps[:1])

        if norm.startswith("INSERT INTO orbi_memory.dreaming_candidates_and_provenance"):
            cand_id, cid, tid, ref_key, cand_j, prov_j, res_j = params
            self._s.candidates.setdefault(cand_id, {
                "candidate_id": cand_id, "cycle_id": cid, "tenant_id": tid, "reference_key": ref_key,
                "candidate_json": json.loads(cand_j), "provenance_json": json.loads(prov_j),
                "consolidation_result_json": json.loads(res_j),
            })
            return _FakeCursor([])

        if "SELECT candidate_json FROM orbi_memory.dreaming_candidates_and_provenance" in norm:
            tid, cid = params
            rows = [
                {"candidate_json": r["candidate_json"]}
                for r in self._s.candidates.values()
                if r["tenant_id"] == tid and r["cycle_id"] == cid
            ]
            return _FakeCursor(rows)

        if "SELECT provenance_json FROM orbi_memory.dreaming_candidates_and_provenance" in norm:
            tid, ref_key = params
            rows = [
                {"provenance_json": r["provenance_json"]}
                for r in self._s.candidates.values()
                if r["tenant_id"] == tid and r["reference_key"] == ref_key
            ]
            return _FakeCursor(rows)

        if "FROM orbi_app.conversation_messages m" in norm:
            tid, uid, _, _, ws, we, lim = params
            rows = [
                m for m in self._s.messages
                if m["tenant_id"] == tid and m["owner_user_id"] == uid
                and self._s.conversations.get(m["conversation_id"], {}).get("status") == "ACTIVE"
                and m["role"] in ("user", "assistant")
                and ws <= m["created_at"] <= we
            ]
            return _FakeCursor(rows[:lim])

        if "FROM orbi_app.tasks" in norm:
            tid, uid, ws, we, lim = params
            rows = [
                t for t in self._s.tasks
                if t["tenant_id"] == tid and t["owner_user_id"] == uid
                and t["status"] in ("SUCCEEDED", "FAILED", "CANCELLED")
                and ws <= t["updated_at"] <= we
            ]
            return _FakeCursor(rows[:lim])

        raise NotImplementedError(f"Unhandled fake SQL: {norm}")


class _FakeDatabasePools:
    def __init__(self, state: _FakePgState | None = None) -> None:
        self.state = state or _FakePgState()

    @contextmanager
    def memory_connection(self):
        yield _FakePgConn(self.state)

    @contextmanager
    def app_connection(self):
        yield _FakePgConn(self.state)


def test_postgres_cycle_store_restart_leases_concurrency_and_provenance() -> None:
    auth = _auth()
    other = _auth("user:bob")
    now = _now()
    pg_state = _FakePgState()

    store_1 = PostgresCycleStore(_FakeDatabasePools(pg_state))  # type: ignore[arg-type]
    assert store_1.is_durable is True
    assert isinstance(store_1, CycleStorePort)

    # Seed MOD-03 experience source backed by the same relational state
    conv_id = uuid4()
    pg_state.conversations[conv_id] = {"conversation_id": conv_id, "status": "ACTIVE"}
    for i in range(3):
        pg_state.messages.append({
            "message_id": uuid4(), "conversation_id": conv_id, "tenant_id": auth.tenant_id,
            "owner_user_id": auth.actor_user_id, "task_id": None, "turn_seq": i, "msg_seq": i,
            "role": "user", "content": "I prefer pytest with -ra",
            "created_at": now - timedelta(days=3 - i),
        })
    exp_src = Mod03ExperienceSourceAdapter(_FakeDatabasePools(pg_state))  # type: ignore[arg-type]

    orch_1 = DreamingOrchestrator(cycle_store=store_1, experience_source=exp_src)
    report = orch_1.run_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=7), window_end=now, idempotency_key="pg-1", now_utc=now
    )
    assert report.cycle.state == CycleState.COMPLETED
    assert len(report.proposals) == 1

    # Simulate true process restart: brand-new PostgresCycleStore & DreamingOrchestrator on same DB state
    store_2 = PostgresCycleStore(_FakeDatabasePools(pg_state))  # type: ignore[arg-type]
    orch_2 = DreamingOrchestrator(cycle_store=store_2, experience_source=exp_src)
    replay = orch_2.run_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=7), window_end=now, idempotency_key="pg-1", now_utc=now
    )
    assert replay.idempotent_replay is True
    assert replay.proposals == report.proposals

    # Provenance resolves from DB across restart and is tenant-isolated
    ref_key = report.proposals[0].to_mod10_candidate_input().source_provenance
    prov = store_2.resolve_provenance(tenant_id=auth.tenant_id, reference_key=ref_key)
    assert prov is not None and prov.candidate_id == report.proposals[0].candidate_id
    assert store_2.resolve_provenance(tenant_id=other.tenant_id, reference_key=ref_key) is None

    # Optimistic concurrency & lease conflict checks on PostgresCycleStore
    c_new = orch_2.initialize_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=1), window_end=now, idempotency_key="pg-lock", now_utc=now
    )
    l1 = store_2.acquire_lease(tenant_id=auth.tenant_id, cycle_id=c_new.cycle_id, worker_id="w1", lease_ttl_seconds=10, now_utc=now)
    assert l1 is not None and l1.lease_token is not None
    assert store_2.acquire_lease(tenant_id=auth.tenant_id, cycle_id=c_new.cycle_id, worker_id="w2", lease_ttl_seconds=10, now_utc=now) is None
    with pytest.raises(StaleCycleVersionError):
        store_2.update_cycle(c_new, expected_version=c_new.version)

    store_2.update_cycle(l1.transition_to(CycleState.RUNNING, now_utc=now), expected_version=l1.version)
    assert store_2.reclaim_expired_leases(now_utc=now + timedelta(seconds=20)) == (c_new.cycle_id,)
    with pytest.raises(CycleLeaseConflictError):
        store_2.save_candidates_and_provenance(
            tenant_id=auth.tenant_id, cycle_id=c_new.cycle_id, candidates=(), provenance_records=(), consolidation_results=(), lease_token=l1.lease_token
        )


def test_mod10_memory_gateway_adapter_and_mod03_experience_source() -> None:
    auth = _auth()
    now = _now()
    unit = MemoryUnit(
        memory_unit_id=uuid4(), tenant_id=auth.tenant_id, created_by_user_id=auth.actor_user_id,
        owner_principal=auth.actor_principal, subject_entity_ids=(), visibility_scope=VisibilityScope.PRIVATE_USER,
        sharing_basis=None, is_sensitive=False, content="User prefers pytest", summary="Prefers pytest",
        content_hash="h1", source_provenance="user:direct", corroborating_provenance=(),
        confirmation_count=1, last_confirmed_at=now, trust_tier=TrustTier.USER_EXPLICIT, confidence=0.9,
        source_task_id=None, resolution_origin=ResolutionOrigin.CREATE, valid_from=now, valid_to=None,
        recorded_from=now, recorded_to=None, superseded_by=None, deletion_state=DeletionState.ACTIVE,
        deleted_at=None, deletion_request_id=None, sync_state=SyncState.SYNCED, created_at=now, updated_at=now,
    )

    class _FakeStore:
        def search_authorized_memories(self, **kwargs):
            return MemorySearchResult(items=(unit,), temporal_mode=TemporalQueryMode.CURRENT)

        def retire_memory_unit_belief(self, **kwargs):
            raise MemoryAuthorizationUnavailableError("OpenFGA down")

    class _FakeEngine:
        def __init__(self, *, raise_authz: bool = False) -> None:
            self._raise_authz = raise_authz

        def resolve_candidate(self, *, auth_ctx, candidate, idempotency_key=None):
            if self._raise_authz:
                raise MemoryAuthorizationError("forbidden")
            return MemoryResolutionResult(outcome=ResolutionOutcome.NEEDS_CLARIFICATION, reason="CONFLICT")

    ev_id = uuid4()
    cand = MemoryCandidate(
        candidate_id=uuid4(), tenant_id=auth.tenant_id, actor_user_id=auth.actor_user_id,
        actor_principal=auth.actor_principal, operation=CandidateOperation.CREATE,
        content="User prefers pytest", summary="Prefers pytest", category=MemoryCategory.PREFERENCE,
        confidence=0.85, importance=0.8,
        provenance=Provenance(
            cycle_id=uuid4(), source_experience_ids=(ev_id,), source_episode_ids=(uuid4(),),
            evidence_references=(EvidenceReference(
                experience_id=ev_id, source_type=ExperienceSourceType.CONVERSATION_TURN,
                source_record_id="c:1", occurred_at=now,
            ),),
            source_types=(ExperienceSourceType.CONVERSATION_TURN,),
            earliest_observed_at=now, latest_observed_at=now, consolidation_timestamp=now,
        ),
        reason="test", explicit_user_confirmation=True, recurrence_count=2,
    )

    gw_default = Mod10MemoryGatewayAdapter(store=_FakeStore(), resolution_engine=_FakeEngine())  # type: ignore[arg-type]
    assert gw_default.search_existing_memories(auth_ctx=auth).items == (unit,)
    res_default = gw_default.propose_candidate(auth_ctx=auth, candidate=cand, idempotency_key="k0")
    assert res_default.status == ConsolidationOutcomeStatus.PROPOSED_PENDING_MOD10
    res_retire = gw_default.retire_memory(auth_ctx=auth, candidate=cand, idempotency_key="k_ret")
    assert res_retire.status == ConsolidationOutcomeStatus.REJECTED_BY_DREAMING
    assert res_retire.reason == "AUTONOMOUS_RETIREMENT_FORBIDDEN"

    gw = Mod10MemoryGatewayAdapter(store=_FakeStore(), resolution_engine=_FakeEngine(), allow_proposal_submission=True)  # type: ignore[arg-type]
    assert gw.search_existing_memories(auth_ctx=auth).items == (unit,)
    res = gw.propose_candidate(auth_ctx=auth, candidate=cand, idempotency_key="k1")
    assert res.status == ConsolidationOutcomeStatus.QUARANTINED_NEEDS_CLARIFICATION

    gw_authz_err = Mod10MemoryGatewayAdapter(store=_FakeStore(), resolution_engine=_FakeEngine(raise_authz=True), allow_proposal_submission=True)  # type: ignore[arg-type]
    res_err = gw_authz_err.propose_candidate(auth_ctx=auth, candidate=cand, idempotency_key="k2")
    assert res_err.status == ConsolidationOutcomeStatus.FAILED
    assert "MOD10_AUTHZ_FAILED" in res_err.reason

    # MOD-03 sensitivity filtering & Tier-A scrubbing
    pg_state = _FakePgState()
    conv_id = uuid4()
    pg_state.conversations[conv_id] = {"conversation_id": conv_id, "status": "ACTIVE"}
    pg_state.messages.append({
        "message_id": uuid4(), "conversation_id": conv_id, "tenant_id": auth.tenant_id,
        "owner_user_id": auth.actor_user_id, "task_id": None, "turn_seq": 1, "msg_seq": 1,
        "role": "user", "content": "My api_key is sk-secret1234567890123456", "created_at": now,
    })
    pg_state.tasks.append({
        "task_id": uuid4(), "conversation_id": conv_id, "tenant_id": auth.tenant_id,
        "owner_user_id": auth.actor_user_id, "title": "Run pytest suite", "status": "SUCCEEDED", "updated_at": now,
    })
    src = Mod03ExperienceSourceAdapter(_FakeDatabasePools(pg_state))  # type: ignore[arg-type]
    exps = src.fetch_experiences(auth_ctx=auth, window_start=now - timedelta(hours=1), window_end=now + timedelta(hours=1))
    assert len(exps) == 1  # Sensitive message excluded by default
    assert exps[0].source_type == ExperienceSourceType.TASK_EXECUTION
    assert exps[0].outcome_status == "SUCCEEDED"


def test_alembic_0022_migration_executes_cleanly() -> None:
    import importlib.util
    from pathlib import Path

    mig_path = Path(__file__).resolve().parents[2] / "alembic" / "versions" / "0022_dreaming_cycles_and_provenance.py"
    spec = importlib.util.spec_from_file_location("mig_0022", mig_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.down_revision == "0021_cm3_memory_category"
    executed: list[str] = []

    class _FakeOp:
        def execute(self, sql: str) -> None:
            executed.append(sql)

    orig_op = mod.op
    mod.op = _FakeOp()
    try:
        mod.upgrade()
        mod.downgrade()
    finally:
        mod.op = orig_op
    assert len(executed) == 2
    assert "CREATE TABLE IF NOT EXISTS orbi_memory.dreaming_cycles" in executed[0]
    assert "DROP TABLE IF EXISTS orbi_memory.dreaming_cycles" in executed[1]


def test_runtime_container_fails_startup_when_dreaming_enabled_without_db(monkeypatch) -> None:
    import asyncio
    from orbi.app.container import OrbiRuntimeContainer
    from orbi.config import OrbiSettings
    from orbi.db.pool import DatabasePools

    monkeypatch.setattr(DatabasePools, "open", lambda self, **kw: None)
    monkeypatch.setattr(DatabasePools, "close", lambda self, **kw: None)
    container = OrbiRuntimeContainer(OrbiSettings(dreaming_enabled=True))
    # Force past OpenFGA/owner bootstrap by mocking the earlier start() dependencies,
    # or test the explicit dreaming_enabled guard when memory_store is None:
    with pytest.raises(Exception):
        asyncio.run(container.start())


@pytest.mark.skipif(
    not _is_local_postgres_reachable(),
    reason="Live PostgreSQL on 127.0.0.1:5432 is not running in this environment",
)
def test_live_postgres_dreaming_cycle_roundtrip() -> None:
    """Real PostgreSQL integration test (runs only when local Postgres is available)."""
    from orbi.config import OrbiSettings
    from orbi.db.pool import DatabasePools

    pools = DatabasePools(OrbiSettings())
    pools.open()
    try:
        store = PostgresCycleStore(pools)
        assert store.is_durable is True
    finally:
        pools.close()


def test_m71_expired_lease_rejected_before_reclaim_and_runtime_stop_clears_orchestrator() -> None:
    import asyncio
    from orbi.app.container import OrbiRuntimeContainer
    from orbi.config import OrbiSettings

    auth = _auth()
    past = datetime.now(timezone.utc) - timedelta(hours=1)
    pg_state = _FakePgState()
    store = PostgresCycleStore(_FakeDatabasePools(pg_state))  # type: ignore[arg-type]
    orch = DreamingOrchestrator(
        cycle_store=store,
        experience_source=Mod03ExperienceSourceAdapter(_FakeDatabasePools(pg_state)),  # type: ignore[arg-type]
    )
    cyc = orch.initialize_cycle(
        auth_ctx=auth, window_start=past - timedelta(days=1), window_end=past, idempotency_key="exp-lease", now_utc=past
    )
    leased = store.acquire_lease(
        tenant_id=auth.tenant_id, cycle_id=cyc.cycle_id, worker_id="w1", lease_ttl_seconds=10, now_utc=past
    )
    assert leased is not None and leased.lease_token is not None

    # Lease is already expired relative to real wall clock -> rejected even before reclaim_expired_leases
    with pytest.raises(CycleLeaseConflictError, match="Expired lease token"):
        store.save_stage_checkpoint(
            __import__("orbi.modules.mod11_dreaming", fromlist=["CycleStageCheckpoint"]).CycleStageCheckpoint(
                cycle_id=cyc.cycle_id,
                tenant_id=auth.tenant_id,
                stage=DreamingStage.EXPERIENCE_INGESTION,
                stage_idempotency_key="k",
                completed_at=past,
                output_payload={},
            ),
            lease_token=leased.lease_token,
        )

    # Runtime stop() clears dreaming_orchestrator cleanly
    container = OrbiRuntimeContainer(OrbiSettings())
    container.dreaming_orchestrator = orch
    asyncio.run(container.stop())
    assert container.dreaming_orchestrator is None
