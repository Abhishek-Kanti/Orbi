"""Milestone 8: Comprehensive tests for Activation, Scheduling, Config, Status, Review, and API."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest

from orbi.app.container import OrbiRuntimeContainer
from orbi.app.main import create_app
from orbi.config import OrbiSettings
from orbi.modules.mod10_memory.errors import (
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
)
from orbi.modules.mod10_memory.models import (
    MemoryAuthContext,
    MemoryResolutionResult,
    MemorySearchResult,
    ResolutionOutcome,
    TemporalQueryMode,
    TrustTier,
)
from orbi.modules.mod11_dreaming import (
    CycleInProgressError,
    CycleState,
    DailyQuotaExceededError,
    DreamingActivationService,
    DreamingConfigUpdate,
    DreamingDisabledError,
    DreamingOrchestrator,
    DreamingScheduler,
    Experience,
    ExperienceSourceType,
    IdempotencyConflictError,
    InMemoryCycleStore,
    InMemoryDreamingConfigStore,
    InMemoryDreamingQueryAdapter,
    Mod10MemoryGatewayAdapter,
    ProposalConflictError,
    ProposalNotFoundError,
    ProposalReviewService,
    ReviewDecisionState,
    SubmissionState,
)


def _auth(principal: str = "user:alice", tenant_id=None, user_id=None) -> MemoryAuthContext:
    return MemoryAuthContext(
        tenant_id=tenant_id or uuid4(),
        actor_user_id=user_id or uuid4(),
        actor_principal=principal,
    )


def _now() -> datetime:
    return datetime(2026, 12, 27, 12, 0, 0, tzinfo=timezone.utc)


class _SimpleExpSource:
    def __init__(self, exps: list[Experience]) -> None:
        self._exps = exps

    def fetch_experiences(self, *, auth_ctx, window_start, window_end, include_sensitive=False, limit=500):
        return tuple(
            e for e in self._exps
            if e.tenant_id == auth_ctx.tenant_id and e.actor_user_id == auth_ctx.actor_user_id
        )


def _make_exps(auth: MemoryAuthContext, *, sensitive: bool = False) -> list[Experience]:
    now = _now()
    return [
        Experience(
            experience_id=uuid4(),
            tenant_id=auth.tenant_id,
            actor_user_id=auth.actor_user_id,
            actor_principal=auth.actor_principal,
            source_type=ExperienceSourceType.CONVERSATION_TURN,
            source_record_id=f"c:{i}",
            occurred_at=now - timedelta(days=3 - i),
            summary="Secret bank pin 1234" if sensitive else "I prefer pytest with -ra",
            content_hash="h_sens" if sensitive else "h_pytest",
            is_sensitive=sensitive,
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        for i in range(3)
    ]


def _setup_stack(auth: MemoryAuthContext, *, sensitive: bool = False, mod10_engine=None):
    store = InMemoryCycleStore()
    cfg_store = InMemoryDreamingConfigStore()
    cfg_store.upsert_config(
        auth_ctx=auth,
        update=DreamingConfigUpdate(enabled=True, auto_schedule_enabled=True, max_cycles_per_day=3),
        now_utc=_now(),
    )
    orch = DreamingOrchestrator(
        cycle_store=store,
        experience_source=_SimpleExpSource(_make_exps(auth, sensitive=sensitive)),
    )
    act = DreamingActivationService(orchestrator=orch, config_store=cfg_store)
    sched = DreamingScheduler(activation_service=act, config_store=cfg_store)
    mod10_gw = Mod10MemoryGatewayAdapter(
        store=SimpleNamespace(search_authorized_memories=lambda **kw: MemorySearchResult(items=(), temporal_mode=TemporalQueryMode.CURRENT)),  # type: ignore[arg-type]
        resolution_engine=mod10_engine or SimpleNamespace(resolve_candidate=lambda **kw: MemoryResolutionResult(outcome=ResolutionOutcome.CREATE, reason="CREATED")),  # type: ignore[arg-type]
    )
    rev = ProposalReviewService(cycle_store=store, mod10_gateway=mod10_gw)
    qry = InMemoryDreamingQueryAdapter(cycle_store=store, config_store=cfg_store, review_store=rev)
    return store, cfg_store, orch, act, sched, rev, qry


def test_concurrent_same_key_activation_idempotency_and_fingerprint_conflict() -> None:
    auth = _auth()
    now = _now()
    store, cfg_store, _, act, _, _, _ = _setup_stack(auth)
    w_start, w_end = now - timedelta(hours=24), now

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [
            pool.submit(
                act.trigger_cycle,
                auth_ctx=auth,
                window_start=w_start,
                window_end=w_end,
                idempotency_key="same-key",
                wait=False,
                now_utc=now,
            )
            for _ in range(4)
        ]
        results = [f.result() for f in futures]

    cycle_ids = {r.cycle.cycle_id for r in results}
    assert len(cycle_ids) == 1
    assert sum(1 for r in results if not r.idempotent_replay) == 1
    assert cfg_store.get_daily_quota_count(
        tenant_id=auth.tenant_id, actor_user_id=auth.actor_user_id, local_date=now.date()
    ) == 1

    # Different parameters with same key -> IdempotencyConflictError, no extra quota
    with pytest.raises(IdempotencyConflictError):
        act.trigger_cycle(
            auth_ctx=auth,
            window_start=w_start - timedelta(hours=1),
            window_end=w_end,
            idempotency_key="same-key",
            wait=False,
            now_utc=now,
        )
    assert cfg_store.get_daily_quota_count(
        tenant_id=auth.tenant_id, actor_user_id=auth.actor_user_id, local_date=now.date()
    ) == 1


def test_daily_quota_exhaustion_timezone_and_disabled_behavior() -> None:
    auth = _auth()
    now = _now()
    _, cfg_store, orch, act, _, _, _ = _setup_stack(auth)
    cfg_store.upsert_config(
        auth_ctx=auth,
        update=DreamingConfigUpdate(max_cycles_per_day=1, schedule_timezone="Asia/Kolkata"),
        now_utc=now,
    )
    res1 = act.trigger_cycle(
        auth_ctx=auth, window_start=now - timedelta(hours=1), window_end=now, idempotency_key="q1", wait=True, now_utc=now
    )
    assert res1.cycle.state == CycleState.COMPLETED

    with pytest.raises(DailyQuotaExceededError):
        act.trigger_cycle(
            auth_ctx=auth, window_start=now - timedelta(hours=1), window_end=now, idempotency_key="q2", wait=False, now_utc=now
        )

    # Disabling Dreaming prevents new triggers
    cfg_store.upsert_config(auth_ctx=auth, update=DreamingConfigUpdate(enabled=False), now_utc=now)
    with pytest.raises(DreamingDisabledError):
        act.trigger_cycle(
            auth_ctx=auth, window_start=now - timedelta(hours=1), window_end=now, idempotency_key="q3", wait=False, now_utc=now
        )
    # Existing completed cycle remains intact
    assert orch._store.get_cycle(tenant_id=auth.tenant_id, cycle_id=res1.cycle.cycle_id).state == CycleState.COMPLETED  # type: ignore[union-attr]


def test_scheduler_claims_fencing_missed_windows_and_recovery() -> None:
    auth = _auth()
    now = _now()
    store, cfg_store, orch, act, sched, _, _ = _setup_stack(auth)

    # Missed 3 hourly windows (09:00, 10:00, 11:00 -> now 12:30); run_once executes most recent once
    cfg_store.upsert_config(
        auth_ctx=auth,
        update=DreamingConfigUpdate(frequency_minutes=60, missed_window_policy="run_once"),
        now_utc=now,
    )
    cfg = cfg_store.get_config(auth_ctx=auth)
    from dataclasses import replace
    cfg_store._put_raw(replace(cfg, next_scheduled_run_at=now - timedelta(hours=3)))

    tick = sched.run_pending_schedules(worker_id="sched-1", now_utc=now)
    assert tick.claimed_count == 1
    assert tick.activated_count == 1
    updated_cfg = cfg_store.get_config(auth_ctx=auth)
    assert updated_cfg.next_scheduled_run_at is not None and updated_cfg.next_scheduled_run_at > now

    # Stale lease fencing: _release_and_advance with wrong token is rejected
    assert sched._release_and_advance(
        tenant_id=auth.tenant_id,
        actor_user_id=auth.actor_user_id,
        lease_token=uuid4(),
        last_run_at=now,
        next_run_at=now + timedelta(hours=1),
        now_utc=now,
    ) is False

    # Policy 'skip': missed slot (>60s late) advances next_scheduled_run_at without activating
    cfg_store.upsert_config(
        auth_ctx=auth,
        update=DreamingConfigUpdate(missed_window_policy="skip"),
        now_utc=now,
    )
    cfg_skip = cfg_store.get_config(auth_ctx=auth)
    cfg_store._put_raw(replace(cfg_skip, next_scheduled_run_at=now - timedelta(hours=2)))
    tick_skip = sched.run_pending_schedules(worker_id="sched-2", now_utc=now)
    assert tick_skip.activated_count == 0
    assert cfg_store.get_config(auth_ctx=auth).next_scheduled_run_at > now  # type: ignore[operator]

    # Orchestrator executes the pre-created PENDING cycle from tick 1
    rec = orch.reconcile_interrupted_cycles(worker_id="exec-1", now_utc=now)
    assert rec["cycles_resumed"] == 1


def test_proposal_review_approval_retry_needs_clarification_and_redaction() -> None:
    auth = _auth()
    other = _auth("user:bob")
    now = _now()

    class _FlakyThenClarifyEngine:
        def __init__(self) -> None:
            self.calls = 0
            self.seen_keys: list[str] = []

        def resolve_candidate(self, *, auth_ctx, candidate, idempotency_key=None):
            self.calls += 1
            self.seen_keys.append(idempotency_key or "")
            if self.calls == 1:
                raise MemoryAuthorizationUnavailableError("OpenFGA timeout")
            return MemoryResolutionResult(
                outcome=ResolutionOutcome.NEEDS_CLARIFICATION,
                reason="USER_INFERRED_CONFLICT",
            )

    engine = _FlakyThenClarifyEngine()
    _, _, _, act, _, rev, qry = _setup_stack(auth, engine=engine) if False else _setup_stack(auth, mod10_engine=engine)
    res = act.trigger_cycle(
        auth_ctx=auth,
        window_start=now - timedelta(days=7),
        window_end=now,
        idempotency_key="rev-1",
        wait=True,
        now_utc=now,
        review_service=rev,
    )
    assert res.execution_report is not None
    cand = res.execution_report.proposals[0]

    pending = rev.list_pending_reviews(auth_ctx=auth)
    assert len(pending) == 1
    assert qry.get_status_summary(auth_ctx=auth).pending_proposal_count == 1

    # Cross-tenant inspection fails closed
    with pytest.raises(ProposalNotFoundError):
        rev.get_review_detail(auth_ctx=other, candidate_id=cand.candidate_id)

    # First approve hits OpenFGA timeout -> PENDING_SUBMISSION / UNCERTAIN_RETRYABLE
    r_uncertain = rev.approve_proposal(auth_ctx=auth, candidate_id=cand.candidate_id, now_utc=now)
    assert r_uncertain.review_state == ReviewDecisionState.PENDING_SUBMISSION
    assert r_uncertain.submission_state == SubmissionState.UNCERTAIN_RETRYABLE

    # Retry uses exact same approval_idempotency_key and surfaces NEEDS_CLARIFICATION accurately
    r_ok = rev.approve_proposal(auth_ctx=auth, candidate_id=cand.candidate_id, now_utc=now + timedelta(seconds=5))
    assert r_ok.review_state == ReviewDecisionState.APPROVED
    assert r_ok.mod10_resolution_outcome == ResolutionOutcome.NEEDS_CLARIFICATION.value
    assert r_ok.resulting_memory_unit_id is None
    assert engine.seen_keys[0] == engine.seen_keys[1]

    # Conflicting reject after approval -> ProposalConflictError
    with pytest.raises(ProposalConflictError):
        rev.reject_proposal(auth_ctx=auth, candidate_id=cand.candidate_id, now_utc=now)

    # Permanent MOD-10 authz error -> FAILED_PERMANENT
    class _ForbiddenEngine:
        def resolve_candidate(self, *, auth_ctx, candidate, idempotency_key=None):
            raise MemoryAuthorizationError("forbidden")

    _, _, _, act2, _, rev2, _ = _setup_stack(auth, mod10_engine=_ForbiddenEngine())
    res2 = act2.trigger_cycle(
        auth_ctx=auth, window_start=now - timedelta(days=7), window_end=now, idempotency_key="rev-2", wait=True, now_utc=now, review_service=rev2
    )
    r_perm = rev2.approve_proposal(auth_ctx=auth, candidate_id=res2.execution_report.proposals[0].candidate_id, now_utc=now)  # type: ignore[union-attr]
    assert r_perm.review_state == ReviewDecisionState.FAILED_PERMANENT

    # Sensitive snapshot redaction
    from orbi.modules.mod11_dreaming import build_redacted_audit_snapshot
    from dataclasses import replace
    sens_cand = replace(cand, is_sensitive=True, content="Bank pin 9999", reason="Private financial pin")
    snap = build_redacted_audit_snapshot(sens_cand)
    assert snap["content_preview"] == "[REDACTED_SENSITIVE]"
    assert snap["reason"] == "[REDACTED_SENSITIVE]"


def test_fastapi_dreaming_endpoints_and_alembic_0023() -> None:
    auth = _auth()
    _, cfg_store, orch, act, sched, rev, qry = _setup_stack(auth)
    settings = OrbiSettings(local_api_token="test-secret-token")
    container = OrbiRuntimeContainer(settings)
    container._started = True
    container.local_chat_service = SimpleNamespace(  # type: ignore[assignment]
        owner=SimpleNamespace(
            tenant_id=auth.tenant_id,
            owner_user_id=auth.actor_user_id,
            owner_principal=auth.actor_principal,
        )
    )
    container.dreaming_orchestrator = orch
    container.dreaming_config_store = cfg_store
    container.dreaming_activation = act
    container.dreaming_scheduler = sched
    container.dreaming_review_service = rev
    container.dreaming_query_port = qry

    app = create_app(container=container)
    client = TestClient(app)
    headers = {"Authorization": "Bearer test-secret-token"}

    # Unauthenticated request rejected
    assert client.get("/api/v1/dreaming/config").status_code == 401

    # Config read & update
    assert client.get("/api/v1/dreaming/config", headers=headers).status_code == 200
    upd = client.put("/api/v1/dreaming/config", headers=headers, json={"frequency_minutes": 120})
    assert upd.status_code == 200 and upd.json()["frequency_minutes"] == 120

    # Trigger cycle with wait=True
    trig = client.post(
        "/api/v1/dreaming/cycles",
        headers=headers,
        json={"idempotency_key": "api-1", "window_hours": 168, "wait": True},
    )
    assert trig.status_code == 200 and trig.json()["state"] == "COMPLETED"

    # Status, cycles, proposals, and approve
    st = client.get("/api/v1/dreaming/status", headers=headers)
    assert st.status_code == 200 and st.json()["pending_proposal_count"] == 1
    props = client.get("/api/v1/dreaming/proposals", headers=headers).json()["proposals"]
    cid = props[0]["candidate_id"]
    det = client.get(f"/api/v1/dreaming/proposals/{cid}", headers=headers)
    assert det.status_code == 200 and det.json()["provenance"] is not None
    app_res = client.post(f"/api/v1/dreaming/proposals/{cid}/approve", headers=headers, json={"reason": "looks good"})
    assert app_res.status_code == 200 and app_res.json()["review_state"] == "APPROVED"

    # Migration 0023 upgrade/downgrade
    mig_path = Path(__file__).resolve().parents[2] / "alembic" / "versions" / "0023_dreaming_m8_control_and_reviews.py"
    spec = importlib.util.spec_from_file_location("mig_0023", mig_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.down_revision == "0022_dreaming_cycles"
    sqls: list[str] = []
    mod.op = SimpleNamespace(execute=lambda s: sqls.append(s))
    mod.upgrade()
    mod.downgrade()
    assert len(sqls) == 2 and "dreaming_proposal_reviews" in sqls[0]
