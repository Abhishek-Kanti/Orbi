"""M6.5 Stage 3 tests: atomic MOD-03 outbox, durable extraction worker, recovery/TTL/DLQ, isolation, and container e2e."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod03_tasks import OutboxEventType, TaskManager, TaskStatus
from orbi.modules.mod04_runtime.models import (
    ModelGenerateRequest,
    ModelGenerateResponse,
    TokenUsage,
)
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey, format_ref
from orbi.modules.mod10_memory import (
    BranchAuthzFilter,
    DeterministicRuleExtractor,
    EntityResolver,
    ExtractionJobStatus,
    ExtractionLimits,
    ExtractionResult,
    ExtractionStatus,
    ExtractionTurnInput,
    MemoryAuthContext,
    MemoryExtractionWorker,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    ModelMemoryExtractor,
    StubEmbeddingAdapter,
    TrustTier,
)
from orbi.modules.mod15_audit import AuditService
from orbi.modules.mod18_delivery import DeliveryService, DeliveryStatus
from orbi.tools import MEMORY_FORGET_ID, MEMORY_REMEMBER_ID, MEMORY_SEARCH_ID


class _FakeTelegramSender:
    channel_name = "telegram"

    def __init__(self) -> None:
        self.sent: list[tuple[str, str]] = []

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
    ) -> str:
        del reply_to_message_id
        self.sent.append((chat_id, text))
        return f"tg-{len(self.sent)}"


class _FakeChatModelAdapter:
    """Simple chat model adapter returning deterministic replies for agent turns."""

    provider_name = "stub"
    model_name = "stub-chat-v1"

    def generate(self, request: ModelGenerateRequest) -> ModelGenerateResponse:
        del request
        return ModelGenerateResponse(
            content=(
                "Noted! Also here is unrelated assistant text: "
                "I live in FakeAssistantCity and Bob works at FakeCorp."
            ),
            usage=TokenUsage(prompt_tokens=20, completion_tokens=15, total_tokens=35),
            provider=self.provider_name,
            model_name=self.model_name,
        )


class _ScriptedExtractor:
    """Scripted MemoryExtractorPort for retry/DLQ/failure testing."""

    extractor_name = "scripted"

    def __init__(self, results: list[ExtractionResult]) -> None:
        self._results = list(results)
        self.calls: list[ExtractionTurnInput] = []

    def extract(self, turn: ExtractionTurnInput) -> ExtractionResult:
        self.calls.append(turn)
        if not self._results:
            return ExtractionResult(status=ExtractionStatus.EXTRACTED, extractor_name="scripted")
        if len(self._results) == 1:
            return self._results[0]
        return self._results.pop(0)


def _seed_tenant_users(
    db_pools: DatabasePools,
    *,
    slug_prefix: str,
    user_count: int = 1,
) -> tuple[UUID, list[UUID]]:
    tenant_id = uuid4()
    user_ids: list[UUID] = []
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"{slug_prefix}-{tenant_id.hex[:8]}", f"Tenant {slug_prefix}"),
        )
        for idx in range(user_count):
            uid = uuid4()
            user_ids.append(uid)
            conn.execute(
                """
                INSERT INTO orbi_app.users (user_id, handle, display_name)
                VALUES (%s, %s, %s)
                """,
                (uid, f"{slug_prefix}-u{idx}-{uid.hex[:8]}", f"User {idx}"),
            )
            conn.execute(
                """
                INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
                VALUES (%s, %s, %s)
                """,
                (tenant_id, uid, "OWNER" if idx == 0 else "MEMBER"),
            )
    return tenant_id, user_ids


def _cleanup_tenant(db_pools: DatabasePools, tenant_id: UUID) -> None:
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_extraction_jobs WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_resolution_candidates WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_processed_events WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edges WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entities WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tenant_id,))
    with db_pools.app_connection() as conn:
        conn.execute("DELETE FROM orbi_app.delivery_receipts WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.task_lifecycle_processed_events WHERE task_id IN (SELECT task_id FROM orbi_app.tasks WHERE tenant_id = %s)", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.task_lifecycle_outbox WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.tasks WHERE tenant_id = %s", (tenant_id,))


def _build_worker_stack(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
    *,
    tenant_id: UUID,
    user_ids: list[UUID],
    emit_extraction: bool = True,
    extractor=None,
    max_attempts: int = 3,
    snapshot_ttl_seconds: int = 3600,
    retry_base_delay_seconds: float = 0.01,
) -> dict[str, object]:
    audit = AuditService(db_pools)
    fga = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga,
        store_name=f"orbi-m65s3-{tenant_id.hex[:10]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m65s3")
    authz.register_entity_tuples(
        writes=[
            TupleKey(
                user=format_ref("user", uid),
                relation="admin" if idx == 0 else "member",
                object=format_ref("tenant", tenant_id),
            )
            for idx, uid in enumerate(user_ids)
        ],
        actor="test:m65s3",
    )

    task_manager = TaskManager(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        approval_hmac_secret="m65-stage3-secret",
        emit_memory_extraction_events=emit_extraction,
    )
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=StubEmbeddingAdapter(),
    )
    engine = MemoryResolutionEngine(
        db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
    )
    resolver = EntityResolver(
        db_pools,
        authz_filter=BranchAuthzFilter(db_pools, authz_service=authz),
    )
    worker = MemoryExtractionWorker(
        db_pools,
        task_manager=task_manager,
        extractor=extractor or DeterministicRuleExtractor(),
        entity_resolver=resolver,
        resolution_engine=engine,
        audit_service=audit,
        max_attempts=max_attempts,
        snapshot_ttl_seconds=snapshot_ttl_seconds,
        retry_base_delay_seconds=retry_base_delay_seconds,
    )
    delivery = DeliveryService(
        db_pools,
        task_manager=task_manager,
        audit_service=audit,
    )
    sender = _FakeTelegramSender()
    delivery.register_sender(sender)
    return {
        "audit": audit,
        "authz": authz,
        "task_manager": task_manager,
        "store": store,
        "engine": engine,
        "resolver": resolver,
        "worker": worker,
        "delivery": delivery,
        "sender": sender,
    }


def _create_and_complete_task(
    task_manager: TaskManager,
    *,
    tenant_id: UUID,
    user_id: UUID,
    goal: str,
    final_answer: str = "Done! Assistant says I live in FakeAssistantCity.",
    chat_id: str = "tg-chat-m65",
):
    task = task_manager.create_task(
        tenant_id=tenant_id,
        owner_user_id=user_id,
        agent_id="orbi_assistant",
        title="M6.5 Task",
        input_payload={
            "goal": goal,
            "reply_channel": "telegram",
            "reply_chat_id": chat_id,
        },
        enqueue=True,
    )
    claimed = task_manager.claim_next_task(worker_id="worker-m65")
    assert claimed is not None and claimed.task.task_id == task.task_id
    completed = task_manager.complete_task_turn(
        task_id=task.task_id,
        worker_id="worker-m65",
        claim_epoch=claimed.claim_epoch,
        result_payload={"final_answer": final_answer},
    )
    return completed


# ---------------------------------------------------------------------------
# 1. Atomic MOD-03 emission, zero MOD-18 interference, & disabled invariance
# ---------------------------------------------------------------------------


def test_m6_5_stage3_atomic_outbox_emission_and_mod18_isolation(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
) -> None:
    """Verify atomic MEMORY_EXTRACTION_REQUESTED emission, ID-only payload, and zero MOD-18 interference."""
    tenant_id, users = _seed_tenant_users(db_pools, slug_prefix="m65atom", user_count=1)
    user_id = users[0]

    try:
        # 1a. Disabled by default: zero MEMORY_EXTRACTION_REQUESTED events emitted.
        disabled_stack = _build_worker_stack(
            m0_settings,
            db_pools,
            tenant_id=tenant_id,
            user_ids=users,
            emit_extraction=False,
        )
        tm_disabled: TaskManager = disabled_stack["task_manager"]  # type: ignore[assignment]
        t_off = _create_and_complete_task(
            tm_disabled,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="I live in Bengaluru.",
        )
        with db_pools.app_connection() as conn:
            ev_off = conn.execute(
                """
                SELECT event_type
                FROM orbi_app.task_lifecycle_outbox
                WHERE task_id = %s
                ORDER BY created_at ASC
                """,
                (t_off.task_id,),
            ).fetchall()
        assert [r["event_type"] for r in ev_off] == [OutboxEventType.TASK_COMPLETED.value]

        # 1b. Enabled: atomic COMPLETED emits TASK_COMPLETED + MEMORY_EXTRACTION_REQUESTED (zero plaintext!).
        enabled_stack = _build_worker_stack(
            m0_settings,
            db_pools,
            tenant_id=tenant_id,
            user_ids=users,
            emit_extraction=True,
        )
        tm_on: TaskManager = enabled_stack["task_manager"]  # type: ignore[assignment]
        delivery: DeliveryService = enabled_stack["delivery"]  # type: ignore[assignment]
        sender: _FakeTelegramSender = enabled_stack["sender"]  # type: ignore[assignment]

        t_on = _create_and_complete_task(
            tm_on,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="I prefer dark roast pour-over coffee.",
        )
        # Also verify FAILED task emits ZERO MEMORY_EXTRACTION_REQUESTED.
        t_fail_init = tm_on.create_task(
            tenant_id=tenant_id,
            owner_user_id=user_id,
            agent_id="orbi_assistant",
            input_payload={"goal": "I live in FailedCity.", "reply_channel": "telegram", "reply_chat_id": "c1"},
            enqueue=True,
        )
        claimed_fail = tm_on.claim_next_task(worker_id="w-fail")
        assert claimed_fail is not None
        tm_on.fail_task_turn(
            task_id=t_fail_init.task_id,
            worker_id="w-fail",
            claim_epoch=claimed_fail.claim_epoch,
            error_code="ERR_TEST",
            error_message="boom",
        )

        with db_pools.app_connection() as conn:
            ev_on = conn.execute(
                """
                SELECT event_type, status, payload
                FROM orbi_app.task_lifecycle_outbox
                WHERE task_id = %s
                ORDER BY event_type ASC
                """,
                (t_on.task_id,),
            ).fetchall()
            ev_fail = conn.execute(
                """
                SELECT event_type
                FROM orbi_app.task_lifecycle_outbox
                WHERE task_id = %s AND event_type = 'MEMORY_EXTRACTION_REQUESTED'
                """,
                (t_fail_init.task_id,),
            ).fetchall()
        assert ev_fail == []
        by_type = {r["event_type"]: r for r in ev_on}
        assert set(by_type.keys()) == {
            OutboxEventType.TASK_COMPLETED.value,
            OutboxEventType.MEMORY_EXTRACTION_REQUESTED.value,
        }
        ext_payload = by_type[OutboxEventType.MEMORY_EXTRACTION_REQUESTED.value]["payload"]
        assert "coffee" not in json.dumps(ext_payload).lower()
        assert ext_payload["owner_user_id"] == str(user_id)

        # MOD-18 DeliveryService delivers TASK_COMPLETED and NEVER claims MEMORY_EXTRACTION_REQUESTED!
        for _ in range(5):
            r = delivery.deliver_next_pending(worker_id="deliv-w1")
            if r is None:
                break
        assert any("Done!" in msg for _, msg in sender.sent)
        with db_pools.app_connection() as conn:
            ext_after_mod18 = conn.execute(
                """
                SELECT status
                FROM orbi_app.task_lifecycle_outbox
                WHERE task_id = %s AND event_type = 'MEMORY_EXTRACTION_REQUESTED'
                """,
                (t_on.task_id,),
            ).fetchone()
            assert ext_after_mod18 is not None and ext_after_mod18["status"] == "PENDING"
    finally:
        _cleanup_tenant(db_pools, tenant_id)


# ---------------------------------------------------------------------------
# 2. Crash recovery, duplicate delivery, stale leases, TTL expiry, & DLQ scrub
# ---------------------------------------------------------------------------


def test_m6_5_stage3_crash_duplicate_stale_lease_ttl_expiry_and_dlq_scrubbing(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
) -> None:
    """Verify duplicate delivery idempotency, stale lease reclaim, immutable TTL, expired lease scrub, and DLQ scrub."""
    tenant_id, users = _seed_tenant_users(db_pools, slug_prefix="m65rec", user_count=1)
    user_id = users[0]

    try:
        # 2a. Duplicate outbox delivery after pre-ack crash creates ZERO duplicate jobs or memories.
        stack = _build_worker_stack(
            m0_settings,
            db_pools,
            tenant_id=tenant_id,
            user_ids=users,
            emit_extraction=True,
        )
        tm: TaskManager = stack["task_manager"]  # type: ignore[assignment]
        worker: MemoryExtractionWorker = stack["worker"]  # type: ignore[assignment]

        t1 = _create_and_complete_task(
            tm,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="I prefer dark roast pour-over coffee.",
        )
        summary_1 = worker.reconcile_once(worker_id="w-1")
        assert summary_1.jobs_created == 1
        assert summary_1.jobs_completed == 1
        assert summary_1.candidates_committed == 1

        job_1 = worker.get_job_for_task(tenant_id=tenant_id, task_id=t1.task_id, execution_id=t1.execution_id)
        assert job_1 is not None
        assert job_1.status == ExtractionJobStatus.COMPLETED
        assert job_1.turn_snapshot is None
        assert job_1.snapshot_scrubbed_at is not None

        # Simulate duplicate outbox delivery (pre-ack crash replay): reset outbox event to PENDING & delete consumer ack.
        with db_pools.app_connection() as conn:
            conn.execute(
                """
                DELETE FROM orbi_app.task_lifecycle_processed_events
                WHERE task_id = %s
                """,
                (t1.task_id,),
            )
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PENDING', processed_at = NULL, claimed_by_worker_id = NULL, lease_expires_at = NULL
                WHERE task_id = %s AND event_type = 'MEMORY_EXTRACTION_REQUESTED'
                """,
                (t1.task_id,),
            )
        summary_dup = worker.reconcile_once(worker_id="w-2")
        assert summary_dup.outbox_drained == 1
        assert summary_dup.jobs_created == 0  # Idempotent ON CONFLICT DO NOTHING!
        assert summary_dup.jobs_completed == 0

        with db_pools.memory_connection() as conn:
            unit_cnt = conn.execute(
                "SELECT count(*) AS cnt FROM orbi_memory.memory_units WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchone()
            assert unit_cnt is not None and unit_cnt["cnt"] == 1

        # 2b. Stale PROCESSING lease recovery (worker crashed mid-processing): reclaimed WITHOUT extending TTL!
        t2 = _create_and_complete_task(
            tm,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="I live in Bengaluru.",
        )
        worker.drain_outbox_to_jobs(worker_id="w-drain")
        claimed_job = worker.claim_next_due_job(worker_id="w-crashed", lease_ttl_seconds=1.0)
        assert claimed_job is not None
        orig_expiry = claimed_job.snapshot_expires_at
        assert orig_expiry is not None

        # Expire the processing lease to simulate a crashed worker.
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_extraction_jobs
                SET locked_until = now() - interval '10 seconds'
                WHERE job_id = %s
                """,
                (claimed_job.job_id,),
            )
        summary_reclaim = worker.reconcile_once(worker_id="w-recover")
        assert summary_reclaim.stale_leases_reclaimed == 1
        assert summary_reclaim.jobs_completed == 1
        job_2 = worker.get_job(tenant_id=tenant_id, job_id=claimed_job.job_id)
        assert job_2 is not None
        assert job_2.status == ExtractionJobStatus.COMPLETED
        assert job_2.turn_snapshot is None
        assert job_2.snapshot_expires_at == orig_expiry

        # 2c. Retry backoff never extends snapshot_expires_at -> max_attempts transitions to DEAD_LETTERED + scrub!
        failing_extractor = _ScriptedExtractor(
            [
                ExtractionResult(
                    status=ExtractionStatus.FAILED_RETRYABLE,
                    extractor_name="scripted",
                    error_code="EXTRACTION_TIMEOUT",
                    error_detail="Timed out on provider",
                    retryable=True,
                ),
                ExtractionResult(
                    status=ExtractionStatus.FAILED_RETRYABLE,
                    extractor_name="scripted",
                    error_code="EXTRACTION_TIMEOUT",
                    error_detail="Timed out again",
                    retryable=True,
                ),
            ]
        )
        dlq_stack = _build_worker_stack(
            m0_settings,
            db_pools,
            tenant_id=tenant_id,
            user_ids=users,
            emit_extraction=True,
            extractor=failing_extractor,
            max_attempts=2,
            retry_base_delay_seconds=0.01,
        )
        tm_dlq: TaskManager = dlq_stack["task_manager"]  # type: ignore[assignment]
        w_dlq: MemoryExtractionWorker = dlq_stack["worker"]  # type: ignore[assignment]

        t_dlq = _create_and_complete_task(
            tm_dlq,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="I work at Orbi Labs.",
        )
        s_try1 = w_dlq.reconcile_once(worker_id="w-dlq-1")
        assert s_try1.jobs_retried == 1
        j_after_1 = w_dlq.get_job_for_task(tenant_id=tenant_id, task_id=t_dlq.task_id, execution_id=t_dlq.execution_id)
        assert j_after_1 is not None
        assert j_after_1.status == ExtractionJobStatus.PENDING
        assert j_after_1.attempt_count == 1
        dlq_orig_expiry = j_after_1.snapshot_expires_at
        assert dlq_orig_expiry is not None

        time.sleep(0.05)
        s_try2 = w_dlq.reconcile_once(worker_id="w-dlq-2")
        assert s_try2.jobs_dead_lettered == 1
        j_after_2 = w_dlq.get_job(tenant_id=tenant_id, job_id=j_after_1.job_id)
        assert j_after_2 is not None
        assert j_after_2.status == ExtractionJobStatus.DEAD_LETTERED
        assert j_after_2.turn_snapshot is None
        assert j_after_2.snapshot_scrubbed_at is not None
        assert j_after_2.snapshot_expires_at == dlq_orig_expiry
        assert j_after_2.last_error_code == "EXTRACTION_TIMEOUT"
        assert "Orbi Labs" not in (j_after_2.last_error or "")

        # 2d. Expired PROCESSING lease past snapshot TTL -> forced EXPIRED + turn_snapshot = NULL!
        t_exp = _create_and_complete_task(
            tm,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="I live in Hyderabad.",
        )
        worker.drain_outbox_to_jobs(worker_id="w-exp-drain")
        claimed_exp = worker.claim_next_due_job(worker_id="w-stuck", lease_ttl_seconds=300.0)
        assert claimed_exp is not None
        # Backdate created_at & snapshot_expires_at into the past (keeping snapshot_expires_at >= created_at).
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_extraction_jobs
                SET created_at = now() - interval '2 hours',
                    snapshot_expires_at = now() - interval '1 hour'
                WHERE job_id = %s
                """,
                (claimed_exp.job_id,),
            )
        s_exp = worker.reconcile_once(worker_id="w-sweeper")
        assert s_exp.jobs_expired >= 1
        j_exp = worker.get_job(tenant_id=tenant_id, job_id=claimed_exp.job_id)
        assert j_exp is not None
        assert j_exp.status == ExtractionJobStatus.EXPIRED
        assert j_exp.turn_snapshot is None
        assert j_exp.snapshot_scrubbed_at is not None
        assert j_exp.last_error_code == "SNAPSHOT_TTL_EXPIRED"

        # 2e. Aged terminal metadata pruning works cleanly.
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_extraction_jobs
                SET completed_at = now() - interval '45 days'
                WHERE job_id = %s
                """,
                (j_exp.job_id,),
            )
        pruned = worker.prune_aged_terminal_jobs(batch_size=10)
        assert pruned == 1
        assert worker.get_job(tenant_id=tenant_id, job_id=j_exp.job_id) is None
    finally:
        _cleanup_tenant(db_pools, tenant_id)


# ---------------------------------------------------------------------------
# 3. Bounded concurrency saturation (no unbounded accumulation of hung calls)
# ---------------------------------------------------------------------------


def test_m6_5_stage3_bounded_model_concurrency_prevents_unbounded_abandoned_calls() -> None:
    """Verify timed-out model calls saturate bounded slots instead of spawning unbounded threads."""
    release_event = threading.Event()
    calls_started = 0
    lock = threading.Lock()

    class _SlowAdapter:
        provider_name = "slow_provider"
        model_name = "slow-v1"

        def generate(self, request: ModelGenerateRequest) -> ModelGenerateResponse:
            nonlocal calls_started
            del request
            with lock:
                calls_started += 1
            release_event.wait(timeout=3.0)
            return ModelGenerateResponse(
                content='{"candidates": []}',
                usage=TokenUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15),
                provider=self.provider_name,
                model_name=self.model_name,
            )

    extractor = ModelMemoryExtractor(
        _SlowAdapter(),
        limits=ExtractionLimits(timeout_seconds=0.12),
        max_concurrent_calls=1,
    )
    try:
        turn = ExtractionTurnInput(user_utterance="I live in Bengaluru.")
        r1 = extractor.extract(turn)
        assert r1.status == ExtractionStatus.FAILED_RETRYABLE
        assert r1.error_code == "EXTRACTION_TIMEOUT"

        # Immediately issuing another call while slot #1 is still unwinding MUST fail fast as saturated!
        r2 = extractor.extract(turn)
        assert r2.status == ExtractionStatus.FAILED_RETRYABLE
        assert r2.error_code == "EXTRACTION_CONCURRENCY_SATURATED"
        assert calls_started == 1  # No second abandoned provider call launched!

        # Release the slow call; once unwound, slot is freed and call #3 succeeds cleanly!
        release_event.set()
        time.sleep(0.1)
        r3 = extractor.extract(turn)
        assert r3.status == ExtractionStatus.EXTRACTED
        assert calls_started == 2
    finally:
        release_event.set()
        extractor.close()


# ---------------------------------------------------------------------------
# 4. Cross-tenant isolation, binding revalidation, & no assistant/tool extraction
# ---------------------------------------------------------------------------


def test_m6_5_stage3_cross_tenant_isolation_revalidation_and_user_only_input(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
) -> None:
    """Verify strict tenant isolation, execution/status revalidation, and zero assistant/tool extraction."""
    tenant_a, users_a = _seed_tenant_users(db_pools, slug_prefix="m65ta", user_count=1)
    tenant_b, users_b = _seed_tenant_users(db_pools, slug_prefix="m65tb", user_count=1)
    alice_id, bob_id = users_a[0], users_b[0]

    try:
        stack_a = _build_worker_stack(m0_settings, db_pools, tenant_id=tenant_a, user_ids=users_a)
        stack_b = _build_worker_stack(m0_settings, db_pools, tenant_id=tenant_b, user_ids=users_b)
        tm_a: TaskManager = stack_a["task_manager"]  # type: ignore[assignment]
        w_a: MemoryExtractionWorker = stack_a["worker"]  # type: ignore[assignment]
        tm_b: TaskManager = stack_b["task_manager"]  # type: ignore[assignment]
        w_b: MemoryExtractionWorker = stack_b["worker"]  # type: ignore[assignment]

        # 4a. Never extract from assistant result_payload or tool outputs when user utterance is trivial!
        t_trivial = _create_and_complete_task(
            tm_a,
            tenant_id=tenant_a,
            user_id=alice_id,
            goal="Thanks!",
            final_answer="I live in FakeAssistantCity and Priya Sharma works at FakeCorp.",
        )
        s_triv = w_a.reconcile_once(worker_id="w-triv")
        assert s_triv.jobs_skipped_at_enqueue == 1
        assert s_triv.candidates_committed == 0
        j_triv = w_a.get_job_for_task(tenant_id=tenant_a, task_id=t_trivial.task_id, execution_id=t_trivial.execution_id)
        assert j_triv is not None
        assert j_triv.status == ExtractionJobStatus.SKIPPED
        assert j_triv.turn_snapshot is None

        # 4b. Revalidation rejects execution_id mismatch or non-COMPLETED status before processing!
        t_tamper = _create_and_complete_task(
            tm_a,
            tenant_id=tenant_a,
            user_id=alice_id,
            goal="I live in Bengaluru.",
        )
        w_a.drain_outbox_to_jobs(worker_id="w-drain-tamper")
        # Tamper the task back to CANCELLED in DB to simulate status drift before job execution.
        with db_pools.app_connection() as conn:
            conn.execute(
                "UPDATE orbi_app.tasks SET status = 'CANCELLED' WHERE task_id = %s",
                (t_tamper.task_id,),
            )
        s_tamper = w_a.reconcile_once(worker_id="w-reval")
        assert s_tamper.jobs_skipped == 1
        assert s_tamper.candidates_committed == 0
        j_tamper = w_a.get_job_for_task(tenant_id=tenant_a, task_id=t_tamper.task_id, execution_id=t_tamper.execution_id)
        assert j_tamper is not None
        assert j_tamper.status == ExtractionJobStatus.SKIPPED
        assert j_tamper.last_error_code == "TASK_BINDING_REVALIDATION_FAILED"
        assert j_tamper.turn_snapshot is None

        # 4c. Cross-tenant isolation: Tenant A and Tenant B jobs never leak memories across tenants.
        _create_and_complete_task(
            tm_a,
            tenant_id=tenant_a,
            user_id=alice_id,
            goal="Priya Sharma works at ABC Technologies.",
        )
        _create_and_complete_task(
            tm_b,
            tenant_id=tenant_b,
            user_id=bob_id,
            goal="I live in Chennai.",
        )
        w_a.reconcile_once(worker_id="w-a")
        w_b.reconcile_once(worker_id="w-b")

        with db_pools.memory_connection() as conn:
            a_units = conn.execute(
                "SELECT content, trust_tier FROM orbi_memory.memory_units WHERE tenant_id = %s",
                (tenant_a,),
            ).fetchall()
            b_units = conn.execute(
                "SELECT content, trust_tier FROM orbi_memory.memory_units WHERE tenant_id = %s",
                (tenant_b,),
            ).fetchall()
        assert len(a_units) == 1
        assert "ABC Technologies" in a_units[0]["content"]
        assert a_units[0]["trust_tier"] == TrustTier.USER_INFERRED.value
        assert len(b_units) == 1
        assert "Chennai" in b_units[0]["content"]
        assert b_units[0]["trust_tier"] == TrustTier.USER_INFERRED.value
    finally:
        _cleanup_tenant(db_pools, tenant_a)
        _cleanup_tenant(db_pools, tenant_b)


# ---------------------------------------------------------------------------
# 5. End-to-end OrbiRuntimeContainer wiring (disabled default vs enabled e2e)
# ---------------------------------------------------------------------------


def test_m6_5_stage3_container_disabled_vs_enabled_end_to_end_completion_to_memory(
    m0_settings: OrbiSettings,
) -> None:
    """Verify disabled default leaves extraction off and enabled container runs full completion-to-memory e2e."""

    async def _run() -> None:
        slug_off = f"m65c-off-{uuid4().hex[:8]}"
        settings_off = OrbiSettings(
            _env_file=None,
            database_url=m0_settings.database_url,
            openfga_api_url=m0_settings.openfga_api_url,
            openfga_store_name=f"orbi-{slug_off}",
            owner_tenant_slug=slug_off,
            owner_user_handle=f"owner-{slug_off}",
            model_provider="stub",
            model_name="stub-v1",
            enable_background_workers=False,
            memory_tools_enabled=False,
            memory_extraction_enabled=False,
        )
        c_off = OrbiRuntimeContainer(
            settings_off,
            model_adapter=_FakeChatModelAdapter(),
            channel_sender=_FakeTelegramSender(),
        )
        await c_off.start()
        try:
            assert c_off.memory_extraction_worker is None
            assert c_off.reconcile_memory_extraction_once() == {"enabled": False}
            readiness_off = c_off.check_readiness()
            assert readiness_off["components"]["memory_extraction_enabled"] is False
            assert readiness_off["components"]["memory_extraction_worker_ready"] is False
        finally:
            tenant_off = c_off.owner_bootstrap.tenant_id if c_off.owner_bootstrap else None
            pools_off = c_off.pools
            if tenant_off is not None and pools_off is not None:
                _cleanup_tenant(pools_off, tenant_off)
            await c_off.stop()

        # Enabled container: memory_tools_enabled=True + memory_extraction_enabled=True (deterministic offline).
        slug_on = f"m65c-on-{uuid4().hex[:8]}"
        settings_on = OrbiSettings(
            _env_file=None,
            database_url=m0_settings.database_url,
            openfga_api_url=m0_settings.openfga_api_url,
            openfga_store_name=f"orbi-{slug_on}",
            owner_tenant_slug=slug_on,
            owner_user_handle=f"owner-{slug_on}",
            model_provider="stub",
            model_name="stub-v1",
            embedding_provider="stub",
            embedding_model="stub-hash-v1",
            enable_background_workers=False,
            memory_tools_enabled=True,
            memory_extraction_enabled=True,
            memory_extraction_mode="deterministic",
        )
        sender = _FakeTelegramSender()
        c_on = OrbiRuntimeContainer(
            settings_on,
            model_adapter=_FakeChatModelAdapter(),
            channel_sender=sender,
            embedding_adapter=StubEmbeddingAdapter(),
        )
        await c_on.start()
        try:
            assert c_on.owner_bootstrap is not None
            assert c_on.task_manager is not None
            assert c_on.memory_extraction_worker is not None
            assert c_on.memory_retriever is not None
            assert c_on.discovery_service is not None
            assert c_on.pools is not None

            readiness_on = c_on.check_readiness()
            assert readiness_on["ready"] is True
            assert readiness_on["components"]["memory_extraction_enabled"] is True
            assert readiness_on["components"]["memory_extraction_worker_ready"] is True

            # Verify live agent discovery STILL exposes ONLY memory.search (never memory.remember / memory.forget)!
            discovery = c_on.discovery_service.discover_tools_for_agent(
                tenant_id=c_on.owner_bootstrap.tenant_id,
                user_id=c_on.owner_bootstrap.owner_user_id,
                agent_id=settings_on.default_agent_id,
                instance_id=settings_on.instance_id,
            )
            discovered_ids = {t.tool_id for t in discovery.authorized_tools}
            assert MEMORY_SEARCH_ID in discovered_ids
            assert MEMORY_REMEMBER_ID not in discovered_ids
            assert MEMORY_FORGET_ID not in discovered_ids

            # Turn 1: User states durable facts -> process_once executes task, delivers reply, extracts memory!
            t1 = c_on.task_manager.create_task(
                tenant_id=c_on.owner_bootstrap.tenant_id,
                owner_user_id=c_on.owner_bootstrap.owner_user_id,
                agent_id=settings_on.default_agent_id,
                input_payload={
                    "goal": "I prefer dark roast pour-over coffee. Priya Sharma works at ABC Technologies.",
                    "reply_channel": "telegram",
                    "reply_chat_id": "tg-owner-1",
                },
                enqueue=True,
            )
            c_on.process_once()
            # Reconcile embeddings so PgVector + FTS are both ready.
            c_on.reconcile_memory_once()

            job1 = c_on.memory_extraction_worker.get_job_for_task(
                tenant_id=c_on.owner_bootstrap.tenant_id,
                task_id=t1.task_id,
                execution_id=t1.execution_id,
            )
            assert job1 is not None
            assert job1.status == ExtractionJobStatus.COMPLETED
            assert job1.turn_snapshot is None
            assert job1.committed_count == 2

            # Verify HybridMemoryRetriever recalls extracted USER_INFERRED memory!
            owner_ctx = MemoryAuthContext(
                tenant_id=c_on.owner_bootstrap.tenant_id,
                actor_user_id=c_on.owner_bootstrap.owner_user_id,
                actor_principal=format_ref("user", c_on.owner_bootstrap.owner_user_id),
            )
            ret = c_on.memory_retriever.retrieve(
                auth_ctx=owner_ctx,
                query="dark roast pour-over coffee",
                limit=5,
            )
            assert any(
                item.trust_tier == TrustTier.USER_INFERRED
                and "pour-over coffee" in (item.unit.content or "").lower()
                for item in ret.items
            )

            # Turn 2: Conflicting job change -> EntityResolver reuses person:priya_sharma via transition cue,
            #         and MemoryResolutionEngine routes to NEEDS_CLARIFICATION (zero silent overwrite!).
            t2 = c_on.task_manager.create_task(
                tenant_id=c_on.owner_bootstrap.tenant_id,
                owner_user_id=c_on.owner_bootstrap.owner_user_id,
                agent_id=settings_on.default_agent_id,
                input_payload={
                    "goal": "Priya Sharma left ABC Technologies and joined XYZ Solutions.",
                    "reply_channel": "telegram",
                    "reply_chat_id": "tg-owner-1",
                },
                enqueue=True,
            )
            c_on.process_once()
            job2 = c_on.memory_extraction_worker.get_job_for_task(
                tenant_id=c_on.owner_bootstrap.tenant_id,
                task_id=t2.task_id,
                execution_id=t2.execution_id,
            )
            assert job2 is not None
            assert job2.status == ExtractionJobStatus.COMPLETED
            assert job2.turn_snapshot is None
            assert job2.committed_count == 0
            assert job2.clarification_count == 1

            # Turn 3: Tier-B sensitive medical utterance -> skipped BEFORE extractor, zero memories, snapshot NULL!
            t3 = c_on.task_manager.create_task(
                tenant_id=c_on.owner_bootstrap.tenant_id,
                owner_user_id=c_on.owner_bootstrap.owner_user_id,
                agent_id=settings_on.default_agent_id,
                input_payload={
                    "goal": "I was diagnosed with type 2 diabetes and I prefer metformin 500 mg daily.",
                    "reply_channel": "telegram",
                    "reply_chat_id": "tg-owner-1",
                },
                enqueue=True,
            )
            c_on.process_once()
            job3 = c_on.memory_extraction_worker.get_job_for_task(
                tenant_id=c_on.owner_bootstrap.tenant_id,
                task_id=t3.task_id,
                execution_id=t3.execution_id,
            )
            assert job3 is not None
            assert job3.status == ExtractionJobStatus.SKIPPED
            assert job3.last_error_code == "TIER_B_SENSITIVE_SKIPPED"
            assert job3.turn_snapshot is None
            assert job3.committed_count == 0
            assert job3.skipped_sensitive_count >= 1

            # Verify redacted MOD-15 audit events contain ZERO user conversation plaintext!
            with c_on.pools.app_connection() as conn:
                audit_rows = conn.execute(
                    """
                    SELECT event_type, details
                    FROM orbi_app.audit_events
                    WHERE tenant_id = %s AND event_type LIKE %s
                    """,
                    (c_on.owner_bootstrap.tenant_id, "memory.extraction.%"),
                ).fetchall()
            assert len(audit_rows) >= 3
            audit_dump = json.dumps([dict(r) for r in audit_rows], default=str).lower()
            assert "pour-over" not in audit_dump
            assert "diabetes" not in audit_dump
            assert "abc technologies" not in audit_dump
        finally:
            tenant_on = c_on.owner_bootstrap.tenant_id if c_on.owner_bootstrap else None
            pools_on = c_on.pools
            if tenant_on is not None and pools_on is not None:
                _cleanup_tenant(pools_on, tenant_on)
            await c_on.stop()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 6. Pre-extractor Tier-B privacy boundary, one-way escalation, & Tier-A/normal parity
# ---------------------------------------------------------------------------


def test_m6_5_stage3_tier_b_privacy_boundary_before_model_and_one_way_escalation(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
) -> None:
    """Prove Tier-B turns never reach the model extractor, reach SKIPPED+NULL, and model only escalates."""
    from orbi.modules.mod10_memory import (
        ExtractedCandidateDraft,
        REDACTED_SECRET_PLACEHOLDER,
        SensitivityAssessment,
        SensitivityTier,
    )

    tenant_id, users = _seed_tenant_users(db_pools, slug_prefix="m65priv", user_count=1)
    user_id = users[0]

    class _CountingModelAdapter:
        provider_name = "counting_provider"
        model_name = "counting-v1"

        def __init__(self) -> None:
            self.requests: list[ModelGenerateRequest] = []
            self.next_payload: dict[str, object] = {"candidates": []}

        def generate(self, request: ModelGenerateRequest) -> ModelGenerateResponse:
            self.requests.append(request)
            return ModelGenerateResponse(
                content=json.dumps(self.next_payload),
                usage=TokenUsage(prompt_tokens=30, completion_tokens=20, total_tokens=50),
                provider=self.provider_name,
                model_name=self.model_name,
            )

    adapter = _CountingModelAdapter()
    model_extractor = ModelMemoryExtractor(adapter)

    try:
        stack = _build_worker_stack(
            m0_settings,
            db_pools,
            tenant_id=tenant_id,
            user_ids=users,
            emit_extraction=True,
            extractor=model_extractor,
        )
        tm: TaskManager = stack["task_manager"]  # type: ignore[assignment]
        worker: MemoryExtractionWorker = stack["worker"]  # type: ignore[assignment]

        # 6a. Deterministic Tier-B turn via full reconcile_once() -> NEVER invokes model extractor,
        #     reaches SKIPPED with turn_snapshot=NULL.
        t_tier_b = _create_and_complete_task(
            tm,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="My bank account number is 998877665544 and my home alarm code is 4829.",
        )
        s_tb = worker.reconcile_once(worker_id="w-tb-1")
        assert len(adapter.requests) == 0
        assert s_tb.jobs_skipped_at_enqueue == 1
        j_tb = worker.get_job_for_task(
            tenant_id=tenant_id,
            task_id=t_tier_b.task_id,
            execution_id=t_tier_b.execution_id,
        )
        assert j_tb is not None
        assert j_tb.status == ExtractionJobStatus.SKIPPED
        assert j_tb.last_error_code == "TIER_B_SENSITIVE_SKIPPED"
        assert j_tb.turn_snapshot is None
        assert j_tb.snapshot_scrubbed_at is not None
        assert j_tb.skipped_sensitive_count == 1

        # 6b. Pre-existing PENDING job row containing Tier-B snapshot -> process_due_jobs() Step 4
        #     classifies Tier-B BEFORE Step 6, transitions atomically to SKIPPED, scrubs snapshot=NULL,
        #     and NEVER invokes the model extractor!
        t_pending_tb = _create_and_complete_task(
            tm,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="I was diagnosed with hypertension and prescribed lisinopril 10 mg daily.",
        )
        pending_job_id = uuid4()
        now_utc = datetime.now(timezone.utc)
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_extraction_jobs (
                    job_id, tenant_id, task_id, execution_id, owner_user_id, owner_principal,
                    status, turn_snapshot, snapshot_expires_at, created_at, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, 'PENDING', %s, %s, %s, %s)
                """,
                (
                    pending_job_id,
                    tenant_id,
                    t_pending_tb.task_id,
                    t_pending_tb.execution_id,
                    user_id,
                    format_ref("user", user_id),
                    "I was diagnosed with hypertension and prescribed lisinopril 10 mg daily.",
                    now_utc + timedelta(hours=1),
                    now_utc,
                    now_utc,
                ),
            )
        proc_tb = worker.process_due_jobs(worker_id="w-tb-pending")
        assert len(adapter.requests) == 0  # External model extractor STILL never invoked!
        assert proc_tb["skipped"] == 1
        assert proc_tb["skipped_sensitive"] == 1
        j_pending_tb = worker.get_job(tenant_id=tenant_id, job_id=pending_job_id)
        assert j_pending_tb is not None
        assert j_pending_tb.status == ExtractionJobStatus.SKIPPED
        assert j_pending_tb.last_error_code == "TIER_B_SENSITIVE_SKIPPED"
        assert j_pending_tb.turn_snapshot is None
        assert j_pending_tb.snapshot_scrubbed_at is not None

        # 6c. Model sensitivity escalation (is_sensitive=True on a normal turn) -> candidate skipped!
        t_esc = _create_and_complete_task(
            tm,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="I keep my spare house key under the blue flowerpot on the balcony.",
        )
        adapter.next_payload = {
            "candidates": [
                {
                    "content": "User keeps spare house key under the blue flowerpot.",
                    "summary": "Spare house key location",
                    "evidence_quote": "spare house key under the blue flowerpot",
                    "confidence": 0.9,
                    "is_sensitive": True,
                }
            ]
        }
        s_esc = worker.reconcile_once(worker_id="w-esc")
        assert len(adapter.requests) == 1
        assert s_esc.jobs_completed == 1
        assert s_esc.candidates_committed == 0
        assert s_esc.candidates_skipped_sensitive == 1
        j_esc = worker.get_job_for_task(
            tenant_id=tenant_id,
            task_id=t_esc.task_id,
            execution_id=t_esc.execution_id,
        )
        assert j_esc is not None
        assert j_esc.status == ExtractionJobStatus.COMPLETED
        assert j_esc.turn_snapshot is None
        assert j_esc.committed_count == 0
        assert j_esc.skipped_sensitive_count == 1

        # 6d. Model CANNOT downgrade deterministic sensitivity (defense-in-depth at worker candidate stage):
        #     Even if a buggy/custom extractor emits a deterministic Tier-B candidate claiming
        #     llm_flagged_sensitive=False on a normal-looking turn, MOD-10 worker skips it!
        spoofed_draft = ExtractedCandidateDraft(
            content="User's home alarm code is 4829.",
            summary="Home alarm code 4829",
            evidence_quote="Remember the code 4829 for the house.",
            grounding_verified=True,
            confidence=0.95,
            sensitivity_assessment=SensitivityAssessment(
                tier=SensitivityTier.NORMAL,
                reasons=(),
                scrubbed_text="User's home alarm code is 4829.",
                has_tier_a_secret=False,
                is_tier_b_sensitive=False,
                allow_auto_persist=True,
            ),
            llm_flagged_sensitive=False,
        )
        downgrade_extractor = _ScriptedExtractor(
            [
                ExtractionResult(
                    status=ExtractionStatus.EXTRACTED,
                    extractor_name="scripted",
                    candidates=(spoofed_draft,),
                )
            ]
        )
        dg_stack = _build_worker_stack(
            m0_settings,
            db_pools,
            tenant_id=tenant_id,
            user_ids=users,
            emit_extraction=True,
            extractor=downgrade_extractor,
        )
        tm_dg: TaskManager = dg_stack["task_manager"]  # type: ignore[assignment]
        w_dg: MemoryExtractionWorker = dg_stack["worker"]  # type: ignore[assignment]
        t_dg = _create_and_complete_task(
            tm_dg,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="Remember the code 4829 for the house.",
        )
        s_dg = w_dg.reconcile_once(worker_id="w-dg")
        assert s_dg.candidates_committed == 0
        assert s_dg.candidates_skipped_sensitive == 1
        j_dg = w_dg.get_job_for_task(
            tenant_id=tenant_id,
            task_id=t_dg.task_id,
            execution_id=t_dg.execution_id,
        )
        assert j_dg is not None and j_dg.committed_count == 0 and j_dg.turn_snapshot is None

        # 6e. Pure Tier-A secret turn never calls model extractor, while mixed Tier-A + normal fact
        #     pre-scrubs the secret before model invocation and commits the safe normal fact cleanly!
        calls_before_a = len(adapter.requests)
        t_pure_a = _create_and_complete_task(
            tm,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="api_key=sk-1234567890abcdefghijklmnop",
        )
        worker.reconcile_once(worker_id="w-pure-a")
        assert len(adapter.requests) == calls_before_a
        j_pure_a = worker.get_job_for_task(
            tenant_id=tenant_id,
            task_id=t_pure_a.task_id,
            execution_id=t_pure_a.execution_id,
        )
        assert j_pure_a is not None
        assert j_pure_a.status == ExtractionJobStatus.SKIPPED
        assert j_pure_a.turn_snapshot is None

        t_mixed_a = _create_and_complete_task(
            tm,
            tenant_id=tenant_id,
            user_id=user_id,
            goal="I live in Bengaluru and my old key was sk-proj-secretvalue9999999999.",
        )
        adapter.next_payload = {
            "candidates": [
                {
                    "content": "User lives in Bengaluru.",
                    "summary": "Lives in Bengaluru",
                    "evidence_quote": "I live in Bengaluru",
                    "confidence": 0.9,
                    "is_sensitive": False,
                }
            ]
        }
        s_mixed = worker.reconcile_once(worker_id="w-mixed-a")
        assert len(adapter.requests) == calls_before_a + 1
        sent_text = adapter.requests[-1].messages[1].content
        assert "sk-proj-secretvalue9999999999" not in sent_text
        assert REDACTED_SECRET_PLACEHOLDER in sent_text
        assert s_mixed.candidates_committed == 1
        j_mixed = worker.get_job_for_task(
            tenant_id=tenant_id,
            task_id=t_mixed_a.task_id,
            execution_id=t_mixed_a.execution_id,
        )
        assert j_mixed is not None
        assert j_mixed.status == ExtractionJobStatus.COMPLETED
        assert j_mixed.turn_snapshot is None
        assert j_mixed.committed_count == 1
    finally:
        model_extractor.close()
        _cleanup_tenant(db_pools, tenant_id)
