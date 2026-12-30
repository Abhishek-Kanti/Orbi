"""M6.7 Stage 2 acceptance & concurrency test suite: Outbox Reliability & Versioned Runtime Semantics.

Covers every acceptance criterion in the approved M6.7 Stage 2 v9 specification (§4.1–§4.6):
- §4.1: Deterministic P1–P4 precedence, P1 vs P2 collisions, concurrent cancel race during TX 2,
        P3 reclaim ahead of P4, same-worker reclaim with fresh lease_token, crash-after-claim
        poison pill, crash-after-external-I/O idempotent convergence, zero stranded PROCESSING rows.
- §4.2: Stale ACL/Embedding/Deletion worker fencing, R1 COMPLETED protection, multi-thread
        canonical lock-order concurrency with zero DeadlockDetected (40P01).
- §4.3: OpenFGA exhaustive fail-closed pagination, per-write monotonic lease-deadline guard,
        <=5.0s write timeout bound, active ACL lease quiescing without burning deletion attempts,
        post-COMPLETED zombie tuple repair + MOD-15 audit + readiness count, fair hygiene scheduling.
- §4.4: source_version propagation across all 7 producer paths, shared single-retirement semantics,
        standalone curator-authorized retire_memory_unit_belief, zero legacy METADATA_UPDATE/RETIRE_BELIEF.
- §4.5: Deletion v_del freeze, complete 5-source generation inventory, Mechanism A vs Mechanism B,
        all 22 deletion-barrier tests including multi-connection PostgreSQL concurrency (Tests 17 & 18),
        3-category fail-closed audit classifier (Tests 19 & 20), 19-digit pre-int() BIGINT validation
        (Test 21), and conservative direct generation-span limit & non-inference (Test 22).
- §4.6: Guarded terminal outbox retention pruning including generation-specific & NULL-gen protection.
"""

from __future__ import annotations

import asyncio
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import httpx
import psycopg
import pytest
from psycopg.types.json import Jsonb
from pydantic import ValidationError

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    OpenFGAError,
    TupleKey,
    format_ref,
)
from orbi.modules.mod10_memory import (
    DeletionState,
    EmbeddingSyncState,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    LeaseBudgetExceededError,
    MemoryAuthContext,
    MemoryAuthorizationError,
    MemoryCandidateInput,
    MemoryDeletionDerivedTargetPendingError,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    MemoryResolutionError,
    OpenFGAHygieneState,
    ResolutionOutcome,
    StubEmbeddingAdapter,
    SyncState,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod10_memory.store import (
    _DIRECT_GENERATION_SPAN_LIMIT,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService


# ---------------------------------------------------------------------------
# Hermetic test helpers & cleanup
# ---------------------------------------------------------------------------


class _Stage2TestEnv:
    """Tracks created tenants, targets, and synthetic projection audits for hermetic cleanup."""

    def __init__(self, db_pools: DatabasePools) -> None:
        self.db_pools = db_pools
        self.tenant_ids: list[UUID] = []
        self.tenant_user_roles: list[tuple[UUID, UUID, str]] = []
        self.projection_names: set[str] = set()
        self.synthetic_audit_ids: set[UUID] = set()
        self.clients: list[OpenFGAClient] = []

    def track_projection(self, name: str) -> str:
        self.projection_names.add(name)
        return name

    def insert_projection_audit(
        self,
        *,
        event_type: str,
        actor: str = "operator:stage2_test",
        outcome: str = "SUCCESS",
        details: dict[str, Any],
        tenant_id: UUID | None = None,
        created_at: datetime | None = None,
    ) -> UUID:
        aid = uuid4()
        self.synthetic_audit_ids.add(aid)
        with self.db_pools.app_connection() as conn:
            if created_at is None:
                conn.execute(
                    """
                    INSERT INTO orbi_app.audit_events (
                        audit_event_id, tenant_id, correlation_id, event_type, actor, outcome, details
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    (aid, tenant_id, uuid4(), event_type, actor, outcome, Jsonb(details)),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO orbi_app.audit_events (
                        audit_event_id, tenant_id, correlation_id, event_type, actor, outcome, details, created_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (aid, tenant_id, uuid4(), event_type, actor, outcome, Jsonb(details), created_at),
                )
        return aid

    def seed_tenant_users(
        self,
        *,
        slug_prefix: str = "m67s2",
        roles: tuple[str, ...] = ("OWNER",),
    ) -> tuple[UUID, list[UUID]]:
        tenant_id = uuid4()
        user_ids = [uuid4() for _ in roles]
        self.tenant_ids.append(tenant_id)
        with self.db_pools.app_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
                VALUES (%s, %s, %s, 'HOUSEHOLD')
                """,
                (tenant_id, f"{slug_prefix}-{tenant_id.hex[:8]}", f"Household {slug_prefix}"),
            )
            for idx, (uid, role) in enumerate(zip(user_ids, roles, strict=True)):
                conn.execute(
                    """
                    INSERT INTO orbi_app.users (user_id, handle, display_name)
                    VALUES (%s, %s, %s)
                    """,
                    (uid, f"{slug_prefix}-u{idx}-{uid.hex[:6]}", f"User {idx}"),
                )
                conn.execute(
                    """
                    INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
                    VALUES (%s, %s, %s)
                    """,
                    (tenant_id, uid, role),
                )
                self.tenant_user_roles.append((tenant_id, uid, role))
        return tenant_id, user_ids

    def make_store(
        self,
        m0_settings: OrbiSettings,
        *,
        embedding_adapter: Any = None,
        openfga_acl_write_timeout_seconds: float = 5.0,
        direct_generation_span_limit: int = _DIRECT_GENERATION_SPAN_LIMIT,
        monotonic_clock: Any = None,
    ) -> tuple[OpenFGAClient, AuthorizationService, AuditService, MemoryFoundationStore]:
        audit = AuditService(self.db_pools)
        client = OpenFGAClient(
            m0_settings.openfga_api_url,
            timeout_seconds=m0_settings.openfga_timeout_seconds,
        )
        self.clients.append(client)
        authz = AuthorizationService(
            self.db_pools,
            client,
            store_name=f"orbi-m67-s2-{uuid4().hex[:8]}",
            audit_service=audit,
        )
        authz.bootstrap(actor="system:m67_s2_test")
        if self.tenant_user_roles:
            authz.update_policy_tuples(
                writes=[
                    TupleKey(
                        user=format_ref("user", uid),
                        relation="admin" if role.upper() == "OWNER" else "member",
                        object=format_ref("tenant", tid),
                    )
                    for tid, uid, role in self.tenant_user_roles
                ]
            )
        store = MemoryFoundationStore(
            self.db_pools,
            authz_service=authz,
            audit_service=audit,
            embedding_adapter=embedding_adapter,
            openfga_acl_write_timeout_seconds=openfga_acl_write_timeout_seconds,
            direct_generation_span_limit=direct_generation_span_limit,
            monotonic_clock=monotonic_clock,
        )
        return client, authz, audit, store

    def register_target(
        self,
        *,
        projection_name: str,
        status: str = "ACTIVE",
        active_generation_id: int = 1,
        serving_generation_id: int | None = 1,
        decommissioned_at: datetime | None = None,
        decommission_proof: str | None = None,
        decommission_reason: str | None = None,
        last_verified_at: datetime | None = None,
        last_drift_count: int = 0,
        created_at: datetime | None = None,
    ) -> str:
        self.track_projection(projection_name)
        with self.db_pools.memory_connection() as conn:
            if created_at is None:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_projection_targets (
                        projection_name, projection_kind, backend_type, status,
                        active_generation_id, serving_generation_id,
                        decommissioned_at, decommission_proof, decommission_reason,
                        last_verified_at, last_drift_count
                    )
                    VALUES (%s, 'DERIVED_GRAPH', 'IN_MEMORY_TEST', %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        projection_name,
                        status,
                        active_generation_id,
                        serving_generation_id,
                        decommissioned_at,
                        decommission_proof,
                        decommission_reason,
                        last_verified_at,
                        last_drift_count,
                    ),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_projection_targets (
                        projection_name, projection_kind, backend_type, status,
                        active_generation_id, serving_generation_id,
                        decommissioned_at, decommission_proof, decommission_reason,
                        last_verified_at, last_drift_count, created_at
                    )
                    VALUES (%s, 'DERIVED_GRAPH', 'IN_MEMORY_TEST', %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        projection_name,
                        status,
                        active_generation_id,
                        serving_generation_id,
                        decommissioned_at,
                        decommission_proof,
                        decommission_reason,
                        last_verified_at,
                        last_drift_count,
                        created_at,
                    ),
                )
        return projection_name

    def cleanup(self) -> None:
        for client in self.clients:
            try:
                client.close()
            except Exception:
                pass
        with self.db_pools.memory_connection() as conn:
            for tid in self.tenant_ids:
                conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_edges WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_entities WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_sync_processed_events WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_deletion_requests WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_resolution_candidates WHERE tenant_id = %s", (tid,))
                conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tid,))
            for pname in self.projection_names:
                conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_projection_builds WHERE projection_name = %s", (pname,))
                conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (pname,))
        if self.synthetic_audit_ids or self.projection_names:
            with self.db_pools.app_connection() as conn:
                # Transaction-scoped replica mode ONLY for hermetic teardown of this test's
                # synthetic memory.projection.% rows so subsequent tests stay isolated.
                conn.execute("SET LOCAL session_replication_role = 'replica'")
                if self.synthetic_audit_ids:
                    conn.execute(
                        "DELETE FROM orbi_app.audit_events WHERE audit_event_id = ANY(%s)",
                        (list(self.synthetic_audit_ids),),
                    )
                if self.projection_names:
                    conn.execute(
                        """
                        DELETE FROM orbi_app.audit_events
                        WHERE event_type LIKE 'memory.projection.%%'
                          AND details ->> 'projection_name' = ANY(%s)
                        """,
                        (list(self.projection_names),),
                    )


@pytest.fixture()
def s2_env(db_pools: DatabasePools):
    env = _Stage2TestEnv(db_pools)
    try:
        yield env
    finally:
        env.cleanup()


def _create_unit_with_ctx(
    store: MemoryFoundationStore,
    *,
    tenant_id: UUID,
    user_id: UUID,
    content: str,
    entities: tuple[GraphEntityAssertionInput, ...] = (),
) -> tuple[Any, MemoryAuthContext]:
    unit = store.create_memory_unit(
        tenant_id=tenant_id,
        created_by_user_id=user_id,
        content=content,
        graph_entities=entities,
    )
    ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal=format_ref("user", user_id),
    )
    return unit, ctx


# ---------------------------------------------------------------------------
# §4.1 Deterministic P1–P4 Precedence, Reclaim, Same-Worker Reclaim, Poison Pill
# ---------------------------------------------------------------------------


def test_m6_7_s2_p1_vs_p2_precedence_collision_and_concurrent_cancel_race(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify P1 cancel ALWAYS overrides P2 exhaustion (PENDING, expired PROCESSING, and TX 2 race)."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="p1p2")
    _, _, _, store = s2_env.make_store(m0_settings)
    u1, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="P1 vs P2 pending")
    u2, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="P1 vs P2 expired proc")
    u3, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="P1 below max")
    u4, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="P2 TX2 cancel race")

    ev_p1_pending = uuid4()
    ev_p1_expired = uuid4()
    ev_p1_low = uuid4()
    ev_tx2_race = uuid4()
    lease_expired = uuid4()
    lease_low = uuid4()
    lease_race = uuid4()

    with db_pools.memory_connection() as conn:
        # 1) PENDING with BOTH cancel_requested=TRUE AND attempt_count >= max_attempts (5)
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, cancel_requested, cancel_requested_at
            )
            VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PENDING', 5, TRUE, now())
            """,
            (ev_p1_pending, tenant_id, u1.memory_unit_id),
        )
        # 2) Expired PROCESSING with BOTH cancel_requested=TRUE AND attempt_count >= max_attempts (5)
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, cancel_requested, cancel_requested_at,
                claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (
                %s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PROCESSING', 5, TRUE, now(),
                'dead-worker', %s, now() - interval '10 seconds'
            )
            """,
            (ev_p1_expired, tenant_id, u2.memory_unit_id, lease_expired),
        )
        # 3) Expired PROCESSING with cancel_requested=TRUE below max_attempts (attempt_count=1)
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, cancel_requested, cancel_requested_at,
                claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (
                %s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PROCESSING', 1, TRUE, now(),
                'dead-worker', %s, now() - interval '10 seconds'
            )
            """,
            (ev_p1_low, tenant_id, u3.memory_unit_id, lease_low),
        )
        # 4) Concurrent cancellation race during P2 TX 2: discovered as P2, then cancel_requested flips TRUE
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, cancel_requested,
                claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (
                %s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PROCESSING', 5, TRUE,
                'dead-worker', %s, now() - interval '10 seconds'
            )
            """,
            (ev_tx2_race, tenant_id, u4.memory_unit_id, lease_race),
        )

    # First test TX 2 race directly (candidate discovered as P2, cancel_requested flipped TRUE before TX 2 locks it)
    race_outcome = store._finalize_swept_outbox_candidate(
        candidate={
            "event_id": ev_tx2_race,
            "tenant_id": tenant_id,
            "memory_unit_id": u4.memory_unit_id,
            "lease_token": lease_race,
            "payload": {},
        },
        target_consumer="ACL",
        expected_priority="P2",
        max_attempts=5,
        actor="system:test",
        correlation_id=uuid4(),
    )
    assert race_outcome == "cancelled"

    summary = store.reconcile_pending_acl_sync(
        tenant_id=tenant_id,
        max_attempts=5,
        batch_size=20,
        ignore_backoff=True,
    )
    assert summary["swept_cancelled"] == 3
    assert summary["swept_dead_lettered"] == 0
    assert summary["claimed"] == 0

    with db_pools.memory_connection() as conn:
        rows = conn.execute(
            """
            SELECT event_id, status, lease_token
            FROM orbi_memory.memory_sync_outbox
            WHERE event_id = ANY(%s)
            """,
            ([ev_p1_pending, ev_p1_expired, ev_p1_low, ev_tx2_race],),
        ).fetchall()
        statuses = {r["event_id"]: (r["status"], r["lease_token"]) for r in rows}
        unit_states = {
            r["memory_unit_id"]: r["sync_state"]
            for r in conn.execute(
                "SELECT memory_unit_id, sync_state FROM orbi_memory.memory_units WHERE tenant_id = %s",
                (tenant_id,),
            ).fetchall()
        }
    for eid in (ev_p1_pending, ev_p1_expired, ev_p1_low, ev_tx2_race):
        assert statuses[eid] == ("CANCELLED", None)
    for uid in (u1.memory_unit_id, u2.memory_unit_id, u3.memory_unit_id, u4.memory_unit_id):
        assert unit_states[uid] != SyncState.FAILED_DLQ.value


def test_m6_7_s2_p3_reclaim_ahead_of_p4_same_worker_reclaim_poison_pill_and_zero_stranded(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify P3 > P4 ordering, same-worker reclaim fresh lease_token, crash-after-claim poison pill, crash-after-I/O convergence, and zero stranded PROCESSING rows."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="p3p4")
    embed = StubEmbeddingAdapter()
    _, _, _, store = s2_env.make_store(m0_settings, embedding_adapter=embed)

    # 1) P3 reclaim strictly ahead of due P4 when batch_size=1
    u_p4, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Older pending P4 unit")
    u_p3, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Newer expired P3 unit")
    with db_pools.memory_connection() as conn:
        # Clear any auto-synced embeddings/outbox and seed exact P4 (older) and P3 (newer expired) rows
        conn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tenant_id,))
        ev_p4 = uuid4()
        ev_p3 = uuid4()
        old_lease = uuid4()
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, next_attempt_at
            )
            VALUES (%s, %s, %s, 'UPSERT', 'EMBEDDING', %s, 'PENDING', 0, now() - interval '30 seconds')
            """,
            (ev_p4, tenant_id, u_p4.memory_unit_id, Jsonb({"content_hash": u_p4.content_hash})),
        )
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (
                %s, %s, %s, 'UPSERT', 'EMBEDDING', %s, 'PROCESSING', 1,
                'worker-same', %s, now() - interval '5 seconds'
            )
            """,
            (ev_p3, tenant_id, u_p3.memory_unit_id, Jsonb({"content_hash": u_p3.content_hash}), old_lease),
        )

    res_one = store.reconcile_pending_embeddings(
        worker_id="worker-same",
        batch_size=1,
        max_attempts=5,
        tenant_id=tenant_id,
    )
    assert res_one.claimed == 1
    assert res_one.indexed == 1
    with db_pools.memory_connection() as conn:
        p3_row = conn.execute(
            "SELECT status, attempt_count FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (ev_p3,),
        ).fetchone()
        p4_row = conn.execute(
            "SELECT status, attempt_count FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (ev_p4,),
        ).fetchone()
    assert p3_row["status"] == "PROCESSED" and p3_row["attempt_count"] == 2
    assert p4_row["status"] == "PENDING" and p4_row["attempt_count"] == 0

    # 2) Same-worker reclaim issues distinct lease_token; stale worker with prior lease_token makes 0 mutations
    u_reclaim, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Same worker reclaim unit")
    ev_reclaim = uuid4()
    first_lease = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (
                %s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PROCESSING', 1,
                'worker-alpha', %s, now() - interval '5 seconds'
            )
            """,
            (ev_reclaim, tenant_id, u_reclaim.memory_unit_id, first_lease),
        )
        # Simulate worker-alpha reclaiming with the SAME worker_id -> fresh lease_token
        reclaimed = conn.execute(
            """
            UPDATE orbi_memory.memory_sync_outbox
            SET status = 'PROCESSING',
                attempt_count = attempt_count + 1,
                lease_token = gen_random_uuid(),
                claimed_by_worker_id = 'worker-alpha',
                locked_until = now() + interval '60 seconds'
            WHERE event_id = %s
            RETURNING lease_token, attempt_count
            """,
            (ev_reclaim,),
        ).fetchone()
    second_lease = reclaimed["lease_token"]
    assert second_lease != first_lease
    assert reclaimed["attempt_count"] == 2

    # Stale worker-alpha with first_lease tries to ack / fail / cancel -> ZERO mutations!
    stale_out = store._execute_claimed_acl_event(
        claimed={
            "event_id": ev_reclaim,
            "tenant_id": tenant_id,
            "memory_unit_id": u_reclaim.memory_unit_id,
            "payload": {},
            "attempt_count": 1,
            "lease_token": first_lease,
        },
        worker_id="worker-alpha",
        actor="system:worker-alpha",
        claimed_monotonic=time.monotonic(),
        lease_ttl_seconds=30.0,
        max_attempts=5,
        correlation_id=uuid4(),
        reraise_on_failure=False,
    )
    assert stale_out == "stale_lease"
    with db_pools.memory_connection() as conn:
        still_active = conn.execute(
            "SELECT status, lease_token, attempt_count FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (ev_reclaim,),
        ).fetchone()
    assert still_active["status"] == "PROCESSING"
    assert still_active["lease_token"] == second_lease
    assert still_active["attempt_count"] == 2

    # 3) Crash-after-claim poison pill (repeated claim + expiry, no exception handler) -> P2 DLQ
    u_poison, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Poison pill ACL unit")
    ev_poison = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, next_attempt_at
            )
            VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PENDING', 0, now() - interval '1 second')
            """,
            (ev_poison, tenant_id, u_poison.memory_unit_id),
        )
        # Simulate 3 crash-after-claim cycles (max_attempts=3)
        for _ in range(3):
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'PROCESSING',
                    attempt_count = attempt_count + 1,
                    lease_token = gen_random_uuid(),
                    claimed_by_worker_id = 'crashing-worker',
                    locked_until = now() - interval '1 second'
                WHERE event_id = %s
                """,
                (ev_poison,),
            )
    dlq_summary = store.reconcile_pending_acl_sync(
        tenant_id=tenant_id,
        max_attempts=3,
        batch_size=20,
        ignore_backoff=True,
    )
    assert dlq_summary["swept_dead_lettered"] >= 1
    with db_pools.memory_connection() as conn:
        p_outbox = conn.execute(
            "SELECT status, attempt_count, lease_token FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (ev_poison,),
        ).fetchone()
        p_unit = conn.execute(
            "SELECT sync_state FROM orbi_memory.memory_units WHERE memory_unit_id = %s",
            (u_poison.memory_unit_id,),
        ).fetchone()
    assert p_outbox["status"] == "DEAD_LETTERED"
    assert p_outbox["attempt_count"] == 3
    assert p_outbox["lease_token"] is None
    assert p_unit["sync_state"] == SyncState.FAILED_DLQ.value

    # 4) Crash-after-claim poison pill for DELETION_COORDINATOR -> dual-table FAILED_REQUIRES_RECONCILIATION preserving v_del
    u_del_poison, ctx = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Poison pill deletion")
    del_req = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u_del_poison.memory_unit_id])
    del_req, del_ev_id = store.advance_deletion_to_pending_propagation(
        tenant_id=tenant_id, deletion_request_id=del_req.deletion_request_id
    )
    assert del_ev_id is not None
    v_del_before = store.get_memory_unit(u_del_poison.memory_unit_id).source_version
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_sync_outbox
            SET status = 'PROCESSING',
                attempt_count = 3,
                lease_token = gen_random_uuid(),
                claimed_by_worker_id = 'crashed-del-worker',
                locked_until = now() - interval '5 seconds'
            WHERE event_id = %s
            """,
            (del_ev_id,),
        )
    del_sweep = store.reconcile_pending_deletions(tenant_id=tenant_id, max_attempts=3)
    assert del_sweep.swept_dead_lettered == 1
    assert del_sweep.failed_reconciliation == 1
    del_req_after = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=del_req.deletion_request_id)
    del_unit_after = store.get_memory_unit(u_del_poison.memory_unit_id)
    assert del_req_after is not None and del_req_after.status == DeletionState.FAILED_REQUIRES_RECONCILIATION
    assert del_unit_after is not None and del_unit_after.deletion_state == DeletionState.FAILED_REQUIRES_RECONCILIATION
    assert del_unit_after.source_version == v_del_before

    # 5) Crash-after-external-I/O idempotent convergence + mixed batch leaves ZERO stranded expired PROCESSING rows
    u_io, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Crash after embedding write")
    u_mix_p1, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Mix P1")
    u_mix_p2, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Mix P2")
    u_mix_p4, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Mix P4")
    # Pre-write embedding (simulating worker wrote embedding then crashed before acking outbox)
    vec = embed.embed_documents([u_io.content])[0]
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_embeddings (
                embedding_id, tenant_id, memory_unit_id,
                embedding_provider, embedding_model, embedding_config_hash,
                embedding_dim, content_hash, embedding
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::vector)
            ON CONFLICT DO NOTHING
            """,
            (
                uuid4(),
                tenant_id,
                u_io.memory_unit_id,
                embed.identity.provider,
                embed.identity.model,
                embed.identity.config_hash,
                embed.identity.dimensions,
                u_io.content_hash,
                "[" + ",".join(f"{x:.8f}" for x in vec) + "]",
            ),
        )
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s AND target_consumer = 'EMBEDDING'", (tenant_id,))
        # P1 cancelled expired
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, cancel_requested,
                claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (%s, %s, %s, 'UPSERT', 'EMBEDDING', %s, 'PROCESSING', 1, TRUE, 'w', gen_random_uuid(), now() - interval '5s')
            """,
            (uuid4(), tenant_id, u_mix_p1.memory_unit_id, Jsonb({"content_hash": u_mix_p1.content_hash})),
        )
        # P2 exhausted expired
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, cancel_requested,
                claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (%s, %s, %s, 'UPSERT', 'EMBEDDING', %s, 'PROCESSING', 5, FALSE, 'w', gen_random_uuid(), now() - interval '5s')
            """,
            (uuid4(), tenant_id, u_mix_p2.memory_unit_id, Jsonb({"content_hash": u_mix_p2.content_hash})),
        )
        # P3 expired reclaimable (crash-after-I/O unit)
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, cancel_requested,
                claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (%s, %s, %s, 'UPSERT', 'EMBEDDING', %s, 'PROCESSING', 1, FALSE, 'w', gen_random_uuid(), now() - interval '5s')
            """,
            (uuid4(), tenant_id, u_io.memory_unit_id, Jsonb({"content_hash": u_io.content_hash})),
        )
        # P4 due PENDING
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, next_attempt_at
            )
            VALUES (%s, %s, %s, 'UPSERT', 'EMBEDDING', %s, 'PENDING', 0, now() - interval '1s')
            """,
            (uuid4(), tenant_id, u_mix_p4.memory_unit_id, Jsonb({"content_hash": u_mix_p4.content_hash})),
        )

    mix_res = store.reconcile_pending_embeddings(
        tenant_id=tenant_id,
        max_attempts=5,
        batch_size=20,
    )
    assert mix_res.swept_cancelled == 1
    assert mix_res.swept_dead_lettered == 1
    assert mix_res.claimed == 2
    assert mix_res.indexed == 2
    with db_pools.memory_connection() as conn:
        stranded = conn.execute(
            """
            SELECT count(*) AS cnt
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s
              AND target_consumer = 'EMBEDDING'
              AND status = 'PROCESSING'
              AND (locked_until IS NULL OR locked_until <= now())
            """,
            (tenant_id,),
        ).fetchone()
    assert int(stranded["cnt"]) == 0


# ---------------------------------------------------------------------------
# §4.2 Stale Worker Fencing, R1 COMPLETED Guard & Zero-Deadlock Concurrency
# ---------------------------------------------------------------------------


def test_m6_7_s2_stale_worker_fencing_and_r1_completed_guard(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify stale Embedding/Deletion workers cannot mutate a newer lease and R1 protects COMPLETED."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="stale")
    embed = StubEmbeddingAdapter()
    _, _, _, store = s2_env.make_store(m0_settings, embedding_adapter=embed)

    # 1) Stale Embedding worker fenced out by lease_token
    u_emb, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Stale embedding fence")
    ev_emb = uuid4()
    stale_token = uuid4()
    live_token = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (%s, %s, %s, 'UPSERT', 'EMBEDDING', %s, 'PROCESSING', 2, 'w-new', %s, now() + interval '60s')
            """,
            (ev_emb, tenant_id, u_emb.memory_unit_id, Jsonb({"content_hash": u_emb.content_hash}), live_token),
        )
    emb_out = store._execute_claimed_embedding_event(
        claimed={
            "event_id": ev_emb,
            "tenant_id": tenant_id,
            "memory_unit_id": u_emb.memory_unit_id,
            "payload": {"content_hash": u_emb.content_hash},
            "attempt_count": 1,
            "lease_token": stale_token,
        },
        adapter=embed,
        worker_id="w-old",
        actor="system:w-old",
        max_attempts=5,
        correlation_id=uuid4(),
        reraise_on_failure=False,
    )
    assert emb_out == "stale_lease"
    with db_pools.memory_connection() as conn:
        row = conn.execute(
            "SELECT status, lease_token, claimed_by_worker_id FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (ev_emb,),
        ).fetchone()
    assert row["status"] == "PROCESSING"
    assert row["lease_token"] == live_token
    assert row["claimed_by_worker_id"] == "w-new"

    # 2) Stale Deletion worker fenced out AND R1 COMPLETED guard prevents regression
    u_del, ctx = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="R1 completed protection")
    completed_req = store.initiate_durable_deletion(
        auth_ctx=ctx,
        target_memory_unit_ids=[u_del.memory_unit_id],
        execute_inline=True,
    )
    assert completed_req.status == DeletionState.COMPLETED

    # Plant an extra exhausted PROCESSING DELETE outbox row pointing at the already-COMPLETED deletion
    extra_del_ev = uuid4()
    extra_token = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (%s, %s, %s, 'DELETE', 'DELETION_COORDINATOR', %s, 'PROCESSING', 5, 'w-r1', %s, now() + interval '30s')
            """,
            (
                extra_del_ev,
                tenant_id,
                u_del.memory_unit_id,
                Jsonb({"deletion_request_id": str(completed_req.deletion_request_id)}),
                extra_token,
            ),
        )

    # Inject a failure during verification to force the Failure TX path on the already-COMPLETED request
    orig_verify = store._verify_zero_retrievability

    def _boom(**kwargs: Any) -> None:
        raise RuntimeError("injected stale failure after COMPLETED")

    store._verify_zero_retrievability = _boom  # type: ignore[method-assign]
    try:
        r1_out = store._execute_claimed_deletion_event(
            claimed={
                "event_id": extra_del_ev,
                "tenant_id": tenant_id,
                "memory_unit_id": u_del.memory_unit_id,
                "payload": {"deletion_request_id": str(completed_req.deletion_request_id)},
                "attempt_count": 5,
                "lease_token": extra_token,
            },
            worker_id="w-r1",
            actor="system:w-r1",
            max_attempts=5,
            correlation_id=uuid4(),
        )
    finally:
        store._verify_zero_retrievability = orig_verify  # type: ignore[method-assign]

    assert r1_out == "completed"
    refreshed_req = store.get_deletion_request(
        tenant_id=tenant_id, deletion_request_id=completed_req.deletion_request_id
    )
    refreshed_unit = store.get_memory_unit(u_del.memory_unit_id)
    assert refreshed_req is not None and refreshed_req.status == DeletionState.COMPLETED
    assert refreshed_unit is not None and refreshed_unit.deletion_state == DeletionState.COMPLETED


def test_m6_7_s2_concurrent_multithread_canonical_lock_order_zero_deadlocks(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Run concurrent producers, ACL/Embedding/Deletion workers, and Two-TX sweeps; ANY 40P01 fails immediately."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="concur")
    embed = StubEmbeddingAdapter()
    _, _, _, store = s2_env.make_store(m0_settings, embedding_adapter=embed)

    units = [
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=user_id,
            content=f"Concurrent workload memory unit #{i}",
        )
        for i in range(6)
    ]
    ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal=format_ref("user", user_id),
    )

    deadlocks: list[Exception] = []
    unexpected: list[Exception] = []
    start_barrier = threading.Barrier(6)

    def _run_guarded(fn: Any) -> None:
        try:
            start_barrier.wait(timeout=10.0)
            fn()
        except psycopg.errors.DeadlockDetected as exc:
            deadlocks.append(exc)
        except Exception as exc:
            unexpected.append(exc)

    def _producer_attach() -> None:
        for i in range(3):
            try:
                store.attach_graph_facts(
                    auth_ctx=ctx,
                    memory_unit_id=units[i].memory_unit_id,
                    graph_entities=(
                        GraphEntityAssertionInput(
                            entity_id=f"ent:c:{i}",
                            entity_type="TOPIC",
                            canonical_key=f"topic:c:{i}",
                            label=f"Topic {i}",
                        ),
                    ),
                )
            except (ValueError, MemoryResolutionError):
                pass

    def _producer_retire() -> None:
        try:
            store.retire_memory_unit_belief(auth_ctx=ctx, memory_unit_id=units[2].memory_unit_id)
        except (ValueError, MemoryResolutionError):
            pass

    def _acl_worker() -> None:
        for _ in range(4):
            store.reconcile_pending_acl_sync(
                worker_id="conc-acl", tenant_id=tenant_id, ignore_backoff=True, batch_size=10
            )

    def _emb_worker() -> None:
        for _ in range(4):
            store.reconcile_pending_embeddings(
                worker_id="conc-emb", tenant_id=tenant_id, ignore_backoff=True, batch_size=10
            )

    def _deleter() -> None:
        for idx in (3, 4, 5):
            store.initiate_durable_deletion(
                auth_ctx=ctx,
                target_memory_unit_ids=[units[idx].memory_unit_id],
                execute_inline=False,
            )

    def _del_worker() -> None:
        for _ in range(5):
            store.reconcile_pending_deletions(
                worker_id="conc-del", tenant_id=tenant_id, ignore_backoff=True, batch_size=10
            )

    threads = [
        threading.Thread(target=_run_guarded, args=(fn,))
        for fn in (_producer_attach, _producer_retire, _acl_worker, _emb_worker, _deleter, _del_worker)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30.0)
        assert not t.is_alive(), "Worker thread hung under concurrent workload"

    assert deadlocks == [], f"DeadlockDetected (40P01) observed: {deadlocks}"
    assert unexpected == [], f"Unexpected concurrency error: {unexpected}"


# ---------------------------------------------------------------------------
# §4.3 OpenFGA Exhaustive Pagination, Per-Write Deadline Guard, ACL Quiesce & Hygiene
# ---------------------------------------------------------------------------


def test_m6_7_s2_openfga_exhaustive_pagination_and_fail_closed_errors() -> None:
    """Verify exhaustive continuation_token pagination and fail-closed handling of malformed/cycling/errored pages."""
    store_id = "01TESTSTORE0000000000000000"

    def _make_mock_client(handler: Any) -> OpenFGAClient:
        client = OpenFGAClient("http://openfga.test", timeout_seconds=5.0)
        client._client.close()
        client._client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://openfga.test")
        return client

    # 1) 3-page read aggregates all tuples
    pages = [
        {
            "tuples": [{"key": {"user": "user:1", "relation": "viewer", "object": "memory_unit:a"}}],
            "continuation_token": "tok-2",
        },
        {
            "tuples": [{"key": {"user": "user:2", "relation": "viewer", "object": "memory_unit:a"}}],
            "continuation_token": "tok-3",
        },
        {
            "tuples": [{"key": {"user": "user:3", "relation": "viewer", "object": "memory_unit:a"}}],
            "continuation_token": "",
        },
    ]
    seen_tokens: list[str | None] = []

    def _h_three_pages(req: httpx.Request) -> httpx.Response:
        import json

        body = json.loads(req.content.decode())
        seen_tokens.append(body.get("continuation_token"))
        idx = len(seen_tokens) - 1
        return httpx.Response(200, json=pages[idx])

    c1 = _make_mock_client(_h_three_pages)
    try:
        got = c1.read_tuples(store_id=store_id, object="memory_unit:a")
        assert len(got) == 3
        assert seen_tokens == [None, "tok-2", "tok-3"]
    finally:
        c1.close()

    # 2) Empty page 1 + non-empty continuation_token + tuple on page 2 -> MUST continue & return page-2 tuple
    call_n = 0

    def _h_empty_p1(req: httpx.Request) -> httpx.Response:
        nonlocal call_n
        call_n += 1
        if call_n == 1:
            return httpx.Response(200, json={"tuples": [], "continuation_token": "tok-next"})
        return httpx.Response(
            200,
            json={
                "tuples": [{"key": {"user": "user:z", "relation": "owner_principal", "object": "memory_unit:z"}}],
                "continuation_token": "",
            },
        )

    c2 = _make_mock_client(_h_empty_p1)
    try:
        got2 = c2.read_tuples(store_id=store_id, object="memory_unit:z")
        assert len(got2) == 1 and got2[0].user == "user:z"
    finally:
        c2.close()

    # 3) Page-2 HTTP 500 -> fails closed
    call_err = 0

    def _h_p2_500(req: httpx.Request) -> httpx.Response:
        nonlocal call_err
        call_err += 1
        if call_err == 1:
            return httpx.Response(200, json={"tuples": [], "continuation_token": "tok-2"})
        return httpx.Response(500, json={"message": "boom"})

    c3 = _make_mock_client(_h_p2_500)
    try:
        with pytest.raises(OpenFGAError):
            c3.read_tuples(store_id=store_id, object="memory_unit:z")
    finally:
        c3.close()

    # 4) Page-2 timeout -> fails closed
    call_to = 0

    def _h_p2_timeout(req: httpx.Request) -> httpx.Response:
        nonlocal call_to
        call_to += 1
        if call_to == 1:
            return httpx.Response(200, json={"tuples": [], "continuation_token": "tok-2"})
        raise httpx.ReadTimeout("page 2 timed out")

    c4 = _make_mock_client(_h_p2_timeout)
    try:
        with pytest.raises(OpenFGAError):
            c4.read_tuples(store_id=store_id, object="memory_unit:z")
    finally:
        c4.close()

    # 5) Malformed tuples (non-list) -> fails closed
    c5 = _make_mock_client(lambda req: httpx.Response(200, json={"tuples": "not-a-list"}))
    try:
        with pytest.raises(OpenFGAError):
            c5.read_tuples(store_id=store_id, object="memory_unit:z")
    finally:
        c5.close()

    # 6) Duplicate / cycling continuation_token -> fails closed
    c6 = _make_mock_client(
        lambda req: httpx.Response(200, json={"tuples": [], "continuation_token": "same-tok"})
    )
    try:
        with pytest.raises(OpenFGAError):
            c6.read_tuples(store_id=store_id, object="memory_unit:z")
    finally:
        c6.close()

    # 7) Exceeding max_pages -> fails closed
    page_counter = 0

    def _h_many(req: httpx.Request) -> httpx.Response:
        nonlocal page_counter
        page_counter += 1
        return httpx.Response(200, json={"tuples": [], "continuation_token": f"tok-{page_counter}"})

    c7 = _make_mock_client(_h_many)
    try:
        with pytest.raises(OpenFGAError):
            c7.read_tuples(store_id=store_id, object="memory_unit:z", max_pages=3)
    finally:
        c7.close()


def test_m6_7_s2_per_write_monotonic_deadline_guard_and_bounded_write_timeout(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify per-write monotonic deadline guard before BOTH delete and write calls and <=5.0s bound."""
    # Settings bound check: > 5.0s rejected, <= 5.0s accepted
    with pytest.raises(ValidationError):
        OrbiSettings(_env_file=None, openfga_acl_write_timeout_seconds=5.5)
    ok_settings = OrbiSettings(_env_file=None, openfga_acl_write_timeout_seconds=4.5)
    assert ok_settings.openfga_acl_write_timeout_seconds == 4.5

    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="budget")
    clock_now = [100.0]
    _, authz, _, store = s2_env.make_store(
        m0_settings,
        openfga_acl_write_timeout_seconds=4.0,
        monotonic_clock=lambda: clock_now[0],
    )
    unit, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Lease budget guard unit")
    # Plant an obsolete tuple so convergence MUST issue BOTH delete_entity_tuples AND register_entity_tuples
    authz.register_entity_tuples(
        writes=[
            TupleKey(
                user=format_ref("tenant", tenant_id),
                relation="shared_tenant",
                object=format_ref("memory_unit", unit.memory_unit_id),
            )
        ]
    )
    # Remove owner tuple so register_entity_tuples is also needed
    authz.delete_entity_tuples(
        deletes=[
            TupleKey(
                user=format_ref("user", user_id),
                relation="owner_principal",
                object=format_ref("memory_unit", unit.memory_unit_id),
            )
        ]
    )

    delete_timeouts: list[float | None] = []
    write_timeouts: list[float | None] = []
    orig_del = authz.delete_entity_tuples
    orig_reg = authz.register_entity_tuples

    # Case (a): Insufficient budget BEFORE delete_entity_tuples -> aborts with 0 delete & 0 write HTTP calls
    def _spy_del(*args: Any, **kwargs: Any) -> Any:
        delete_timeouts.append(kwargs.get("timeout_seconds"))
        return orig_del(*args, **kwargs)

    def _spy_reg(*args: Any, **kwargs: Any) -> Any:
        write_timeouts.append(kwargs.get("timeout_seconds"))
        return orig_reg(*args, **kwargs)

    authz.delete_entity_tuples = _spy_del  # type: ignore[method-assign]
    authz.register_entity_tuples = _spy_reg  # type: ignore[method-assign]
    try:
        with pytest.raises(LeaseBudgetExceededError):
            store._converge_memory_acl_to_latest_state(
                tenant_id=tenant_id,
                memory_unit_id=unit.memory_unit_id,
                custom_reader_user_ids=(),
                actor="system:test",
                correlation_id=uuid4(),
                lease_deadline_monotonic=102.0,  # Only 2.0s left, safety_margin=3.0 -> remaining <= 0!
                lease_safety_margin=3.0,
            )
        assert delete_timeouts == []
        assert write_timeouts == []

        # Case (b): Sufficient budget for delete_entity_tuples, then clock advances before register_entity_tuples!
        def _spy_del_advance_clock(*args: Any, **kwargs: Any) -> Any:
            delete_timeouts.append(kwargs.get("timeout_seconds"))
            res = orig_del(*args, **kwargs)
            clock_now[0] = 128.0  # Advance past safe deadline (130.0 - 3.0 = 127.0) BEFORE write!
            return res

        authz.delete_entity_tuples = _spy_del_advance_clock  # type: ignore[method-assign]
        with pytest.raises(LeaseBudgetExceededError):
            store._converge_memory_acl_to_latest_state(
                tenant_id=tenant_id,
                memory_unit_id=unit.memory_unit_id,
                custom_reader_user_ids=(),
                actor="system:test",
                correlation_id=uuid4(),
                lease_deadline_monotonic=130.0,
                lease_safety_margin=3.0,
            )
        assert len(delete_timeouts) == 1
        assert delete_timeouts[0] is not None and delete_timeouts[0] <= 4.0 <= 5.0
        assert write_timeouts == [], "register_entity_tuples must NOT start once lease budget is exhausted"
    finally:
        authz.delete_entity_tuples = orig_del  # type: ignore[method-assign]
        authz.register_entity_tuples = orig_reg  # type: ignore[method-assign]


def test_m6_7_s2_active_acl_lease_quiesce_compensation_and_fair_durable_hygiene(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify active ACL quiescing without burning deletion retries, post-write compensation, zombie tuple hygiene + readiness, and fair quota scheduling."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="hyg")
    _, authz, audit, store = s2_env.make_store(m0_settings)

    # 1) ACL paused mid-write -> deletion defers WITHOUT burning attempt_count -> ACL compensates & cancels -> deletion completes
    unit, ctx = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="ACL race with deletion")
    acl_ev_id = uuid4()
    acl_token = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, attempt_count, claimed_by_worker_id, lease_token, locked_until
            )
            VALUES (
                %s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PROCESSING', 1,
                'acl-worker-in-flight', %s, now() + interval '60 seconds'
            )
            """,
            (acl_ev_id, tenant_id, unit.memory_unit_id, acl_token),
        )

    del_req = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[unit.memory_unit_id])
    del_req, del_ev_id = store.advance_deletion_to_pending_propagation(
        tenant_id=tenant_id, deletion_request_id=del_req.deletion_request_id
    )
    assert del_ev_id is not None

    # Deletion reconciler runs while ACL lease is unexpired -> MUST defer without burning attempt_count!
    defer_summary = store.reconcile_pending_deletions(
        tenant_id=tenant_id, ignore_backoff=True, max_attempts=3
    )
    assert defer_summary.deferred_for_active_acl == 1
    assert defer_summary.retried == 0
    assert defer_summary.failed_reconciliation == 0
    with db_pools.memory_connection() as conn:
        del_outbox = conn.execute(
            "SELECT status, attempt_count, deferral_count FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (del_ev_id,),
        ).fetchone()
        acl_outbox = conn.execute(
            "SELECT status, cancel_requested, locked_until > now() AS still_active FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (acl_ev_id,),
        ).fetchone()
    assert (
        del_outbox["status"] == "PENDING"
        and del_outbox["attempt_count"] == 1
        and del_outbox["deferral_count"] == 1
    )
    assert acl_outbox["status"] == "PROCESSING" and acl_outbox["cancel_requested"] is True and acl_outbox["still_active"] is True

    # ACL worker finishes -> sees non-ACTIVE/cancel_requested -> compensates (revokes tuples) & marks CANCELLED
    acl_res = store._execute_claimed_acl_event(
        claimed={
            "event_id": acl_ev_id,
            "tenant_id": tenant_id,
            "memory_unit_id": unit.memory_unit_id,
            "payload": {},
            "attempt_count": 1,
            "lease_token": acl_token,
        },
        worker_id="acl-worker-in-flight",
        actor="system:acl-worker-in-flight",
        claimed_monotonic=time.monotonic(),
        lease_ttl_seconds=60.0,
        max_attempts=5,
        correlation_id=uuid4(),
        reraise_on_failure=False,
    )
    assert acl_res == "cancelled"
    assert authz.read_object_tuples(obj=format_ref("memory_unit", unit.memory_unit_id)) == []

    # Deletion reconciler now completes cleanly!
    done_summary = store.reconcile_pending_deletions(tenant_id=tenant_id, ignore_backoff=True)
    assert done_summary.completed == 1
    done_unit = store.get_memory_unit(unit.memory_unit_id)
    assert done_unit is not None and done_unit.deletion_state == DeletionState.COMPLETED
    assert done_unit.deletion_completed_at is not None

    # 2) Inject zombie OpenFGA tuple post-COMPLETED -> Gate A blocks reads -> hygiene repairs & audits -> CLEAN
    authz.register_entity_tuples(
        writes=[
            TupleKey(
                user=format_ref("user", user_id),
                relation="owner_principal",
                object=format_ref("memory_unit", unit.memory_unit_id),
            )
        ]
    )
    assert store.authz_gate.filter_authorized_active_ids(
        auth_ctx=ctx, candidate_ids=[unit.memory_unit_id], active_belief_only=False
    ).authorized_ids == ()

    hyg_corr = uuid4()
    hyg_ok = store.reconcile_openfga_tombstone_hygiene(
        tenant_id=tenant_id, correlation_id=hyg_corr
    )
    assert hyg_ok.late_tuples_repaired == 1
    assert hyg_ok.repair_failures == 0
    assert authz.read_object_tuples(obj=format_ref("memory_unit", unit.memory_unit_id)) == []
    repaired_unit = store.get_memory_unit(unit.memory_unit_id)
    assert repaired_unit is not None
    assert repaired_unit.deletion_state == DeletionState.COMPLETED
    assert repaired_unit.openfga_hygiene_state == OpenFGAHygieneState.CLEAN
    hyg_audits = audit.list_by_correlation(hyg_corr)
    assert any(a["event_type"] == "memory.openfga.late_tuple_repaired" for a in hyg_audits)

    # 3) Fair scheduling: 20 failing REPAIR_PENDING + 10 due CLEAN with batch_size=20, repair_quota=15
    # -> >= 5 ordinary CLEAN tombstones checked on pass 1 AND failing repairs rotate!
    repair_ids: list[UUID] = []
    clean_ids: list[UUID] = []
    base_ts = datetime.now(timezone.utc) - timedelta(hours=2)
    with db_pools.memory_connection() as conn:
        for i in range(20):
            uid = uuid4()
            repair_ids.append(uid)
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_units (
                    memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                    visibility_scope, content_hash, trust_tier, deletion_state, deleted_at, deletion_completed_at,
                    sync_state, openfga_hygiene_state, openfga_hygiene_checked_at
                )
                VALUES (%s, %s, %s, %s, 'private_user', %s, 'user_explicit', 'COMPLETED', %s, %s, 'SYNCED', 'REPAIR_PENDING', %s)
                """,
                (
                    uid,
                    tenant_id,
                    user_id,
                    format_ref("user", user_id),
                    f"rep-hash-{i}-{uid.hex}",
                    base_ts,
                    base_ts,
                    base_ts + timedelta(seconds=i),
                ),
            )
        for i in range(10):
            uid = uuid4()
            clean_ids.append(uid)
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_units (
                    memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                    visibility_scope, content_hash, trust_tier, deletion_state, deleted_at, deletion_completed_at,
                    sync_state, openfga_hygiene_state, openfga_hygiene_checked_at
                )
                VALUES (%s, %s, %s, %s, 'private_user', %s, 'user_explicit', 'COMPLETED', %s, %s, 'SYNCED', 'CLEAN', NULL)
                """,
                (
                    uid,
                    tenant_id,
                    user_id,
                    format_ref("user", user_id),
                    f"cln-hash-{i}-{uid.hex}",
                    base_ts,
                    base_ts,
                ),
            )

    repair_id_set = set(repair_ids)
    checked_repairs_pass1: list[UUID] = []
    checked_repairs_pass2: list[UUID] = []
    current_pass = [1]
    orig_read = authz.read_object_tuples

    def _fail_repairs_only(*, obj: str, **kwargs: Any) -> Any:
        raw_id = UUID(obj.split(":", 1)[1])
        if raw_id in repair_id_set:
            if current_pass[0] == 1:
                checked_repairs_pass1.append(raw_id)
            else:
                checked_repairs_pass2.append(raw_id)
            raise OpenFGAError("simulated outage on repair bucket")
        return orig_read(obj=obj, **kwargs)

    authz.read_object_tuples = _fail_repairs_only  # type: ignore[method-assign]
    try:
        pass1 = store.reconcile_openfga_tombstone_hygiene(
            tenant_id=tenant_id, batch_size=20, repair_quota=15
        )
        assert pass1.repair_checked == 15
        assert pass1.ordinary_checked == 5
        assert pass1.repair_failures == 15
        assert pass1.repair_pending_remaining == 20
        assert store.count_openfga_hygiene_repair_pending(tenant_id=tenant_id) == 20

        # Pass 2 rotates failing repairs so the 5 remaining repair_ids (indices 15..19) are checked first!
        current_pass[0] = 2
        pass2 = store.reconcile_openfga_tombstone_hygiene(
            tenant_id=tenant_id, batch_size=20, repair_quota=15
        )
        assert pass2.repair_checked == 15
        assert pass2.ordinary_checked == 5
        unseen_in_pass1 = set(repair_ids) - set(checked_repairs_pass1)
        assert len(unseen_in_pass1) == 5
        assert unseen_in_pass1.issubset(set(checked_repairs_pass2))
    finally:
        authz.read_object_tuples = orig_read  # type: ignore[method-assign]

    # Verify OrbiRuntimeContainer.check_readiness() surfaces openfga_hygiene_repair_pending_count
    suf = uuid4().hex[:8]
    c_settings = m0_settings.model_copy(
        update={
            "openfga_store_name": f"orbi-hyg-ready-{suf}",
            "owner_tenant_slug": f"hyg-owner-{suf}",
            "telegram_enabled": False,
            "enable_background_workers": False,
            "memory_tools_enabled": True,
            "memory_extraction_enabled": False,
            "embedding_provider": "stub",
        }
    )
    container = OrbiRuntimeContainer(c_settings, embedding_adapter=StubEmbeddingAdapter())

    async def _run_readiness_check() -> None:
        await container.start()
        try:
            readiness = container.check_readiness()
            assert readiness["ready"] is True
            assert readiness["components"]["openfga_hygiene_repair_pending_count"] >= 20
        finally:
            if container.owner_bootstrap is not None:
                s2_env.tenant_ids.append(container.owner_bootstrap.tenant_id)
            await container.stop()

    asyncio.run(_run_readiness_check())


# ---------------------------------------------------------------------------
# §4.4 source_version & Single-Retirement Acceptance Tests (All 7 Producer Paths)
# ---------------------------------------------------------------------------


def test_m6_7_s2_source_version_and_single_retirement_all_producer_paths(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify source_version increments, shared single retirement, standalone curator retirement, and zero legacy outbox ops."""
    tenant_id, [owner_id, other_id] = s2_env.seed_tenant_users(
        slug_prefix="ver7", roles=("OWNER", "MEMBER")
    )
    _, authz, audit, store = s2_env.make_store(m0_settings, embedding_adapter=StubEmbeddingAdapter())
    engine = MemoryResolutionEngine(
        db_pools, store=store, authz_service=authz, audit_service=audit
    )
    owner_ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=owner_id,
        actor_principal=format_ref("user", owner_id),
    )
    other_ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=other_id,
        actor_principal=format_ref("user", other_id),
    )

    # Part A: PG-only mode (0 registered targets) -> 0 GRAPH_*, 0 METADATA_UPDATE, 0 RETIRE_BELIEF
    u_pg, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=owner_id, content="My dog is named Rex")
    assert u_pg.source_version == 1

    # REINFORCE -> v=2
    r_reinf = engine.resolve_candidate(
        auth_ctx=owner_ctx,
        candidate=MemoryCandidateInput(
            content="My dog is named Rex",
            proposed_outcome=ResolutionOutcome.REINFORCE,
            target_memory_unit_id=u_pg.memory_unit_id,
        ),
    )
    assert r_reinf.outcome == ResolutionOutcome.REINFORCE
    assert r_reinf.memory_unit is not None and r_reinf.memory_unit.source_version == 2

    # attach_graph_facts -> v=3
    store.attach_graph_facts(
        auth_ctx=owner_ctx,
        memory_unit_id=u_pg.memory_unit_id,
        graph_entities=(
            GraphEntityAssertionInput(
                entity_id="ent:dog:rex", entity_type="PET", canonical_key="pet:rex", label="Rex"
            ),
        ),
    )
    assert store.get_memory_unit(u_pg.memory_unit_id).source_version == 3

    # REFINE -> old v=4 (retired once), new v=1
    r_ref = engine.resolve_candidate(
        auth_ctx=owner_ctx,
        candidate=MemoryCandidateInput(
            content="My golden retriever dog is named Rex",
            proposed_outcome=ResolutionOutcome.REFINE,
            target_memory_unit_id=u_pg.memory_unit_id,
        ),
    )
    assert r_ref.outcome == ResolutionOutcome.REFINE
    assert r_ref.memory_unit is not None and r_ref.memory_unit.source_version == 1
    assert store.get_memory_unit(u_pg.memory_unit_id).source_version == 4
    assert store.get_memory_unit(u_pg.memory_unit_id).recorded_to is not None

    # SUPERSEDE_SUCCESSION -> old v=2, new v=1
    r_succ = engine.resolve_candidate(
        auth_ctx=owner_ctx,
        candidate=MemoryCandidateInput(
            content="My dog is now named Max",
            proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
            target_memory_unit_id=r_ref.memory_unit.memory_unit_id,
        ),
    )
    assert r_succ.outcome == ResolutionOutcome.SUPERSEDE_SUCCESSION
    assert r_succ.memory_unit is not None and r_succ.memory_unit.source_version == 1
    assert store.get_memory_unit(r_ref.memory_unit.memory_unit_id).source_version == 2

    # SUPERSEDE_CORRECTION -> old v=2, new v=1
    r_corr = engine.resolve_candidate(
        auth_ctx=owner_ctx,
        candidate=MemoryCandidateInput(
            content="Actually my dog is named Buddy",
            proposed_outcome=ResolutionOutcome.SUPERSEDE_CORRECTION,
            target_memory_unit_id=r_succ.memory_unit.memory_unit_id,
        ),
    )
    assert r_corr.outcome == ResolutionOutcome.SUPERSEDE_CORRECTION
    assert r_corr.memory_unit is not None and r_corr.memory_unit.source_version == 1
    assert store.get_memory_unit(r_succ.memory_unit.memory_unit_id).source_version == 2

    # Standalone curator-authorized retirement -> non-curator rejected, curator retires +1 + MOD-15 audit
    with pytest.raises(MemoryAuthorizationError):
        store.retire_memory_unit_belief(auth_ctx=other_ctx, memory_unit_id=r_corr.memory_unit.memory_unit_id)

    retire_corr_id = uuid4()
    retired = store.retire_memory_unit_belief(
        auth_ctx=MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=owner_id,
            actor_principal=format_ref("user", owner_id),
            correlation_id=retire_corr_id,
        ),
        memory_unit_id=r_corr.memory_unit.memory_unit_id,
    )
    assert retired.source_version == 2
    assert retired.recorded_to is not None
    retire_audits = audit.list_by_correlation(retire_corr_id)
    assert any(a["event_type"] == "memory.unit.retired" and a["outcome"] == "SUCCESS" for a in retire_audits)

    # Retiring already-retired unit rejected WITHOUT incrementing source_version
    with pytest.raises(MemoryResolutionError):
        store.retire_memory_unit_belief(auth_ctx=owner_ctx, memory_unit_id=retired.memory_unit_id)
    assert store.get_memory_unit(retired.memory_unit_id).source_version == 2

    # Retiring non-ACTIVE (REQUESTED) unit rejected WITHOUT incrementing source_version
    u_nonactive, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=owner_id, content="About to delete")
    store.create_deletion_request(auth_ctx=owner_ctx, target_memory_unit_ids=[u_nonactive.memory_unit_id])
    v_req = store.get_memory_unit(u_nonactive.memory_unit_id).source_version
    with pytest.raises(MemoryResolutionError):
        store.retire_memory_unit_belief(auth_ctx=owner_ctx, memory_unit_id=u_nonactive.memory_unit_id)
    assert store.get_memory_unit(u_nonactive.memory_unit_id).source_version == v_req

    with db_pools.memory_connection() as conn:
        legacy_or_graph = conn.execute(
            """
            SELECT op_type
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s
              AND op_type IN ('METADATA_UPDATE', 'RETIRE_BELIEF', 'GRAPH_UPSERT', 'GRAPH_RETIRE')
            """,
            (tenant_id,),
        ).fetchall()
    assert legacy_or_graph == [], f"Expected 0 legacy/graph rows in PG-only mode, got {legacy_or_graph}"

    # Part B: With live registered target (G=1), every producer emits exact GRAPH_UPSERT / GRAPH_RETIRE
    pname = s2_env.register_target(
        projection_name=f"proj_ver_{uuid4().hex[:8]}",
        status="ACTIVE",
        active_generation_id=1,
        serving_generation_id=1,
    )
    u_g, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=owner_id, content="Live graph target fact")
    engine.resolve_candidate(
        auth_ctx=owner_ctx,
        candidate=MemoryCandidateInput(
            content="Live graph target fact",
            proposed_outcome=ResolutionOutcome.REINFORCE,
            target_memory_unit_id=u_g.memory_unit_id,
        ),
    )
    store.attach_graph_facts(
        auth_ctx=owner_ctx,
        memory_unit_id=u_g.memory_unit_id,
        graph_entities=(
            GraphEntityAssertionInput(
                entity_id="ent:g:1", entity_type="CONCEPT", canonical_key="c:1", label="C1"
            ),
        ),
    )
    r_g_ref = engine.resolve_candidate(
        auth_ctx=owner_ctx,
        candidate=MemoryCandidateInput(
            content="Refined live graph target fact",
            proposed_outcome=ResolutionOutcome.REFINE,
            target_memory_unit_id=u_g.memory_unit_id,
        ),
    )
    assert r_g_ref.memory_unit is not None
    store.retire_memory_unit_belief(auth_ctx=owner_ctx, memory_unit_id=r_g_ref.memory_unit.memory_unit_id)

    with db_pools.memory_connection() as conn:
        graph_events = conn.execute(
            """
            SELECT memory_unit_id, op_type, target_consumer, target_projection_name, generation_id, source_version
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s
              AND target_consumer = 'GRAPH_PROJECTION'
            ORDER BY event_seq ASC
            """,
            (tenant_id,),
        ).fetchall()
        legacy_any = conn.execute(
            """
            SELECT op_type
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s AND op_type IN ('METADATA_UPDATE', 'RETIRE_BELIEF')
            """,
            (tenant_id,),
        ).fetchall()
    assert legacy_any == []
    assert [
        (r["memory_unit_id"], r["op_type"], r["target_projection_name"], r["generation_id"], r["source_version"])
        for r in graph_events
    ] == [
        (u_g.memory_unit_id, "GRAPH_UPSERT", pname, 1, 1),
        (u_g.memory_unit_id, "GRAPH_UPSERT", pname, 1, 2),
        (u_g.memory_unit_id, "GRAPH_UPSERT", pname, 1, 3),
        (r_g_ref.memory_unit.memory_unit_id, "GRAPH_UPSERT", pname, 1, 1),
        (u_g.memory_unit_id, "GRAPH_RETIRE", pname, 1, 4),
        (r_g_ref.memory_unit.memory_unit_id, "GRAPH_RETIRE", pname, 1, 2),
    ]


# ---------------------------------------------------------------------------
# §4.5 Deletion v_del, Mechanism A vs B, 5-Source Inventory & Tests 1–22
# ---------------------------------------------------------------------------


def _mark_verified_absent(
    db_pools: DatabasePools,
    *,
    deletion_request_id: UUID,
    tenant_id: UUID,
    projection_name: str,
    generation_id: int,
    verified_at: datetime | None = None,
    set_verified_at_null: bool = False,
    status: str = "VERIFIED_ABSENT",
    store: MemoryFoundationStore | None = None,
) -> None:
    ts = None if set_verified_at_null else (verified_at or datetime.now(timezone.utc))
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_deletion_target_states (
                deletion_request_id, tenant_id, projection_name, generation_id,
                target_status_at_capture, status, verified_absent_at
            )
            VALUES (%s, %s, %s, %s, 'ACTIVE', %s, %s)
            ON CONFLICT (deletion_request_id, projection_name, generation_id)
            DO UPDATE SET status = EXCLUDED.status,
                          verified_absent_at = EXCLUDED.verified_absent_at,
                          updated_at = now()
            """,
            (deletion_request_id, tenant_id, projection_name, generation_id, status, ts),
        )
        if store is not None and status == "VERIFIED_ABSENT" and not set_verified_at_null:
            from orbi.modules.mod10_memory import InMemoryDerivedGraphAdapter

            adapter = store._derived_projection_adapters.get(projection_name)
            if adapter is None:
                adapter = InMemoryDerivedGraphAdapter()
                store._derived_projection_adapters[projection_name] = adapter
            req_row = conn.execute(
                "SELECT target_memory_unit_ids FROM orbi_memory.memory_deletion_requests WHERE deletion_request_id = %s",
                (deletion_request_id,),
            ).fetchone()
            t_ids = list(req_row["target_memory_unit_ids"] or ()) if req_row else []
            if t_ids:
                u_rows = conn.execute(
                    "SELECT memory_unit_id, source_version FROM orbi_memory.memory_units WHERE tenant_id = %s AND memory_unit_id = ANY(%s)",
                    (tenant_id, t_ids),
                ).fetchall()
                for urow in u_rows:
                    adapter.delete_unit_sources(
                        projection_name=projection_name,
                        generation_id=generation_id,
                        tenant_id=tenant_id,
                        memory_unit_id=urow["memory_unit_id"],
                        source_version=int(urow["source_version"]),
                    )


def _mark_graph_outbox_processed(
    db_pools: DatabasePools,
    *,
    tenant_id: UUID,
    projection_name: str,
    generation_id: int | None = None,
) -> None:
    with db_pools.memory_connection() as conn:
        if generation_id is None:
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'PROCESSED', processed_at = now(), updated_at = now()
                WHERE tenant_id = %s
                  AND target_consumer = 'GRAPH_PROJECTION'
                  AND target_projection_name = %s
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (tenant_id, projection_name),
            )
        else:
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'PROCESSED', processed_at = now(), updated_at = now()
                WHERE tenant_id = %s
                  AND target_consumer = 'GRAPH_PROJECTION'
                  AND target_projection_name = %s
                  AND generation_id = %s
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (tenant_id, projection_name, generation_id),
            )


def _insert_build(
    db_pools: DatabasePools,
    *,
    projection_name: str,
    generation_id: int,
    status: str = "READY",
    tenant_id: UUID | None = None,
    build_id: UUID | None = None,
    started_at: datetime | None = None,
    updated_at: datetime | None = None,
    completed_at: datetime | None = None,
) -> UUID:
    bid = build_id or uuid4()
    now_ts = datetime.now(timezone.utc)
    s_ts = started_at or now_ts
    u_ts = updated_at or s_ts
    c_ts = completed_at if completed_at is not None else (u_ts if status in ("READY", "FAILED", "CANCELLED") else None)
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_projection_builds (
                build_id, projection_name, generation_id, tenant_id, status,
                started_at, updated_at, completed_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (bid, projection_name, generation_id, tenant_id, status, s_ts, u_ts, c_ts),
        )
    return bid


def test_m6_7_s2_deletion_pg_only_v_del_freeze_and_live_target_fail_closed(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify PG-only v_del freeze across failure/retry/COMPLETED AND live target fail-closed + GRAPH_DELETE deduplication."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="vdel")
    _, authz, _, store = s2_env.make_store(m0_settings)

    # 1) PG-only mode: ACTIVE(v=1) -> REQUESTED(v=2) -> PENDING_PROPAGATION(v_del=3)
    #    -> FAILED_REQUIRES_RECONCILIATION (v_del=3) -> retry (v_del=3) -> COMPLETED (v_del=3)
    u_pg, ctx = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="PG-only v_del freeze")
    assert u_pg.source_version == 1

    req1 = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u_pg.memory_unit_id])
    assert store.get_memory_unit(u_pg.memory_unit_id).source_version == 2
    req1, ev1 = store.advance_deletion_to_pending_propagation(
        tenant_id=tenant_id, deletion_request_id=req1.deletion_request_id
    )
    assert ev1 is not None
    assert store.get_memory_unit(u_pg.memory_unit_id).source_version == 3  # v_del = 3

    # Force failure to exhaust attempts -> dual-table FAILED_REQUIRES_RECONCILIATION with frozen v_del=3
    orig_del = authz.delete_entity_tuples
    authz.delete_entity_tuples = lambda *a, **kw: (_ for _ in ()).throw(OpenFGAError("outage"))  # type: ignore[method-assign]
    try:
        ok = store.execute_deletion_outbox_event(
            tenant_id=tenant_id, event_id=ev1, max_attempts=1
        )
        assert ok is False
    finally:
        authz.delete_entity_tuples = orig_del  # type: ignore[method-assign]

    failed_req = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=req1.deletion_request_id)
    failed_u = store.get_memory_unit(u_pg.memory_unit_id)
    assert failed_req is not None and failed_req.status == DeletionState.FAILED_REQUIRES_RECONCILIATION
    assert failed_u is not None and failed_u.deletion_state == DeletionState.FAILED_REQUIRES_RECONCILIATION
    assert failed_u.source_version == 3
    assert store.authz_gate.filter_authorized_active_ids(
        auth_ctx=ctx, candidate_ids=[u_pg.memory_unit_id], active_belief_only=False
    ).authorized_ids == ()

    # Retry with include_failed_reconciliation=True -> v_del stays 3 and completes!
    retry_sum = store.reconcile_pending_deletions(
        tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True
    )
    assert retry_sum.completed == 1
    done_req = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=req1.deletion_request_id)
    done_u = store.get_memory_unit(u_pg.memory_unit_id)
    assert done_req is not None and done_req.status == DeletionState.COMPLETED
    assert done_req.pg_graph_done is True and done_req.graph_recomputed_done is True
    assert done_u is not None and done_u.deletion_state == DeletionState.COMPLETED
    assert done_u.source_version == 3
    assert done_u.deletion_completed_at is not None

    # 2) Live derived target without receipt -> fail-closed, pg_graph_done=TRUE, graph_recomputed_done=FALSE,
    #    1 GRAPH_DELETE(v_del), retry does NOT duplicate GRAPH_DELETE while PENDING/PROCESSING.
    pname = s2_env.register_target(
        projection_name=f"proj_live_{uuid4().hex[:8]}",
        status="ACTIVE",
        active_generation_id=1,
        serving_generation_id=1,
    )
    u_live, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Live target fail closed")
    req_live = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[u_live.memory_unit_id], execute_inline=True, max_attempts=1
    )
    # Stage 4 G.3: Expected projection lag defers cleanly (stays PENDING_PROPAGATION within SLA,
    # never sets graph_recomputed_done=TRUE, preserves pg_graph_done=TRUE).
    assert req_live.status == DeletionState.PENDING_PROPAGATION
    assert req_live.pg_graph_done is True
    assert req_live.graph_recomputed_done is False
    assert "MemoryDeletionDerivedTargetPendingError" in (req_live.last_error or "")
    u_live_after = store.get_memory_unit(u_live.memory_unit_id)
    assert u_live_after is not None and u_live_after.deletion_state == DeletionState.PENDING_PROPAGATION
    v_del_live = u_live_after.source_version

    # Retry while GRAPH_DELETE is still PENDING -> v_del unchanged AND still exactly 1 GRAPH_DELETE!
    store.reconcile_pending_deletions(
        tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1
    )
    assert store.get_memory_unit(u_live.memory_unit_id).source_version == v_del_live
    with db_pools.memory_connection() as conn:
        gd_rows = conn.execute(
            """
            SELECT source_version, generation_id
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s
              AND memory_unit_id = %s
              AND op_type = 'GRAPH_DELETE'
              AND target_projection_name = %s
            """,
            (tenant_id, u_live.memory_unit_id, pname),
        ).fetchall()
        ts_row = conn.execute(
            """
            SELECT status
            FROM orbi_memory.memory_deletion_target_states
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (req_live.deletion_request_id, pname),
        ).fetchone()
    assert len(gd_rows) == 1
    assert gd_rows[0]["source_version"] == v_del_live and gd_rows[0]["generation_id"] == 1
    assert ts_row is not None and ts_row["status"] == "PENDING"


def test_m6_7_s2_deletion_barrier_tests_1_to_8_mechanism_a_vs_b_and_malformed(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Deletion barrier Tests 1–8: Mechanism A vs B, DISABLED, break-glass audit, G1!=G2, malformed receipts, multi-gen live."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="bar18")
    _, _, _, store = s2_env.make_store(m0_settings)

    def _run_del_expect_blocked(content: str) -> tuple[Any, Any, MemoryAuthContext]:
        u, ctx = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content=content)
        req = store.initiate_durable_deletion(
            auth_ctx=ctx, target_memory_unit_ids=[u.memory_unit_id], execute_inline=True, max_attempts=1
        )
        assert req.status in (
            DeletionState.PENDING_PROPAGATION,
            DeletionState.FAILED_REQUIRES_RECONCILIATION,
        )
        assert req.pg_graph_done is True and req.graph_recomputed_done is False
        return u, req, ctx

    def _retry_expect_completed(req_id: UUID) -> Any:
        store.reconcile_pending_deletions(
            tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1
        )
        r = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=req_id)
        assert r is not None and r.status == DeletionState.COMPLETED
        assert r.graph_recomputed_done is True
        return r

    def _retry_expect_blocked(req_id: UUID) -> Any:
        store.reconcile_pending_deletions(
            tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1
        )
        r = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=req_id)
        assert r is not None and r.status in (
            DeletionState.PENDING_PROPAGATION,
            DeletionState.FAILED_REQUIRES_RECONCILIATION,
        )
        assert r.graph_recomputed_done is False
        return r

    def _drop_target(pname: str) -> None:
        with db_pools.memory_connection() as conn:
            conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (pname,))
            conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (pname,))
            conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (pname,))

    # Test 1: ACTIVE target (G=1) + exact VERIFIED_ABSENT receipt -> completes WITHOUT decommissioning P
    p1 = s2_env.register_target(
        projection_name=f"p1_act_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=1, serving_generation_id=1
    )
    _, r1, _ = _run_del_expect_blocked("Test 1 active target")
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p1, generation_id=1)
    _mark_verified_absent(db_pools, deletion_request_id=r1.deletion_request_id, tenant_id=tenant_id, projection_name=p1, generation_id=1, store=store)
    _retry_expect_completed(r1.deletion_request_id)
    with db_pools.memory_connection() as conn:
        t1 = conn.execute(
            "SELECT status, serving_generation_id FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
            (p1,),
        ).fetchone()
    assert t1["status"] == "ACTIVE" and t1["serving_generation_id"] == 1
    _drop_target(p1)

    # Test 2: DISABLED target without proof or VERIFIED_ABSENT (both active_generation_id=1 and 0) -> blocked
    for gen_val in (1, 0):
        p2 = s2_env.register_target(
            projection_name=f"p2_dis_{gen_val}_{uuid4().hex[:6]}",
            status="DISABLED",
            active_generation_id=gen_val,
            serving_generation_id=None,
            decommission_proof=None,
        )
        _run_del_expect_blocked(f"Test 2 disabled gen={gen_val}")
        _drop_target(p2)

    # Test 3: DISABLED target (no proof, G=1) + exact VERIFIED_ABSENT receipt -> completes via Mechanism A
    p3 = s2_env.register_target(
        projection_name=f"p3_dis_{uuid4().hex[:8]}",
        status="DISABLED",
        active_generation_id=1,
        serving_generation_id=None,
        decommission_proof=None,
    )
    _, r3, _ = _run_del_expect_blocked("Test 3 disabled with receipt")
    _mark_verified_absent(db_pools, deletion_request_id=r3.deletion_request_id, tenant_id=tenant_id, projection_name=p3, generation_id=1, store=store)
    _retry_expect_completed(r3.deletion_request_id)
    _drop_target(p3)

    # Test 4: DISABLED target + valid VERIFIED_EMPTY proof (with immutable MOD-15 audit!) -> completes via Mechanism B
    now_ts = datetime.now(timezone.utc)
    p4_created = now_ts - timedelta(minutes=5)
    p4 = s2_env.register_target(
        projection_name=f"p4_ve_{uuid4().hex[:8]}",
        status="DISABLED",
        active_generation_id=1,
        serving_generation_id=None,
        decommissioned_at=now_ts,
        decommission_proof="VERIFIED_EMPTY",
        last_verified_at=now_ts,
        last_drift_count=0,
        created_at=p4_created,
    )
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned",
        actor="system:decomm",
        outcome="SUCCESS",
        created_at=now_ts,
        details={
            "projection_name": p4,
            "generation_id": "1",
            "decommission_proof": "VERIFIED_EMPTY",
            "target_created_at": p4_created.isoformat(),
        },
    )
    u4, ctx4 = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 4 verified empty")
    r4 = store.initiate_durable_deletion(auth_ctx=ctx4, target_memory_unit_ids=[u4.memory_unit_id], execute_inline=True)
    assert r4.status == DeletionState.COMPLETED and r4.graph_recomputed_done is True
    with db_pools.app_connection() as conn:
        conn.execute("SET LOCAL session_replication_role = 'replica'")
        conn.execute(
            "DELETE FROM orbi_app.audit_events WHERE event_type LIKE 'memory.projection.%%' AND details ->> 'projection_name' = %s",
            (p4,),
        )
    _drop_target(p4)

    # Test 5: OPERATOR_ATTESTED_DESTROYED fails closed on missing/bad MOD-15 audit, succeeds ONLY on exact match
    p5 = s2_env.register_target(
        projection_name=f"p5_bg_{uuid4().hex[:8]}",
        status="DISABLED",
        active_generation_id=1,
        serving_generation_id=None,
        decommissioned_at=now_ts,
        decommission_proof="OPERATOR_ATTESTED_DESTROYED",
        decommission_reason="Cluster destroyed ticket #42",
    )
    _, r5, _ = _run_del_expect_blocked("Test 5 break-glass missing audit")
    # Bad outcome (FAILURE)
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned_break_glass",
        outcome="FAILURE",
        actor="operator:alice",
        details={"projection_name": p5, "generation_id": "1", "decommission_proof": "OPERATOR_ATTESTED_DESTROYED", "reason": "Cluster destroyed ticket #42"},
    )
    _retry_expect_blocked(r5.deletion_request_id)
    # Blank actor
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned_break_glass",
        outcome="SUCCESS",
        actor="   ",
        details={"projection_name": p5, "generation_id": "1", "decommission_proof": "OPERATOR_ATTESTED_DESTROYED", "reason": "Cluster destroyed ticket #42"},
    )
    _retry_expect_blocked(r5.deletion_request_id)
    # Mismatched reason
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned_break_glass",
        outcome="SUCCESS",
        actor="operator:alice",
        details={"projection_name": p5, "generation_id": "1", "decommission_proof": "OPERATOR_ATTESTED_DESTROYED", "reason": "Wrong ticket"},
    )
    _retry_expect_blocked(r5.deletion_request_id)
    # Exact match -> completes!
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned_break_glass",
        outcome="SUCCESS",
        actor="operator:alice",
        details={"projection_name": p5, "generation_id": "1", "decommission_proof": "OPERATOR_ATTESTED_DESTROYED", "reason": "Cluster destroyed ticket #42"},
    )
    # Note: remove the PENDING target state row captured earlier or set DECOMMISSIONED_VERIFIED (v9 Mechanism B rule)
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_deletion_target_states
            SET status = 'DECOMMISSIONED_VERIFIED'
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (r5.deletion_request_id, p5),
        )
    _retry_expect_completed(r5.deletion_request_id)
    _drop_target(p5)

    # Test 6 & Test 8: G1 receipt NEVER satisfies G2; live target with G1 verified + G2 unverified blocks until BOTH verified
    p68 = s2_env.register_target(
        projection_name=f"p68_{uuid4().hex[:8]}",
        status="REBUILDING",
        active_generation_id=2,
        serving_generation_id=1,
    )
    _insert_build(db_pools, projection_name=p68, generation_id=2, status="SNAPSHOTTING", tenant_id=tenant_id)
    _, r68, _ = _run_del_expect_blocked("Test 6 and 8 multi-gen")
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p68)
    _mark_verified_absent(db_pools, deletion_request_id=r68.deletion_request_id, tenant_id=tenant_id, projection_name=p68, generation_id=1, store=store)
    # Still blocked because G2 is unverified! (Test 6 & 8)
    _retry_expect_blocked(r68.deletion_request_id)

    # Test 7: Malformed receipts/proofs fail closed:
    # (a) VERIFIED_ABSENT with verified_absent_at IS NULL
    _mark_verified_absent(
        db_pools, deletion_request_id=r68.deletion_request_id, tenant_id=tenant_id, projection_name=p68, generation_id=2, set_verified_at_null=True
    )
    _retry_expect_blocked(r68.deletion_request_id)
    # (b) PRUNED receipt
    _mark_verified_absent(
        db_pools, deletion_request_id=r68.deletion_request_id, tenant_id=tenant_id, projection_name=p68, generation_id=2, status="PRUNED"
    )
    _retry_expect_blocked(r68.deletion_request_id)
    # (c) Valid VERIFIED_ABSENT on G2 BUT pending GRAPH_DELETE row still present
    _mark_verified_absent(
        db_pools, deletion_request_id=r68.deletion_request_id, tenant_id=tenant_id, projection_name=p68, generation_id=2, store=store
    )
    with db_pools.memory_connection() as conn:
        u68_id = r68.target_memory_unit_ids[0]
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status
            )
            VALUES (%s, %s, %s, 'GRAPH_DELETE', 'GRAPH_PROJECTION', %s, 2, 3, '{}'::jsonb, 'PENDING')
            """,
            (uuid4(), tenant_id, u68_id, p68),
        )
    _retry_expect_blocked(r68.deletion_request_id)
    # Clear pending outbox row AND mark G2 build READY -> now BOTH G1 & G2 are validly VERIFIED_ABSENT -> completes!
    with db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_projection_builds SET status = 'READY' WHERE projection_name = %s AND generation_id = 2",
            (p68,),
        )
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p68, generation_id=2)
    _retry_expect_completed(r68.deletion_request_id)
    _drop_target(p68)

    # Test 7 (malformed generation-level proof): VERIFIED_EMPTY with last_drift_count > 0 fails closed
    p7 = s2_env.register_target(
        projection_name=f"p7_drift_{uuid4().hex[:8]}",
        status="DISABLED",
        active_generation_id=1,
        serving_generation_id=None,
        decommissioned_at=now_ts,
        decommission_proof="VERIFIED_EMPTY",
        last_verified_at=now_ts,
        last_drift_count=2,
    )
    _run_del_expect_blocked("Test 7 drift > 0 blocks")
    _drop_target(p7)


def test_m6_7_s2_deletion_barrier_tests_9_to_13_historical_generations_and_unestablished(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Deletion barrier Tests 9–13: historical G1 after G2 cutover, independent verification, historical decomm proof, unestablished/orphaned/null-gen."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="bar913")
    _, _, _, store = s2_env.make_store(m0_settings)

    def _drop_target(pname: str) -> None:
        with db_pools.memory_connection() as conn:
            conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (pname,))
            conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (pname,))
            conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (pname,))

    # Test 9 (both with historical READY G1 build AND with NO build row for G1) + Test 10 + Test 11
    for with_g1_build in (True, False):
        p9 = s2_env.register_target(
            projection_name=f"p9_{int(with_g1_build)}_{uuid4().hex[:6]}",
            status="ACTIVE",
            active_generation_id=2,
            serving_generation_id=2,
            created_at=datetime.now(timezone.utc) - timedelta(hours=2),
        )
        if with_g1_build:
            _insert_build(
                db_pools,
                projection_name=p9,
                generation_id=1,
                status="READY",
                started_at=datetime.now(timezone.utc) - timedelta(hours=1),
            )
        u9, ctx9 = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content=f"Test 9 build={with_g1_build}")
        r9 = store.initiate_durable_deletion(
            auth_ctx=ctx9, target_memory_unit_ids=[u9.memory_unit_id], execute_inline=True, max_attempts=1
        )
        assert r9.status != DeletionState.COMPLETED and r9.graph_recomputed_done is False
        _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p9)
        # Verify ONLY G2 -> MUST remain blocked on historical G1! (Test 9 & Test 13a)
        _mark_verified_absent(db_pools, deletion_request_id=r9.deletion_request_id, tenant_id=tenant_id, projection_name=p9, generation_id=2, store=store)
        store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
        assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r9.deletion_request_id).status != DeletionState.COMPLETED

        # Now verify G1 too -> completes while P stays ACTIVE serving G2! (Test 11)
        _mark_verified_absent(db_pools, deletion_request_id=r9.deletion_request_id, tenant_id=tenant_id, projection_name=p9, generation_id=1, store=store)
        store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
        r9_done = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r9.deletion_request_id)
        assert r9_done.status == DeletionState.COMPLETED and r9_done.graph_recomputed_done is True
        _drop_target(p9)

    # Test 10: Historical G1 verified while active G2 unverified -> remains blocked
    p10 = s2_env.register_target(
        projection_name=f"p10_{uuid4().hex[:8]}",
        status="ACTIVE",
        active_generation_id=2,
        serving_generation_id=2,
    )
    u10, ctx10 = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 10 G1 ok G2 unverified")
    r10 = store.initiate_durable_deletion(auth_ctx=ctx10, target_memory_unit_ids=[u10.memory_unit_id], execute_inline=True, max_attempts=1)
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p10)
    _mark_verified_absent(db_pools, deletion_request_id=r10.deletion_request_id, tenant_id=tenant_id, projection_name=p10, generation_id=1)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r10.deletion_request_id).graph_recomputed_done is False
    _drop_target(p10)

    # Test 12: Historical G1 with valid MOD-15 decommission proof satisfies ONLY G1 (never G2)
    t_old = datetime.now(timezone.utc) - timedelta(hours=3)
    t_build = datetime.now(timezone.utc) - timedelta(hours=2)
    t_decomm = datetime.now(timezone.utc) - timedelta(hours=1)
    p12 = s2_env.register_target(
        projection_name=f"p12_{uuid4().hex[:8]}",
        status="ACTIVE",
        active_generation_id=2,
        serving_generation_id=2,
        created_at=t_old,
    )
    b12_id = _insert_build(db_pools, projection_name=p12, generation_id=1, status="READY", started_at=t_build, updated_at=t_build, completed_at=t_build)
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned",
        actor="system:decomm",
        outcome="SUCCESS",
        created_at=t_decomm,
        details={
            "projection_name": p12,
            "generation_id": "1",
            "decommission_proof": "VERIFIED_EMPTY",
            "build_id": str(b12_id),
        },
    )
    u12, ctx12 = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 12 hist G1 decomm")
    r12 = store.initiate_durable_deletion(auth_ctx=ctx12, target_memory_unit_ids=[u12.memory_unit_id], execute_inline=True, max_attempts=1)
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p12)
    # Still blocked on G2!
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r12.deletion_request_id).graph_recomputed_done is False
    # Verify G2 (and drain any re-enqueued GRAPH_DELETE) -> completes because G1 is satisfied by Mechanism B and G2 by Mechanism A!
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p12)
    _mark_verified_absent(db_pools, deletion_request_id=r12.deletion_request_id, tenant_id=tenant_id, projection_name=p12, generation_id=2, store=store)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r12.deletion_request_id).status == DeletionState.COMPLETED
    _drop_target(p12)

    # Test 13b: Historical FAILED/CANCELLED build for G1 blocks unless G1 satisfied
    p13b = s2_env.register_target(
        projection_name=f"p13b_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=2, serving_generation_id=2
    )
    _insert_build(db_pools, projection_name=p13b, generation_id=1, status="FAILED")
    u13b, ctx13b = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 13b failed G1 build")
    r13b = store.initiate_durable_deletion(auth_ctx=ctx13b, target_memory_unit_ids=[u13b.memory_unit_id], execute_inline=True, max_attempts=1)
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p13b)
    _mark_verified_absent(db_pools, deletion_request_id=r13b.deletion_request_id, tenant_id=tenant_id, projection_name=p13b, generation_id=2)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r13b.deletion_request_id).graph_recomputed_done is False
    _drop_target(p13b)

    # Test 13c & 13d: Orphaned outbox row after target deletion AND generation_id IS NULL outbox row both fail closed
    p13c = s2_env.track_projection(f"p13c_orphan_{uuid4().hex[:8]}")
    u13c, ctx13c = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 13c orphaned outbox")
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, '{}'::jsonb, 'PROCESSED', now())
            """,
            (uuid4(), tenant_id, u13c.memory_unit_id, p13c),
        )
    r13c = store.initiate_durable_deletion(auth_ctx=ctx13c, target_memory_unit_ids=[u13c.memory_unit_id], execute_inline=True, max_attempts=1)
    assert r13c.status != DeletionState.COMPLETED and r13c.graph_recomputed_done is False
    _drop_target(p13c)

    p13d = s2_env.track_projection(f"p13d_nullgen_{uuid4().hex[:8]}")
    u13d, ctx13d = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 13d null gen outbox")
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, NULL, 1, '{}'::jsonb, 'PROCESSED', now())
            """,
            (uuid4(), tenant_id, u13d.memory_unit_id, p13d),
        )
    r13d = store.initiate_durable_deletion(auth_ctx=ctx13d, target_memory_unit_ids=[u13d.memory_unit_id], execute_inline=True, max_attempts=1)
    assert r13d.status != DeletionState.COMPLETED and r13d.graph_recomputed_done is False
    _drop_target(p13d)


def test_m6_7_s2_deletion_barrier_tests_14_to_16_deleted_target_audit_and_anti_reuse(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Deletion barrier Tests 14–16: deleted target discovered via MOD-15 audit, missing gen identity fail-closed, and all historical anti-reuse rejections."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="bar1416")
    _, _, _, store = s2_env.make_store(m0_settings)

    def _clear_proj_audits(pname: str) -> None:
        with db_pools.app_connection() as conn:
            conn.execute("SET LOCAL session_replication_role = 'replica'")
            conn.execute(
                "DELETE FROM orbi_app.audit_events WHERE event_type LIKE 'memory.projection.%%' AND details ->> 'projection_name' = %s",
                (pname,),
            )

    # Test 14: Target row deleted (cascading builds), surviving MOD-15 audit identifies G1 -> blocks unless satisfied
    p14 = s2_env.register_target(projection_name=f"p14_del_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=1, serving_generation_id=1)
    _insert_build(db_pools, projection_name=p14, generation_id=1, status="READY")
    s2_env.insert_projection_audit(
        event_type="memory.projection.activated",
        details={"projection_name": p14, "generation_id": "1"},
    )
    # Delete target (cascades memory_projection_builds!)
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (p14,))
    u14, ctx14 = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 14 deleted target audit")
    r14 = store.initiate_durable_deletion(auth_ctx=ctx14, target_memory_unit_ids=[u14.memory_unit_id], execute_inline=True, max_attempts=1)
    assert r14.status != DeletionState.COMPLETED and r14.graph_recomputed_done is False
    # Satisfy (p14, 1) via Mechanism A -> completes!
    _mark_verified_absent(db_pools, deletion_request_id=r14.deletion_request_id, tenant_id=tenant_id, projection_name=p14, generation_id=1, store=store)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r14.deletion_request_id).status == DeletionState.COMPLETED
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (p14,))
    _clear_proj_audits(p14)

    # Test 15: Deleted target + surviving target_deleted audit missing generation_id -> fails closed!
    p15 = s2_env.track_projection(f"p15_nog_{uuid4().hex[:8]}")
    s2_env.insert_projection_audit(
        event_type="memory.projection.target_deleted",
        details={"projection_name": p15},  # missing generation_id!
    )
    u15, ctx15 = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 15 missing gen identity")
    r15 = store.initiate_durable_deletion(auth_ctx=ctx15, target_memory_unit_ids=[u15.memory_unit_id], execute_inline=True, max_attempts=1)
    assert r15.status != DeletionState.COMPLETED and r15.graph_recomputed_done is False
    _clear_proj_audits(p15)

    # Pure PG-only after cleanup still completes!
    u15_ok, ctx15_ok = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 15 clean PG only")
    r15_ok = store.initiate_durable_deletion(auth_ctx=ctx15_ok, target_memory_unit_ids=[u15_ok.memory_unit_id], execute_inline=True)
    assert r15_ok.status == DeletionState.COMPLETED

    # Test 16: Historical decommission proof for G1 rejected on reuse/recreation vectors (a, b, c)
    base = datetime.now(timezone.utc) - timedelta(hours=2)
    t_decomm = base + timedelta(minutes=30)
    t_later = base + timedelta(minutes=45)

    # 16a: Target recreated at or after a.created_at (t.created_at >= a.created_at)
    p16a = s2_env.register_target(
        projection_name=f"p16a_{uuid4().hex[:8]}",
        status="ACTIVE",
        active_generation_id=2,
        serving_generation_id=2,
        created_at=t_later,
    )
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned",
        actor="system:decomm",
        created_at=t_decomm,
        details={"projection_name": p16a, "generation_id": "1", "decommission_proof": "VERIFIED_EMPTY"},
    )
    u16a, ctx16a = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 16a recreated target")
    r16a = store.initiate_durable_deletion(auth_ctx=ctx16a, target_memory_unit_ids=[u16a.memory_unit_id], execute_inline=True, max_attempts=1)
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p16a)
    _mark_verified_absent(db_pools, deletion_request_id=r16a.deletion_request_id, tenant_id=tenant_id, projection_name=p16a, generation_id=2)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r16a.deletion_request_id).graph_recomputed_done is False
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (p16a,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (p16a,))
        conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (p16a,))
    _clear_proj_audits(p16a)

    # 16b: Second/later build for (P, 1) with updated_at > a.created_at (and distinct build_id)
    p16b = s2_env.register_target(
        projection_name=f"p16b_{uuid4().hex[:8]}",
        status="ACTIVE",
        active_generation_id=2,
        serving_generation_id=2,
        created_at=base,
    )
    b_orig = _insert_build(db_pools, projection_name=p16b, generation_id=1, status="READY", started_at=base + timedelta(minutes=5), updated_at=t_later, completed_at=t_later)
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned",
        actor="system:decomm",
        created_at=t_decomm,
        details={"projection_name": p16b, "generation_id": "1", "decommission_proof": "VERIFIED_EMPTY", "build_id": str(b_orig)},
    )
    u16b, ctx16b = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 16b later build update")
    r16b = store.initiate_durable_deletion(auth_ctx=ctx16b, target_memory_unit_ids=[u16b.memory_unit_id], execute_inline=True, max_attempts=1)
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p16b)
    _mark_verified_absent(db_pools, deletion_request_id=r16b.deletion_request_id, tenant_id=tenant_id, projection_name=p16b, generation_id=2)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r16b.deletion_request_id).graph_recomputed_done is False
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (p16b,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (p16b,))
        conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (p16b,))
    _clear_proj_audits(p16b)

    # 16c: Later GRAPH_PROJECTION outbox row for (P, 1) with created_at >= a.created_at
    p16c = s2_env.register_target(
        projection_name=f"p16c_{uuid4().hex[:8]}",
        status="ACTIVE",
        active_generation_id=2,
        serving_generation_id=2,
        created_at=base,
    )
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned",
        actor="system:decomm",
        created_at=t_decomm,
        details={"projection_name": p16c, "generation_id": "1", "decommission_proof": "VERIFIED_EMPTY"},
    )
    u16c, ctx16c = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 16c later outbox")
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status,
                created_at, updated_at, processed_at
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, '{}'::jsonb, 'PROCESSED', %s, %s, %s)
            """,
            (uuid4(), tenant_id, u16c.memory_unit_id, p16c, t_later, t_later, t_later),
        )
    r16c = store.initiate_durable_deletion(auth_ctx=ctx16c, target_memory_unit_ids=[u16c.memory_unit_id], execute_inline=True, max_attempts=1)
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p16c)
    _mark_verified_absent(db_pools, deletion_request_id=r16c.deletion_request_id, tenant_id=tenant_id, projection_name=p16c, generation_id=2)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r16c.deletion_request_id).graph_recomputed_done is False
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (p16c,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (p16c,))
        conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (p16c,))
    _clear_proj_audits(p16c)


def test_m6_7_s2_deletion_barrier_test_17_concurrent_finalization_all_orderings(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Test 17a–17e: Multi-connection PostgreSQL concurrency tests for finalization vs. target deletion/registration."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="t17")
    _, _, _, store = s2_env.make_store(m0_settings)

    def _prep_deletion_ready_to_finalize(content: str) -> tuple[Any, Any]:
        u, ctx = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content=content)
        req = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u.memory_unit_id])
        req, _ = store.advance_deletion_to_pending_propagation(
            tenant_id=tenant_id, deletion_request_id=req.deletion_request_id
        )
        store._prune_graph_and_openfga_for_request(
            tenant_id=tenant_id,
            deletion_request_id=req.deletion_request_id,
            actor="system:test17",
            correlation_id=uuid4(),
        )
        return u, req

    # 17a (Ordering 1 — Finalizer holds FOR SHARE first vs. raw SQL DELETE):
    # Raw SQL DELETE blocks until Finalizer finishes, and Finalizer aborts COMPLETED!
    p17a = s2_env.register_target(projection_name=f"p17a_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=1, serving_generation_id=1)
    _, r17a = _prep_deletion_ready_to_finalize("Test 17a finalizer first")
    finalizer_holds_share = threading.Event()
    release_finalizer = threading.Event()
    raw_delete_finished = threading.Event()
    raw_delete_blocked_during_share = [False]
    errs_17a: list[Exception] = []

    def _after_share_17a() -> None:
        finalizer_holds_share.set()
        release_finalizer.wait(timeout=5.0)

    def _raw_delete_17a() -> None:
        try:
            finalizer_holds_share.wait(timeout=5.0)
            with db_pools.memory_connection() as conn:
                conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (p17a,))
            raw_delete_finished.set()
        except Exception as exc:
            errs_17a.append(exc)

    store._on_after_finalization_target_lock = _after_share_17a
    t_del = threading.Thread(target=_raw_delete_17a)
    t_del.start()
    try:
        def _release_after_check() -> None:
            finalizer_holds_share.wait(timeout=5.0)
            time.sleep(0.25)
            raw_delete_blocked_during_share[0] = not raw_delete_finished.is_set()
            release_finalizer.set()

        t_rel = threading.Thread(target=_release_after_check)
        t_rel.start()
        with pytest.raises(MemoryDeletionDerivedTargetPendingError):
            store._finalize_completed_deletion(
                tenant_id=tenant_id,
                deletion_request_id=r17a.deletion_request_id,
                event_id=None,
                correlation_id=uuid4(),
            )
        t_rel.join(timeout=5.0)
        t_del.join(timeout=5.0)
    finally:
        store._on_after_finalization_target_lock = None
    assert errs_17a == []
    assert raw_delete_blocked_during_share[0] is True
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r17a.deletion_request_id).status != DeletionState.COMPLETED
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (p17a,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (p17a,))

    # 17b (Ordering 2a — Sanctioned lifecycle writer holds 3.5 EXCLUSIVE first -> commits new target -> Finalizer wakes & aborts)
    p17b = s2_env.track_projection(f"p17b_{uuid4().hex[:8]}")
    _, r17b = _prep_deletion_ready_to_finalize("Test 17b writer first")
    writer_holds_excl = threading.Event()
    finalizer_result_17b: list[Any] = []

    def _sanctioned_writer_17b() -> None:
        with db_pools.memory_connection() as conn:
            conn.execute(
                "SELECT pg_advisory_xact_lock(%s, %s)",
                (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
            )
            writer_holds_excl.set()
            time.sleep(0.2)
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_projection_targets (
                    projection_name, projection_kind, backend_type, status, active_generation_id, serving_generation_id
                )
                VALUES (%s, 'DERIVED_GRAPH', 'IN_MEMORY_TEST', 'ACTIVE', 1, 1)
                """,
                (p17b,),
            )

    t_w17b = threading.Thread(target=_sanctioned_writer_17b)
    t_w17b.start()
    writer_holds_excl.wait(timeout=5.0)
    try:
        store._finalize_completed_deletion(
            tenant_id=tenant_id,
            deletion_request_id=r17b.deletion_request_id,
            event_id=None,
            correlation_id=uuid4(),
        )
    except MemoryDeletionDerivedTargetPendingError as exc:
        finalizer_result_17b.append(exc)
    t_w17b.join(timeout=5.0)
    assert len(finalizer_result_17b) == 1
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r17b.deletion_request_id).status != DeletionState.COMPLETED
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (p17b,))

    # 17c (Finalizer-first holds 3.5 SHARED -> sanctioned writer requesting 3.5 EXCLUSIVE waits until COMPLETED commits)
    p17c = s2_env.track_projection(f"p17c_{uuid4().hex[:8]}")
    _, r17c = _prep_deletion_ready_to_finalize("Test 17c finalizer first pg only")
    fin_holds_35 = threading.Event()
    release_fin_17c = threading.Event()
    writer_acquired_35 = threading.Event()
    writer_waited_17c = [False]

    def _before_target_lock_17c() -> None:
        fin_holds_35.set()
        release_fin_17c.wait(timeout=5.0)

    def _writer_17c() -> None:
        fin_holds_35.wait(timeout=5.0)
        with db_pools.memory_connection() as conn:
            conn.execute(
                "SELECT pg_advisory_xact_lock(%s, %s)",
                (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
            )
            writer_acquired_35.set()

    store._on_before_finalization_target_lock = _before_target_lock_17c
    t_w17c = threading.Thread(target=_writer_17c)
    t_w17c.start()
    try:
        def _rel_17c() -> None:
            fin_holds_35.wait(timeout=5.0)
            time.sleep(0.25)
            writer_waited_17c[0] = not writer_acquired_35.is_set()
            release_fin_17c.set()

        t_rel = threading.Thread(target=_rel_17c)
        t_rel.start()
        done_17c = store._finalize_completed_deletion(
            tenant_id=tenant_id,
            deletion_request_id=r17c.deletion_request_id,
            event_id=None,
            correlation_id=uuid4(),
        )
        t_rel.join(timeout=5.0)
        t_w17c.join(timeout=5.0)
    finally:
        store._on_before_finalization_target_lock = None
    assert writer_waited_17c[0] is True
    assert done_17c is not None and done_17c.status == DeletionState.COMPLETED

    # 17d (Ordering 2b — Raw SQL DELETE acquires row lock FIRST before Finalizer runs SELECT ... FOR SHARE):
    # (i) With surviving audit trace -> Finalizer wakes after TM_Deleted and STILL fails closed!
    p17d_i = s2_env.register_target(projection_name=f"p17di_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=1, serving_generation_id=1)
    s2_env.insert_projection_audit(event_type="memory.projection.activated", details={"projection_name": p17d_i, "generation_id": "1"})
    _, r17di = _prep_deletion_ready_to_finalize("Test 17d-i surviving trace")
    raw_del_locked = threading.Event()
    commit_raw_del = threading.Event()

    def _raw_del_17di() -> None:
        with db_pools.memory_connection() as conn:
            conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (p17d_i,))
            raw_del_locked.set()
            commit_raw_del.wait(timeout=5.0)

    def _before_share_17di() -> None:
        # Release raw delete shortly after finalizer starts blocking on FOR SHARE
        threading.Timer(0.2, commit_raw_del.set).start()

    store._on_before_finalization_target_lock = _before_share_17di
    t_rd1 = threading.Thread(target=_raw_del_17di)
    t_rd1.start()
    raw_del_locked.wait(timeout=5.0)
    try:
        with pytest.raises(MemoryDeletionDerivedTargetPendingError):
            store._finalize_completed_deletion(
                tenant_id=tenant_id,
                deletion_request_id=r17di.deletion_request_id,
                event_id=None,
                correlation_id=uuid4(),
            )
    finally:
        store._on_before_finalization_target_lock = None
        commit_raw_del.set()
        t_rd1.join(timeout=5.0)
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (p17d_i,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (p17d_i,))
    with db_pools.app_connection() as conn:
        conn.execute("SET LOCAL session_replication_role = 'replica'")
        conn.execute(
            "DELETE FROM orbi_app.audit_events WHERE event_type LIKE 'memory.projection.%%' AND details ->> 'projection_name' = %s",
            (p17d_i,),
        )

    # (ii) Trace-free Option B boundary documentation test: raw SQL DELETE (0 audits, 0 receipts, 0 outbox rows)
    p17d_ii = s2_env.register_target(projection_name=f"p17dii_{uuid4().hex[:8]}", status="DISABLED", active_generation_id=1, serving_generation_id=None)
    _, r17dii = _prep_deletion_ready_to_finalize("Test 17d-ii trace-free Option B boundary")
    # Remove the deletion target state row so ZERO trace remains once raw SQL DELETE commits
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (p17d_ii,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (p17d_ii,))
    raw_del_locked2 = threading.Event()
    commit_raw_del2 = threading.Event()

    def _raw_del_17dii() -> None:
        with db_pools.memory_connection() as conn:
            conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (p17d_ii,))
            raw_del_locked2.set()
            commit_raw_del2.wait(timeout=5.0)

    store._on_before_finalization_target_lock = lambda: threading.Timer(0.2, commit_raw_del2.set).start()
    t_rd2 = threading.Thread(target=_raw_del_17dii)
    t_rd2.start()
    raw_del_locked2.wait(timeout=5.0)
    try:
        # Explicitly verifies Option B boundary: PostgreSQL TM_Deleted skips deleted row -> PG-only state
        res_17dii = store._finalize_completed_deletion(
            tenant_id=tenant_id,
            deletion_request_id=r17dii.deletion_request_id,
            event_id=None,
            correlation_id=uuid4(),
        )
        assert res_17dii is not None and res_17dii.status == DeletionState.COMPLETED
    finally:
        store._on_before_finalization_target_lock = None
        commit_raw_del2.set()
        t_rd2.join(timeout=5.0)

    # 17e (Ordering 2c — Prior raw SQL DELETE committed before Finalizer starts: surviving-trace fails closed)
    p17e = s2_env.register_target(projection_name=f"p17e_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=1, serving_generation_id=1)
    s2_env.insert_projection_audit(event_type="memory.projection.activated", details={"projection_name": p17e, "generation_id": "1"})
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (p17e,))
    _, r17e = _prep_deletion_ready_to_finalize("Test 17e prior raw delete surviving trace")
    with pytest.raises(MemoryDeletionDerivedTargetPendingError):
        store._finalize_completed_deletion(
            tenant_id=tenant_id,
            deletion_request_id=r17e.deletion_request_id,
            event_id=None,
            correlation_id=uuid4(),
        )


def test_m6_7_s2_producer_advisory_lock_handshake_test_18_both_orderings(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Test 18a & 18b: Multi-connection PostgreSQL concurrency proving producer Level 3.5 shared lock serializes against exclusive lifecycle writer."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="t18")
    _, _, _, store = s2_env.make_store(m0_settings)

    # 18a (Lifecycle writer-first): Writer holds 3.5 EXCLUSIVE, inserts brand-new ACTIVE target & commits ->
    # concurrent producer (create_memory_unit) blocks at Level 3.5 until commit, then observes new target & emits GRAPH_UPSERT!
    p18a = s2_env.track_projection(f"p18a_{uuid4().hex[:8]}")
    writer_holds = threading.Event()
    producer_unit: list[Any] = []
    errs: list[Exception] = []

    def _writer_18a() -> None:
        try:
            with db_pools.memory_connection() as conn:
                conn.execute(
                    "SELECT pg_advisory_xact_lock(%s, %s)",
                    (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
                )
                writer_holds.set()
                time.sleep(0.25)
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_projection_targets (
                        projection_name, projection_kind, backend_type, status, active_generation_id, serving_generation_id
                    )
                    VALUES (%s, 'DERIVED_GRAPH', 'IN_MEMORY_TEST', 'ACTIVE', 1, 1)
                    """,
                    (p18a,),
                )
        except Exception as exc:
            errs.append(exc)

    def _producer_18a() -> None:
        try:
            writer_holds.wait(timeout=5.0)
            u = store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=user_id,
                content="Test 18a producer observes post-commit target",
            )
            producer_unit.append(u)
        except Exception as exc:
            errs.append(exc)

    tw = threading.Thread(target=_writer_18a)
    tp = threading.Thread(target=_producer_18a)
    tw.start()
    tp.start()
    tw.join(timeout=15.0)
    tp.join(timeout=15.0)
    assert errs == []
    assert len(producer_unit) == 1
    with db_pools.memory_connection() as conn:
        g_rows = conn.execute(
            """
            SELECT op_type, generation_id, source_version
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s
              AND memory_unit_id = %s
              AND target_consumer = 'GRAPH_PROJECTION'
              AND target_projection_name = %s
            """,
            (tenant_id, producer_unit[0].memory_unit_id, p18a),
        ).fetchall()
    assert len(g_rows) == 1 and g_rows[0]["op_type"] == "GRAPH_UPSERT" and g_rows[0]["generation_id"] == 1

    # 18b (Producer-first): Producer acquires 3.5 SHARED after mutating memory_units ->
    # exclusive lifecycle writer blocks at Level 3.5 until producer writes GRAPH_RETIRE & commits,
    # then immediately observes the committed GRAPH_RETIRE row under READ COMMITTED!
    ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal=format_ref("user", user_id),
    )
    prod_holds_35 = threading.Event()
    release_prod = threading.Event()
    writer_saw_retire = [False]
    writer_blocked_while_prod_held = [False]
    writer_got_lock = threading.Event()

    def _after_prod_lock() -> None:
        prod_holds_35.set()
        release_prod.wait(timeout=5.0)

    def _writer_18b() -> None:
        try:
            prod_holds_35.wait(timeout=5.0)
            with db_pools.memory_connection() as conn:
                conn.execute(
                    "SELECT pg_advisory_xact_lock(%s, %s)",
                    (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
                )
                writer_got_lock.set()
                found = conn.execute(
                    """
                    SELECT 1
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s
                      AND memory_unit_id = %s
                      AND op_type = 'GRAPH_RETIRE'
                      AND target_projection_name = %s
                    """,
                    (tenant_id, producer_unit[0].memory_unit_id, p18a),
                ).fetchone()
                writer_saw_retire[0] = found is not None
        except Exception as exc:
            errs.append(exc)

    store._on_after_producer_advisory_lock = _after_prod_lock
    tw2 = threading.Thread(target=_writer_18b)
    tw2.start()
    try:
        def _rel_prod() -> None:
            prod_holds_35.wait(timeout=5.0)
            time.sleep(0.25)
            writer_blocked_while_prod_held[0] = not writer_got_lock.is_set()
            release_prod.set()

        tr = threading.Thread(target=_rel_prod)
        tr.start()
        store.retire_memory_unit_belief(auth_ctx=ctx, memory_unit_id=producer_unit[0].memory_unit_id)
        tr.join(timeout=5.0)
        tw2.join(timeout=10.0)
    finally:
        store._on_after_producer_advisory_lock = None

    assert errs == []
    assert writer_blocked_while_prod_held[0] is True
    assert writer_saw_retire[0] is True


def test_m6_7_s2_audit_classifier_bigint_and_span_limit_tests_19_to_22(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Tests 19–22: 3-category fail-closed audit classifier, 19-digit pre-int() BIGINT validation, and direct span limit & non-inference."""
    assert _DIRECT_GENERATION_SPAN_LIMIT == 10_000
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="t1922")
    _, _, _, store = s2_env.make_store(m0_settings, direct_generation_span_limit=5)

    def _clear_all(pname: str) -> None:
        with db_pools.memory_connection() as conn:
            conn.execute("DELETE FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s", (pname,))
            conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE target_projection_name = %s", (pname,))
            conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (pname,))
        with db_pools.app_connection() as conn:
            conn.execute("SET LOCAL session_replication_role = 'replica'")
            conn.execute(
                "DELETE FROM orbi_app.audit_events WHERE event_type LIKE 'memory.projection.%%' AND details ->> 'projection_name' = %s",
                (pname,),
            )

    # Test 19: Valid historical G1 followed by malformed Category 1 OR unknown Category 3 audit ALWAYS fails closed
    for ev_type, bad_gen in (
        ("memory.projection.rebuild_started", None),
        ("memory.projection.cutover", ""),
        ("memory.projection.target_deleted", "abc"),
        ("memory.projection.decommissioned", "0"),
        ("memory.projection.custom_unknown_event", "-1"),
        ("memory.projection.custom_unknown_event", {"nested": 1}),
    ):
        p19 = s2_env.register_target(projection_name=f"p19_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=1, serving_generation_id=1)
        s2_env.insert_projection_audit(event_type="memory.projection.activated", details={"projection_name": p19, "generation_id": "1"})
        s2_env.insert_projection_audit(event_type=ev_type, details={"projection_name": p19, "generation_id": bad_gen})
        u19, ctx19 = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content=f"Test 19 {ev_type}")
        r19 = store.initiate_durable_deletion(auth_ctx=ctx19, target_memory_unit_ids=[u19.memory_unit_id], execute_inline=True, max_attempts=1)
        _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p19)
        _mark_verified_absent(db_pools, deletion_request_id=r19.deletion_request_id, tenant_id=tenant_id, projection_name=p19, generation_id=1)
        store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
        assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r19.deletion_request_id).graph_recomputed_done is False
        _clear_all(p19)

    # Test 20a: Legitimate memory.projection.registered with omitted / NULL / '0' while live target exists & 0 target_deleted -> completes
    p20a = s2_env.register_target(projection_name=f"p20a_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=1, serving_generation_id=1)
    s2_env.insert_projection_audit(event_type="memory.projection.registered", details={"projection_name": p20a})
    s2_env.insert_projection_audit(event_type="memory.projection.registered", details={"projection_name": p20a, "generation_id": None})
    s2_env.insert_projection_audit(event_type="memory.projection.registered", details={"projection_name": p20a, "generation_id": "0"})
    u20a, ctx20a = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 20a legitimate registered")
    r20a = store.initiate_durable_deletion(auth_ctx=ctx20a, target_memory_unit_ids=[u20a.memory_unit_id], execute_inline=True, max_attempts=1)
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p20a)
    _mark_verified_absent(db_pools, deletion_request_id=r20a.deletion_request_id, tenant_id=tenant_id, projection_name=p20a, generation_id=1, store=store)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r20a.deletion_request_id).status == DeletionState.COMPLETED

    # Test 20b: Malformed generation_id="bad" on registered (even while live) AND omitted/'0' after target deleted -> fail closed!
    s2_env.insert_projection_audit(event_type="memory.projection.registered", details={"projection_name": p20a, "generation_id": "bad"})
    u20b1, ctx20b1 = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 20b malformed registered")
    r20b1 = store.initiate_durable_deletion(auth_ctx=ctx20b1, target_memory_unit_ids=[u20b1.memory_unit_id], execute_inline=True, max_attempts=1)
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p20a)
    _mark_verified_absent(db_pools, deletion_request_id=r20b1.deletion_request_id, tenant_id=tenant_id, projection_name=p20a, generation_id=1)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r20b1.deletion_request_id).graph_recomputed_done is False
    _clear_all(p20a)

    p20b2 = s2_env.track_projection(f"p20b2_{uuid4().hex[:8]}")
    s2_env.insert_projection_audit(event_type="memory.projection.registered", details={"projection_name": p20b2, "generation_id": "0"})
    u20b2, ctx20b2 = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 20b deleted registered")
    r20b2 = store.initiate_durable_deletion(auth_ctx=ctx20b2, target_memory_unit_ids=[u20b2.memory_unit_id], execute_inline=True, max_attempts=1)
    assert r20b2.graph_recomputed_done is False
    _clear_all(p20b2)

    # Test 21a: Maximum valid BIGINT = 9223372036854775807 -> accepted as VALID BIGINT, fails closed specifically
    # with generation_span_exceeds_direct_evaluation_limit (NOT generation_id_invalid_or_out_of_range), zero OOM/hang!
    p21a = s2_env.track_projection(f"p21a_{uuid4().hex[:8]}")
    s2_env.insert_projection_audit(
        event_type="memory.projection.activated",
        details={"projection_name": p21a, "generation_id": "9223372036854775807"},
    )
    with db_pools.memory_connection() as conn:
        inv21a = store._collect_deletion_generation_dependencies(
            conn, tenant_id=tenant_id, deletion_request_id=None, target_unit_ids=()
        )
    reasons_21a = [b["reason"] for b in inv21a["unestablished_blockers"] if b["projection_name"] == p21a]
    assert reasons_21a == ["generation_span_exceeds_direct_evaluation_limit"]
    assert inv21a["max_gen_by_projection"][p21a] == 9223372036854775807
    _clear_all(p21a)

    # Test 21b: MAX_BIGINT + 1 = 9223372036854775808 -> generation_id_invalid_or_out_of_range (never crashes/truncates)
    p21b = s2_env.register_target(projection_name=f"p21b_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=1, serving_generation_id=1)
    s2_env.insert_projection_audit(
        event_type="memory.projection.activated",
        details={"projection_name": p21b, "generation_id": "9223372036854775808"},
    )
    with db_pools.memory_connection() as conn:
        inv21b = store._collect_deletion_generation_dependencies(
            conn, tenant_id=tenant_id, deletion_request_id=None, target_unit_ids=()
        )
    reasons_21b = [b["reason"] for b in inv21b["unestablished_blockers"] if b["projection_name"] == p21b]
    assert "generation_id_invalid_or_out_of_range" in reasons_21b
    _clear_all(p21b)

    # Test 21c: 10,000-digit numeric string ("9" * 10_000, exceeding Python's 4,300-digit int() limit) ->
    # rejected immediately by len(val) <= 19 pre-int() guard with ZERO ValueError!
    p21c = s2_env.track_projection(f"p21c_{uuid4().hex[:8]}")
    s2_env.insert_projection_audit(
        event_type="memory.projection.activated",
        details={"projection_name": p21c, "generation_id": "9" * 10_000},
    )
    with db_pools.memory_connection() as conn:
        inv21c = store._collect_deletion_generation_dependencies(
            conn, tenant_id=tenant_id, deletion_request_id=None, target_unit_ids=()
        )
    reasons_21c = [b["reason"] for b in inv21c["unestablished_blockers"] if b["projection_name"] == p21c]
    assert "generation_id_invalid_or_out_of_range" in reasons_21c
    _clear_all(p21c)

    # Test 22a: Span exactly at configured limit L=5 (max_gen=5) -> evaluates 1..5 independently; completes ONLY when all 5 satisfied
    p22a = s2_env.register_target(projection_name=f"p22a_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=5, serving_generation_id=5)
    u22a, ctx22a = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 22a exact limit L=5")
    r22a = store.initiate_durable_deletion(auth_ctx=ctx22a, target_memory_unit_ids=[u22a.memory_unit_id], execute_inline=True, max_attempts=1)
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p22a)
    for g in range(1, 5):  # Only 1..4 verified; 5 missing!
        _mark_verified_absent(db_pools, deletion_request_id=r22a.deletion_request_id, tenant_id=tenant_id, projection_name=p22a, generation_id=g, store=store)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r22a.deletion_request_id).graph_recomputed_done is False
    # Verify gen 5 (and drain re-enqueued GRAPH_DELETE) -> all 1..5 satisfied -> completes!
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p22a)
    _mark_verified_absent(db_pools, deletion_request_id=r22a.deletion_request_id, tenant_id=tenant_id, projection_name=p22a, generation_id=5, store=store)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r22a.deletion_request_id).status == DeletionState.COMPLETED
    _clear_all(p22a)

    # Test 22b & 22c: Span one above limit (L+1 = 6) fails closed with generation_span_exceeds_direct_evaluation_limit
    # EVEN WHEN > L+1 receipts/audit events exist (non-inference from record counts)!
    p22bc = s2_env.register_target(projection_name=f"p22bc_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=6, serving_generation_id=6)
    # Emit 10 duplicate audit events for G1 so total records (10+) > max_gen(6)!
    for _ in range(10):
        s2_env.insert_projection_audit(
            event_type="memory.projection.decommissioned",
            actor="system:dup",
            details={"projection_name": p22bc, "generation_id": "1", "decommission_proof": "VERIFIED_EMPTY"},
        )
    u22bc, ctx22bc = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 22bc span L+1 non-inference")
    r22bc = store.initiate_durable_deletion(auth_ctx=ctx22bc, target_memory_unit_ids=[u22bc.memory_unit_id], execute_inline=True, max_attempts=1)
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p22bc)
    for g in range(1, 7):
        _mark_verified_absent(db_pools, deletion_request_id=r22bc.deletion_request_id, tenant_id=tenant_id, projection_name=p22bc, generation_id=g, store=store)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    r22bc_after = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r22bc.deletion_request_id)
    assert r22bc_after.status != DeletionState.COMPLETED
    assert "generation_span_exceeds_direct_evaluation_limit" in (r22bc_after.last_error or "")
    _clear_all(p22bc)

    # Test 22c (max_gen <= L case): 10 duplicate records on G1 while G2 is unverified -> NEVER infers completeness!
    p22c2 = s2_env.register_target(projection_name=f"p22c2_{uuid4().hex[:8]}", status="ACTIVE", active_generation_id=2, serving_generation_id=2)
    for _ in range(10):
        s2_env.insert_projection_audit(
            event_type="memory.projection.decommissioned",
            actor="system:dup",
            details={"projection_name": p22c2, "generation_id": "1", "decommission_proof": "VERIFIED_EMPTY"},
        )
    u22c2, ctx22c2 = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Test 22c2 dup G1 unverified G2")
    r22c2 = store.initiate_durable_deletion(auth_ctx=ctx22c2, target_memory_unit_ids=[u22c2.memory_unit_id], execute_inline=True, max_attempts=1)
    _mark_graph_outbox_processed(db_pools, tenant_id=tenant_id, projection_name=p22c2)
    _mark_verified_absent(db_pools, deletion_request_id=r22c2.deletion_request_id, tenant_id=tenant_id, projection_name=p22c2, generation_id=1)
    store.reconcile_pending_deletions(tenant_id=tenant_id, include_failed_reconciliation=True, ignore_backoff=True, max_attempts=1)
    assert store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r22c2.deletion_request_id).graph_recomputed_done is False
    _clear_all(p22c2)


# ---------------------------------------------------------------------------
# §4.6 Guarded Terminal Outbox Retention Pruning
# ---------------------------------------------------------------------------


def test_m6_7_s2_guarded_terminal_outbox_retention_pruning(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify aged terminal pruning strictly preserves active/DLQ, non-COMPLETED units/deletions, NULL-gen, and unsatisfied (P, G) rows."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="prune")
    _, _, _, store = s2_env.make_store(m0_settings)

    u_done, ctx = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Completed unit for pruning")
    req_done = store.initiate_durable_deletion(auth_ctx=ctx, target_memory_unit_ids=[u_done.memory_unit_id], execute_inline=True)
    assert req_done.status == DeletionState.COMPLETED

    # Register DISABLED target with G1 + G2 (no proof!) and an active non-COMPLETED deletion request
    p_prune = s2_env.register_target(
        projection_name=f"p_prune_{uuid4().hex[:8]}",
        status="DISABLED",
        active_generation_id=2,
        serving_generation_id=None,
    )
    u_pending_del, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Non-completed deletion unit")
    req_pending = store.initiate_durable_deletion(
        auth_ctx=ctx, target_memory_unit_ids=[u_pending_del.memory_unit_id], execute_inline=True, max_attempts=1
    )
    assert req_pending.status != DeletionState.COMPLETED and req_pending.graph_recomputed_done is False
    # Satisfy ONLY G1 on req_pending via Mechanism A; leave G2 UNSATISFIED!
    _mark_verified_absent(db_pools, deletion_request_id=req_pending.deletion_request_id, tenant_id=tenant_id, projection_name=p_prune, generation_id=1)

    aged_ts = datetime.now(timezone.utc) - timedelta(days=45)
    ev_prune_acl_done = uuid4()
    ev_prune_cancel_done = uuid4()
    ev_keep_dlq = uuid4()
    ev_keep_pending = uuid4()
    ev_keep_noncompleted_unit = uuid4()
    ev_prune_graph_g1_satisfied = uuid4()
    ev_keep_graph_g2_unsatisfied = uuid4()
    ev_keep_graph_null_gen = uuid4()

    with db_pools.memory_connection() as conn:
        # 1) Prunable aged PROCESSED ACL row on COMPLETED unit
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PROCESSED', %s)
            """,
            (ev_prune_acl_done, tenant_id, u_done.memory_unit_id, aged_ts),
        )
        # 2) Prunable aged CANCELLED row on COMPLETED unit
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'UPSERT', 'EMBEDDING', '{}'::jsonb, 'CANCELLED', %s)
            """,
            (ev_prune_cancel_done, tenant_id, u_done.memory_unit_id, aged_ts),
        )
        # 3) NEVER prune DEAD_LETTERED
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'DEAD_LETTERED', %s)
            """,
            (ev_keep_dlq, tenant_id, u_done.memory_unit_id, aged_ts),
        )
        # 4) NEVER prune PENDING
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PENDING', %s)
            """,
            (ev_keep_pending, tenant_id, u_done.memory_unit_id, aged_ts),
        )
        # 5) NEVER prune aged PROCESSED row belonging to non-COMPLETED unit
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PROCESSED', %s)
            """,
            (ev_keep_noncompleted_unit, tenant_id, u_pending_del.memory_unit_id, aged_ts),
        )
        # 6) Aged PROCESSED GRAPH_PROJECTION for (p_prune, G1) on COMPLETED unit -> G1 IS satisfied on req_pending -> prunable!
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, '{}'::jsonb, 'PROCESSED', %s)
            """,
            (ev_prune_graph_g1_satisfied, tenant_id, u_done.memory_unit_id, p_prune, aged_ts),
        )
        # 7) Aged PROCESSED GRAPH_PROJECTION for (p_prune, G2) on COMPLETED unit -> G2 is UNSATISFIED on req_pending (even though target is DISABLED!) -> MUST KEEP!
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 2, 1, '{}'::jsonb, 'PROCESSED', %s)
            """,
            (ev_keep_graph_g2_unsatisfied, tenant_id, u_done.memory_unit_id, p_prune, aged_ts),
        )
        # 8) Aged PROCESSED GRAPH_PROJECTION with generation_id IS NULL -> MUST KEEP while non-COMPLETED deletion exists!
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, NULL, 1, '{}'::jsonb, 'PROCESSED', %s)
            """,
            (ev_keep_graph_null_gen, tenant_id, u_done.memory_unit_id, p_prune, aged_ts),
        )

    res = store.prune_terminal_outbox_events(retention_days=30, batch_size=100, tenant_id=tenant_id)
    assert res.retention_days == 30
    assert res.pruned == 3

    with db_pools.memory_connection() as conn:
        surviving = {
            r["event_id"]
            for r in conn.execute(
                """
                SELECT event_id
                FROM orbi_memory.memory_sync_outbox
                WHERE event_id = ANY(%s)
                """,
                (
                    [
                        ev_prune_acl_done,
                        ev_prune_cancel_done,
                        ev_keep_dlq,
                        ev_keep_pending,
                        ev_keep_noncompleted_unit,
                        ev_prune_graph_g1_satisfied,
                        ev_keep_graph_g2_unsatisfied,
                        ev_keep_graph_null_gen,
                    ],
                ),
            ).fetchall()
        }
    assert ev_prune_acl_done not in surviving
    assert ev_prune_cancel_done not in surviving
    assert ev_prune_graph_g1_satisfied not in surviving
    assert {
        ev_keep_dlq,
        ev_keep_pending,
        ev_keep_noncompleted_unit,
        ev_keep_graph_g2_unsatisfied,
        ev_keep_graph_null_gen,
    }.issubset(surviving)


# ===========================================================================
# Forensic Audit Remediation & Uncovered-Scenario Tests (Blockers 1–4, HR 1–6)
# ===========================================================================


def test_m6_7_s2_remediation_b1_per_write_monotonic_clock_inside_authz_helpers(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Blocker 1: Monotonic lease-deadline guard MUST fire inside register_entity_tuples / delete_entity_tuples before EVERY read, initial write, and retry write."""
    from orbi.modules.mod09_authz.client import OpenFGAClientError

    tenant_id, [user_id, reader_a, reader_b] = s2_env.seed_tenant_users(
        slug_prefix="remb1",
        roles=("OWNER", "MEMBER", "MEMBER"),
    )
    clock_now = [100.0]
    client, authz, _, store = s2_env.make_store(
        m0_settings,
        openfga_acl_write_timeout_seconds=4.5,
        monotonic_clock=lambda: clock_now[0],
    )
    unit, _ = _create_unit_with_ctx(
        store,
        tenant_id=tenant_id,
        user_id=user_id,
        content="Blocker 1 per-write internal timeout guard test",
    )
    mem_ref = format_ref("memory_unit", unit.memory_unit_id)
    tk_a = TupleKey(user=format_ref("user", reader_a), relation="reader", object=mem_ref)
    tk_b = TupleKey(user=format_ref("user", reader_b), relation="reader", object=mem_ref)

    orig_read = client.read_tuples
    orig_write = client.write_tuples

    # (a) Clock advances past safe deadline DURING _find_missing inside register_entity_tuples
    #     -> initial write_tuples MUST NOT be called!
    write_calls: list[float | None] = []
    read_count = [0]

    def _read_advance_on_second(*args: Any, **kwargs: Any) -> Any:
        read_count[0] += 1
        res = orig_read(*args, **kwargs)
        if read_count[0] == 2:
            clock_now[0] = 109.0  # deadline=110.0, margin=2.0 -> remaining=1.0 <= margin!
        return res

    def _spy_write(*args: Any, **kwargs: Any) -> Any:
        write_calls.append(kwargs.get("timeout_seconds"))
        return orig_write(*args, **kwargs)

    client.read_tuples = _read_advance_on_second  # type: ignore[method-assign]
    client.write_tuples = _spy_write  # type: ignore[method-assign]
    try:
        with pytest.raises(LeaseBudgetExceededError):
            authz.register_entity_tuples(
                writes=[tk_a, tk_b],
                timeout_provider=lambda op: store._compute_bounded_openfga_write_timeout(
                    lease_deadline_monotonic=110.0,
                    lease_safety_margin=2.0,
                    operation=f"reg.{op}",
                ),
            )
        assert write_calls == []
    finally:
        client.read_tuples = orig_read  # type: ignore[method-assign]
        client.write_tuples = orig_write  # type: ignore[method-assign]

    # (b) First write fails with OpenFGAClientError, then clock expires BEFORE retry write_tuples
    #     -> retry write_tuples MUST NOT be invoked (write_calls == 1)!
    clock_now[0] = 200.0
    write_calls_retry: list[float | None] = []
    attempt_num = [0]

    def _fail_first_write_then_expire(*args: Any, **kwargs: Any) -> Any:
        attempt_num[0] += 1
        write_calls_retry.append(kwargs.get("timeout_seconds"))
        if attempt_num[0] == 1:
            clock_now[0] = 208.5  # deadline=210.0, margin=2.0 -> remaining=1.5 <= 2.0!
            raise OpenFGAClientError("simulated transient 400/conflict on first write")
        return orig_write(*args, **kwargs)

    client.write_tuples = _fail_first_write_then_expire  # type: ignore[method-assign]
    try:
        with pytest.raises(LeaseBudgetExceededError):
            authz.register_entity_tuples(
                writes=[tk_a],
                timeout_provider=lambda op: store._compute_bounded_openfga_write_timeout(
                    lease_deadline_monotonic=210.0,
                    lease_safety_margin=2.0,
                    operation=f"reg.{op}",
                ),
            )
        assert len(write_calls_retry) == 1
        assert write_calls_retry[0] is not None and write_calls_retry[0] <= 4.5
    finally:
        client.write_tuples = orig_write  # type: ignore[method-assign]

    # (c) Backward compatibility: register without timeout_provider succeeds normally
    authz.register_entity_tuples(writes=[tk_a, tk_b])
    assert tk_a in set(authz.read_object_tuples(obj=mem_ref))

    # (d) Clock advances past safe deadline DURING _find_present inside delete_entity_tuples
    #     -> delete write_tuples MUST NOT be called!
    clock_now[0] = 300.0
    del_write_calls: list[float | None] = []
    del_reads = [0]

    def _del_read_advance(*args: Any, **kwargs: Any) -> Any:
        del_reads[0] += 1
        res = orig_read(*args, **kwargs)
        if del_reads[0] == 2:
            clock_now[0] = 309.0  # deadline=310.0, margin=2.0 -> remaining=1.0 <= 2.0!
        return res

    def _del_spy_write(*args: Any, **kwargs: Any) -> Any:
        del_write_calls.append(kwargs.get("timeout_seconds"))
        return orig_write(*args, **kwargs)

    client.read_tuples = _del_read_advance  # type: ignore[method-assign]
    client.write_tuples = _del_spy_write  # type: ignore[method-assign]
    try:
        with pytest.raises(LeaseBudgetExceededError):
            authz.delete_entity_tuples(
                deletes=[tk_a, tk_b],
                timeout_provider=lambda op: store._compute_bounded_openfga_write_timeout(
                    lease_deadline_monotonic=310.0,
                    lease_safety_margin=2.0,
                    operation=f"del.{op}",
                ),
            )
        assert del_write_calls == []
    finally:
        client.read_tuples = orig_read  # type: ignore[method-assign]
        client.write_tuples = orig_write  # type: ignore[method-assign]

    # (e) Shrinking remaining budget recalculates timeout immediately before each write
    clock_now[0] = 400.0
    observed_timeouts: list[float | None] = []

    def _shrinking_write(*args: Any, **kwargs: Any) -> Any:
        observed_timeouts.append(kwargs.get("timeout_seconds"))
        clock_now[0] += 4.0  # remaining shrinks from 10.0 -> 6.0 (budget 4.0) -> 2.0 (budget <= margin)
        return orig_write(*args, **kwargs)

    client.write_tuples = _shrinking_write  # type: ignore[method-assign]
    try:
        # Delete tk_a (at t=400, deadline=407, margin=2 -> remaining=7 -> budget=min(4.5, 5.0)=4.5),
        # then clock advances to 404 (remaining=3 -> budget=min(4.5, 1.0)=1.0) before deleting tk_b!
        authz.delete_entity_tuples(
            deletes=[tk_a],
            timeout_provider=lambda op: store._compute_bounded_openfga_write_timeout(
                lease_deadline_monotonic=407.0,
                lease_safety_margin=2.0,
                operation=f"del1.{op}",
            ),
        )
        authz.delete_entity_tuples(
            deletes=[tk_b],
            timeout_provider=lambda op: store._compute_bounded_openfga_write_timeout(
                lease_deadline_monotonic=407.0,
                lease_safety_margin=2.0,
                operation=f"del2.{op}",
            ),
        )
        assert len(observed_timeouts) == 2
        assert observed_timeouts[0] == pytest.approx(4.5)
        assert observed_timeouts[1] == pytest.approx(1.0)
    finally:
        client.write_tuples = orig_write  # type: ignore[method-assign]


def test_m6_7_s2_remediation_b2_overlapping_lineage_and_batch_deletion_immutable_v_del(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Blocker 2: Overlapping supersession/batch deletions MUST NOT regress deletion_state or mutate frozen v_del or duplicate GRAPH_DELETE."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="remb2")
    _, authz, audit, store = s2_env.make_store(m0_settings)
    engine = MemoryResolutionEngine(
        db_pools, store=store, authz_service=authz, audit_service=audit
    )
    ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal=format_ref("user", user_id),
    )

    p_live = s2_env.register_target(
        projection_name=f"p_b2_{uuid4().hex[:8]}",
        status="ACTIVE",
        active_generation_id=1,
        serving_generation_id=1,
    )

    # Create supersession lineage: U1 -> U2 -> U3, plus independent U4
    u1, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Lineage fact v1 alpha")
    res_u2 = engine.resolve_candidate(
        auth_ctx=ctx,
        candidate=MemoryCandidateInput(
            content="Lineage fact v2 beta",
            summary="v2",
            trust_tier=TrustTier.USER_EXPLICIT,
            proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
            target_memory_unit_id=u1.memory_unit_id,
        ),
    )
    assert res_u2.memory_unit is not None
    u2 = res_u2.memory_unit
    res_u3 = engine.resolve_candidate(
        auth_ctx=ctx,
        candidate=MemoryCandidateInput(
            content="Lineage fact v3 gamma",
            summary="v3",
            trust_tier=TrustTier.USER_EXPLICIT,
            proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
            target_memory_unit_id=u2.memory_unit_id,
        ),
    )
    assert res_u3.memory_unit is not None
    u3 = res_u3.memory_unit
    u4, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="Independent batch unit u4")

    # (a) Start deletion R1 on U1 -> enters PENDING_PROPAGATION with frozen v_del & 1 GRAPH_DELETE
    r1 = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u1.memory_unit_id])
    store.advance_deletion_to_pending_propagation(
        tenant_id=tenant_id, deletion_request_id=r1.deletion_request_id
    )
    with db_pools.memory_connection() as conn:
        u1_after_r1 = conn.execute(
            """
            SELECT deletion_state, deletion_request_id, source_version, deleted_at
            FROM orbi_memory.memory_units
            WHERE memory_unit_id = %s
            """,
            (u1.memory_unit_id,),
        ).fetchone()
    assert u1_after_r1 is not None
    assert u1_after_r1["deletion_state"] == "PENDING_PROPAGATION"
    assert u1_after_r1["deletion_request_id"] == r1.deletion_request_id
    assert u1_after_r1["deleted_at"] is not None
    v_del_u1 = int(u1_after_r1["source_version"])
    deleted_at_u1 = u1_after_r1["deleted_at"]

    # Now delete active descendant U2 (lineage includes U1!) while U1 is PENDING_PROPAGATION
    r2 = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u2.memory_unit_id])
    assert u1.memory_unit_id in r2.target_memory_unit_ids
    assert u2.memory_unit_id in r2.target_memory_unit_ids
    with db_pools.memory_connection() as conn:
        u1_during_r2_req = conn.execute(
            """
            SELECT deletion_state, deletion_request_id, source_version, deleted_at
            FROM orbi_memory.memory_units
            WHERE memory_unit_id = %s
            """,
            (u1.memory_unit_id,),
        ).fetchone()
    assert u1_during_r2_req is not None
    assert u1_during_r2_req["deletion_state"] == "PENDING_PROPAGATION"
    assert u1_during_r2_req["deletion_request_id"] == r1.deletion_request_id
    assert int(u1_during_r2_req["source_version"]) == v_del_u1

    store.advance_deletion_to_pending_propagation(
        tenant_id=tenant_id, deletion_request_id=r2.deletion_request_id
    )
    with db_pools.memory_connection() as conn:
        u1_after_r2 = conn.execute(
            """
            SELECT deletion_state, deletion_request_id, source_version, deleted_at
            FROM orbi_memory.memory_units
            WHERE memory_unit_id = %s
            """,
            (u1.memory_unit_id,),
        ).fetchone()
        gd_u1_rows = conn.execute(
            """
            SELECT event_id, source_version
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s
              AND memory_unit_id = %s
              AND op_type = 'GRAPH_DELETE'
              AND target_projection_name = %s
              AND generation_id = 1
            """,
            (tenant_id, u1.memory_unit_id, p_live),
        ).fetchall()
    assert u1_after_r2 is not None
    assert u1_after_r2["deletion_state"] == "PENDING_PROPAGATION"
    assert u1_after_r2["deletion_request_id"] == r1.deletion_request_id
    assert int(u1_after_r2["source_version"]) == v_del_u1
    assert u1_after_r2["deleted_at"] == deleted_at_u1
    assert len(gd_u1_rows) == 1 and int(gd_u1_rows[0]["source_version"]) == v_del_u1

    # (b) Escalate R1/U1 to FAILED_REQUIRES_RECONCILIATION (e.g. via hard failure / reconciliation state),
    #     then delete active descendant U3!
    with db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_deletion_requests SET status = 'FAILED_REQUIRES_RECONCILIATION' WHERE deletion_request_id = %s",
            (r1.deletion_request_id,),
        )
        conn.execute(
            "UPDATE orbi_memory.memory_units SET deletion_state = 'FAILED_REQUIRES_RECONCILIATION' WHERE memory_unit_id = %s",
            (u1.memory_unit_id,),
        )
    with db_pools.memory_connection() as conn:
        u1_failed = conn.execute(
            "SELECT deletion_state, source_version FROM orbi_memory.memory_units WHERE memory_unit_id = %s",
            (u1.memory_unit_id,),
        ).fetchone()
    assert u1_failed is not None
    assert u1_failed["deletion_state"] == "FAILED_REQUIRES_RECONCILIATION"
    assert int(u1_failed["source_version"]) == v_del_u1

    r3 = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u3.memory_unit_id])
    with db_pools.memory_connection() as conn:
        u1_after_r3_req = conn.execute(
            "SELECT deletion_state, deletion_request_id, source_version FROM orbi_memory.memory_units WHERE memory_unit_id = %s",
            (u1.memory_unit_id,),
        ).fetchone()
    assert u1_after_r3_req is not None
    assert u1_after_r3_req["deletion_state"] == "FAILED_REQUIRES_RECONCILIATION"
    assert u1_after_r3_req["deletion_request_id"] == r1.deletion_request_id
    assert int(u1_after_r3_req["source_version"]) == v_del_u1

    store.advance_deletion_to_pending_propagation(
        tenant_id=tenant_id, deletion_request_id=r3.deletion_request_id
    )
    with db_pools.memory_connection() as conn:
        u1_after_r3_p2 = conn.execute(
            "SELECT deletion_state, deletion_request_id, source_version, deleted_at FROM orbi_memory.memory_units WHERE memory_unit_id = %s",
            (u1.memory_unit_id,),
        ).fetchone()
    assert u1_after_r3_p2 is not None
    assert u1_after_r3_p2["deletion_state"] == "FAILED_REQUIRES_RECONCILIATION"
    assert u1_after_r3_p2["deletion_request_id"] == r1.deletion_request_id
    assert int(u1_after_r3_p2["source_version"]) == v_del_u1
    assert u1_after_r3_p2["deleted_at"] == deleted_at_u1

    # (c) Batch deletion containing both already-deleting U1 and active U4
    r4 = store.create_deletion_request(
        auth_ctx=ctx, target_memory_unit_ids=[u1.memory_unit_id, u4.memory_unit_id]
    )
    store.advance_deletion_to_pending_propagation(
        tenant_id=tenant_id, deletion_request_id=r4.deletion_request_id
    )
    # (d) Repeated retry of R1 preserves v_del and emits ZERO duplicate GRAPH_DELETE!
    store.advance_deletion_to_pending_propagation(
        tenant_id=tenant_id, deletion_request_id=r1.deletion_request_id
    )
    with db_pools.memory_connection() as conn:
        u1_final = conn.execute(
            "SELECT deletion_state, deletion_request_id, source_version, deleted_at FROM orbi_memory.memory_units WHERE memory_unit_id = %s",
            (u1.memory_unit_id,),
        ).fetchone()
        u4_final = conn.execute(
            "SELECT deletion_state, deletion_request_id, deleted_at FROM orbi_memory.memory_units WHERE memory_unit_id = %s",
            (u4.memory_unit_id,),
        ).fetchone()
        gd_u1_final = conn.execute(
            """
            SELECT event_id, source_version
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s
              AND memory_unit_id = %s
              AND op_type = 'GRAPH_DELETE'
              AND target_projection_name = %s
              AND generation_id = 1
            """,
            (tenant_id, u1.memory_unit_id, p_live),
        ).fetchall()
    assert u1_final is not None
    assert u1_final["deletion_state"] == "PENDING_PROPAGATION"
    assert u1_final["deletion_request_id"] == r1.deletion_request_id
    assert int(u1_final["source_version"]) == v_del_u1
    assert u1_final["deleted_at"] == deleted_at_u1
    assert len(gd_u1_final) == 1
    assert u4_final is not None
    assert u4_final["deletion_state"] == "PENDING_PROPAGATION"
    assert u4_final["deletion_request_id"] == r4.deletion_request_id
    assert u4_final["deleted_at"] is not None


def test_m6_7_s2_remediation_b3_h5_break_glass_case_b1_anti_reuse_and_whitespace(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Blocker 3 & High-Risk #5: Case B1 OPERATOR_ATTESTED_DESTROYED enforces incarnation/build/outbox/audit anti-reuse with consistent whitespace trimming."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="remb3")
    _, _, _, store = s2_env.make_store(m0_settings)
    ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal=format_ref("user", user_id),
    )

    t0 = datetime.now(timezone.utc) - timedelta(hours=4)
    t_audit1 = t0 + timedelta(hours=1)
    t_recreate = t0 + timedelta(hours=2)
    t_audit2 = t0 + timedelta(hours=3)
    reason = "Cluster destroyed ticket #B3"
    p_bg = f"p_b3_bg_{uuid4().hex[:8]}"

    # Incarnation 1 was break-glass decommissioned at t_audit1;
    # Incarnation 2 is recreated at t_recreate > t_audit1 with the SAME name/generation/reason!
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned_break_glass",
        outcome="SUCCESS",
        actor="operator:inc1",
        details={
            "projection_name": p_bg,
            "generation_id": "1",
            "decommission_proof": "OPERATOR_ATTESTED_DESTROYED",
            "reason": reason,
        },
        created_at=t_audit1,
    )
    s2_env.register_target(
        projection_name=p_bg,
        status="DISABLED",
        active_generation_id=1,
        serving_generation_id=None,
        decommissioned_at=t_recreate + timedelta(minutes=5),
        decommission_proof="OPERATOR_ATTESTED_DESTROYED",
        decommission_reason=reason,
        created_at=t_recreate,
    )

    u1, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="B3 stale break-glass incarnation")
    r1 = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u1.memory_unit_id])
    store.advance_deletion_to_pending_propagation(tenant_id=tenant_id, deletion_request_id=r1.deletion_request_id)
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_deletion_target_states
            SET status = 'DECOMMISSIONED_VERIFIED'
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (r1.deletion_request_id, p_bg),
        )
    # Stale audit from incarnation 1 (t_audit1 < t_recreate) MUST fail closed!
    store.reconcile_pending_deletions(worker_id="b3-w1", tenant_id=tenant_id, max_attempts=10, ignore_backoff=True)
    ref1 = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r1.deletion_request_id)
    assert ref1 is not None and ref1.status != DeletionState.COMPLETED

    # Insert a fresh break-glass audit for incarnation 2 (t_audit2 > t_recreate),
    # PLUS a later build started AFTER t_audit2 -> MUST still fail closed!
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned_break_glass",
        outcome="SUCCESS",
        actor="operator:inc2",
        details={
            "projection_name": p_bg,
            "generation_id": "1",
            "decommission_proof": "OPERATOR_ATTESTED_DESTROYED",
            "reason": reason,
        },
        created_at=t_audit2,
    )
    later_build_id = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_projection_builds (
                build_id, projection_name, generation_id, status, started_at, completed_at, updated_at
            )
            VALUES (%s, %s, 1, 'READY', %s, %s, %s)
            """,
            (later_build_id, p_bg, t_audit2 + timedelta(minutes=1), t_audit2 + timedelta(minutes=2), t_audit2 + timedelta(minutes=2)),
        )
    store.reconcile_pending_deletions(worker_id="b3-w2", tenant_id=tenant_id, max_attempts=10, ignore_backoff=True)
    ref2 = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r1.deletion_request_id)
    assert ref2 is not None and ref2.status != DeletionState.COMPLETED

    # Remove later build, add later PROCESSED outbox row AFTER t_audit2 -> MUST still fail closed!
    later_outbox_id = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_projection_builds WHERE build_id = %s", (later_build_id,))
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status,
                created_at, updated_at, processed_at
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, '{}'::jsonb, 'PROCESSED', %s, %s, %s)
            """,
            (later_outbox_id, tenant_id, u1.memory_unit_id, p_bg, t_audit2 + timedelta(minutes=1), t_audit2 + timedelta(minutes=1), t_audit2 + timedelta(minutes=1)),
        )
    store.reconcile_pending_deletions(worker_id="b3-w3", tenant_id=tenant_id, max_attempts=10, ignore_backoff=True)
    ref3 = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r1.deletion_request_id)
    assert ref3 is not None and ref3.status != DeletionState.COMPLETED

    # Remove later outbox row, add post-decommission lifecycle audit with PADDED WHITESPACE around projection_name
    # (High-Risk #5) -> MUST still fail closed!
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE event_id = %s", (later_outbox_id,))
    padded_audit_id = s2_env.insert_projection_audit(
        event_type="memory.projection.rebuild_started",
        outcome="SUCCESS",
        actor="operator:inc2",
        details={"projection_name": f"  {p_bg}\t ", "generation_id": "1"},
        created_at=t_audit2 + timedelta(minutes=5),
    )
    store.reconcile_pending_deletions(worker_id="b3-w4", tenant_id=tenant_id, max_attempts=10, ignore_backoff=True)
    ref4 = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r1.deletion_request_id)
    assert ref4 is not None and ref4.status != DeletionState.COMPLETED

    # Once a fresh break-glass audit exists AFTER the rebuild event (no later reuse), deletion completes!
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned_break_glass",
        outcome="SUCCESS",
        actor="operator:inc2",
        details={
            "projection_name": p_bg,
            "generation_id": "1",
            "decommission_proof": "OPERATOR_ATTESTED_DESTROYED",
            "reason": reason,
        },
        created_at=t_audit2 + timedelta(minutes=10),
    )
    assert padded_audit_id is not None
    store.reconcile_pending_deletions(worker_id="b3-w5", tenant_id=tenant_id, max_attempts=10, ignore_backoff=True)
    ref5 = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r1.deletion_request_id)
    assert ref5 is not None and ref5.status == DeletionState.COMPLETED


def test_m6_7_s2_remediation_b4_cross_tenant_pruning_and_concurrent_deletion_race(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Blocker 4: Cross-tenant orphaned Source-3 evidence protection AND real multi-connection pruning vs concurrent deletion race."""
    t1, [u1_owner] = s2_env.seed_tenant_users(slug_prefix="remb4a")
    t2, [u2_owner] = s2_env.seed_tenant_users(slug_prefix="remb4b")
    _, _, _, store = s2_env.make_store(m0_settings)
    ctx1 = MemoryAuthContext(tenant_id=t1, actor_user_id=u1_owner, actor_principal=format_ref("user", u1_owner))
    ctx2 = MemoryAuthContext(tenant_id=t2, actor_user_id=u2_owner, actor_principal=format_ref("user", u2_owner))

    # (a) Cross-tenant orphaned Source-3 protection:
    #     T1 has a COMPLETED unit with an aged PROCESSED GRAPH_PROJECTION row for an orphaned projection p_orph.
    #     T2 has an unresolved deletion depending on p_orph (via global Source 3).
    u_t1_done, _ = _create_unit_with_ctx(store, tenant_id=t1, user_id=u1_owner, content="T1 completed unit")
    r_t1_done = store.create_deletion_request(auth_ctx=ctx1, target_memory_unit_ids=[u_t1_done.memory_unit_id])
    store.advance_deletion_to_pending_propagation(tenant_id=t1, deletion_request_id=r_t1_done.deletion_request_id)
    store.reconcile_pending_deletions(worker_id="b4-t1", tenant_id=t1, ignore_backoff=True)

    p_orph = s2_env.track_projection(f"p_b4_orph_{uuid4().hex[:8]}")
    ev_t1_orph = uuid4()
    aged_ts = datetime.now(timezone.utc) - timedelta(days=45)
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                target_projection_name, generation_id, source_version, payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 1, '{}'::jsonb, 'PROCESSED', %s)
            """,
            (ev_t1_orph, t1, u_t1_done.memory_unit_id, p_orph, aged_ts),
        )

    u_t2_del, _ = _create_unit_with_ctx(store, tenant_id=t2, user_id=u2_owner, content="T2 unresolved deletion unit")
    r_t2 = store.create_deletion_request(auth_ctx=ctx2, target_memory_unit_ids=[u_t2_del.memory_unit_id])
    store.advance_deletion_to_pending_propagation(tenant_id=t2, deletion_request_id=r_t2.deletion_request_id)

    # Pruning scoped to tenant_id=T1 MUST STILL preserve T1's orphaned row needed by T2's unresolved deletion!
    store.prune_terminal_outbox_events(retention_days=30, batch_size=100, tenant_id=t1)
    with db_pools.memory_connection() as conn:
        still_there = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (ev_t1_orph,),
        ).fetchone()
    assert still_there is not None

    # Once p_orph G=1 has a valid generation-level VERIFIED_EMPTY decommission proof (created
    # strictly after ev_t1_orph's timestamps), ALL unresolved deletions (T2 and any peer tenant)
    # are satisfied for (p_orph, 1), so T2 completes AND T1's aged orphaned row IS prunable!
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned",
        outcome="SUCCESS",
        actor="operator:b4_decomm",
        details={
            "projection_name": p_orph,
            "generation_id": "1",
            "decommission_proof": "VERIFIED_EMPTY",
        },
        created_at=datetime.now(timezone.utc) + timedelta(seconds=5),
    )
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_deletion_target_states
            SET status = 'DECOMMISSIONED_VERIFIED'
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (r_t2.deletion_request_id, p_orph),
        )
    store.reconcile_pending_deletions(worker_id="b4-t2", tenant_id=t2, ignore_backoff=True)
    ref_t2 = store.get_deletion_request(tenant_id=t2, deletion_request_id=r_t2.deletion_request_id)
    assert ref_t2 is not None and ref_t2.status == DeletionState.COMPLETED

    store.prune_terminal_outbox_events(retention_days=30, batch_size=100, tenant_id=t1)
    with db_pools.memory_connection() as conn:
        gone = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (ev_t1_orph,),
        ).fetchone()
    assert gone is None

    # (b) Real multi-connection race between prune_terminal_outbox_events and concurrent create_deletion_request on an ACTIVE unit!
    u_active, _ = _create_unit_with_ctx(store, tenant_id=t1, user_id=u1_owner, content="Active unit racing with pruner")
    ev_active_aged = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                payload, status, processed_at
            )
            VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PROCESSED', %s)
            """,
            (ev_active_aged, t1, u_active.memory_unit_id, aged_ts),
        )

    prune_scanned = threading.Event()
    del_committed = threading.Event()

    def _on_before_prune_lock() -> None:
        prune_scanned.set()
        assert del_committed.wait(timeout=10.0)

    store._on_before_prune_lock = _on_before_prune_lock
    try:
        def _run_concurrent_del() -> None:
            assert prune_scanned.wait(timeout=10.0)
            store.create_deletion_request(auth_ctx=ctx1, target_memory_unit_ids=[u_active.memory_unit_id])
            del_committed.set()

        t_del = threading.Thread(target=_run_concurrent_del)
        t_del.start()
        prune_res = store.prune_terminal_outbox_events(retention_days=30, batch_size=100, tenant_id=t1)
        t_del.join(timeout=10.0)
    finally:
        store._on_before_prune_lock = None

    assert prune_res.pruned == 0
    with db_pools.memory_connection() as conn:
        preserved = conn.execute(
            "SELECT 1 FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (ev_active_aged,),
        ).fetchone()
    assert preserved is not None


def test_m6_7_s2_remediation_h1_h2_h3_h6_consumer_deletion_safety(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """High-Risk #1, #2, #3, #6 & P1 hygiene observation: expired PROCESSING rows, malformed DELETE payloads, live ACL compensation/failure REPAIR_PENDING, embedding pre-I/O check."""
    tenant_id, [user_id] = s2_env.seed_tenant_users(slug_prefix="remhr")
    embed = StubEmbeddingAdapter()
    _, authz, _, store = s2_env.make_store(m0_settings, embedding_adapter=embed)
    ctx = MemoryAuthContext(tenant_id=tenant_id, actor_user_id=user_id, actor_principal=format_ref("user", user_id))

    # (a) High-Risk #1: Expired PROCESSING ACL & Embedding rows from crashed workers MUST be cancelled
    #     directly by deletion without running ACL/Embedding sweeps first, completing in 1 attempt!
    u_h1, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="HR1 expired processing row test")
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload,
                status, attempt_count, lease_token, claimed_by_worker_id, locked_until
            )
            VALUES
                (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PROCESSING', 1, gen_random_uuid(), 'crashed-acl', now() - interval '60 seconds'),
                (%s, %s, %s, 'UPSERT', 'EMBEDDING', '{}'::jsonb, 'PROCESSING', 1, gen_random_uuid(), 'crashed-emb', now() - interval '60 seconds')
            """,
            (uuid4(), tenant_id, u_h1.memory_unit_id, uuid4(), tenant_id, u_h1.memory_unit_id),
        )
    r_h1 = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u_h1.memory_unit_id])
    store.advance_deletion_to_pending_propagation(tenant_id=tenant_id, deletion_request_id=r_h1.deletion_request_id)
    summary_h1 = store.reconcile_pending_deletions(
        worker_id="hr1-del", tenant_id=tenant_id, max_attempts=1, ignore_backoff=True
    )
    assert summary_h1.completed == 1
    assert summary_h1.failed_reconciliation == 0
    ref_h1 = store.get_deletion_request(tenant_id=tenant_id, deletion_request_id=r_h1.deletion_request_id)
    assert ref_h1 is not None and ref_h1.status == DeletionState.COMPLETED

    # (b) High-Risk #2: Missing AND malformed non-UUID deletion_request_id in DELETE outbox rows
    #     MUST dead-letter cleanly (never stranded in PROCESSING, never aborting sibling batch items).
    u_bad_miss, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="HR2 missing req id")
    u_bad_fmt, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="HR2 bad uuid req id")
    u_good, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="HR2 good sibling deletion")
    ev_miss = uuid4()
    ev_fmt = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload, status
            )
            VALUES
                (%s, %s, %s, 'DELETE', 'DELETION_COORDINATOR', '{}'::jsonb, 'PENDING'),
                (%s, %s, %s, 'DELETE', 'DELETION_COORDINATOR', '{"deletion_request_id": "not-a-uuid"}'::jsonb, 'PENDING')
            """,
            (ev_miss, tenant_id, u_bad_miss.memory_unit_id, ev_fmt, tenant_id, u_bad_fmt.memory_unit_id),
        )
    r_good = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u_good.memory_unit_id])
    store.advance_deletion_to_pending_propagation(tenant_id=tenant_id, deletion_request_id=r_good.deletion_request_id)
    summary_h2 = store.reconcile_pending_deletions(
        worker_id="hr2-batch", tenant_id=tenant_id, batch_size=20, ignore_backoff=True
    )
    assert summary_h2.completed == 1
    assert summary_h2.failed_reconciliation >= 2
    with db_pools.memory_connection() as conn:
        bad_statuses = {
            r["event_id"]: r["status"]
            for r in conn.execute(
                "SELECT event_id, status FROM orbi_memory.memory_sync_outbox WHERE event_id = ANY(%s)",
                ([ev_miss, ev_fmt],),
            ).fetchall()
        }
    assert bad_statuses == {ev_miss: "DEAD_LETTERED", ev_fmt: "DEAD_LETTERED"}

    # (c) Live ACL worker succeeds externally, THEN deletion advances before ACL Phase 3 -> compensating revocation!
    u_comp, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="HR3 live post-write compensation")
    mem_ref_comp = format_ref("memory_unit", u_comp.memory_unit_id)
    authz.delete_entity_tuples(deletes=authz.read_object_tuples(obj=mem_ref_comp))
    ev_comp = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload, status
            )
            VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PENDING')
            """,
            (ev_comp, tenant_id, u_comp.memory_unit_id),
        )
    orig_converge = store._converge_memory_acl_to_latest_state

    def _converge_then_advance_deletion(**kwargs: Any) -> tuple[int, int]:
        res = orig_converge(**kwargs)
        # External OpenFGA write JUST succeeded (tuples are now present in OpenFGA!).
        assert len(authz.read_object_tuples(obj=mem_ref_comp)) >= 1
        # Deletion advances to PENDING_PROPAGATION before ACL Phase 3 locks the row!
        r_comp = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u_comp.memory_unit_id])
        store.advance_deletion_to_pending_propagation(
            tenant_id=tenant_id, deletion_request_id=r_comp.deletion_request_id
        )
        return res

    store._converge_memory_acl_to_latest_state = _converge_then_advance_deletion  # type: ignore[method-assign]
    try:
        acl_res_comp = store.reconcile_pending_acl_sync(
            worker_id="hr3-comp-w", tenant_id=tenant_id, ignore_backoff=True
        )
    finally:
        store._converge_memory_acl_to_latest_state = orig_converge  # type: ignore[method-assign]
    assert acl_res_comp["cancelled"] == 1
    assert authz.read_object_tuples(obj=mem_ref_comp) == []

    # (d) High-Risk #3: Stale ACL worker failure AFTER server-side OpenFGA write + compensation failure -> durable REPAIR_PENDING!
    u_stale_fail, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="HR3 stale failure repair pending")
    mem_ref_sf = format_ref("memory_unit", u_stale_fail.memory_unit_id)
    ev_sf = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload, status
            )
            VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PENDING')
            """,
            (ev_sf, tenant_id, u_stale_fail.memory_unit_id),
        )
    orig_comp_revoke = store._compensate_revoke_memory_openfga

    def _write_then_timeout_while_stale(**kwargs: Any) -> tuple[int, int]:
        orig_converge(**kwargs)  # Server-side write succeeded!
        r_sf = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u_stale_fail.memory_unit_id])
        store.advance_deletion_to_pending_propagation(
            tenant_id=tenant_id, deletion_request_id=r_sf.deletion_request_id
        )
        # Supersede lease so ACL worker sees stale_lease in _finalize_acl_failure_tx
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'CANCELLED', lease_token = NULL, claimed_by_worker_id = NULL, locked_until = NULL
                WHERE event_id = %s
                """,
                (ev_sf,),
            )
        raise OpenFGAError("simulated client timeout after server-side commit")

    store._converge_memory_acl_to_latest_state = _write_then_timeout_while_stale  # type: ignore[method-assign]
    store._compensate_revoke_memory_openfga = lambda **kw: "InjectedCompRevokeFailure"  # type: ignore[method-assign]
    try:
        store.reconcile_pending_acl_sync(
            worker_id="hr3-sf-w", tenant_id=tenant_id, ignore_backoff=True
        )
    finally:
        store._converge_memory_acl_to_latest_state = orig_converge  # type: ignore[method-assign]
        store._compensate_revoke_memory_openfga = orig_comp_revoke  # type: ignore[method-assign]

    with db_pools.memory_connection() as conn:
        sf_row = conn.execute(
            """
            SELECT openfga_hygiene_state, openfga_hygiene_last_error
            FROM orbi_memory.memory_units
            WHERE memory_unit_id = %s
            """,
            (u_stale_fail.memory_unit_id,),
        ).fetchone()
    assert sf_row is not None
    assert sf_row["openfga_hygiene_state"] == OpenFGAHygieneState.REPAIR_PENDING.value
    assert "InjectedCompRevokeFailure" in str(sf_row["openfga_hygiene_last_error"] or "")

    # (e) High-Risk #6: Embedding consumer Phase 2a pre-I/O check skips external adapter call when cancel_requested=TRUE or stale lease!
    u_emb, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="HR6 embedding pre-IO check")
    ev_emb = uuid4()
    emb_tok = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload,
                status, attempt_count, lease_token, claimed_by_worker_id, locked_until, cancel_requested
            )
            VALUES (%s, %s, %s, 'UPSERT', 'EMBEDDING', '{}'::jsonb, 'PROCESSING', 1, %s, 'hr6-emb', now() + interval '30 seconds', TRUE)
            """,
            (ev_emb, tenant_id, u_emb.memory_unit_id, emb_tok),
        )
    embed_calls = [0]

    class _CountingEmbedder(StubEmbeddingAdapter):
        def embed_documents(self, texts: list[str]) -> list[list[float]]:
            embed_calls[0] += 1
            return super().embed_documents(texts)

    out_emb = store._execute_claimed_embedding_event(
        claimed={
            "event_id": ev_emb,
            "tenant_id": tenant_id,
            "memory_unit_id": u_emb.memory_unit_id,
            "payload": {},
            "attempt_count": 1,
            "lease_token": emb_tok,
        },
        adapter=_CountingEmbedder(),
        worker_id="hr6-emb",
        actor="system:hr6-emb",
        max_attempts=5,
        correlation_id=uuid4(),
        reraise_on_failure=False,
    )
    assert out_emb == "cancelled"
    assert embed_calls[0] == 0

    # (f) P1 sweep hygiene observation: P1-cancelling an expired PROCESSING ACL row on an already-COMPLETED unit
    #     marks REPAIR_PENDING so recurring OpenFGA hygiene immediately repairs any lingering zombie tuple!
    u_p1h, _ = _create_unit_with_ctx(store, tenant_id=tenant_id, user_id=user_id, content="P1 sweep hygiene repair unit")
    r_p1h = store.create_deletion_request(auth_ctx=ctx, target_memory_unit_ids=[u_p1h.memory_unit_id])
    store.advance_deletion_to_pending_propagation(tenant_id=tenant_id, deletion_request_id=r_p1h.deletion_request_id)
    store.reconcile_pending_deletions(worker_id="p1h-del", tenant_id=tenant_id, ignore_backoff=True)
    # Plant a zombie tuple + an expired cancel_requested PROCESSING ACL row
    authz.register_entity_tuples(
        writes=[
            TupleKey(
                user=format_ref("user", user_id),
                relation="owner_principal",
                object=format_ref("memory_unit", u_p1h.memory_unit_id),
            )
        ]
    )
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload,
                status, attempt_count, lease_token, claimed_by_worker_id, locked_until, cancel_requested
            )
            VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PROCESSING', 1, gen_random_uuid(), 'crashed-p1h', now() - interval '60 seconds', TRUE)
            """,
            (uuid4(), tenant_id, u_p1h.memory_unit_id),
        )
    store.reconcile_pending_acl_sync(worker_id="p1h-sweep", tenant_id=tenant_id, ignore_backoff=True)
    with db_pools.memory_connection() as conn:
        hstate = conn.execute(
            "SELECT openfga_hygiene_state FROM orbi_memory.memory_units WHERE memory_unit_id = %s",
            (u_p1h.memory_unit_id,),
        ).fetchone()
    assert hstate is not None and hstate["openfga_hygiene_state"] == OpenFGAHygieneState.REPAIR_PENDING.value
    hyg = store.reconcile_openfga_tombstone_hygiene(tenant_id=tenant_id, batch_size=20)
    assert hyg.late_tuples_repaired >= 1
    assert authz.read_object_tuples(obj=format_ref("memory_unit", u_p1h.memory_unit_id)) == []


def test_m6_7_s2_remediation_h4_same_unit_claim_race_and_uncovered_invariants(
    s2_env: _Stage2TestEnv,
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """High-Risk #4 & uncovered audit scenarios: real multi-connection same-unit claim race, concurrent P1/P2 collision, real same-worker reclaim, barrier & producer gaps."""
    t1, [u1_owner] = s2_env.seed_tenant_users(slug_prefix="remh4a")
    t2, [u2_owner] = s2_env.seed_tenant_users(slug_prefix="remh4b")
    _, authz, audit, store = s2_env.make_store(m0_settings)
    engine = MemoryResolutionEngine(
        db_pools, store=store, authz_service=authz, audit_service=audit
    )
    ctx1 = MemoryAuthContext(tenant_id=t1, actor_user_id=u1_owner, actor_principal=format_ref("user", u1_owner))

    # (a) High-Risk #4: Single-worker batch dedup AND real two-connection multi-worker same-unit claim race!
    u_claim, _ = _create_unit_with_ctx(store, tenant_id=t1, user_id=u1_owner, content="HR4 same-unit claim race")
    # Drain initial ACL row so we control the exact 2 PENDING rows
    store.reconcile_pending_acl_sync(worker_id="h4-init", tenant_id=t1, ignore_backoff=True)
    ev_c1, ev_c2 = uuid4(), uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload, status
            )
            VALUES
                (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PENDING'),
                (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PENDING')
            """,
            (ev_c1, t1, u_claim.memory_unit_id, ev_c2, t1, u_claim.memory_unit_id),
        )

    # Hold Worker 1 inside Claim TX after acquiring unit advisory lock, while Worker 2 races on a 2nd PG connection!
    w1_locked = threading.Event()
    w2_done = threading.Event()
    hook_fired = [False]
    hook_lock = threading.Lock()

    def _hold_w1() -> None:
        with hook_lock:
            if hook_fired[0]:
                return
            hook_fired[0] = True
        w1_locked.set()
        assert w2_done.wait(timeout=10.0)

    store._on_after_claim_advisory_lock = _hold_w1
    w1_claimed: list[dict[str, Any]] = []
    w2_claimed: list[dict[str, Any]] = []
    try:
        def _run_w1() -> None:
            w1_claimed.extend(
                store._claim_outbox_batch_tx(
                    target_consumer="ACL",
                    legacy_op_type="ACL_UPDATE",
                    worker_id="w1-race",
                    batch_size=10,
                    lease_ttl_seconds=30.0,
                    max_attempts=5,
                    ignore_backoff=True,
                    tenant_id=t1,
                )
            )

        def _run_w2() -> None:
            assert w1_locked.wait(timeout=10.0)
            w2_claimed.extend(
                store._claim_outbox_batch_tx(
                    target_consumer="ACL",
                    legacy_op_type="ACL_UPDATE",
                    worker_id="w2-race",
                    batch_size=10,
                    lease_ttl_seconds=30.0,
                    max_attempts=5,
                    ignore_backoff=True,
                    tenant_id=t1,
                )
            )
            w2_done.set()

        th1 = threading.Thread(target=_run_w1)
        th2 = threading.Thread(target=_run_w2)
        th1.start()
        th2.start()
        th1.join(timeout=10.0)
        th2.join(timeout=10.0)
    finally:
        store._on_after_claim_advisory_lock = None

    # Worker 1 claims EXACTLY 1 (not both!) and concurrent Worker 2 claims 0!
    assert len(w1_claimed) == 1
    assert len(w2_claimed) == 0

    # After Worker 1 commits PROCESSING, a third sequential claim while lease is unexpired ALSO claims 0!
    w3_claimed = store._claim_outbox_batch_tx(
        target_consumer="ACL",
        legacy_op_type="ACL_UPDATE",
        worker_id="w3-seq",
        batch_size=10,
        lease_ttl_seconds=30.0,
        max_attempts=5,
        ignore_backoff=True,
        tenant_id=t1,
    )
    assert len(w3_claimed) == 0

    # (b) Same-worker lease reclamation through REAL reconcile_pending_acl_sync entry point!
    first_ev = w1_claimed[0]["event_id"]
    first_token = w1_claimed[0]["lease_token"]
    assert int(w1_claimed[0]["attempt_count"]) == 1
    with db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_sync_outbox SET locked_until = now() - interval '10 seconds' WHERE event_id = %s",
            (first_ev,),
        )
    same_w_res = store.reconcile_pending_acl_sync(
        worker_id="w1-race", tenant_id=t1, ignore_backoff=True, batch_size=10
    )
    assert same_w_res["processed"] >= 1
    with db_pools.memory_connection() as conn:
        reclaimed_row = conn.execute(
            "SELECT status, attempt_count, lease_token FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (first_ev,),
        ).fetchone()
    assert reclaimed_row is not None
    assert reclaimed_row["status"] == "PROCESSED"
    assert int(reclaimed_row["attempt_count"]) == 2
    assert reclaimed_row["lease_token"] != first_token
    # Drain remaining sibling ACL row ev_c2
    store.reconcile_pending_acl_sync(worker_id="h4-drain", tenant_id=t1, ignore_backoff=True)

    # (c) Real two-connection P1 vs P2 sweep collision via _on_after_sweep_discovery!
    ev_p2_race = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_sync_outbox (
                event_id, tenant_id, memory_unit_id, op_type, target_consumer, payload,
                status, attempt_count, cancel_requested
            )
            VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', '{}'::jsonb, 'PENDING', 5, FALSE)
            """,
            (ev_p2_race, t1, u_claim.memory_unit_id),
        )
    p2_discovered = threading.Event()
    cancel_flipped = threading.Event()

    def _on_after_sweep() -> None:
        p2_discovered.set()
        assert cancel_flipped.wait(timeout=10.0)

    store._on_after_sweep_discovery = _on_after_sweep
    try:
        def _flip_cancel() -> None:
            assert p2_discovered.wait(timeout=10.0)
            with db_pools.memory_connection() as conn2:
                conn2.execute(
                    "UPDATE orbi_memory.memory_sync_outbox SET cancel_requested = TRUE, cancel_requested_at = now() WHERE event_id = %s",
                    (ev_p2_race,),
                )
            cancel_flipped.set()

        th_c = threading.Thread(target=_flip_cancel)
        th_c.start()
        sw_res = store.reconcile_pending_acl_sync(
            worker_id="h4-p1p2", tenant_id=t1, max_attempts=5, ignore_backoff=True
        )
        th_c.join(timeout=10.0)
    finally:
        store._on_after_sweep_discovery = None

    assert sw_res["swept_cancelled"] == 1
    assert sw_res["swept_dead_lettered"] == 0
    with db_pools.memory_connection() as conn:
        p2_row = conn.execute(
            "SELECT status FROM orbi_memory.memory_sync_outbox WHERE event_id = %s",
            (ev_p2_race,),
        ).fetchone()
    assert p2_row is not None and p2_row["status"] == "CANCELLED"

    # (d) Uncovered barrier edge cases: cross-request/cross-tenant receipt mismatch,
    #     serving_generation_id & in-progress build blocking Mechanism B, and registered audit invalidation!
    p_edge = s2_env.register_target(
        projection_name=f"p_edge_{uuid4().hex[:8]}",
        status="DISABLED",
        active_generation_id=1,
        serving_generation_id=1,  # serving_generation_id IS NOT NULL -> MUST block Mechanism B!
        decommissioned_at=datetime.now(timezone.utc),
        decommission_proof="VERIFIED_EMPTY",
        last_verified_at=datetime.now(timezone.utc),
        last_drift_count=0,
    )
    u_edge1, _ = _create_unit_with_ctx(store, tenant_id=t1, user_id=u1_owner, content="Edge barrier unit 1")
    u_edge2, _ = _create_unit_with_ctx(store, tenant_id=t1, user_id=u1_owner, content="Edge barrier unit 2")
    r_edge1 = store.create_deletion_request(auth_ctx=ctx1, target_memory_unit_ids=[u_edge1.memory_unit_id])
    r_edge2 = store.create_deletion_request(auth_ctx=ctx1, target_memory_unit_ids=[u_edge2.memory_unit_id])
    store.advance_deletion_to_pending_propagation(tenant_id=t1, deletion_request_id=r_edge1.deletion_request_id)
    store.advance_deletion_to_pending_propagation(tenant_id=t1, deletion_request_id=r_edge2.deletion_request_id)
    # Give r_edge2 a valid VERIFIED_ABSENT receipt, AND verify cross-tenant receipt mismatch
    # (a VERIFIED_ABSENT receipt belonging to tenant t2 MUST NOT satisfy r_edge1 on tenant t1!)
    u_t2_edge, _ = _create_unit_with_ctx(store, tenant_id=t2, user_id=u2_owner, content="Cross-tenant receipt unit")
    ctx2 = MemoryAuthContext(tenant_id=t2, actor_user_id=u2_owner, actor_principal=format_ref("user", u2_owner))
    r_t2_edge = store.create_deletion_request(auth_ctx=ctx2, target_memory_unit_ids=[u_t2_edge.memory_unit_id])
    store.advance_deletion_to_pending_propagation(tenant_id=t2, deletion_request_id=r_t2_edge.deletion_request_id)
    _mark_verified_absent(
        db_pools,
        deletion_request_id=r_edge2.deletion_request_id,
        tenant_id=t1,
        projection_name=p_edge,
        generation_id=1,
        store=store,
    )
    with db_pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_deletion_target_states
            SET status = 'VERIFIED_ABSENT', verified_absent_at = now()
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (r_t2_edge.deletion_request_id, p_edge),
        )
        # Also verify direct _is_deletion_generation_verified_absent rejects cross-tenant lookup
        assert not store._is_deletion_generation_verified_absent(
            conn,
            deletion_request_id=r_t2_edge.deletion_request_id,
            tenant_id=t1,
            target_unit_ids=[u_edge1.memory_unit_id],
            projection_name=p_edge,
            generation_id=1,
        )
    store.reconcile_pending_deletions(worker_id="h4-edge1", tenant_id=t1, max_attempts=10, ignore_backoff=True)
    ref_e1 = store.get_deletion_request(tenant_id=t1, deletion_request_id=r_edge1.deletion_request_id)
    ref_e2 = store.get_deletion_request(tenant_id=t1, deletion_request_id=r_edge2.deletion_request_id)
    assert ref_e2 is not None and ref_e2.status == DeletionState.COMPLETED
    assert ref_e1 is not None and ref_e1.status != DeletionState.COMPLETED

    # Clear serving_generation_id, set DECOMMISSIONED_VERIFIED, but add an IN-PROGRESS build -> MUST still block!
    b_inprog = uuid4()
    with db_pools.memory_connection() as conn:
        conn.execute(
            "UPDATE orbi_memory.memory_projection_targets SET serving_generation_id = NULL WHERE projection_name = %s",
            (p_edge,),
        )
        conn.execute(
            """
            UPDATE orbi_memory.memory_deletion_target_states
            SET status = 'DECOMMISSIONED_VERIFIED'
            WHERE deletion_request_id = %s AND projection_name = %s AND generation_id = 1
            """,
            (r_edge1.deletion_request_id, p_edge),
        )
        conn.execute(
            """
            INSERT INTO orbi_memory.memory_projection_builds (
                build_id, projection_name, generation_id, status
            )
            VALUES (%s, %s, 1, 'SNAPSHOTTING')
            """,
            (b_inprog, p_edge),
        )
    store.reconcile_pending_deletions(worker_id="h4-edge2", tenant_id=t1, max_attempts=10, ignore_backoff=True)
    ref_e1b = store.get_deletion_request(tenant_id=t1, deletion_request_id=r_edge1.deletion_request_id)
    assert ref_e1b is not None and ref_e1b.status != DeletionState.COMPLETED

    # Clean up p_edge target before Part (e)
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s", (p_edge,))

    # (e) Target-deleted Case B2 proof invalidated by subsequent memory.projection.registered audit!
    p_reinc = s2_env.track_projection(f"p_reinc_{uuid4().hex[:8]}")
    t_decomm = datetime.now(timezone.utc) - timedelta(hours=2)
    s2_env.insert_projection_audit(
        event_type="memory.projection.decommissioned",
        outcome="SUCCESS",
        actor="operator:reinc",
        details={"projection_name": p_reinc, "generation_id": "1", "decommission_proof": "VERIFIED_EMPTY"},
        created_at=t_decomm,
    )
    s2_env.insert_projection_audit(
        event_type="memory.projection.registered",
        outcome="SUCCESS",
        actor="operator:reinc",
        details={"projection_name": p_reinc, "generation_id": "1"},
        created_at=t_decomm + timedelta(minutes=10),
    )
    u_reinc, _ = _create_unit_with_ctx(store, tenant_id=t2, user_id=u2_owner, content="Reincarnated deleted target unit")
    ctx2 = MemoryAuthContext(tenant_id=t2, actor_user_id=u2_owner, actor_principal=format_ref("user", u2_owner))
    r_reinc = store.create_deletion_request(auth_ctx=ctx2, target_memory_unit_ids=[u_reinc.memory_unit_id])
    store.advance_deletion_to_pending_propagation(tenant_id=t2, deletion_request_id=r_reinc.deletion_request_id)
    store.reconcile_pending_deletions(worker_id="h4-reinc", tenant_id=t2, max_attempts=5, ignore_backoff=True)
    ref_reinc = store.get_deletion_request(tenant_id=t2, deletion_request_id=r_reinc.deletion_request_id)
    assert ref_reinc is not None and ref_reinc.status != DeletionState.COMPLETED

    # (f) Live derived target with BOTH SUPERSEDE_SUCCESSION and SUPERSEDE_CORRECTION producer paths:
    #     exactly 1 GRAPH_RETIRE on predecessor + 1 GRAPH_UPSERT on successor, zero legacy RETIRE_BELIEF!
    p_sup = s2_env.register_target(
        projection_name=f"p_sup_{uuid4().hex[:8]}",
        status="ACTIVE",
        active_generation_id=1,
        serving_generation_id=1,
    )
    u_s1, _ = _create_unit_with_ctx(store, tenant_id=t1, user_id=u1_owner, content="Supersede live target base")
    r_succ = engine.resolve_candidate(
        auth_ctx=ctx1,
        candidate=MemoryCandidateInput(
            content="Supersede succession v2",
            summary="s2",
            trust_tier=TrustTier.USER_EXPLICIT,
            proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
            target_memory_unit_id=u_s1.memory_unit_id,
        ),
    )
    assert r_succ.memory_unit is not None
    u_s2 = r_succ.memory_unit
    r_corr = engine.resolve_candidate(
        auth_ctx=ctx1,
        candidate=MemoryCandidateInput(
            content="Supersede correction v3",
            summary="s3",
            trust_tier=TrustTier.USER_EXPLICIT,
            proposed_outcome=ResolutionOutcome.SUPERSEDE_CORRECTION,
            target_memory_unit_id=u_s2.memory_unit_id,
        ),
    )
    assert r_corr.memory_unit is not None
    u_s3 = r_corr.memory_unit
    with db_pools.memory_connection() as conn:
        s_events = conn.execute(
            """
            SELECT memory_unit_id, op_type, target_consumer, source_version
            FROM orbi_memory.memory_sync_outbox
            WHERE tenant_id = %s
              AND memory_unit_id = ANY(%s)
              AND (target_projection_name = %s OR op_type = 'RETIRE_BELIEF')
            ORDER BY event_seq ASC
            """,
            (t1, [u_s1.memory_unit_id, u_s2.memory_unit_id, u_s3.memory_unit_id], p_sup),
        ).fetchall()
    assert not any(e["op_type"] == "RETIRE_BELIEF" for e in s_events)
    retires_u1 = [e for e in s_events if e["memory_unit_id"] == u_s1.memory_unit_id and e["op_type"] == "GRAPH_RETIRE"]
    retires_u2 = [e for e in s_events if e["memory_unit_id"] == u_s2.memory_unit_id and e["op_type"] == "GRAPH_RETIRE"]
    upserts_u2 = [e for e in s_events if e["memory_unit_id"] == u_s2.memory_unit_id and e["op_type"] == "GRAPH_UPSERT"]
    upserts_u3 = [e for e in s_events if e["memory_unit_id"] == u_s3.memory_unit_id and e["op_type"] == "GRAPH_UPSERT"]
    assert len(retires_u1) == 1 and int(retires_u1[0]["source_version"]) == 2
    assert len(retires_u2) == 1 and int(retires_u2[0]["source_version"]) == 2
    assert len(upserts_u2) == 1 and int(upserts_u2[0]["source_version"]) == 1
    assert len(upserts_u3) == 1 and int(upserts_u3[0]["source_version"]) == 1

