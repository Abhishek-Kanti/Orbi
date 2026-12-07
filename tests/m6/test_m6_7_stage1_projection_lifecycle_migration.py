"""MOD-10 M6.7 Stage 1: Alembic migration 0014 schema, backfill, constraint, and downgrade tests.

Verifies strictly Stage 1 of the approved M6.7 v5 plan:
- Additive schema alterations on memory_units, memory_sync_outbox, and memory_deletion_requests.
- New tables: memory_projection_targets, memory_projection_builds, memory_deletion_target_states.
- Backfills: deletion_completed_at, pg_graph_done, target_consumer, and legacy PENDING
  METADATA_UPDATE / RETIRE_BELIEF remediation to CANCELLED.
- Honest v5 §5.3 downgrade semantics: stamped pre-0014 legacy rows restore to PENDING, while
  post-0014 GRAPH_* rows are dropped and post-0014 CANCELLED non-graph rows collapse to PROCESSED.
- Clean re-upgrade and compatibility with existing pre-Stage-2 MOD-10 writes.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from psycopg.types.json import Jsonb

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools

_REPO_ROOT = Path(__file__).resolve().parents[2]
_LEGACY_REMEDIATION_MARKER = "M6_7_LEGACY_UNCONSUMED_REMEDIATED"


def _alembic_config(settings: OrbiSettings) -> Config:
    cfg = Config(str(_REPO_ROOT / "alembic.ini"))
    cfg.set_main_option("sqlalchemy.url", settings.sqlalchemy_database_url)
    return cfg


def _seed_tenant_user(db_pools: DatabasePools, *, slug_prefix: str) -> tuple[UUID, UUID]:
    tenant_id = uuid4()
    user_id = uuid4()
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"{slug_prefix}-{tenant_id.hex[:8]}", f"Tenant {slug_prefix}"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s)
            """,
            (user_id, f"{slug_prefix}-u-{user_id.hex[:8]}", "Stage 1 User"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER')
            """,
            (tenant_id, user_id),
        )
    return tenant_id, user_id


def _cleanup_tenant(db_pools: DatabasePools, tenant_id: UUID, user_id: UUID) -> None:
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_deletion_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tenant_id,))
    with db_pools.app_connection() as conn:
        conn.execute("DELETE FROM orbi_app.tenant_memberships WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.tenants WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.users WHERE user_id = %s", (user_id,))


def _index_exists(conn: psycopg.Connection, index_name: str) -> bool:
    row = conn.execute(
        """
        SELECT 1
        FROM pg_indexes
        WHERE schemaname = 'orbi_memory'
          AND indexname = %s
        """,
        (index_name,),
    ).fetchone()
    return row is not None


def test_m6_7_stage1_migration_0014_upgrade_backfill_constraints_downgrade_and_reupgrade(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
) -> None:
    """Verify 0013 -> 0014 upgrade, backfills, DB constraints, honest §5.3 downgrade, and re-upgrade."""
    cfg = _alembic_config(m0_settings)
    tenant_id, user_id = _seed_tenant_user(db_pools, slug_prefix="m67-s1")
    owner_principal = f"user:{user_id}"

    u_active = uuid4()
    u_completed_with_req = uuid4()
    u_completed_fallback = uuid4()
    u_completed_updated_at_fallback = uuid4()
    del_req_done = uuid4()
    del_req_pending = uuid4()

    ev_acl_pending = uuid4()
    ev_emb_pending = uuid4()
    ev_del_pending = uuid4()
    ev_meta_pending = uuid4()
    ev_retire_pending = uuid4()
    ev_meta_already_processed = uuid4()
    ev_graph_post_0014 = uuid4()
    ev_acl_cancelled_post_0014 = uuid4()

    target_name = f"graph_test_{tenant_id.hex[:8]}"
    build_1 = uuid4()
    build_2 = uuid4()

    now_utc = datetime.now(timezone.utc).replace(microsecond=0)
    req_completed_ts = now_utc - timedelta(hours=2)
    unit_deleted_ts = now_utc - timedelta(hours=5)
    unit_updated_ts = now_utc - timedelta(hours=7)

    try:
        # ------------------------------------------------------------------
        # 1. Start cleanly at 0013_conversation_context and seed pre-0014 data
        # ------------------------------------------------------------------
        command.downgrade(cfg, "0013_conversation_context")

        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_deletion_requests (
                    deletion_request_id, tenant_id, requested_by_user_id, requested_by_principal,
                    target_memory_unit_ids, status, pg_lexical_done, vector_done,
                    graph_recomputed_done, openfga_done, completed_at
                )
                VALUES
                    (%s, %s, %s, %s, %s, 'COMPLETED', TRUE, TRUE, TRUE, TRUE, %s),
                    (%s, %s, %s, %s, %s, 'PENDING_PROPAGATION', TRUE, FALSE, FALSE, FALSE, NULL)
                """,
                (
                    del_req_done,
                    tenant_id,
                    user_id,
                    owner_principal,
                    [u_completed_with_req],
                    req_completed_ts,
                    del_req_pending,
                    tenant_id,
                    user_id,
                    owner_principal,
                    [u_active],
                ),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_units (
                    memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                    content, summary, content_hash, trust_tier,
                    deletion_state, deleted_at, deletion_request_id, updated_at
                )
                VALUES
                    (%s, %s, %s, %s, 'Active content', 'Active', 'h-active', 'user_explicit', 'ACTIVE', NULL, NULL, %s),
                    (%s, %s, %s, %s, NULL, NULL, 'h-comp-req', 'user_explicit', 'COMPLETED', %s, %s, %s),
                    (%s, %s, %s, %s, NULL, NULL, 'h-comp-fb', 'user_explicit', 'COMPLETED', %s, NULL, %s),
                    (%s, %s, %s, %s, NULL, NULL, 'h-comp-upd', 'user_explicit', 'COMPLETED', NULL, NULL, %s)
                """,
                (
                    u_active,
                    tenant_id,
                    user_id,
                    owner_principal,
                    now_utc,
                    u_completed_with_req,
                    tenant_id,
                    user_id,
                    owner_principal,
                    unit_deleted_ts,
                    del_req_done,
                    now_utc,
                    u_completed_fallback,
                    tenant_id,
                    user_id,
                    owner_principal,
                    unit_deleted_ts,
                    now_utc,
                    u_completed_updated_at_fallback,
                    tenant_id,
                    user_id,
                    owner_principal,
                    unit_updated_ts,
                ),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_sync_outbox (
                    event_id, tenant_id, memory_unit_id, op_type, payload, status, processed_at
                )
                VALUES
                    (%s, %s, %s, 'ACL_UPDATE', '{}'::jsonb, 'PENDING', NULL),
                    (%s, %s, %s, 'UPSERT', '{}'::jsonb, 'PENDING', NULL),
                    (%s, %s, %s, 'DELETE', %s, 'PENDING', NULL),
                    (%s, %s, %s, 'METADATA_UPDATE', '{}'::jsonb, 'PENDING', NULL),
                    (%s, %s, %s, 'RETIRE_BELIEF', '{}'::jsonb, 'PENDING', NULL),
                    (%s, %s, %s, 'METADATA_UPDATE', '{}'::jsonb, 'PROCESSED', %s)
                """,
                (
                    ev_acl_pending,
                    tenant_id,
                    u_active,
                    ev_emb_pending,
                    tenant_id,
                    u_active,
                    ev_del_pending,
                    tenant_id,
                    u_active,
                    Jsonb({"deletion_request_id": str(del_req_pending)}),
                    ev_meta_pending,
                    tenant_id,
                    u_active,
                    ev_retire_pending,
                    tenant_id,
                    u_active,
                    ev_meta_already_processed,
                    tenant_id,
                    u_active,
                    now_utc,
                ),
            )

        # ------------------------------------------------------------------
        # 2. Upgrade to 0014_memory_projection_lifecycle & verify backfills
        # ------------------------------------------------------------------
        command.upgrade(cfg, "0014_memory_projection_lifecycle")

        with db_pools.memory_connection() as conn:
            # 2a. Verify memory_units additions & deletion_completed_at backfill
            unit_rows = {
                r["memory_unit_id"]: r
                for r in conn.execute(
                    """
                    SELECT memory_unit_id, source_version, deletion_completed_at,
                           openfga_hygiene_state, openfga_hygiene_checked_at, openfga_hygiene_last_error
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s
                    """,
                    (tenant_id,),
                ).fetchall()
            }
            assert unit_rows[u_active]["source_version"] == 1
            assert unit_rows[u_active]["deletion_completed_at"] is None
            assert unit_rows[u_active]["openfga_hygiene_state"] == "CLEAN"
            assert unit_rows[u_active]["openfga_hygiene_checked_at"] is None
            assert unit_rows[u_active]["openfga_hygiene_last_error"] is None

            # Prefers memory_deletion_requests.completed_at when linked
            assert unit_rows[u_completed_with_req]["deletion_completed_at"] == req_completed_ts
            # Falls back to deleted_at when deletion_request_id is NULL
            assert unit_rows[u_completed_fallback]["deletion_completed_at"] == unit_deleted_ts
            # Falls back to updated_at when both deletion_request_id and deleted_at are NULL
            assert unit_rows[u_completed_updated_at_fallback]["deletion_completed_at"] == unit_updated_ts

            # 2b. Verify memory_deletion_requests.pg_graph_done backfill
            req_rows = {
                r["deletion_request_id"]: r
                for r in conn.execute(
                    """
                    SELECT deletion_request_id, graph_recomputed_done, pg_graph_done
                    FROM orbi_memory.memory_deletion_requests
                    WHERE tenant_id = %s
                    """,
                    (tenant_id,),
                ).fetchall()
            }
            assert req_rows[del_req_done]["pg_graph_done"] is True
            assert req_rows[del_req_pending]["pg_graph_done"] is False

            # 2c. Verify memory_sync_outbox target_consumer backfill & legacy remediation
            outbox_rows = {
                r["event_id"]: r
                for r in conn.execute(
                    """
                    SELECT event_id, op_type, status, target_consumer, target_projection_name,
                           generation_id, source_version, event_seq, lease_token,
                           cancel_requested, last_error, processed_at
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s
                    """,
                    (tenant_id,),
                ).fetchall()
            }
            assert len({r["event_seq"] for r in outbox_rows.values()}) == len(outbox_rows)
            assert outbox_rows[ev_acl_pending]["target_consumer"] == "ACL"
            assert outbox_rows[ev_acl_pending]["status"] == "PENDING"
            assert outbox_rows[ev_emb_pending]["target_consumer"] == "EMBEDDING"
            assert outbox_rows[ev_emb_pending]["status"] == "PENDING"
            assert outbox_rows[ev_del_pending]["target_consumer"] == "DELETION_COORDINATOR"
            assert outbox_rows[ev_del_pending]["status"] == "PENDING"

            for legacy_ev in (ev_meta_pending, ev_retire_pending):
                assert outbox_rows[legacy_ev]["status"] == "CANCELLED"
                assert outbox_rows[legacy_ev]["target_consumer"] == "LEGACY"
                assert outbox_rows[legacy_ev]["last_error"] == _LEGACY_REMEDIATION_MARKER
                assert outbox_rows[legacy_ev]["processed_at"] is not None

            assert outbox_rows[ev_meta_already_processed]["status"] == "PROCESSED"
            assert outbox_rows[ev_meta_already_processed]["last_error"] is None

            # 2d. Verify tables and indexes
            for tbl_name in (
                "orbi_memory.memory_projection_targets",
                "orbi_memory.memory_projection_builds",
                "orbi_memory.memory_deletion_target_states",
            ):
                reg = conn.execute("SELECT to_regclass(%s) AS reg", (tbl_name,)).fetchone()
                assert reg is not None and reg["reg"] is not None

            assert not _index_exists(conn, "idx_memory_sync_outbox_pending")
            for idx_name in (
                "idx_memory_units_openfga_hygiene_repair",
                "idx_memory_units_openfga_hygiene_clean",
                "uq_memory_sync_outbox_event_seq",
                "idx_memory_sync_outbox_consumer_due",
                "idx_memory_sync_outbox_unit_consumer",
                "idx_memory_sync_outbox_deletion_req",
                "uq_memory_projection_builds_active_per_target",
                "idx_memory_projection_builds_target_gen",
                "idx_memory_deletion_target_states_target_gen",
            ):
                assert _index_exists(conn, idx_name), f"Missing expected index {idx_name}"

        # ------------------------------------------------------------------
        # 3. Verify DB-enforced constraints on 0014 tables & columns
        # ------------------------------------------------------------------
        with pytest.raises(psycopg.errors.CheckViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    "UPDATE orbi_memory.memory_units SET source_version = 0 WHERE memory_unit_id = %s",
                    (u_active,),
                )

        with pytest.raises(psycopg.errors.CheckViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    "UPDATE orbi_memory.memory_units SET openfga_hygiene_state = 'BOGUS' WHERE memory_unit_id = %s",
                    (u_active,),
                )

        # GRAPH_PROJECTION requires non-empty target_projection_name
        with pytest.raises(psycopg.errors.CheckViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_outbox (
                        event_id, tenant_id, memory_unit_id, op_type, target_consumer, target_projection_name
                    )
                    VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', NULL)
                    """,
                    (uuid4(), tenant_id, u_active),
                )

        # Non-GRAPH_PROJECTION forbids target_projection_name
        with pytest.raises(psycopg.errors.CheckViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_outbox (
                        event_id, tenant_id, memory_unit_id, op_type, target_consumer, target_projection_name
                    )
                    VALUES (%s, %s, %s, 'ACL_UPDATE', 'ACL', %s)
                    """,
                    (uuid4(), tenant_id, u_active, target_name),
                )

        # Insert valid post-0014 GRAPH_UPSERT and post-0014 non-legacy CANCELLED ACL row
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_sync_outbox (
                    event_id, tenant_id, memory_unit_id, op_type, target_consumer,
                    target_projection_name, generation_id, source_version, status
                )
                VALUES
                    (%s, %s, %s, 'GRAPH_UPSERT', 'GRAPH_PROJECTION', %s, 1, 2, 'PENDING'),
                    (%s, %s, %s, 'ACL_UPDATE', 'ACL', NULL, NULL, 1, 'CANCELLED')
                """,
                (
                    ev_graph_post_0014,
                    tenant_id,
                    u_active,
                    target_name,
                    ev_acl_cancelled_post_0014,
                    tenant_id,
                    u_active,
                ),
            )

            # Register projection target & test partial unique active-build index
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_projection_targets (
                    projection_name, projection_kind, backend_type, status, active_generation_id
                )
                VALUES (%s, 'DERIVED_GRAPH', 'in_memory_test', 'REBUILDING', 1)
                """,
                (target_name,),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_projection_builds (
                    build_id, projection_name, generation_id, status
                )
                VALUES (%s, %s, 1, 'SNAPSHOTTING')
                """,
                (build_1, target_name),
            )

        with pytest.raises(psycopg.errors.UniqueViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_projection_builds (
                        build_id, projection_name, generation_id, status
                    )
                    VALUES (%s, %s, 2, 'INITIALIZING')
                    """,
                    (build_2, target_name),
                )

        # Once build_1 becomes READY, a new active build_2 for generation 2 succeeds
        with db_pools.memory_connection() as conn:
            conn.execute(
                "UPDATE orbi_memory.memory_projection_builds SET status = 'READY' WHERE build_id = %s",
                (build_1,),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_projection_builds (
                    build_id, projection_name, generation_id, status
                )
                VALUES (%s, %s, 2, 'INITIALIZING')
                """,
                (build_2, target_name),
            )

            # Generation-scoped deletion receipts: (req, target, gen=1) and (req, target, gen=2) coexist
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_deletion_target_states (
                    deletion_request_id, tenant_id, projection_name, generation_id,
                    target_status_at_capture, status
                )
                VALUES
                    (%s, %s, %s, 1, 'ACTIVE', 'VERIFIED_ABSENT'),
                    (%s, %s, %s, 2, 'REBUILDING', 'PENDING')
                """,
                (del_req_pending, tenant_id, target_name, del_req_pending, tenant_id, target_name),
            )

        with pytest.raises(psycopg.errors.UniqueViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_deletion_target_states (
                        deletion_request_id, tenant_id, projection_name, generation_id,
                        target_status_at_capture, status
                    )
                    VALUES (%s, %s, %s, 1, 'ACTIVE', 'PENDING')
                    """,
                    (del_req_pending, tenant_id, target_name),
                )

        with pytest.raises(psycopg.errors.CheckViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_projection_targets
                    SET decommission_proof = 'UNVERIFIED'
                    WHERE projection_name = %s
                    """,
                    (target_name,),
                )

        # ------------------------------------------------------------------
        # 4. Verify honest §5.3 downgrade semantics to 0013_conversation_context
        # ------------------------------------------------------------------
        command.downgrade(cfg, "0013_conversation_context")

        with db_pools.memory_connection() as conn:
            for tbl_name in (
                "orbi_memory.memory_projection_targets",
                "orbi_memory.memory_projection_builds",
                "orbi_memory.memory_deletion_target_states",
            ):
                reg = conn.execute("SELECT to_regclass(%s) AS reg", (tbl_name,)).fetchone()
                assert reg is not None and reg["reg"] is None

            assert _index_exists(conn, "idx_memory_sync_outbox_pending")
            assert not _index_exists(conn, "idx_memory_sync_outbox_consumer_due")
            assert not _index_exists(conn, "idx_memory_units_openfga_hygiene_repair")

            downgraded_outbox = {
                r["event_id"]: r
                for r in conn.execute(
                    """
                    SELECT event_id, op_type, status, last_error, processed_at
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s
                    """,
                    (tenant_id,),
                ).fetchall()
            }
            # Pre-0014 stamped legacy rows are restored to PENDING
            for legacy_ev in (ev_meta_pending, ev_retire_pending):
                assert downgraded_outbox[legacy_ev]["status"] == "PENDING"
                assert downgraded_outbox[legacy_ev]["last_error"] is None
                assert downgraded_outbox[legacy_ev]["processed_at"] is None
            # Post-0014 GRAPH_* row dropped on downgrade (semantic loss per §5.3)
            assert ev_graph_post_0014 not in downgraded_outbox
            # Post-0014 CANCELLED non-graph row collapsed to PROCESSED (semantic loss per §5.3)
            assert downgraded_outbox[ev_acl_cancelled_post_0014]["status"] == "PROCESSED"
            assert downgraded_outbox[ev_acl_cancelled_post_0014]["processed_at"] is not None

        # Restored 0013 CHECK constraints reject GRAPH_UPSERT and CANCELLED
        with pytest.raises(psycopg.errors.CheckViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_outbox (
                        event_id, tenant_id, memory_unit_id, op_type, status
                    )
                    VALUES (%s, %s, %s, 'GRAPH_UPSERT', 'PENDING')
                    """,
                    (uuid4(), tenant_id, u_active),
                )
        with pytest.raises(psycopg.errors.CheckViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_outbox (
                        event_id, tenant_id, memory_unit_id, op_type, status
                    )
                    VALUES (%s, %s, %s, 'ACL_UPDATE', 'CANCELLED')
                    """,
                    (uuid4(), tenant_id, u_active),
                )

        # ------------------------------------------------------------------
        # 5. Re-upgrade to 0014_memory_projection_lifecycle & verify idempotency
        # ------------------------------------------------------------------
        command.upgrade(cfg, "0014_memory_projection_lifecycle")

        with db_pools.memory_connection() as conn:
            reupgraded_outbox = {
                r["event_id"]: r
                for r in conn.execute(
                    """
                    SELECT event_id, status, target_consumer, last_error
                    FROM orbi_memory.memory_sync_outbox
                    WHERE tenant_id = %s
                    """,
                    (tenant_id,),
                ).fetchall()
            }
            for legacy_ev in (ev_meta_pending, ev_retire_pending):
                assert reupgraded_outbox[legacy_ev]["status"] == "CANCELLED"
                assert reupgraded_outbox[legacy_ev]["target_consumer"] == "LEGACY"
                assert reupgraded_outbox[legacy_ev]["last_error"] == _LEGACY_REMEDIATION_MARKER
            assert reupgraded_outbox[ev_acl_pending]["target_consumer"] == "ACL"
            assert reupgraded_outbox[ev_emb_pending]["target_consumer"] == "EMBEDDING"
            assert reupgraded_outbox[ev_del_pending]["target_consumer"] == "DELETION_COORDINATOR"
    finally:
        command.upgrade(cfg, "head")
        with db_pools.memory_connection() as conn:
            conn.execute(
                "DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
                (target_name,),
            )
        _cleanup_tenant(db_pools, tenant_id, user_id)


def test_m6_7_stage1_0014_additive_defaults_cascades_and_decommission_proofs(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
) -> None:
    """Verify 0014 additive defaults work with pre-Stage-2 INSERT shapes, cascades, and proof values."""
    cfg = _alembic_config(m0_settings)
    command.upgrade(cfg, "0014_memory_projection_lifecycle")

    tenant_id, user_id = _seed_tenant_user(db_pools, slug_prefix="m67-s1-compat")
    owner_principal = f"user:{user_id}"
    unit_id = uuid4()
    req_id = uuid4()
    ev_1 = uuid4()
    ev_2 = uuid4()
    target_name = f"graph_compat_{tenant_id.hex[:8]}"
    build_id = uuid4()

    try:
        with db_pools.memory_connection() as conn:
            # Pre-Stage-2 INSERT shapes omit all new 0014 columns and must succeed with safe defaults.
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_units (
                    memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                    content, summary, content_hash, trust_tier
                )
                VALUES (%s, %s, %s, %s, 'Compat content', 'Compat', 'h-compat', 'user_explicit')
                """,
                (unit_id, tenant_id, user_id, owner_principal),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_sync_outbox (
                    event_id, tenant_id, memory_unit_id, op_type, payload, status
                )
                VALUES
                    (%s, %s, %s, 'ACL_UPDATE', '{}'::jsonb, 'PENDING'),
                    (%s, %s, %s, 'UPSERT', '{}'::jsonb, 'PENDING')
                """,
                (ev_1, tenant_id, unit_id, ev_2, tenant_id, unit_id),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_deletion_requests (
                    deletion_request_id, tenant_id, requested_by_user_id,
                    requested_by_principal, target_memory_unit_ids
                )
                VALUES (%s, %s, %s, %s, %s)
                """,
                (req_id, tenant_id, user_id, owner_principal, [unit_id]),
            )

            u_row = conn.execute(
                """
                SELECT source_version, deletion_completed_at, openfga_hygiene_state,
                       openfga_hygiene_checked_at
                FROM orbi_memory.memory_units
                WHERE memory_unit_id = %s
                """,
                (unit_id,),
            ).fetchone()
            assert u_row is not None
            assert u_row["source_version"] == 1
            assert u_row["deletion_completed_at"] is None
            assert u_row["openfga_hygiene_state"] == "CLEAN"
            assert u_row["openfga_hygiene_checked_at"] is None

            o_rows = conn.execute(
                """
                SELECT event_id, event_seq, target_consumer, target_projection_name,
                       source_version, cancel_requested, lease_token
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s
                ORDER BY event_seq ASC
                """,
                (tenant_id,),
            ).fetchall()
            assert len(o_rows) == 2
            assert o_rows[0]["event_seq"] < o_rows[1]["event_seq"]
            for row in o_rows:
                assert row["target_consumer"] == "LEGACY"
                assert row["target_projection_name"] is None
                assert row["source_version"] == 1
                assert row["cancel_requested"] is False
                assert row["lease_token"] is None

            r_row = conn.execute(
                "SELECT pg_graph_done FROM orbi_memory.memory_deletion_requests WHERE deletion_request_id = %s",
                (req_id,),
            ).fetchone()
            assert r_row is not None and r_row["pg_graph_done"] is False

            # Valid decommission proofs & ON DELETE CASCADE on builds and target states
            # VERIFIED_EMPTY allows NULL decommission_reason
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_projection_targets (
                    projection_name, projection_kind, backend_type, status,
                    active_generation_id, decommission_proof, decommission_reason
                )
                VALUES (%s, 'DERIVED_GRAPH', 'in_memory_test', 'DISABLED', 1, 'VERIFIED_EMPTY', NULL)
                """,
                (target_name,),
            )

        # OPERATOR_ATTESTED_DESTROYED MUST reject NULL, empty, and whitespace-only reasons (including vertical tab) at DB level.
        for bad_reason in (None, "", "   ", "\v", "   \t\n\r\f\v  "):
            with pytest.raises(psycopg.errors.CheckViolation):
                with db_pools.memory_connection() as conn:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_projection_targets
                        SET decommission_proof = 'OPERATOR_ATTESTED_DESTROYED',
                            decommission_reason = %s
                        WHERE projection_name = %s
                        """,
                        (bad_reason, target_name),
                    )

        with db_pools.memory_connection() as conn:
            # Literal 'v' must NOT be stripped (guards against PG treating \v as literal 'v').
            conn.execute(
                """
                UPDATE orbi_memory.memory_projection_targets
                SET decommission_proof = 'OPERATOR_ATTESTED_DESTROYED',
                    decommission_reason = 'v'
                WHERE projection_name = %s
                """,
                (target_name,),
            )
            # OPERATOR_ATTESTED_DESTROYED succeeds with a valid trimmed non-empty reason.
            conn.execute(
                """
                UPDATE orbi_memory.memory_projection_targets
                SET decommission_proof = 'OPERATOR_ATTESTED_DESTROYED',
                    decommission_reason = 'volume lost - audited break-glass'
                WHERE projection_name = %s
                """,
                (target_name,),
            )
            proof_row = conn.execute(
                """
                SELECT decommission_proof, decommission_reason
                FROM orbi_memory.memory_projection_targets
                WHERE projection_name = %s
                """,
                (target_name,),
            ).fetchone()
            assert proof_row is not None
            assert proof_row["decommission_proof"] == "OPERATOR_ATTESTED_DESTROYED"
            assert proof_row["decommission_reason"] == "volume lost - audited break-glass"
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_projection_builds (
                    build_id, projection_name, generation_id, status
                )
                VALUES (%s, %s, 1, 'READY')
                """,
                (build_id, target_name),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_deletion_target_states (
                    deletion_request_id, tenant_id, projection_name, generation_id,
                    target_status_at_capture, status
                )
                VALUES (%s, %s, %s, 1, 'DRAINING', 'DECOMMISSIONED_VERIFIED')
                """,
                (req_id, tenant_id, target_name),
            )

            # Deleting target cascades to builds; deleting deletion_request cascades to target_states
            conn.execute(
                "DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
                (target_name,),
            )
            b_cnt = conn.execute(
                "SELECT count(*) AS cnt FROM orbi_memory.memory_projection_builds WHERE build_id = %s",
                (build_id,),
            ).fetchone()
            assert b_cnt is not None and int(b_cnt["cnt"]) == 0

            conn.execute(
                "DELETE FROM orbi_memory.memory_deletion_requests WHERE deletion_request_id = %s",
                (req_id,),
            )
            ts_cnt = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_memory.memory_deletion_target_states
                WHERE deletion_request_id = %s
                """,
                (req_id,),
            ).fetchone()
            assert ts_cnt is not None and int(ts_cnt["cnt"]) == 0
    finally:
        with db_pools.memory_connection() as conn:
            conn.execute(
                "DELETE FROM orbi_memory.memory_projection_targets WHERE projection_name = %s",
                (target_name,),
            )
        _cleanup_tenant(db_pools, tenant_id, user_id)
