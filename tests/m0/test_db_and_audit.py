"""Live PostgreSQL, OpenFGA, Alembic schema, and MOD-15 audit integration tests."""

from __future__ import annotations

from uuid import uuid4

import httpx
import psycopg
import pytest
from pydantic import SecretStr

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod15_audit import AuditOutcome, AuditService, redact_audit_details


def test_redaction_rules_preserve_safe_counts_and_mask_secrets() -> None:
    payload = {
        "api_key": "super-secret-value",
        "nested": {
            "authorization": "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.payload.sig",
            "refresh_token": SecretStr("top-secret-refresh"),
            "db_url": "postgresql://orbi:secret_pass_123@127.0.0.1:54329/orbi",
            "raw_note": "See key sk-proj-abcdefghijklmnopqrstuvwxyz1234",
            "token_count": 42,
            "max_tokens": 1024,
        },
        "binary_blob": b"secret-bytes",
        "huge_text": "x" * 6000,
    }

    redacted = redact_audit_details(payload)
    assert redacted["api_key"] == "[REDACTED]"
    assert redacted["nested"]["authorization"] == "[REDACTED]"
    assert redacted["nested"]["refresh_token"] == "[REDACTED]"
    assert redacted["nested"]["db_url"] == "postgresql://orbi:[REDACTED]@127.0.0.1:54329/orbi"
    assert redacted["nested"]["raw_note"] == "See key [REDACTED]"
    assert redacted["nested"]["token_count"] == 42
    assert redacted["nested"]["max_tokens"] == 1024
    assert redacted["binary_blob"] == "[BINARY 12 BYTES REDACTED]"
    assert redacted["huge_text"].endswith("...[TRUNCATED]")
    assert len(redacted["huge_text"]) < 4200


def test_database_pools_isolation_and_healthcheck(db_pools: DatabasePools) -> None:
    assert db_pools.healthcheck() is True

    with db_pools.app_connection() as conn:
        assert conn.autocommit is False
        row = conn.execute(
            "SELECT current_schema() AS schema_name, current_setting('search_path') AS search_path"
        ).fetchone()
        assert row is not None
        assert row["schema_name"] == "orbi_app"
        assert row["search_path"] == "orbi_app,public"

    with db_pools.checkpoint_connection() as conn:
        assert conn.autocommit is True
        row = conn.execute(
            "SELECT current_schema() AS schema_name, current_setting('search_path') AS search_path"
        ).fetchone()
        assert row is not None
        assert row["schema_name"] == "langgraph_checkpoints"
        assert row["search_path"] == "langgraph_checkpoints,public"


def test_app_connection_rolls_back_on_exception(db_pools: DatabasePools) -> None:
    audit = AuditService(db_pools)
    correlation_id = uuid4()
    recorded_id = None

    with pytest.raises(RuntimeError, match="boom"):
        with db_pools.app_connection() as conn:
            recorded_id = audit.record_event(
                correlation_id=correlation_id,
                event_type="m0.test.rollback",
                actor="pytest",
                outcome=AuditOutcome.INFO,
                details={"step": "should_rollback"},
                conn=conn,
            )
            raise RuntimeError("boom")

    assert recorded_id is not None
    assert audit.get_event(recorded_id) is None


def test_foundation_schemas_tables_and_db_separation(db_pools: DatabasePools) -> None:
    with db_pools.app_connection() as conn:
        dbs = conn.execute(
            "SELECT datname FROM pg_database WHERE datname IN ('orbi', 'openfga') ORDER BY datname"
        ).fetchall()
        assert [row["datname"] for row in dbs] == ["openfga", "orbi"]

        schemas = conn.execute(
            """
            SELECT schema_name
            FROM information_schema.schemata
            WHERE schema_name IN ('orbi_app', 'langgraph_checkpoints')
            ORDER BY schema_name
            """
        ).fetchall()
        assert [row["schema_name"] for row in schemas] == [
            "langgraph_checkpoints",
            "orbi_app",
        ]

        tables = conn.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'orbi_app' AND table_type = 'BASE TABLE'
            ORDER BY table_name
            """
        ).fetchall()
        table_names = {row["table_name"] for row in tables}
        assert {
            "alembic_version",
            "audit_events",
            "tenant_memberships",
            "tenants",
            "users",
        }.issubset(table_names)


def test_openfga_container_healthz(m0_settings: OrbiSettings) -> None:
    resp = httpx.get(f"{m0_settings.openfga_api_url}/healthz", timeout=5.0)
    assert resp.status_code == 200
    body = resp.json()
    assert body.get("status") == "SERVING"


def test_mod15_audit_persistence_and_append_only_trigger(db_pools: DatabasePools) -> None:
    audit = AuditService(db_pools)
    tenant_id = uuid4()
    user_id = uuid4()
    correlation_id = uuid4()
    task_id = uuid4()

    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'PERSONAL')
            """,
            (tenant_id, f"m0-tenant-{tenant_id}", "M0 Test Personal Tenant"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s)
            """,
            (user_id, f"m0-user-{user_id}", "M0 Test Owner"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER')
            """,
            (tenant_id, user_id),
        )

    event_id_1 = audit.record_event(
        correlation_id=correlation_id,
        tenant_id=tenant_id,
        task_id=task_id,
        event_type="m0.bootstrap.checked",
        actor=f"user:{user_id}",
        outcome=AuditOutcome.SUCCESS,
        details={
            "api_key": "raw-secret-must-not-persist",
            "message": "Bootstrap ok",
            "token_count": 7,
        },
    )
    event_id_2 = audit.record_event(
        correlation_id=correlation_id,
        tenant_id=tenant_id,
        task_id=task_id,
        event_type="m0.bootstrap.denied_probe",
        actor=f"user:{user_id}",
        outcome=AuditOutcome.DENIED,
        details={"header": "Bearer topsecretjwt12345678"},
    )

    fetched = audit.get_event(event_id_1)
    assert fetched is not None
    assert fetched["tenant_id"] == tenant_id
    assert fetched["correlation_id"] == correlation_id
    assert fetched["outcome"] == "SUCCESS"
    assert fetched["details"]["api_key"] == "[REDACTED]"
    assert fetched["details"]["message"] == "Bootstrap ok"
    assert fetched["details"]["token_count"] == 7

    history = audit.list_by_correlation(correlation_id)
    assert [row["audit_event_id"] for row in history] == [event_id_1, event_id_2]
    assert history[1]["details"]["header"] == "Bearer [REDACTED]"

    with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
        with db_pools.app_connection() as conn:
            conn.execute(
                "UPDATE orbi_app.audit_events SET outcome = 'FAILURE' WHERE audit_event_id = %s",
                (event_id_1,),
            )

    with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
        with db_pools.app_connection() as conn:
            conn.execute(
                "DELETE FROM orbi_app.audit_events WHERE audit_event_id = %s",
                (event_id_1,),
            )
