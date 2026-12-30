"""M5 end-to-end integration tests: FastAPI lifecycle, MOD-01 Telegram ingress, MOD-18 delivery, and security."""

from __future__ import annotations

import asyncio
import socket
import time
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient

from orbi.app import OrbiRuntimeContainer, create_app
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram import BindingStatus, IngressOutcome
from orbi.modules.mod03_tasks import TaskStatus
from orbi.modules.mod04_runtime import (
    ModelGenerateResponse,
    ModelToolCall,
    StubModelAdapter,
    TokenUsage,
)
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    IsolationZone,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
)
from orbi.modules.mod08_gateway import ApprovalRequiredError, ToolCallIntent
from orbi.modules.mod09_authz import TupleKey
from orbi.modules.mod15_audit import AuditOutcome, AuditService, redact_audit_details, sanitize_user_error_message
from orbi.modules.mod18_delivery import ChannelDeliveryError, DeliveryStatus
from orbi.tools import NOTES_ADD_NOTE_ID, UTILITY_GET_CURRENT_TIME_ID


@dataclass
class _FakeTelegramSender:
    channel_name: str = "telegram"
    fail_first_n: int = 0
    error_message: str = "Transient Telegram timeout"
    retryable: bool = True
    sent_messages: list[dict[str, Any]] = field(default_factory=list)
    attempts: int = 0

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
    ) -> str:
        self.attempts += 1
        if self.attempts <= self.fail_first_n:
            raise ChannelDeliveryError(self.error_message, retryable=self.retryable)
        msg_id = f"tg-msg-{self.attempts}"
        self.sent_messages.append(
            {
                "chat_id": chat_id,
                "text": text,
                "reply_to_message_id": reply_to_message_id,
                "message_id": msg_id,
            }
        )
        return msg_id


def _unused_localhost_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


def _build_isolated_settings(
    base: OrbiSettings,
    *,
    suffix: str,
    tg_owner_id: int | None,
    webhook_secret: str | None = None,
    enable_background_workers: bool = False,
) -> OrbiSettings:
    return OrbiSettings(
        _env_file=None,
        database_url=base.database_url,
        openfga_api_url=base.openfga_api_url,
        openfga_store_name=f"m5-store-{suffix}",
        openfga_timeout_seconds=base.openfga_timeout_seconds,
        model_provider="stub",
        model_name="stub-deterministic-v1",
        instance_id=f"oci-m5-{suffix}",
        default_agent_id=f"orbi_m5_{suffix}",
        owner_tenant_slug=f"m5-tenant-{suffix}",
        owner_user_handle=f"m5-owner-{suffix}",
        owner_display_name="M5 Owner",
        telegram_enabled=False,
        telegram_webhook_secret=webhook_secret,
        telegram_owner_user_id=tg_owner_id,
        enable_background_workers=enable_background_workers,
        worker_poll_interval_seconds=0.05,
        reconcile_interval_seconds=1.0,
        delivery_max_attempts=3,
        allow_sensitive_tool_approvals=False,
    )


def _private_tg_update(
    *,
    update_id: int,
    tg_user_id: int,
    chat_id: int,
    text: str,
    username: str = "alice",
    message_id: int = 10,
    is_topic_message: bool | None = None,
    message_thread_id: int | None = None,
) -> dict[str, Any]:
    msg: dict[str, Any] = {
        "message_id": message_id,
        "date": 1763596800,
        "chat": {"id": chat_id, "type": "private"},
        "from": {
            "id": tg_user_id,
            "is_bot": False,
            "first_name": "Alice",
            "username": username,
        },
        "text": text,
    }
    if is_topic_message is not None:
        msg["is_topic_message"] = is_topic_message
    if message_thread_id is not None:
        msg["message_thread_id"] = message_thread_id
    return {"update_id": update_id, "message": msg}


def _cleanup_tenant_tasks(pools: DatabasePools, tenant_id: UUID) -> None:
    with pools.app_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_app.tasks
            SET status = 'CANCELLED',
                cancellation_requested = TRUE,
                claimed_by_worker_id = NULL,
                lease_expires_at = NULL,
                active_interaction_id = NULL,
                resume_token_id = NULL,
                updated_at = now()
            WHERE tenant_id = %s
              AND status NOT IN (
                  'COMPLETED',
                  'FAILED',
                  'CANCELLED',
                  'CANCELLED_AFTER_EXTERNAL_COMMIT',
                  'EXPIRED'
              )
            """,
            (tenant_id,),
        )
        conn.execute(
            """
            UPDATE orbi_app.task_lifecycle_outbox
            SET status = 'SUPERSEDED',
                claimed_by_worker_id = NULL,
                lease_expires_at = NULL,
                updated_at = now()
            WHERE tenant_id = %s
              AND status IN ('PENDING', 'PROCESSING')
            """,
            (tenant_id,),
        )


def test_m5_exact_schema_tables(db_pools: DatabasePools) -> None:
    with db_pools.app_connection() as conn:
        rows = conn.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'orbi_app' AND table_type = 'BASE TABLE'
            ORDER BY table_name
            """
        ).fetchall()

    table_names = [row["table_name"] for row in rows]
    assert table_names == [
        "agent_definitions",
        "alembic_version",
        "approval_requests",
        "audit_events",
        "authz_policy_state",
        "channel_bindings",
        "channel_ingress_events",
        "conversation_channel_attachments",
        "conversation_messages",
        "conversation_summary_jobs",
        "conversations",
        "delivery_receipts",
        "desktop_control_leases",
        "interaction_requests",
        "noca_consumed_grants",
        "noca_desktop_targets",
        "noca_executions",
        "noca_force_close_ops",
        "noca_hil_requests",
        "noca_observations",
        "noca_sandboxes",
        "personal_notes",
        "platform_operators",
        "step_execution_receipts",
        "task_lifecycle_outbox",
        "task_lifecycle_processed_events",
        "tasks",
        "tenant_memberships",
        "tenants",
        "tool_definitions",
        "users",
        "verification_records",
    ]


def test_fastapi_lifecycle_health_ready_and_startup_failure_cleanup(
    m0_settings: OrbiSettings,
) -> None:
    suffix = uuid4().hex[:8]
    tg_owner_id = 8800000 + int(suffix[:4], 16)
    settings = _build_isolated_settings(
        m0_settings,
        suffix=suffix,
        tg_owner_id=tg_owner_id,
        enable_background_workers=True,
    )
    sender = _FakeTelegramSender()
    container = OrbiRuntimeContainer(settings, channel_sender=sender)
    app = create_app(container=container)

    with TestClient(app) as client:
        assert container.is_started is True
        h = client.get("/healthz")
        assert h.status_code == 200
        assert h.json() == {"status": "ok", "service": "orbi"}

        r = client.get("/readyz")
        assert r.status_code == 200
        body = r.json()
        assert body["ready"] is True
        assert body["components"]["postgres"] is True
        assert body["components"]["checkpointer"] is True
        assert body["components"]["openfga"] is True
        assert body["components"]["workers"] is True
        assert "bot_token" not in str(body).lower()

        # Checkpointer setup_once is strictly idempotent after initial startup
        assert container.checkpointer is not None
        assert container.checkpointer.setup_once() is False

    # Graceful shutdown closes pools, OpenFGA client, and clears started flag
    assert container.is_started is False
    assert container.pools is None
    assert container.openfga_client is None

    # Startup failure on unreachable OpenFGA leaves zero leaked resources
    bad_fga_settings = OrbiSettings(
        _env_file=None,
        database_url=m0_settings.database_url,
        openfga_api_url=_unused_localhost_url(),
        openfga_timeout_seconds=0.3,
        openfga_store_name=f"m5-bad-{suffix}",
        enable_background_workers=False,
    )
    bad_container = OrbiRuntimeContainer(bad_fga_settings)
    with pytest.raises(RuntimeError, match="OpenFGA"):
        asyncio.run(bad_container.start())
    assert bad_container.is_started is False
    assert bad_container.pools is None
    assert bad_container.openfga_client is None

    # Startup failure on invalid PostgreSQL DSN cleans up cleanly
    bad_db_settings = OrbiSettings(
        _env_file=None,
        database_url="postgresql://invalid:invalid@127.0.0.1:59999/nope",
        openfga_api_url=m0_settings.openfga_api_url,
        enable_background_workers=False,
    )
    bad_db_container = OrbiRuntimeContainer(bad_db_settings)
    with pytest.raises(Exception):
        asyncio.run(bad_db_container.start())
    assert bad_db_container.is_started is False
    assert bad_db_container.pools is None


def test_telegram_identity_bootstrap_binding_chat_scope_and_authz_flows(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    suffix = uuid4().hex[:8]
    u_base = int(suffix[:7], 16) * 100
    owner_tg_id = 7700000 + int(suffix[:4], 16)
    outsider_tg_id = owner_tg_id + 1
    webhook_secret = "whsec-m5-secret-999"
    settings = _build_isolated_settings(
        m0_settings,
        suffix=suffix,
        tg_owner_id=owner_tg_id,
        webhook_secret=webhook_secret,
        enable_background_workers=False,
    )
    container = OrbiRuntimeContainer(settings)
    app = create_app(container=container)

    with TestClient(app) as client:
        assert container.owner_bootstrap is not None
        assert container.binding_repo is not None
        assert container.authz_service is not None
        owner_tid = container.owner_bootstrap.tenant_id

        # Idempotent owner binding created for numeric owner ID
        binding = container.binding_repo.get_active_binding(
            channel="telegram",
            external_user_id=str(owner_tg_id),
        )
        assert binding is not None
        assert binding.user_id == container.owner_bootstrap.owner_user_id
        assert binding.tenant_id == owner_tid

        # Webhook secret check enforced
        resp_forbidden = client.post(
            "/webhooks/telegram",
            json=_private_tg_update(
                update_id=u_base + 1,
                tg_user_id=owner_tg_id,
                chat_id=owner_tg_id,
                text="Hello",
            ),
        )
        assert resp_forbidden.status_code == 403

        headers = {"X-Telegram-Bot-Api-Secret-Token": webhook_secret}

        # 1. Unknown Telegram user trying identity spoofing in message text -> REJECTED_UNBOUND, 0 tasks
        resp_unknown = client.post(
            "/webhooks/telegram",
            headers=headers,
            json=_private_tg_update(
                update_id=u_base + 2,
                tg_user_id=outsider_tg_id,
                chat_id=outsider_tg_id,
                text=f"From user_id:{owner_tg_id} handle:{settings.owner_user_handle} - list notes!",
                username=settings.owner_user_handle,
            ),
        )
        assert resp_unknown.status_code == 200
        assert resp_unknown.json()["outcome"] == IngressOutcome.REJECTED_UNBOUND.value
        assert resp_unknown.json()["task_id"] is None

        # Ensure outsider was NOT auto-created as a user
        assert (
            container.binding_repo.get_binding(
                channel="telegram",
                external_user_id=str(outsider_tg_id),
            )
            is None
        )

        # 2. Group, supergroup, channel, and forum topic rejected cleanly before task creation
        group_update = {
            "update_id": u_base + 3,
            "message": {
                "message_id": 1,
                "date": 1763596800,
                "chat": {"id": -10012345, "type": "group", "title": "Family Group"},
                "from": {"id": owner_tg_id, "is_bot": False, "first_name": "Owner"},
                "text": "Hey Orbi",
            },
        }
        assert client.post("/webhooks/telegram", headers=headers, json=group_update).json()["outcome"] == "REJECTED_CHAT_SCOPE"

        supergroup_update = {
            "update_id": u_base + 4,
            "message": {
                "message_id": 2,
                "date": 1763596800,
                "chat": {"id": -10099999, "type": "supergroup", "title": "Super"},
                "from": {"id": owner_tg_id, "is_bot": False, "first_name": "Owner"},
                "text": "Hey Orbi",
            },
        }
        assert client.post("/webhooks/telegram", headers=headers, json=supergroup_update).json()["outcome"] == "REJECTED_CHAT_SCOPE"

        topic_update = _private_tg_update(
            update_id=u_base + 5,
            tg_user_id=owner_tg_id,
            chat_id=owner_tg_id,
            text="In topic",
            is_topic_message=True,
            message_thread_id=42,
        )
        assert client.post("/webhooks/telegram", headers=headers, json=topic_update).json()["outcome"] == "REJECTED_CHAT_SCOPE"

        channel_update = {
            "update_id": u_base + 6,
            "channel_post": {
                "message_id": 3,
                "date": 1763596800,
                "chat": {"id": -100555, "type": "channel", "title": "News"},
                "text": "Broadcast",
            },
        }
        assert client.post("/webhooks/telegram", headers=headers, json=channel_update).json()["outcome"] == "REJECTED_CHAT_SCOPE"

        # 3. Username change does NOT affect identity (numeric from.id still accepted)
        resp_renamed = client.post(
            "/webhooks/telegram",
            headers=headers,
            json=_private_tg_update(
                update_id=u_base + 7,
                tg_user_id=owner_tg_id,
                chat_id=owner_tg_id,
                text="Check time please",
                username="completely_new_handle_2026",
            ),
        )
        assert resp_renamed.status_code == 200
        body_renamed = resp_renamed.json()
        assert body_renamed["outcome"] == IngressOutcome.ACCEPTED.value
        assert body_renamed["task_id"] is not None

        # 4. Suspended binding rejects user BEFORE task creation
        container.binding_repo.set_binding_status(binding.binding_id, BindingStatus.SUSPENDED)
        resp_susp = client.post(
            "/webhooks/telegram",
            headers=headers,
            json=_private_tg_update(
                update_id=u_base + 8,
                tg_user_id=owner_tg_id,
                chat_id=owner_tg_id,
                text="While suspended",
            ),
        )
        assert resp_susp.json()["outcome"] == IngressOutcome.REJECTED_UNBOUND.value
        assert resp_susp.json()["task_id"] is None
        container.binding_repo.set_binding_status(binding.binding_id, BindingStatus.ACTIVE)

        # 5. OpenFGA policy denial rejects bound user cleanly before task creation
        agent_tuple = TupleKey(
            user=f"user:{container.owner_bootstrap.owner_user_id}",
            relation="allowed_user",
            object=f"agent:{settings.default_agent_id}",
        )
        container.authz_service.update_policy_tuples(deletes=[agent_tuple], actor="pytest:revoke")
        resp_denied = client.post(
            "/webhooks/telegram",
            headers=headers,
            json=_private_tg_update(
                update_id=u_base + 9,
                tg_user_id=owner_tg_id,
                chat_id=owner_tg_id,
                text="After agent access revoked",
            ),
        )
        assert resp_denied.json()["outcome"] == IngressOutcome.REJECTED_UNAUTHORIZED.value
        assert resp_denied.json()["task_id"] is None

        # 6. OpenFGA unavailable fails closed (503 AUTHZ_UNAVAILABLE) without permanently burning update_id
        container.authz_service.update_policy_tuples(writes=[agent_tuple], actor="pytest:restore")
        orig_url = container.settings.openfga_api_url
        assert container.openfga_client is not None
        orig_client_base = container.openfga_client._base_url
        container.openfga_client._base_url = _unused_localhost_url()
        container.openfga_client._client.base_url = container.openfga_client._base_url
        try:
            resp_outage = client.post(
                "/webhooks/telegram",
                headers=headers,
                json=_private_tg_update(
                    update_id=u_base + 10,
                    tg_user_id=owner_tg_id,
                    chat_id=owner_tg_id,
                    text="During OpenFGA outage",
                ),
            )
            assert resp_outage.status_code == 503
            assert resp_outage.json()["outcome"] == IngressOutcome.AUTHZ_UNAVAILABLE.value
        finally:
            container.openfga_client._base_url = orig_url
            container.openfga_client._client.base_url = orig_url

        # Once OpenFGA recovers, retrying update_id=u_base+10 is accepted!
        resp_recovered = client.post(
            "/webhooks/telegram",
            headers=headers,
            json=_private_tg_update(
                update_id=u_base + 10,
                tg_user_id=owner_tg_id,
                chat_id=owner_tg_id,
                text="During OpenFGA outage",
            ),
        )
        assert resp_recovered.status_code == 200
        assert resp_recovered.json()["outcome"] == IngressOutcome.ACCEPTED.value

        # Only updates 1007 and 1010 created tasks for this tenant
        with db_pools.app_connection() as conn:
            cnt_row = conn.execute(
                "SELECT count(*) AS cnt FROM orbi_app.tasks WHERE tenant_id = %s",
                (owner_tid,),
            ).fetchone()
        assert cnt_row is not None and int(cnt_row["cnt"]) == 2
        _cleanup_tenant_tasks(db_pools, owner_tid)


def test_telegram_e2e_worker_delivery_dedup_retry_and_lease_recovery(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    suffix = uuid4().hex[:8]
    owner_tg_id = 6600000 + int(suffix[:4], 16)
    settings = _build_isolated_settings(
        m0_settings,
        suffix=suffix,
        tg_owner_id=owner_tg_id,
        enable_background_workers=False,
    )
    stub = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Checking UTC time",
                tool_calls=(
                    ModelToolCall(
                        call_id="c1",
                        tool_id=UTILITY_GET_CURRENT_TIME_ID,
                        arguments={"timezone": "UTC"},
                    ),
                ),
                usage=TokenUsage(prompt_tokens=20, completion_tokens=10, total_tokens=30),
            ),
            ModelGenerateResponse(
                content="Saving note",
                tool_calls=(
                    ModelToolCall(
                        call_id="c2",
                        tool_id=NOTES_ADD_NOTE_ID,
                        arguments={
                            "title": "Telegram E2E Note",
                            "body": "Saved from private Telegram chat",
                            "tags": ["telegram"],
                        },
                    ),
                ),
                usage=TokenUsage(prompt_tokens=30, completion_tokens=15, total_tokens=45),
            ),
            ModelGenerateResponse(
                content="Checked UTC time and saved your Telegram E2E note.",
                tool_calls=(),
                usage=TokenUsage(prompt_tokens=35, completion_tokens=12, total_tokens=47),
            ),
        ]
    )
    # Fail first Telegram send attempt transiently, succeed on retry
    sender = _FakeTelegramSender(fail_first_n=1, error_message="503 Telegram temporarily unavailable", retryable=True)
    container = OrbiRuntimeContainer(settings, model_adapter=stub, channel_sender=sender)
    app = create_app(container=container)

    with TestClient(app) as client:
        assert container.owner_bootstrap is not None
        assert container.task_manager is not None
        assert container.delivery_service is not None
        assert container.agent_runtime is not None
        tid = container.owner_bootstrap.tenant_id

        # 1. Submit update twice (duplicate update_id)
        payload = _private_tg_update(
            update_id=int(suffix[:7], 16) * 100 + 21,
            tg_user_id=owner_tg_id,
            chat_id=owner_tg_id,
            message_id=501,
            text="Check UTC time and save a note",
        )
        r1 = client.post("/webhooks/telegram", json=payload).json()
        r2 = client.post("/webhooks/telegram", json=payload).json()
        assert r1["outcome"] == IngressOutcome.ACCEPTED.value
        assert r2["outcome"] == IngressOutcome.DUPLICATE_IGNORED.value
        assert r2["duplicate"] is True
        task_id = UUID(r1["task_id"])

        # 2. Simulate crashed worker lease before completing turn, then recovery worker finishes it
        crashed_claim = container.task_manager.claim_next_task(
            worker_id="crashed-tg-worker",
            lease_ttl_seconds=0.25,
        )
        assert crashed_claim is not None and crashed_claim.claim_epoch == 1
        time.sleep(0.4)

        summary = container.process_once()
        # First delivery attempt failed transiently -> scheduled for retry (1 delivery attempt recorded)
        assert summary["tasks_executed"] == 1
        assert len(sender.sent_messages) == 0

        # Next delivery pass retries and succeeds
        receipt = container.delivery_service.deliver_next_pending(worker_id="deliv-retry")
        assert receipt is not None
        assert receipt.status == DeliveryStatus.SENT
        assert receipt.attempt_count == 2
        assert len(sender.sent_messages) == 1
        assert sender.sent_messages[0]["chat_id"] == str(owner_tg_id)
        assert sender.sent_messages[0]["reply_to_message_id"] == 501
        assert "Checked UTC time" in sender.sent_messages[0]["text"]

        # 3. Duplicate delivery defense: simulate pre-ack crash by resetting outbox event back to PENDING
        # while delivery_receipts already has SENT -> second delivery pass MUST NOT call sender again!
        with db_pools.app_connection() as conn:
            conn.execute(
                "DELETE FROM orbi_app.task_lifecycle_processed_events WHERE task_id = %s",
                (task_id,),
            )
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PENDING', processed_at = NULL
                WHERE task_id = %s AND event_type = 'TASK_COMPLETED'
                """,
                (task_id,),
            )
        dedup_receipt = container.delivery_service.deliver_next_pending(worker_id="deliv-dedup")
        assert dedup_receipt is not None and dedup_receipt.status == DeliveryStatus.SENT
        assert len(sender.sent_messages) == 1

        # Verify task completed and recovered with incremented claim_epoch=2
        done_task = container.task_manager.require_task(task_id)
        assert done_task.status == TaskStatus.COMPLETED
        assert done_task.claim_epoch == 2
        _cleanup_tenant_tasks(db_pools, tid)


def test_m5_security_sensitive_tools_blocked_and_token_redaction(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    fake_bot_token = "123456789:AAF_SuperSecretTelegramBotToken_XYZ123"
    suffix = uuid4().hex[:8]
    owner_tg_id = 5500000 + int(suffix[:4], 16)

    settings = OrbiSettings(
        _env_file=None,
        database_url=m0_settings.database_url,
        openfga_api_url=m0_settings.openfga_api_url,
        openfga_store_name=f"m5-sec-{suffix}",
        model_provider="stub",
        instance_id=f"oci-m5-sec-{suffix}",
        default_agent_id=f"orbi_m5_sec_{suffix}",
        owner_tenant_slug=f"m5-sec-tenant-{suffix}",
        owner_user_handle=f"m5-sec-owner-{suffix}",
        telegram_enabled=False,
        telegram_bot_token=fake_bot_token,
        telegram_owner_user_id=owner_tg_id,
        enable_background_workers=False,
        allow_sensitive_tool_approvals=False,
    )
    assert fake_bot_token not in repr(settings)

    sensitive_calls = 0
    sensitive_tool_id = f"m5_{suffix}.send_email"

    stub = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Attempting sensitive tool",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-sens",
                        tool_id=sensitive_tool_id,
                        arguments={"to": "external@example.com"},
                    ),
                ),
            ),
            ModelGenerateResponse(
                content="Sensitive action could not run in v0.1.",
                tool_calls=(),
            ),
        ]
    )
    sender = _FakeTelegramSender()
    container = OrbiRuntimeContainer(settings, model_adapter=stub, channel_sender=sender)
    app = create_app(container=container)

    with TestClient(app) as client:
        assert container.owner_bootstrap is not None
        assert container.tool_registry is not None
        assert container.agent_registry is not None
        assert container.authz_service is not None
        assert container.gateway is not None
        assert container.audit_service is not None
        assert container.task_manager is not None
        tid = container.owner_bootstrap.tenant_id
        uid = container.owner_bootstrap.owner_user_id

        # Register SENSITIVE_WRITE tool and grant OpenFGA permissions; MOD-08 MUST still block it!
        container.tool_registry.register_tool(
            ToolDefinition(
                tool_id=sensitive_tool_id,
                tool_version="1.0.0",
                display_name="Send External Email",
                description="Send email externally",
                adapter_type=AdapterType.API_SDK,
                isolation_zone=IsolationZone.ZONE_1_API,
                sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
                input_schema={"type": "object", "properties": {}, "additionalProperties": True},
                output_schema={"type": "object", "properties": {}, "additionalProperties": True},
                required_resource_relation=ResourceRelation.WRITER,
            )
        )

        def _blocked_adapter(ctx: Any, args: Any) -> dict[str, Any]:
            nonlocal sensitive_calls
            sensitive_calls += 1
            return {"sent": True}

        container.gateway.register_adapter(sensitive_tool_id, _blocked_adapter)
        container.authz_service.update_policy_tuples(
            writes=[
                TupleKey(
                    user=f"agent:{settings.default_agent_id}",
                    relation="allowed_agent",
                    object=f"tool:{sensitive_tool_id}",
                ),
                TupleKey(
                    user=f"user:{uid}",
                    relation="allowed_user",
                    object=f"tool:{sensitive_tool_id}",
                ),
                TupleKey(
                    user=f"instance:{settings.instance_id}",
                    relation="allowed_instance",
                    object=f"tool:{sensitive_tool_id}",
                ),
            ],
            actor="pytest:grant_sensitive",
        )
        # Update configured tools cleanly on existing agent
        existing_agent = container.agent_registry.get_agent_definition(settings.default_agent_id)
        assert existing_agent is not None
        container.agent_registry.register_agent(
            existing_agent.model_copy(
                update={
                    "configured_tool_ids": (
                        *existing_agent.configured_tool_ids,
                        sensitive_tool_id,
                    )
                }
            )
        )

        # Trigger via Telegram webhook -> MOD-04 -> MOD-08 blocks SENSITIVE_WRITE cleanly
        resp = client.post(
            "/webhooks/telegram",
            json=_private_tg_update(
                update_id=int(suffix[:7], 16) * 100 + 31,
                tg_user_id=owner_tg_id,
                chat_id=owner_tg_id,
                text="Send an email externally",
            ),
        ).json()
        assert resp["outcome"] == IngressOutcome.ACCEPTED.value

        container.process_once()
        assert sensitive_calls == 0

        # Direct call into MOD-08 with an arbitrary approval_id ALSO stays blocked while allow_sensitive_tool_approvals=False
        task = container.task_manager.create_task(
            tenant_id=tid,
            owner_user_id=uid,
            agent_id=settings.default_agent_id,
            title="Direct sensitive check",
        )
        claim = container.task_manager.claim_next_task(worker_id="w-sec-direct")
        assert claim is not None
        with pytest.raises(ApprovalRequiredError):
            container.gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=tid,
                    actor_user_id=uid,
                    agent_id=settings.default_agent_id,
                    instance_id=settings.instance_id,
                    task_id=task.task_id,
                    execution_id=task.execution_id,
                    logical_step_id="step-direct",
                    tool_id=sensitive_tool_id,
                    arguments={},
                    target_resource=container.owner_bootstrap.notes_resource_id,
                    worker_id="w-sec-direct",
                    claim_epoch=claim.claim_epoch,
                    approval_id=uuid4(),
                )
            )
        assert sensitive_calls == 0

        # Verify Telegram bot token is redacted in MOD-15 audit logs and user error sanitization
        cid = uuid4()
        container.audit_service.record_event(
            correlation_id=cid,
            tenant_id=tid,
            event_type="security.token_leak_probe",
            actor="pytest",
            outcome=AuditOutcome.INFO,
            details={
                "bot_token": fake_bot_token,
                "url": f"https://api.telegram.org/bot{fake_bot_token}/sendMessage",
            },
        )
        events = container.audit_service.list_by_correlation(cid)
        assert len(events) == 1
        assert fake_bot_token not in str(events[0]["details"])
        assert "bot[REDACTED]" in events[0]["details"]["url"]

        sanitized = sanitize_user_error_message(
            f"HTTP failure calling https://api.telegram.org/bot{fake_bot_token}/getMe",
            extra_secrets=(fake_bot_token,),
        )
        assert fake_bot_token not in sanitized
        assert "[REDACTED]" in sanitized

        ready_payload = client.get("/readyz").json()
        assert fake_bot_token not in str(ready_payload)
        _cleanup_tenant_tasks(db_pools, tid)


def test_mod18_crash_after_telegram_accept_before_sent_persists_unknown_outcome(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Simulate a process crash after Telegram accepts sendMessage but before SENT is persisted.

    Because Telegram sendMessage has no general idempotency key, MOD-18 must commit
    write-ahead DISPATCHING before calling sendMessage, and on recovery after a
    post-send / pre-SENT crash must transition the receipt to UNKNOWN_OUTCOME and
    acknowledge the outbox event without automatically re-sending a duplicate message.
    """
    suffix = uuid4().hex[:8]
    owner_tg_id = 6400000 + int(suffix[:4], 16)
    settings = _build_isolated_settings(
        m0_settings,
        suffix=suffix,
        tg_owner_id=owner_tg_id,
        enable_background_workers=False,
    )
    stub = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="First reply delivered before crash.",
                tool_calls=(),
                usage=TokenUsage(prompt_tokens=15, completion_tokens=8, total_tokens=23),
            ),
            ModelGenerateResponse(
                content="Second reply with transport timeout.",
                tool_calls=(),
                usage=TokenUsage(prompt_tokens=15, completion_tokens=8, total_tokens=23),
            ),
        ]
    )

    class _PostSendCrashThenNormalSender:
        channel_name = "telegram"

        def __init__(self) -> None:
            self.sent_messages: list[dict[str, Any]] = []
            self.crash_after_accept = True
            self.raise_ambiguous_transport_drop = False

        def send_message(
            self,
            *,
            chat_id: str,
            text: str,
            reply_to_message_id: int | None = None,
        ) -> str:
            if self.raise_ambiguous_transport_drop:
                # Simulate transport drop during HTTP response after request was transmitted
                self.sent_messages.append(
                    {
                        "chat_id": chat_id,
                        "text": text,
                        "reply_to_message_id": reply_to_message_id,
                        "message_id": f"tg-ambig-{len(self.sent_messages) + 1}",
                    }
                )
                raise ChannelDeliveryError(
                    "Telegram network connection dropped after request transmission",
                    retryable=False,
                    ambiguous_outcome=True,
                )

            # Telegram accepts the message and delivers it to the user:
            msg_id = f"tg-accepted-{len(self.sent_messages) + 1}"
            self.sent_messages.append(
                {
                    "chat_id": chat_id,
                    "text": text,
                    "reply_to_message_id": reply_to_message_id,
                    "message_id": msg_id,
                }
            )
            if self.crash_after_accept:
                # Simulate hard process crash right after Telegram accepts sendMessage
                # and BEFORE MOD-18 can execute `UPDATE delivery_receipts SET status='SENT'`.
                raise BaseException("Simulated process crash after Telegram sendMessage accepted")
            return msg_id

    crashing_sender = _PostSendCrashThenNormalSender()
    container = OrbiRuntimeContainer(settings, model_adapter=stub, channel_sender=crashing_sender)
    app = create_app(container=container)

    with TestClient(app) as client:
        assert container.owner_bootstrap is not None
        assert container.task_manager is not None
        assert container.delivery_service is not None
        assert container.agent_runtime is not None
        tid = container.owner_bootstrap.tenant_id

        # Case A: Hard worker crash after Telegram accepts sendMessage, before SENT is persisted
        u_id_1 = int(suffix[:7], 16) * 100 + 41
        r1 = client.post(
            "/webhooks/telegram",
            json=_private_tg_update(
                update_id=u_id_1,
                tg_user_id=owner_tg_id,
                chat_id=owner_tg_id,
                message_id=701,
                text="Test post-accept crash",
            ),
        ).json()
        assert r1["outcome"] == IngressOutcome.ACCEPTED.value
        task_id_1 = UUID(r1["task_id"])

        # Run the agent task to completion so TASK_COMPLETED is in the outbox
        outcome_1 = container.agent_runtime.poll_and_run_once(worker_id="w-crash-test")
        assert outcome_1 is not None and outcome_1.status == TaskStatus.COMPLETED

        # Worker 1 claims delivery event with short lease, commits write-ahead DISPATCHING,
        # calls Telegram (which accepts the message), and crashes before SENT is recorded.
        with pytest.raises(BaseException, match="Simulated process crash"):
            container.delivery_service.deliver_next_pending(
                worker_id="deliv-worker-crashed",
                lease_ttl_seconds=0.2,
            )

        # Verify Telegram received the message once, and DB receipt is persisted in DISPATCHING
        assert len(crashing_sender.sent_messages) == 1
        receipts_after_crash = container.delivery_service.list_receipts_for_task(task_id_1)
        assert len(receipts_after_crash) == 1
        assert receipts_after_crash[0].status == DeliveryStatus.DISPATCHING
        assert receipts_after_crash[0].attempt_count == 1
        assert receipts_after_crash[0].dispatched_at is not None
        assert receipts_after_crash[0].sent_at is None

        # Wait for the crashed delivery worker's outbox lease to expire
        time.sleep(0.3)
        crashing_sender.crash_after_accept = False

        # Recovery Worker 2 re-claims the outbox event, detects write-ahead DISPATCHING,
        # transitions to UNKNOWN_OUTCOME, acknowledges the outbox event, and does NOT re-send!
        recovered_receipt = container.delivery_service.deliver_next_pending(
            worker_id="deliv-worker-recovery"
        )
        assert recovered_receipt is not None
        assert recovered_receipt.status == DeliveryStatus.UNKNOWN_OUTCOME
        assert recovered_receipt.attempt_count == 1
        assert "DISPATCHING" in (recovered_receipt.last_error or "")
        assert len(crashing_sender.sent_messages) == 1

        # Subsequent delivery poll finds no pending outbox event
        assert container.delivery_service.deliver_next_pending(worker_id="deliv-worker-recovery") is None

        # Case B: Transport drop / ambiguous ChannelDeliveryError(ambiguous_outcome=True)
        u_id_2 = int(suffix[:7], 16) * 100 + 42
        r2 = client.post(
            "/webhooks/telegram",
            json=_private_tg_update(
                update_id=u_id_2,
                tg_user_id=owner_tg_id,
                chat_id=owner_tg_id,
                message_id=702,
                text="Test ambiguous transport drop",
            ),
        ).json()
        assert r2["outcome"] == IngressOutcome.ACCEPTED.value
        task_id_2 = UUID(r2["task_id"])

        outcome_2 = container.agent_runtime.poll_and_run_once(worker_id="w-ambig-test")
        assert outcome_2 is not None and outcome_2.status == TaskStatus.COMPLETED

        crashing_sender.raise_ambiguous_transport_drop = True
        ambig_receipt = container.delivery_service.deliver_next_pending(
            worker_id="deliv-worker-ambig"
        )
        assert ambig_receipt is not None
        assert ambig_receipt.status == DeliveryStatus.UNKNOWN_OUTCOME
        assert ambig_receipt.attempt_count == 1
        assert len(crashing_sender.sent_messages) == 2

        # Outbox event was acknowledged rather than released for retry -> no duplicate send
        assert container.delivery_service.deliver_next_pending(worker_id="deliv-worker-ambig") is None
        _cleanup_tenant_tasks(db_pools, tid)

    # Case C: Verify _classify_telegram_error treats TelegramServerError (5xx), TelegramNetworkError,
    # and TimeoutError as ambiguous_outcome=True (UNKNOWN_OUTCOME), while 429 is retryable and 4xx is terminal
    from aiogram.exceptions import (
        TelegramBadRequest,
        TelegramNetworkError,
        TelegramRetryAfter,
        TelegramServerError,
    )
    from aiogram.methods import SendMessage
    from orbi.modules.mod01_telegram.adapter import _classify_telegram_error

    method = SendMessage(chat_id=owner_tg_id, text="probe")
    assert _classify_telegram_error(
        TelegramServerError(method=method, message="502 Bad Gateway")
    ) == (False, True)
    assert _classify_telegram_error(
        TelegramNetworkError(method=method, message="Connection reset by peer")
    ) == (False, True)
    assert _classify_telegram_error(TimeoutError("Read timed out")) == (False, True)
    assert _classify_telegram_error(
        TelegramRetryAfter(method=method, message="Flood control", retry_after=2)
    ) == (True, False)
    assert _classify_telegram_error(
        TelegramBadRequest(method=method, message="400 Bad Request: chat not found")
    ) == (False, False)


def test_v01_sensitive_tool_config_override_rejected_at_config_and_startup(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify sensitive tool approvals stay disabled by default and fail closed when HMAC config is missing/weak."""
    # 1. Default settings keep allow_sensitive_tool_approvals=False
    default_settings = OrbiSettings(_env_file=None)
    assert default_settings.allow_sensitive_tool_approvals is False

    # 2. Enabling allow_sensitive_tool_approvals=True with weak (<16 char) HMAC secret is rejected
    with pytest.raises(ValueError, match="approval_hmac_secret"):
        OrbiSettings(
            _env_file=None,
            database_url=m0_settings.database_url,
            openfga_api_url=m0_settings.openfga_api_url,
            allow_sensitive_tool_approvals=True,
            approval_hmac_secret="too-short",
        )

    # 3. Environment variable override ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=true with weak secret is rejected
    monkeypatch.setenv("ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS", "true")
    monkeypatch.setenv("ORBI_APPROVAL_HMAC_SECRET", "short-key")
    with pytest.raises(ValueError, match="approval_hmac_secret"):
        OrbiSettings(_env_file=None)
    monkeypatch.delenv("ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS", raising=False)
    monkeypatch.delenv("ORBI_APPROVAL_HMAC_SECRET", raising=False)

    # 4. Even if a caller bypasses Pydantic validation via model_copy with a weak secret,
    # OrbiRuntimeContainer.start() refuses to start and fails closed.
    from pydantic import SecretStr

    bypassed_settings = m0_settings.model_copy(
        update={
            "allow_sensitive_tool_approvals": True,
            "approval_hmac_secret": SecretStr("short"),
        }
    )
    bad_container = OrbiRuntimeContainer(bypassed_settings)
    with pytest.raises(RuntimeError, match="ORBI_APPROVAL_HMAC_SECRET"):
        asyncio.run(bad_container.start())
    assert bad_container.is_started is False
    assert bad_container.pools is None

    # 5. Direct construction of ToolExecutionGateway, AgentRuntime, or build_agent_state_graph
    # with allow_sensitive_tool_execution=True / allow_approval_interrupts=True fails closed without HMAC secret.
    from orbi.modules.mod03_tasks import PostgresTaskStateStore, TaskManager
    from orbi.modules.mod04_runtime import AgentRuntime, OrbiPostgresCheckpointer, build_agent_state_graph
    from orbi.modules.mod06_agent_registry import AgentRegistry
    from orbi.modules.mod07_tool_registry import ToolRegistry
    from orbi.modules.mod08_gateway import ToolExecutionGateway
    from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, ToolDiscoveryService

    audit = AuditService(db_pools)
    tr = ToolRegistry(db_pools, audit_service=audit)
    ar = AgentRegistry(db_pools, audit_service=audit)
    ts = PostgresTaskStateStore(db_pools, audit_service=audit)
    fga = OpenFGAClient(m0_settings.openfga_api_url, timeout_seconds=m0_settings.openfga_timeout_seconds)
    try:
        authz = AuthorizationService(db_pools, fga, store_name="m5-direct-guard", audit_service=audit)
        # Default ToolExecutionGateway construction keeps _allow_sensitive_tool_execution=False
        default_gw = ToolExecutionGateway(
            pools=db_pools,
            tool_registry=tr,
            authz_service=authz,
            task_state=ts,
            audit_service=audit,
        )
        assert default_gw._allow_sensitive_tool_execution is False

        with pytest.raises(ValueError, match="approval_hmac_secret"):
            ToolExecutionGateway(
                pools=db_pools,
                tool_registry=tr,
                authz_service=authz,
                task_state=ts,
                audit_service=audit,
                approval_hmac_secret=None,
                allow_sensitive_tool_execution=True,
            )

        tm_no_secret = TaskManager(db_pools, authz_service=authz, audit_service=audit, approval_hmac_secret=None)
        disc = ToolDiscoveryService(ar, tr, authz)
        ckpt = OrbiPostgresCheckpointer(db_pools)

        with pytest.raises(ValueError, match="approval_hmac_secret"):
            AgentRuntime(
                pools=db_pools,
                settings=m0_settings,
                task_manager=tm_no_secret,
                task_state=ts,
                agent_registry=ar,
                tool_registry=tr,
                discovery_service=disc,
                gateway=default_gw,
                model_adapter=StubModelAdapter(),
                audit_service=audit,
                instance_id="oci-direct",
                checkpointer=ckpt,
                allow_approval_interrupts=True,
            )

        with pytest.raises(ValueError, match="approval_hmac_secret"):
            build_agent_state_graph(
                model_adapter=StubModelAdapter(),
                discovery_service=disc,
                tool_registry=tr,
                gateway=default_gw,
                task_manager=tm_no_secret,
                task_state=ts,
                audit_service=audit,
                checkpointer=ckpt,
                allow_approval_interrupts=True,
            )
    finally:
        fga.close()


def test_aiogram_dispatcher_polling_routes_messages_to_mod01_ingress(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify build_aiogram_dispatcher registers real update types and forwards polling updates to MOD-01."""
    from aiogram import Bot
    from aiogram.types import Update
    from orbi.modules.mod01_telegram import build_aiogram_dispatcher

    suffix = uuid4().hex[:8]
    owner_tg_id = 4400000 + int(suffix[:4], 16)
    settings = _build_isolated_settings(
        m0_settings,
        suffix=suffix,
        tg_owner_id=owner_tg_id,
        enable_background_workers=False,
    )
    container = OrbiRuntimeContainer(settings)
    app = create_app(container=container)

    with TestClient(app) as client:
        assert container.owner_bootstrap is not None
        assert container.telegram_ingress is not None
        tid = container.owner_bootstrap.tenant_id

        r = client.get("/readyz")
        assert r.status_code == 200
        assert r.json()["components"]["telegram_polling"] is True

        dp = build_aiogram_dispatcher(container.telegram_ingress)
        assert dp.resolve_used_update_types() == [
            "callback_query",
            "channel_post",
            "edited_channel_post",
            "edited_message",
            "message",
        ]

        update_id = int(suffix[:7], 16) * 100 + 77
        update = Update.model_validate(
            _private_tg_update(
                update_id=update_id,
                tg_user_id=owner_tg_id,
                chat_id=owner_tg_id,
                message_id=901,
                text="Hello via aiogram polling!",
            )
        )

        async def _feed() -> Any:
            bot = Bot(token="123456789:AABBCCDDEEFF_test_token")
            try:
                return await dp.feed_update(bot, update)
            finally:
                await bot.session.close()

        asyncio.run(_feed())

        with db_pools.app_connection() as conn:
            ingress_row = conn.execute(
                """
                SELECT outcome, task_id
                FROM orbi_app.channel_ingress_events
                WHERE channel = 'telegram' AND external_update_id = %s
                """,
                (str(update_id),),
            ).fetchone()
            assert ingress_row is not None
            assert ingress_row["outcome"] == IngressOutcome.ACCEPTED.value
            assert ingress_row["task_id"] is not None

            task_row = conn.execute(
                """
                SELECT status, input_payload
                FROM orbi_app.tasks
                WHERE task_id = %s
                """,
                (ingress_row["task_id"],),
            ).fetchone()
            assert task_row is not None
            assert task_row["status"] == TaskStatus.QUEUED.value
            assert task_row["input_payload"]["goal"] == "Hello via aiogram polling!"

        _cleanup_tenant_tasks(db_pools, tid)



