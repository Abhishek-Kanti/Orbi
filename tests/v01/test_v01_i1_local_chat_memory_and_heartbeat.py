"""v0.1-I1 integration tests: local chat/CLI, local memory profile, and fenced lease heartbeating."""

from __future__ import annotations

import io
import json
import threading
import time
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

from orbi.app.cli import run_chat_command, run_status_command
from orbi.app.container import OrbiRuntimeContainer
from orbi.app.main import create_app
from orbi.config import OrbiSettings
from orbi.logging_config import extract_secrets_from_settings
from orbi.modules.mod03_tasks import StaleWorkerClaimError, TaskStatus
from orbi.modules.mod04_runtime import (
    INTERACTION_REQUEST_CHOICE_ACTION,
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelRole,
    ModelToolCall,
    StubModelAdapter,
)
from orbi.modules.mod09_authz import TupleKey
from orbi.tools import MEMORY_REMEMBER_ID, MEMORY_SEARCH_ID, NOTES_ADD_NOTE_ID


def _make_local_settings(
    *,
    slug_suffix: str,
    local_memory_profile: bool = True,
    local_api_token: str | None = None,
    enable_background_workers: bool = True,
    worker_lease_ttl_seconds: float = 30.0,
) -> OrbiSettings:
    return OrbiSettings(
        _env_file=None,
        openfga_store_name=f"v01-i1-store-{slug_suffix}",
        model_provider="stub",
        model_name="stub-deterministic-v1",
        instance_id=f"orbi-v01-i1-{slug_suffix}",
        default_agent_id=f"orbi_assistant_{slug_suffix}",
        owner_tenant_slug=f"v01-owner-{slug_suffix}",
        owner_user_handle=f"v01_owner_{slug_suffix}",
        owner_display_name="Local Owner",
        telegram_enabled=False,
        enable_background_workers=enable_background_workers,
        worker_poll_interval_seconds=0.05,
        reconcile_interval_seconds=0.2,
        worker_lease_ttl_seconds=worker_lease_ttl_seconds,
        local_memory_profile=local_memory_profile,
        memory_extraction_mode="deterministic",
        local_api_token=local_api_token,
        log_to_file=False,
        log_to_console=False,
    )


def _active_heartbeat_threads(task_id: UUID) -> list[threading.Thread]:
    prefix = f"orbi-lease-hb-{str(task_id)[:8]}"
    return [t for t in threading.enumerate() if t.name.startswith(prefix) and t.is_alive()]


def _drain_task_outbox_events(container: OrbiRuntimeContainer, task_id: UUID) -> None:
    """Mark any undelivered outbox rows for a manual-mode test task as processed cleanly."""
    if container.pools is None:
        return
    with container.pools.app_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_app.task_lifecycle_outbox
            SET status = 'PROCESSED',
                processed_at = now(),
                claimed_by_worker_id = NULL,
                lease_expires_at = NULL,
                updated_at = now()
            WHERE task_id = %s
              AND status IN ('PENDING', 'PROCESSING')
            """,
            (task_id,),
        )


def test_local_memory_profile_and_token_redaction() -> None:
    """Verify local_memory_profile activates memory flags without altering test-safe defaults."""
    default_cfg = OrbiSettings(_env_file=None)
    assert default_cfg.local_memory_profile is False
    assert default_cfg.conversation_memory_enabled is False
    assert default_cfg.memory_tools_enabled is False
    assert default_cfg.memory_curation_enabled is False
    assert default_cfg.memory_extraction_enabled is False
    assert default_cfg.local_api_token is None

    profile_cfg = OrbiSettings(
        _env_file=None,
        local_memory_profile=True,
        local_api_token="super-secret-local-token-xyz",
    )
    assert profile_cfg.conversation_memory_enabled is True
    assert profile_cfg.memory_tools_enabled is True
    assert profile_cfg.memory_curation_enabled is True
    assert profile_cfg.memory_extraction_enabled is True
    assert "super-secret-local-token-xyz" not in repr(profile_cfg)
    assert "super-secret-local-token-xyz" in extract_secrets_from_settings(profile_cfg)

    override_cfg = OrbiSettings(
        _env_file=None,
        local_memory_profile=True,
        memory_extraction_enabled=False,
    )
    assert override_cfg.conversation_memory_enabled is True
    assert override_cfg.memory_tools_enabled is True
    assert override_cfg.memory_curation_enabled is True
    assert override_cfg.memory_extraction_enabled is False


def test_local_api_rejects_non_loopback_without_token() -> None:
    """Verify non-loopback api_host fails closed (403) when ORBI_LOCAL_API_TOKEN is unset."""
    suffix = uuid4().hex[:8]
    settings = OrbiSettings(
        _env_file=None,
        api_host="0.0.0.0",
        local_api_token=None,
        instance_id=f"orbi-nonloop-{suffix}",
        default_agent_id=f"orbi_agent_{suffix}",
        owner_tenant_slug=f"v01-nonloop-{suffix}",
        owner_user_handle=f"v01_nonloop_{suffix}",
        enable_background_workers=False,
        log_to_file=False,
        log_to_console=False,
    )
    app = create_app(settings=settings, model_adapter=StubModelAdapter(responses=[]))
    with TestClient(app) as client:
        resp = client.get("/api/v1/status")
        assert resp.status_code == 403
        assert "ORBI_LOCAL_API_TOKEN" in resp.json()["detail"]


def test_local_api_multi_turn_chat_auth_and_openfga_enforcement() -> None:
    """Real PG + OpenFGA: token auth, multi-turn local chat, MOD-18 receipts, and OpenFGA deny."""
    suffix = uuid4().hex[:8]
    token = f"tok-v01-{suffix}"
    seen_requests: list[ModelGenerateRequest] = []

    def _model_handler(req: ModelGenerateRequest) -> ModelGenerateResponse:
        seen_requests.append(req)
        user_msgs = [m.content for m in req.messages if m.role == ModelRole.USER]
        turn_num = len(seen_requests)
        return ModelGenerateResponse(
            content=f"Turn {turn_num} reply (saw {len(user_msgs)} user msgs): {user_msgs[-1]}"
        )

    settings = _make_local_settings(
        slug_suffix=suffix,
        local_memory_profile=True,
        local_api_token=token,
        enable_background_workers=True,
    )
    app = create_app(
        settings=settings,
        model_adapter=StubModelAdapter(responses=[_model_handler, _model_handler]),
    )
    headers = {"Authorization": f"Bearer {token}"}

    with TestClient(app) as client:
        # 1. Missing or wrong token rejected cleanly (401).
        assert client.get("/api/v1/status").status_code == 401
        assert (
            client.get("/api/v1/status", headers={"Authorization": "Bearer wrong"}).status_code
            == 401
        )
        assert (
            client.post("/api/v1/chat", json={"message": "hi"}).status_code == 401
        )

        # 2. Authorized /api/v1/status reports readiness and local memory profile without secrets.
        status_resp = client.get("/api/v1/status", headers=headers)
        assert status_resp.status_code == 200
        status_body = status_resp.json()
        assert status_body["ready"] is True
        assert status_body["memory"]["local_profile"] is True
        assert status_body["memory"]["conversation_memory_enabled"] is True
        assert status_body["memory"]["memory_tools_enabled"] is True
        assert status_body["memory"]["memory_curation_enabled"] is True
        assert status_body["memory"]["memory_extraction_enabled"] is True
        assert token not in json.dumps(status_body)

        # 3. Turn 1 via POST /api/v1/chat -> MOD-03 task + MOD-04 execution + MOD-18 local receipt.
        r1 = client.post(
            "/api/v1/chat",
            headers=headers,
            json={"message": "My favorite color is cobalt blue.", "session_id": "cli-main"},
        )
        assert r1.status_code == 200
        b1 = r1.json()
        assert b1["status"] == "COMPLETED"
        assert b1["timed_out"] is False
        assert b1["conversation_id"] is not None
        assert "Turn 1 reply" in (b1["reply_text"] or "")
        local_deliveries_1 = [
            d for d in b1["deliveries"] if d["channel"] == "local" and d["status"] == "SENT"
        ]
        assert len(local_deliveries_1) == 1
        assert local_deliveries_1[0]["session_id"] == "cli-main"

        # 4. Turn 2 on the same session_id shares conversation_id and receives Turn 1 history.
        r2 = client.post(
            "/api/v1/chat",
            headers=headers,
            json={"message": "What color did I just mention?", "session_id": "cli-main"},
        )
        assert r2.status_code == 200
        b2 = r2.json()
        assert b2["status"] == "COMPLETED"
        assert b2["conversation_id"] == b1["conversation_id"]
        assert "saw 2 user msgs" in (b2["reply_text"] or "")
        assert any(
            "cobalt blue" in m.content
            for m in seen_requests[1].messages
            if m.role == ModelRole.USER
        )

        # 5. GET /api/v1/tasks/{task_id} returns owner task, and unknown/other-tenant task returns 404.
        t_resp = client.get(f"/api/v1/tasks/{b2['task_id']}", headers=headers)
        assert t_resp.status_code == 200
        assert t_resp.json()["task_id"] == b2["task_id"]
        assert client.get(f"/api/v1/tasks/{uuid4()}", headers=headers).status_code == 404

        # 6. OpenFGA ingress enforcement: revoking owner's agent tuple blocks POST /api/v1/chat fail-closed.
        container: OrbiRuntimeContainer = app.state.container
        assert container.authz_service is not None and container.owner_bootstrap is not None
        owner = container.owner_bootstrap
        agent_tuple = TupleKey(
            user=f"user:{owner.owner_user_id}",
            relation="allowed_user",
            object=f"agent:{owner.agent_id}",
        )
        container.authz_service.delete_entity_tuples(
            deletes=[agent_tuple],
            actor="test:v01_i1",
        )
        try:
            denied = client.post(
                "/api/v1/chat",
                headers=headers,
                json={"message": "Should be blocked by OpenFGA", "session_id": "cli-main"},
            )
            assert denied.status_code == 403
            assert len(seen_requests) == 2
        finally:
            container.authz_service.register_entity_tuples(
                writes=[agent_tuple],
                actor="test:v01_i1",
            )


def test_local_memory_persists_across_turns_and_runtime_restart() -> None:
    """Real PG + OpenFGA: memory saved via memory.remember survives container stop & restart."""
    suffix = uuid4().hex[:8]
    unique_fact = f"Orbi codename for local memory persistence test is AURORA-{suffix}."
    settings = _make_local_settings(
        slug_suffix=suffix,
        local_memory_profile=True,
        enable_background_workers=True,
    )

    # Instance 1: Save memory via MOD-08 memory.remember tool, then reconcile memory ACL/embeddings.
    adapter_instance_1 = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Saving that to long-term memory.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-rem-1",
                        tool_id=MEMORY_REMEMBER_ID,
                        arguments={
                            "summary": f"Codename AURORA-{suffix}",
                            "content": unique_fact,
                            "proposed_visibility": "private_user",
                        },
                    ),
                ),
            ),
            ModelGenerateResponse(content="Remembered your codename cleanly."),
        ]
    )
    app1 = create_app(settings=settings, model_adapter=adapter_instance_1)
    with TestClient(app1) as client1:
        r_save = client1.post(
            "/api/v1/chat",
            json={"message": f"Please remember: {unique_fact}", "session_id": "sess-before"},
        )
        assert r_save.status_code == 200
        assert r_save.json()["status"] == "COMPLETED"
        container1: OrbiRuntimeContainer = app1.state.container
        # Ensure ACL + embedding outbox entries are synced before simulated restart.
        container1.reconcile_memory_once()

    # Instance 2: Fresh container & app over same PostgreSQL + OpenFGA, brand-new session_id.
    observed_search_outputs: list[str] = []

    def _after_search_reply(req: ModelGenerateRequest) -> ModelGenerateResponse:
        tool_msgs = [m.content for m in req.messages if m.role == ModelRole.TOOL]
        observed_search_outputs.extend(tool_msgs)
        return ModelGenerateResponse(content=f"Recalled from memory: AURORA-{suffix}")

    adapter_instance_2 = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content="Searching persistent memory.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-search-1",
                        tool_id=MEMORY_SEARCH_ID,
                        arguments={"query": f"AURORA-{suffix}", "limit": 5},
                    ),
                ),
            ),
            _after_search_reply,
        ]
    )
    app2 = create_app(settings=settings, model_adapter=adapter_instance_2)
    with TestClient(app2) as client2:
        r_recall = client2.post(
            "/api/v1/chat",
            json={"message": f"What is codename AURORA-{suffix}?", "session_id": "sess-after-restart"},
        )
        assert r_recall.status_code == 200
        b_recall = r_recall.json()
        assert b_recall["status"] == "COMPLETED"
        assert f"AURORA-{suffix}" in (b_recall["reply_text"] or "")
        assert any(f"AURORA-{suffix}" in out for out in observed_search_outputs)


def test_local_interaction_choice_round_trip_and_cli_commands() -> None:
    """Real PG + OpenFGA: choice prompt -> /api/v1/interactions -> /respond -> completion + CLI."""
    suffix = uuid4().hex[:8]
    settings = _make_local_settings(
        slug_suffix=suffix,
        local_memory_profile=True,
        enable_background_workers=True,
    )

    def _resume_after_choice(req: ModelGenerateRequest) -> ModelGenerateResponse:
        tool_msgs = [m.content for m in req.messages if m.role == ModelRole.TOOL]
        return ModelGenerateResponse(content=f"Selected choice payload: {tool_msgs[-1]}")

    adapter = StubModelAdapter(
        responses=[
            # Turn 1 (API direct): asks a 2-option choice, then resumes cleanly.
            ModelGenerateResponse(
                content="Please pick an environment.",
                tool_calls=(
                    ModelToolCall(
                        call_id="tc-choice-1",
                        tool_id=INTERACTION_REQUEST_CHOICE_ACTION,
                        arguments={
                            "title": "Environment",
                            "prompt": "Which environment should I use?",
                            "options": [
                                {"label": "Local", "value": "local"},
                                {"label": "Staging", "value": "staging"},
                            ],
                        },
                    ),
                ),
            ),
            _resume_after_choice,
            # Turn 2 (CLI `orbi chat -m`): direct answer.
            ModelGenerateResponse(content="Hello from CLI one-shot!"),
        ]
    )
    app = create_app(settings=settings, model_adapter=adapter)
    with TestClient(app) as client:
        # 1. Start task that suspends on interactive choice.
        r_wait = client.post(
            "/api/v1/chat",
            json={"message": "Deploy config", "session_id": "cli-choice"},
        )
        assert r_wait.status_code == 200
        b_wait = r_wait.json()
        assert b_wait["status"] == "WAITING_FOR_USER"
        assert b_wait["active_interaction"] is not None
        inter_id = b_wait["active_interaction"]["interaction_id"]
        assert len(b_wait["active_interaction"]["options"]) == 2

        # 2. List open interactions via GET /api/v1/interactions.
        listed = client.get("/api/v1/interactions", params={"session_id": "cli-choice"})
        assert listed.status_code == 200
        assert listed.json()["count"] == 1
        assert listed.json()["interactions"][0]["interaction_id"] == inter_id

        # 3. Respond via POST /api/v1/interactions/{id}/respond with wait=True.
        responded = client.post(
            f"/api/v1/interactions/{inter_id}/respond",
            json={
                "selected_option_id": "o1",
                "expected_interaction_version": b_wait["active_interaction"]["interaction_version"],
                "wait": True,
                "timeout_seconds": 30.0,
            },
        )
        assert responded.status_code == 200
        resp_body = responded.json()
        assert resp_body["status"] == "RESPONDED"
        assert resp_body["task"]["status"] == "COMPLETED"
        assert "staging" in (resp_body["task"]["reply_text"] or "").lower()

        # 4. Exercise `orbi status` and `orbi chat` (one-shot + interactive REPL) CLI helpers.
        out_status = io.StringIO()
        err_status = io.StringIO()
        rc_status = run_status_command(
            base_url=str(client.base_url),
            client=client,  # type: ignore[arg-type]
            stdout=out_status,
            stderr=err_status,
        )
        assert rc_status == 0, err_status.getvalue()
        assert "READY" in out_status.getvalue()
        assert "profile=on" in out_status.getvalue()

        out_chat = io.StringIO()
        err_chat = io.StringIO()
        rc_chat = run_chat_command(
            base_url=str(client.base_url),
            session_id="cli-oneshot",
            message="Say hello",
            client=client,  # type: ignore[arg-type]
            stdout=out_chat,
            stderr=err_chat,
        )
        assert rc_chat == 0, err_chat.getvalue()
        assert "Hello from CLI one-shot!" in out_chat.getvalue()

        # 5. Interactive REPL commands (/status, /interactions, /exit).
        repl_inputs = iter(["/status", "/interactions", "/exit"])
        out_repl = io.StringIO()
        err_repl = io.StringIO()
        rc_repl = run_chat_command(
            base_url=str(client.base_url),
            session_id="cli-choice",
            message=None,
            client=client,  # type: ignore[arg-type]
            input_fn=lambda _prompt: next(repl_inputs),
            stdout=out_repl,
            stderr=err_repl,
        )
        assert rc_repl == 0, err_repl.getvalue()
        assert "READY" in out_repl.getvalue()
        assert "No pending interactions." in out_repl.getvalue()
        assert "Bye." in out_repl.getvalue()


def test_active_turn_lease_heartbeat_renews_slow_turn_and_stops_cleanly() -> None:
    """Real PG + OpenFGA: a turn exceeding lease_ttl_seconds completes via fenced heartbeats."""
    suffix = uuid4().hex[:8]
    settings = _make_local_settings(
        slug_suffix=suffix,
        local_memory_profile=False,
        enable_background_workers=False,
        worker_lease_ttl_seconds=0.6,
    )
    reconcile_observed: list[int] = []
    container_ref: list[OrbiRuntimeContainer] = []
    task_id_ref: list[UUID] = []
    initial_lease_exp: list[Any] = []
    renewed_lease_exp: list[Any] = []

    def _slow_model(req: ModelGenerateRequest) -> ModelGenerateResponse:
        # Sleep > 2x lease TTL while running stale-lease reconciliation mid-turn.
        time.sleep(0.45)
        cont = container_ref[0]
        assert cont.task_manager is not None
        rec = cont.task_manager.reconcile_stale_state()
        reconcile_observed.append(rec.released_stale_task_leases)
        mid_task = cont.task_manager.require_task(task_id_ref[0])
        renewed_lease_exp.append(mid_task.lease_expires_at)
        time.sleep(0.95)
        return ModelGenerateResponse(content="Slow turn finished cleanly with active heartbeats.")

    app = create_app(settings=settings, model_adapter=StubModelAdapter(responses=[_slow_model]))
    with TestClient(app):
        container: OrbiRuntimeContainer = app.state.container
        container_ref.append(container)
        assert (
            container.local_chat_service is not None
            and container.task_manager is not None
            and container.agent_runtime is not None
        )

        sub = container.local_chat_service.submit_message("Run slow turn", session_id="slow-hb")
        task_id_ref.append(sub.task.task_id)

        claimed = container.task_manager.claim_next_task(
            worker_id="worker-slow-hb",
            lease_ttl_seconds=0.6,
        )
        assert claimed is not None
        initial_lease_exp.append(claimed.task.lease_expires_at)

        outcome = container.agent_runtime.run_claimed_task(
            claimed,
            lease_ttl_seconds=0.6,
            heartbeat_interval_seconds=0.12,
        )
        _drain_task_outbox_events(container, sub.task.task_id)
        assert outcome.status == TaskStatus.COMPLETED
        assert "Slow turn finished cleanly" in (outcome.final_answer or "")
        assert reconcile_observed == [0]
        assert renewed_lease_exp[0] > initial_lease_exp[0]
        # Heartbeat thread must stop cleanly on completion.
        assert _active_heartbeat_threads(sub.task.task_id) == []


def test_active_turn_aborts_before_next_action_when_lease_is_lost() -> None:
    """Real PG + OpenFGA: losing claim mid-turn stops heartbeat and halts before tool execution."""
    suffix = uuid4().hex[:8]
    settings = _make_local_settings(
        slug_suffix=suffix,
        local_memory_profile=False,
        enable_background_workers=False,
        worker_lease_ttl_seconds=0.8,
    )
    container_ref: list[OrbiRuntimeContainer] = []
    task_id_ref: list[UUID] = []

    def _model_with_concurrent_hijack(req: ModelGenerateRequest) -> ModelGenerateResponse:
        # Simulate another worker taking ownership (epoch bump) while worker-A is inside LLM call.
        cont = container_ref[0]
        assert cont.pools is not None
        with cont.pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.tasks
                SET claimed_by_worker_id = 'worker-hijacker-B',
                    claim_epoch = claim_epoch + 1,
                    lease_expires_at = now() + interval '30 seconds',
                    updated_at = now()
                WHERE task_id = %s
                """,
                (task_id_ref[0],),
            )
        # Allow the background heartbeat thread to observe StaleWorkerClaimError.
        time.sleep(0.25)
        return ModelGenerateResponse(
            content="Attempting to write a note after lease loss.",
            tool_calls=(
                ModelToolCall(
                    call_id="tc-must-not-run",
                    tool_id=NOTES_ADD_NOTE_ID,
                    arguments={"title": "Stale Note", "content": "Must never be written"},
                ),
            ),
        )

    app = create_app(
        settings=settings,
        model_adapter=StubModelAdapter(responses=[_model_with_concurrent_hijack]),
    )
    with TestClient(app):
        container: OrbiRuntimeContainer = app.state.container
        container_ref.append(container)
        assert (
            container.local_chat_service is not None
            and container.task_manager is not None
            and container.agent_runtime is not None
            and container.pools is not None
        )

        sub = container.local_chat_service.submit_message(
            "Add a note", session_id="lease-loss-test"
        )
        task_id_ref.append(sub.task.task_id)

        claimed = container.task_manager.claim_next_task(
            worker_id="worker-deposed-A",
            lease_ttl_seconds=0.8,
        )
        assert claimed is not None and claimed.claim_epoch == 1

        try:
            with pytest.raises(StaleWorkerClaimError):
                container.agent_runtime.run_claimed_task(
                    claimed,
                    lease_ttl_seconds=0.8,
                    heartbeat_interval_seconds=0.06,
                )

            # 1. Heartbeat thread exited cleanly.
            assert _active_heartbeat_threads(sub.task.task_id) == []

            # 2. Newer worker's task state in PostgreSQL was NOT mutated or regressed.
            current = container.task_manager.require_task(sub.task.task_id)
            assert current.status == TaskStatus.RUNNING
            assert current.claimed_by_worker_id == "worker-hijacker-B"
            assert current.claim_epoch == 2

            # 3. Zero tool executions or notes were committed by deposed worker-A.
            with container.pools.app_connection() as conn:
                receipts_cnt = conn.execute(
                    "SELECT count(*) AS cnt FROM orbi_app.step_execution_receipts WHERE task_id = %s",
                    (sub.task.task_id,),
                ).fetchone()["cnt"]
                audit_cnt = conn.execute(
                    """
                    SELECT count(*) AS cnt
                    FROM orbi_app.audit_events
                    WHERE task_id = %s AND event_type = 'agent.turn.lease_lost'
                    """,
                    (sub.task.task_id,),
                ).fetchone()["cnt"]
            assert int(receipts_cnt) == 0
            assert int(audit_cnt) >= 1
        finally:
            # Finalize worker-hijacker-B's task cleanly so it does not linger in shared test DB.
            try:
                container.task_manager.complete_task_turn(
                    task_id=sub.task.task_id,
                    worker_id="worker-hijacker-B",
                    claim_epoch=2,
                    result_payload={"final_answer": "Completed by worker B"},
                )
            except Exception:
                pass
            _drain_task_outbox_events(container, sub.task.task_id)


def test_active_turn_heartbeat_stops_on_cancellation() -> None:
    """Real PG + OpenFGA: cooperative cancellation stops heartbeat renewal and halts cleanly."""
    suffix = uuid4().hex[:8]
    settings = _make_local_settings(
        slug_suffix=suffix,
        local_memory_profile=False,
        enable_background_workers=False,
        worker_lease_ttl_seconds=1.0,
    )
    container_ref: list[OrbiRuntimeContainer] = []
    task_id_ref: list[UUID] = []

    def _model_step_1(req: ModelGenerateRequest) -> ModelGenerateResponse:
        cont = container_ref[0]
        assert cont.task_manager is not None and cont.owner_bootstrap is not None
        cont.task_manager.request_cancellation(
            task_id_ref[0],
            actor=f"user:{cont.owner_bootstrap.owner_user_id}",
        )
        time.sleep(0.2)
        return ModelGenerateResponse(
            content="Trying to call tool after cancellation.",
            tool_calls=(
                ModelToolCall(
                    call_id="tc-cancel-1",
                    tool_id=NOTES_ADD_NOTE_ID,
                    arguments={"title": "Cancelled", "content": "Should not run"},
                ),
            ),
        )

    app = create_app(settings=settings, model_adapter=StubModelAdapter(responses=[_model_step_1]))
    with TestClient(app):
        container: OrbiRuntimeContainer = app.state.container
        container_ref.append(container)
        assert (
            container.local_chat_service is not None
            and container.task_manager is not None
            and container.agent_runtime is not None
            and container.pools is not None
        )

        sub = container.local_chat_service.submit_message("Cancel me", session_id="cancel-hb")
        task_id_ref.append(sub.task.task_id)

        claimed = container.task_manager.claim_next_task(
            worker_id="worker-cancel-hb",
            lease_ttl_seconds=1.0,
        )
        assert claimed is not None

        outcome = container.agent_runtime.run_claimed_task(
            claimed,
            lease_ttl_seconds=1.0,
            heartbeat_interval_seconds=0.06,
        )
        _drain_task_outbox_events(container, sub.task.task_id)
        assert outcome.status == TaskStatus.CANCELLED
        assert _active_heartbeat_threads(sub.task.task_id) == []
        with container.pools.app_connection() as conn:
            receipts_cnt = conn.execute(
                "SELECT count(*) AS cnt FROM orbi_app.step_execution_receipts WHERE task_id = %s",
                (sub.task.task_id,),
            ).fetchone()["cnt"]
        assert int(receipts_cnt) == 0


def test_heartbeat_persistent_transient_error_fails_closed_at_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real PG + OpenFGA: repeated DB errors on heartbeat fail closed once lease deadline elapses."""
    suffix = uuid4().hex[:8]
    settings = _make_local_settings(
        slug_suffix=suffix,
        local_memory_profile=False,
        enable_background_workers=False,
        worker_lease_ttl_seconds=0.35,
    )

    def _slow_model_requesting_tool(req: ModelGenerateRequest) -> ModelGenerateResponse:
        # Exceed 0.35s lease TTL while heartbeat_lease continuously fails transiently.
        time.sleep(0.5)
        return ModelGenerateResponse(
            content="Trying to write note after expired unrenewed lease.",
            tool_calls=(
                ModelToolCall(
                    call_id="tc-expired-hb",
                    tool_id=NOTES_ADD_NOTE_ID,
                    arguments={"title": "Expired", "content": "Must not execute"},
                ),
            ),
        )

    app = create_app(
        settings=settings,
        model_adapter=StubModelAdapter(responses=[_slow_model_requesting_tool]),
    )
    with TestClient(app):
        container: OrbiRuntimeContainer = app.state.container
        assert (
            container.local_chat_service is not None
            and container.task_manager is not None
            and container.agent_runtime is not None
            and container.pools is not None
        )
        sub = container.local_chat_service.submit_message(
            "Transient failure test", session_id="hb-transient"
        )
        claimed = container.task_manager.claim_next_task(
            worker_id="worker-transient-hb",
            lease_ttl_seconds=0.35,
        )
        assert claimed is not None

        def _always_transient_error(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("Simulated PostgreSQL transient disconnect")

        monkeypatch.setattr(container.task_manager, "heartbeat_lease", _always_transient_error)

        try:
            with pytest.raises(StaleWorkerClaimError):
                container.agent_runtime.run_claimed_task(
                    claimed,
                    lease_ttl_seconds=0.35,
                    heartbeat_interval_seconds=0.06,
                )
            assert _active_heartbeat_threads(sub.task.task_id) == []
            with container.pools.app_connection() as conn:
                receipts_cnt = conn.execute(
                    "SELECT count(*) AS cnt FROM orbi_app.step_execution_receipts WHERE task_id = %s",
                    (sub.task.task_id,),
                ).fetchone()["cnt"]
            assert int(receipts_cnt) == 0
        finally:
            # Cleanly cancel the test task & drain outbox so nothing lingers in shared DB.
            try:
                container.task_manager.request_cancellation(
                    sub.task.task_id,
                    actor="test:cleanup",
                )
                container.task_manager.reconcile_stale_state()
                with container.pools.app_connection() as conn:
                    conn.execute(
                        "UPDATE orbi_app.tasks SET status = 'CANCELLED', updated_at = now() WHERE task_id = %s",
                        (sub.task.task_id,),
                    )
            except Exception:
                pass
            _drain_task_outbox_events(container, sub.task.task_id)
