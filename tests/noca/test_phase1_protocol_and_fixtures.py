"""Phase 1 unit & Phase 0 fixture regression tests for MOD-19 NOCA protocol, transport, and config."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import threading
import time

import pytest

from orbi.config import OrbiSettings
from orbi.modules.mod19_noca import (
    FakeNocaTransport,
    NocaAgentError,
    NocaCancelledError,
    NocaDisabledError,
    NocaHilRequestKind,
    NocaProcessError,
    NocaProtocolClient,
    NocaProtocolError,
    NocaRequestStatus,
    NocaResponseConflictError,
    NocaResponseTypeMismatchError,
    NocaTaskState,
    NocaTimeoutError,
    NocaUnsupportedCommandError,
    OrbiDispatchStatus,
    SubprocessNocaTransport,
)

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "noca_phase0"


def _load_fixture(name: str) -> dict:
    return json.loads((FIXTURES_DIR / name).read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Phase 0 Fixture Regression Baseline (All 7 Fixtures Loaded & Exercised)
# ---------------------------------------------------------------------------


def test_all_seven_phase0_fixtures_present_and_pinned() -> None:
    expected = [
        "p0_01_cli_schemas.json",
        "p0_02_sandbox_concurrency.json",
        "p0_03_hil_respond_resume.json",
        "p0_04_idempotency_duplicates.json",
        "p0_05_crash_recovery.json",
        "p0_06_expiry_drift_concurrency.json",
        "p0_07_stop_latency_frames.json",
    ]
    for filename in expected:
        data = _load_fixture(filename)
        assert data["noca_version"] == "v0.0.2"
        assert data["noca_commit_sha"] == "0807956d52a0da2664259973ceb5d1e9122dd00f"
        assert data["sanitized"] is True


def test_p0_01_fixture_cli_schemas_and_error_envelopes() -> None:
    f1 = _load_fixture("p0_01_cli_schemas.json")
    probes = f1["empirical_probes"]
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)

    # list empty + populated
    transport.enqueue_probe(probes["list_empty"])
    assert client.list_tasks("sbx-demo") == ()

    transport.enqueue_probe(probes["list_populated"])
    tasks = client.list_tasks("sbx-demo")
    assert len(tasks) == 4
    by_id = {t.task_id: t for t in tasks}
    assert by_id["p0-clarify-01"].state == NocaTaskState.AWAITING_FEEDBACK
    assert by_id["p0-stopped-01"].state == NocaTaskState.STOPPED
    assert by_id["p0-crashed-01"].state == NocaTaskState.RUNNING

    # status (clarification + approval with historical superseded row)
    transport.enqueue_probe(probes["status_clarify_pending"])
    st_clarify = client.get_task_status("sbx-demo", "p0-clarify-01")
    assert st_clarify.state == NocaTaskState.AWAITING_FEEDBACK
    assert len(st_clarify.pending_hil_requests) == 1
    assert st_clarify.pending_hil_requests[0].request_kind == NocaHilRequestKind.CLARIFICATION
    assert st_clarify.pending_hil_requests[0].requires_decision is False

    transport.enqueue_probe(probes["status_approve_pending"])
    st_approve = client.get_task_status("sbx-demo", "p0-approve-01")
    assert len(st_approve.hil_requests) == 2
    assert len(st_approve.pending_hil_requests) == 1
    pending = st_approve.pending_hil_requests[0]
    assert pending.request_id == "request-approve-001"
    assert pending.request_kind == NocaHilRequestKind.TOOL_APPROVAL
    assert pending.requires_decision is True
    assert pending.approvals[0].tool == "computer_action"
    assert pending.approvals[0].coordinate_scale == 1000

    # result + events
    transport.enqueue_probe(probes["result_approve_pending"])
    res_approve = client.get_task_result("sbx-demo", "p0-approve-01")
    assert res_approve.task_id == "p0-approve-01"

    transport.enqueue_probe(probes["events_clarify_initial"])
    ev_page = client.get_events("sbx-demo", "p0-clarify-01", after=0, limit=100)
    assert len(ev_page.events) >= 2
    assert ev_page.last_seq == ev_page.events[-1].seq
    assert any(e.kind == "request_queued" and e.request_id == "request-clarify-001" for e in ev_page.events)

    # Error envelopes preserve exact error codes & exit codes
    transport.enqueue_probe(probes["status_missing_task"])
    with pytest.raises(NocaAgentError) as exc_missing:
        client.get_task_status("sbx-demo", "nonexistent-01")
    assert exc_missing.value.code == "task_not_found"
    assert exc_missing.value.exit_code == 4

    transport.enqueue_probe(probes["invalid_configuration"])
    with pytest.raises(NocaAgentError) as exc_cfg:
        client.list_tasks("sbx-demo")
    assert exc_cfg.value.code == "invalid_configuration"
    assert exc_cfg.value.exit_code == 2

    transport.enqueue_probe(probes["invalid_arguments"])
    with pytest.raises(NocaAgentError) as exc_arg:
        client.get_events("sbx-demo", "bad", after=0, limit=10)
    assert exc_arg.value.code == "invalid_arguments"
    assert exc_arg.value.exit_code == 2


def test_p0_02_fixture_windows_platform_unsupported_error() -> None:
    f2 = _load_fixture("p0_02_sandbox_concurrency.json")
    transport = FakeNocaTransport()
    transport.enqueue_probe(f2["empirical_probes"]["run_on_windows_native_unsupported"])
    client = NocaProtocolClient(transport)
    with pytest.raises(NocaAgentError) as exc:
        client.start_new_task("sbx-demo", "p0-win-01", "Verify runner lock requirement")
    assert exc.value.code == "runner_platform_unsupported"
    assert exc.value.exit_code == 4


def test_p0_03_and_p0_04_fixtures_type_mismatch_idempotency_and_conflicts() -> None:
    f3 = _load_fixture("p0_03_hil_respond_resume.json")
    f4 = _load_fixture("p0_04_idempotency_duplicates.json")
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)

    # Type mismatches map to dedicated NocaResponseTypeMismatchError
    transport.enqueue_probe(f3["empirical_probes"]["respond_decision_on_clarification_rejected"])
    with pytest.raises(NocaResponseTypeMismatchError) as exc1:
        client.respond_decision("sbx-demo", "p0-clarify-01", "request-clarify-001", "deny")
    assert exc1.value.code == "response_type_mismatch"
    assert exc1.value.exit_code == 4

    transport.enqueue_probe(f3["empirical_probes"]["respond_answer_on_approval_rejected"])
    with pytest.raises(NocaResponseTypeMismatchError) as exc2:
        client.respond_message("sbx-demo", "p0-approve-01", "request-approve-001", "yes please")
    assert exc2.value.code == "response_type_mismatch"

    # First respond + identical duplicate respond + empty post-duplicate cursor
    transport.enqueue_probe(f3["empirical_probes"]["respond_clarify_first"])
    first_out = client.respond_message("sbx-demo", "p0-clarify-01", "request-clarify-001", "UK 9, black")
    assert isinstance(first_out, dict) and first_out["status"] == "answered"

    transport.enqueue_probe(f4["empirical_probes"]["respond_clarify_duplicate_same"])
    dup_out = client.respond_message("sbx-demo", "p0-clarify-01", "request-clarify-001", "UK 9, black")
    assert isinstance(dup_out, dict) and dup_out["response"] == {"answer": "UK 9, black"}

    transport.enqueue_probe(f4["empirical_probes"]["events_clarify_after_duplicate_cursor"])
    empty_page = client.get_events("sbx-demo", "p0-clarify-01", after=11, limit=100)
    assert empty_page.events == ()
    assert empty_page.last_seq == 11

    # Conflicting duplicate response -> NocaResponseConflictError
    transport.enqueue_probe(f4["empirical_probes"]["respond_clarify_duplicate_conflict"])
    with pytest.raises(NocaResponseConflictError) as exc_conflict:
        client.respond_message("sbx-demo", "p0-clarify-01", "request-clarify-001", "UK 10, white")
    assert exc_conflict.value.code == "response_conflict"
    assert exc_conflict.value.exit_code == 4

    # Terminal task + unknown request + duplicate pending replan
    transport.enqueue_probe(f4["empirical_probes"]["respond_unknown_request"])
    with pytest.raises(NocaAgentError) as exc_unk:
        client.respond_decision("sbx-demo", "p0-approve-01", "request-does-not-exist", "approve")
    assert exc_unk.value.code == "request_not_found"

    transport.enqueue_probe(f4["empirical_probes"]["respond_terminal_stopped_task"])
    with pytest.raises(NocaAgentError) as exc_term:
        client.respond_decision("sbx-demo", "p0-stopped-01", "any-req", "approve")
    assert exc_term.value.code == "terminal_task"

    transport.enqueue_probe(f4["empirical_probes"]["replan_duplicate_pending_rejected"])
    with pytest.raises(NocaAgentError) as exc_ctrl:
        client.inject_replan("sbx-demo", "p0-clarify-01", "Another replan")
    assert exc_ctrl.value.code == "control_pending"


def test_p0_05_and_p0_06_fixtures_crashed_status_and_superseded_retention() -> None:
    f5 = _load_fixture("p0_05_crash_recovery.json")
    f6 = _load_fixture("p0_06_expiry_drift_concurrency.json")
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)

    # P0-05: Dead runner still reports status='running' with in_flight checkpoint
    transport.enqueue_probe(f5["empirical_probes"]["status_crashed_before_runner_reclaim"])
    crashed = client.get_task_status("sbx-demo", "p0-crashed-01")
    assert crashed.state == NocaTaskState.RUNNING
    assert crashed.checkpoint is not None
    assert crashed.checkpoint["in_flight"] == ["step-1"]

    # P0-06: Feedback list retains superseded alongside pending; pending_only filters strictly
    raw_requests = f6["empirical_probes"]["status_approve_pending_with_superseded_history"][
        "stdout_json"
    ]["data"]["requests"]
    transport.enqueue_json({"requests": raw_requests})
    all_reqs = client.list_feedback("sbx-demo", "p0-approve-01", pending_only=False)
    assert len(all_reqs) == 2
    assert {r.noca_status for r in all_reqs} == {
        NocaRequestStatus.PENDING,
        NocaRequestStatus.SUPERSEDED,
    }

    transport.enqueue_json({"requests": raw_requests})
    pending_only = client.list_feedback("sbx-demo", "p0-approve-01", pending_only=True)
    assert len(pending_only) == 1
    assert pending_only[0].request_id == "request-approve-001"


def test_p0_07_fixture_unverified_wsl2_and_port_8000_contract() -> None:
    f7 = _load_fixture("p0_07_stop_latency_frames.json")
    assert f7["wsl2_polling_latency_ms"]["status"] == "UNVERIFIED"
    assert f7["wsl2_polling_latency_ms"]["p50_ms"] is None
    assert f7["verified_semantics"]["localhost_port_8000_conflict"]["orbi_default_api_port"] == 8000


# ---------------------------------------------------------------------------
# Protocol Command Construction, Plain-Text Control vs JSON Reads & Errors
# ---------------------------------------------------------------------------


def test_protocol_start_resume_control_and_unsupported_commands() -> None:
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)

    # New task start: plain-text confirmation, NEVER --approve-tools
    transport.enqueue_text("Started harness task t-01 in sandbox sbx-a\n")
    msg = client.start_new_task("sbx-a", "t-01", "Open calculator")
    assert msg.startswith("Started harness task t-01")
    start_argv = transport.invocations[-1].argv
    assert start_argv == ("noca", "task", "start", "sbx-a", "--task-id", "t-01", "--query", "Open calculator")
    assert "--approve-tools" not in start_argv

    # Resume task: MUST omit --query!
    transport.enqueue_text("Started harness task t-01 in sandbox sbx-a\n")
    client.resume_task("sbx-a", "t-01")
    resume_argv = transport.invocations[-1].argv
    assert resume_argv == ("noca", "task", "start", "sbx-a", "--task-id", "t-01")
    assert "--query" not in resume_argv

    # Plain-text respond, stop, pause, inject
    transport.enqueue_text("Responded\n")
    assert client.respond_decision("sbx-a", "t-01", "req-1", "approve") == "Responded"
    assert transport.invocations[-1].argv == (
        "noca", "task", "respond", "sbx-a", "--task-id", "t-01", "--request-id", "req-1", "--decision", "approve"
    )

    transport.enqueue_text("Stopped\n")
    assert client.stop_task("sbx-a", "t-01") == "Stopped"

    transport.enqueue_text("Paused\n")
    assert client.pause_task("sbx-a", "t-01") == "Paused"

    transport.enqueue_text("Injected\n")
    assert client.inject_replan("sbx-a", "t-01", "Use blue theme") == "Injected"

    # Read commands do NOT pass -o json on `noca task ...`
    transport.enqueue_json({"tasks": []})
    client.list_tasks("sbx-a")
    assert "-o" not in transport.invocations[-1].argv

    # Unsupported native commands fail closed
    with pytest.raises(NocaUnsupportedCommandError):
        client.destroy_task("sbx-a", "t-01")
    with pytest.raises(NocaUnsupportedCommandError):
        client.view_autonomous_screenshot("sbx-a")


def test_protocol_malformed_output_non_monotonic_events_and_go_cli_errors() -> None:
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)

    # Malformed JSON on JSON read command
    transport.enqueue_text("not-json-at-all")
    with pytest.raises(NocaProtocolError):
        client.list_tasks("sbx-a")

    # Unexpected plain-text confirmation on stop
    transport.enqueue_text("Maybe stopped?")
    with pytest.raises(NocaProtocolError):
        client.stop_task("sbx-a", "t-01")

    # Non-monotonic event sequence rejected
    transport.enqueue_json(
        {
            "task_id": "t-01",
            "events": [
                {"seq": 5, "kind": "progress", "data": {}},
                {"seq": 5, "kind": "progress", "data": {}},
            ],
        }
    )
    with pytest.raises(NocaProtocolError):
        client.get_events("sbx-a", "t-01", after=0)

    # Go CLI stderr formatted `noca-agent: <code>: <msg>` parsed into structured NocaAgentError
    transport.enqueue_text("", exit_code=1, stderr="Error: noca-agent: runner_active: runner_active\n")
    with pytest.raises(NocaAgentError) as exc_agent:
        client.resume_task("sbx-a", "t-01")
    assert exc_agent.value.code == "runner_active"
    assert exc_agent.value.retryable is True

    # Generic non-zero process failure
    transport.enqueue_text("", exit_code=127, stderr="noca: command not found")
    with pytest.raises(NocaProcessError) as exc_proc:
        client.list_tasks("sbx-a")
    assert exc_proc.value.exit_code == 127


def test_protocol_verify_response_outcome_positive_evidence() -> None:
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)

    # Case 1: Answered and recorded with matching response
    transport.enqueue_json(
        {
            "id": "req-1",
            "request_id": "req-1",
            "kind": "input",
            "status": "answered",
            "payload": {"question": "Approve?", "approvals": [{"call_id": "c1", "tool": "terminal", "args": {}, "step_id": "s1", "profile": "terminal_use"}]},
            "response": {"decision": "approve"},
        }
    )
    transport.enqueue_json(
        {
            "task_id": "t-01",
            "events": [{"seq": 9, "kind": "response_recorded", "data": {"request_id": "req-1"}}],
        }
    )
    ev = client.verify_response_outcome(
        "sbx-a", "t-01", "req-1", expected_response={"decision": "approve"}
    )
    assert ev.resolved_dispatch_status == OrbiDispatchStatus.ANSWERED_CONFIRMED
    assert ev.response_matches_expected is True
    assert ev.response_recorded_seq == 9

    # Case 2: Consumed with mismatched response stays UNKNOWN_OUTCOME (fail closed)
    transport.enqueue_json(
        {
            "id": "req-2",
            "request_id": "req-2",
            "kind": "input",
            "status": "consumed",
            "payload": {"question": "Approve?", "approvals": [{"call_id": "c1", "tool": "terminal", "args": {}, "step_id": "s1", "profile": "terminal_use"}]},
            "response": {"decision": "deny"},
        }
    )
    transport.enqueue_json(
        {
            "task_id": "t-01",
            "events": [{"seq": 12, "kind": "request_consumed", "data": {"request_id": "req-2"}}],
        }
    )
    ev2 = client.verify_response_outcome(
        "sbx-a", "t-01", "req-2", expected_response={"decision": "approve"}
    )
    assert ev2.response_matches_expected is False
    assert ev2.resolved_dispatch_status == OrbiDispatchStatus.UNKNOWN_OUTCOME


# ---------------------------------------------------------------------------
# SubprocessNocaTransport Real Bounded Timeout, Cancellation & Safety Guard
# ---------------------------------------------------------------------------


def test_subprocess_transport_disabled_by_default_and_wsl_prefix() -> None:
    default_transport = SubprocessNocaTransport()
    with pytest.raises(NocaDisabledError):
        default_transport.execute(["noca", "task", "list", "sbx-a"], timeout_seconds=5.0)

    wsl_transport = SubprocessNocaTransport(wsl_distro="Ubuntu-24.04")
    assert wsl_transport.build_command(["noca", "task", "list", "sbx-a"]) == [
        "wsl.exe", "-d", "Ubuntu-24.04", "--", "noca", "task", "list", "sbx-a"
    ]


def test_subprocess_transport_real_success_timeout_and_cancel() -> None:
    transport = SubprocessNocaTransport(allow_live_execution=True)

    # Real fast Python echo
    ok = transport.execute([sys.executable, "-c", "print('hello')"], timeout_seconds=10.0)
    assert ok.exit_code == 0
    assert ok.stdout.strip() == "hello"

    # Real bounded timeout terminates sleeping child process
    with pytest.raises(NocaTimeoutError):
        transport.execute([sys.executable, "-c", "import time; time.sleep(10)"], timeout_seconds=0.25)

    # Real cooperative cancellation terminates running child process
    cancel = threading.Event()

    def _trigger_cancel() -> None:
        time.sleep(0.15)
        cancel.set()

    trigger = threading.Thread(target=_trigger_cancel, daemon=True)
    trigger.start()
    with pytest.raises(NocaCancelledError):
        transport.execute(
            [sys.executable, "-c", "import time; time.sleep(10)"],
            timeout_seconds=10.0,
            cancel_event=cancel,
        )
    trigger.join(timeout=2.0)


# ---------------------------------------------------------------------------
# OrbiSettings Port 8000 Compatibility (ADR-015 §6)
# ---------------------------------------------------------------------------


def test_config_preserves_existing_defaults_and_detects_local_port_8000_conflict() -> None:
    # Existing defaults MUST stay untouched (api_port=8000, noca_enabled=False)
    default_cfg = OrbiSettings(_env_file=None, model_provider="stub", model_name="stub-v1")
    assert default_cfg.api_port == 8000
    assert default_cfg.noca_enabled is False
    assert default_cfg.noca_target_is_local_host is False

    # Co-hosted NOCA on port 8000 fails closed with actionable ADR-015 error
    with pytest.raises(ValueError, match="ADR-015"):
        OrbiSettings(
            _env_file=None,
            model_provider="stub",
            model_name="stub-v1",
            noca_enabled=True,
            noca_target_is_local_host=True,
            api_port=8000,
        )

    # Moving Orbi API port resolves the conflict cleanly
    moved_cfg = OrbiSettings(
        _env_file=None,
        model_provider="stub",
        model_name="stub-v1",
        noca_enabled=True,
        noca_target_is_local_host=True,
        api_port=8100,
    )
    assert moved_cfg.api_port == 8100

    # Remote VM target does not conflict with localhost port 8000
    remote_cfg = OrbiSettings(
        _env_file=None,
        model_provider="stub",
        model_name="stub-v1",
        noca_enabled=True,
        noca_target_is_local_host=False,
        api_port=8000,
    )
    assert remote_cfg.api_port == 8000
