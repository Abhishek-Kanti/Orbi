"""Pure unit tests for NOCA Phase 2 M2: config, models, errors, closed emergency transport, and observations.

Strictly in-memory: ZERO PostgreSQL connections, ZERO Alembic execution, ZERO live NOCA subprocesses.
"""

from __future__ import annotations

from dataclasses import asdict, fields
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import logging
import os
import subprocess
from typing import Any
from uuid import uuid4

from pydantic import ValidationError
import pytest

from orbi.config import OrbiSettings
from orbi.modules.mod19_noca import (
    FakeNocaTransport,
    KillSwitchTier,
    LaunchProvenance,
    NocaCliResult,
    NocaDisabledError,
    NocaDrainGateError,
    NocaEmergencyArgvRejectedError,
    NocaEvidenceValidationError,
    NocaExecutionRecord,
    NocaExecutionStatus,
    NocaExecutionSummary,
    NocaGrantValidationError,
    NocaIdempotencyConflictError,
    NocaProtocolClient,
    NocaProtocolError,
    NocaStaleLeaseError,
    NocaStopRecoveryState,
    NocaTaskState,
    ObservationKind,
    SubprocessNocaTransport,
    TransportSource,
    VerifiedNocaObservation,
    WorkerMode,
    validate_emergency_control_argv,
)


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _make_sample_record(*, queued_query: str | None = "SECRET_PROMPT_DO_NOT_LEAK") -> NocaExecutionRecord:
    now = datetime.now(timezone.utc)
    return NocaExecutionRecord(
        execution_id=uuid4(),
        tenant_id=uuid4(),
        owner_user_id=uuid4(),
        orbi_task_id=uuid4(),
        sandbox_id=uuid4(),
        desktop_target_id=uuid4(),
        noca_task_id="task-01",
        authorization_ref="grant:abc",
        status=NocaExecutionStatus.QUEUED,
        noca_reported_state=None,
        noca_revision=0,
        last_event_seq=0,
        last_event_at=None,
        last_polled_at=None,
        stale_runner_suspected=False,
        kill_switch_state=KillSwitchTier.NONE,
        kill_switch_evidence={},
        claimed_by_worker_id=None,
        lease_token=None,
        lease_expires_at=None,
        version=1,
        final_payload=None,
        error_code=None,
        error_message=None,
        created_at=now,
        updated_at=now,
        completed_at=None,
        queued_query=queued_query,
    )


def _make_status_payload(
    *,
    task_id: str = "task-01",
    status: str = "running",
    revision: int = 3,
    query: str = "SENSITIVE_USER_QUERY_XYZ",
    question: str = "SENSITIVE_HIL_QUESTION_ABC",
) -> dict[str, Any]:
    return {
        "ok": True,
        "data": {
            "task_id": task_id,
            "status": status,
            "query": query,
            "mode": "autonomous",
            "revision": revision,
            "used_requests": 2,
            "checkpoint": {"require_reapproval": False},
            "plan": [],
            "final": None,
            "steps": [{"step_id": "s1"}],
            "requests": [
                {
                    "request_id": "req-1",
                    "kind": "input",
                    "status": "pending",
                    "payload": {
                        "question": question,
                        "approvals": [],
                    },
                }
            ],
        },
    }


# ---------------------------------------------------------------------------
# 1. Config Settings & Validation (v7.2 §1, §13)
# ---------------------------------------------------------------------------


def test_config_phase2_noca_defaults_and_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in list(os.environ):
        if key.upper().startswith("ORBI_NOCA_"):
            monkeypatch.delenv(key, raising=False)
    cfg = OrbiSettings(_env_file=None)
    assert cfg.noca_enabled is False
    assert cfg.noca_allow_live_execution is False
    assert cfg.noca_emergency_control_enabled is False
    assert cfg.noca_enforce_least_privilege_db_role is True
    assert cfg.noca_privilege_audit_interval_seconds == 30.0
    assert cfg.noca_stop_command_timeout_seconds == 65.0
    assert cfg.noca_reconcile_command_timeout_seconds == 15.0
    assert cfg.noca_stop_recovery_interval_seconds == 5.0
    assert cfg.noca_stop_recovery_max_restarts == 5
    assert cfg.noca_stop_recovery_shutdown_join_timeout_seconds == 10.0
    assert cfg.noca_observation_ttl_seconds == 60.0
    assert cfg.noca_reconcile_enabled is True
    assert cfg.noca_reconcile_batch_size == 10
    assert cfg.noca_reconcile_lease_ttl_seconds == 60
    assert cfg.noca_dispatch_batch_size == 5
    assert cfg.noca_launch_visibility_grace_seconds == 45.0
    assert cfg.noca_max_lookup_failures == 5
    assert cfg.noca_queued_query_max_retention_hours == 24
    assert cfg.noca_grant_active_key_id == "k1"
    assert cfg.noca_grant_ttl_seconds == 60
    assert cfg.noca_grant_hmac_master_secret is None
    assert cfg.noca_grant_previous_hmac_master_secret is None
    assert cfg.noca_grant_previous_key_id is None


def test_config_hard_rejects_noca_allow_live_execution_true() -> None:
    with pytest.raises(ValidationError, match="noca_allow_live_execution=True is prohibited"):
        OrbiSettings(_env_file=None, noca_allow_live_execution=True)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"noca_privilege_audit_interval_seconds": 9.9},
        {"noca_privilege_audit_interval_seconds": 60.1},
        {"noca_observation_ttl_seconds": 14.9},
        {"noca_observation_ttl_seconds": 120.1},
        {"noca_launch_visibility_grace_seconds": 29.9},
        {"noca_launch_visibility_grace_seconds": 300.1},
        {"noca_stop_recovery_shutdown_join_timeout_seconds": 4.9},
        {"noca_stop_recovery_shutdown_join_timeout_seconds": 30.1},
        {"noca_grant_ttl_seconds": 4},
        {"noca_grant_ttl_seconds": 301},
    ],
)
def test_config_rejects_out_of_range_phase2_noca_bounds(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        OrbiSettings(_env_file=None, **kwargs)


def test_config_grant_secret_and_key_rotation_validation() -> None:
    # Weak active secret rejected
    with pytest.raises(ValidationError, match="at least 16"):
        OrbiSettings(_env_file=None, noca_grant_hmac_master_secret="short-secret")

    # Blank active key_id rejected
    with pytest.raises(ValidationError, match="noca_grant_active_key_id"):
        OrbiSettings(_env_file=None, noca_grant_active_key_id="   ")

    # Previous secret without previous key_id rejected
    with pytest.raises(ValidationError, match="must both be set together"):
        OrbiSettings(
            _env_file=None,
            noca_grant_hmac_master_secret="active-master-secret-0123456789",
            noca_grant_previous_hmac_master_secret="prev-master-secret-0123456789",
        )

    # Previous key_id without previous secret rejected
    with pytest.raises(ValidationError, match="must both be set together"):
        OrbiSettings(
            _env_file=None,
            noca_grant_hmac_master_secret="active-master-secret-0123456789",
            noca_grant_previous_key_id="k0",
        )

    # Previous rotation configured without active secret rejected
    with pytest.raises(ValidationError, match="noca_grant_hmac_master_secret must be set"):
        OrbiSettings(
            _env_file=None,
            noca_grant_previous_hmac_master_secret="prev-master-secret-0123456789",
            noca_grant_previous_key_id="k0",
        )

    # Duplicate active/previous key_id rejected
    with pytest.raises(ValidationError, match="must differ"):
        OrbiSettings(
            _env_file=None,
            noca_grant_hmac_master_secret="active-master-secret-0123456789",
            noca_grant_active_key_id="k1",
            noca_grant_previous_hmac_master_secret="prev-master-secret-0123456789",
            noca_grant_previous_key_id="k1",
        )

    # Weak previous secret rejected
    with pytest.raises(ValidationError, match="at least 16"):
        OrbiSettings(
            _env_file=None,
            noca_grant_hmac_master_secret="active-master-secret-0123456789",
            noca_grant_active_key_id="k2",
            noca_grant_previous_hmac_master_secret="too-short",
            noca_grant_previous_key_id="k1",
        )

    # Valid rotation pair accepted
    valid = OrbiSettings(
        _env_file=None,
        noca_grant_hmac_master_secret="active-master-secret-0123456789",
        noca_grant_active_key_id="k2",
        noca_grant_previous_hmac_master_secret="prev-master-secret-0123456789",
        noca_grant_previous_key_id="k1",
    )
    assert valid.noca_grant_active_key_id == "k2"
    assert valid.noca_grant_previous_key_id == "k1"


# ---------------------------------------------------------------------------
# 2. Models, Redaction & Error Hierarchy
# ---------------------------------------------------------------------------


def test_models_phase1_compat_and_redacted_summary_excludes_queued_query() -> None:
    now = datetime.now(timezone.utc)
    # Phase 1 27-field constructor still succeeds with exact Phase 2 defaults
    legacy_ctor = NocaExecutionRecord(
        execution_id=uuid4(),
        tenant_id=uuid4(),
        owner_user_id=uuid4(),
        orbi_task_id=None,
        sandbox_id=uuid4(),
        desktop_target_id=uuid4(),
        noca_task_id="t-compat",
        authorization_ref="auth-1",
        status=NocaExecutionStatus.STARTING,
        noca_reported_state=None,
        noca_revision=0,
        last_event_seq=0,
        last_event_at=None,
        last_polled_at=None,
        stale_runner_suspected=False,
        kill_switch_state=KillSwitchTier.NONE,
        kill_switch_evidence={},
        claimed_by_worker_id=None,
        lease_token=None,
        lease_expires_at=None,
        version=1,
        final_payload=None,
        error_code=None,
        error_message=None,
        created_at=now,
        updated_at=now,
        completed_at=None,
    )
    assert legacy_ctor.launch_provenance == LaunchProvenance.CLAIMED_NOT_LAUNCHED
    assert legacy_ctor.is_legacy_0022_backfill is False
    assert legacy_ctor.queued_query is None

    # Redacted summary excludes queued_query completely
    rec = _make_sample_record(queued_query="TOP_SECRET_QUERY_TOKEN_999")
    summary = NocaExecutionSummary.from_record(rec)
    field_names = {f.name for f in fields(NocaExecutionSummary)}
    assert "queued_query" not in field_names
    assert not hasattr(summary, "queued_query")
    assert summary.has_queued_query is True
    assert "TOP_SECRET_QUERY_TOKEN_999" not in repr(summary)
    assert "TOP_SECRET_QUERY_TOKEN_999" not in json.dumps(asdict(summary), default=str)

    rec_empty = _make_sample_record(queued_query=None)
    assert NocaExecutionSummary.from_record(rec_empty).has_queued_query is False

    # Enums & typed error codes smoke check
    assert WorkerMode.DISPATCHER_START.value == "DISPATCHER_START"
    assert NocaStopRecoveryState.STOPPED_UNCLEAN.value == "STOPPED_UNCLEAN"
    assert NocaStaleLeaseError("stale").code == "stale_lease"
    assert NocaEvidenceValidationError("bad").code == "evidence_validation_failed"
    assert NocaGrantValidationError("bad").code == "grant_validation_failed"
    assert NocaDrainGateError("blocked").code == "drain_gate_blocked"
    assert NocaEmergencyArgvRejectedError("rej").code == "emergency_argv_rejected"
    assert NocaIdempotencyConflictError("dup").code == "idempotency_conflict"


def test_verified_observation_dataclass_enforces_schema_invariants() -> None:
    now = datetime.now(timezone.utc)
    good_sha = "a" * 64

    # Naive timestamp rejected
    with pytest.raises(ValueError, match="timezone-aware"):
        VerifiedNocaObservation(
            observation_id=uuid4(),
            sandbox_name="sbx-1",
            noca_task_id="t-1",
            observation_kind=ObservationKind.DEFENSIVE_ABSENCE,
            reported_state=None,
            noca_revision=None,
            status_exit_code=4,
            status_error_code="task_not_found",
            status_response_sha256=good_sha,
            list_corroborated=False,
            list_complete=False,
            list_task_count=None,
            list_response_sha256=None,
            transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            captured_at=datetime.now(),
            expires_at=datetime.now() + timedelta(seconds=60),
        )

    # TTL > 120s rejected
    with pytest.raises(ValueError, match="within 120 seconds"):
        VerifiedNocaObservation(
            observation_id=uuid4(),
            sandbox_name="sbx-1",
            noca_task_id="t-1",
            observation_kind=ObservationKind.DEFENSIVE_ABSENCE,
            reported_state=None,
            noca_revision=None,
            status_exit_code=4,
            status_error_code="task_not_found",
            status_response_sha256=good_sha,
            list_corroborated=False,
            list_complete=False,
            list_task_count=None,
            list_response_sha256=None,
            transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            captured_at=now,
            expires_at=now + timedelta(seconds=121),
        )

    # Kind mismatch (DEFENSIVE_ABSENCE with list_corroborated=True) rejected
    with pytest.raises(ValueError, match="ck_noca_observations_state_by_kind"):
        VerifiedNocaObservation(
            observation_id=uuid4(),
            sandbox_name="sbx-1",
            noca_task_id="t-1",
            observation_kind=ObservationKind.DEFENSIVE_ABSENCE,
            reported_state=None,
            noca_revision=None,
            status_exit_code=4,
            status_error_code="task_not_found",
            status_response_sha256=good_sha,
            list_corroborated=True,
            list_complete=True,
            list_task_count=0,
            list_response_sha256=good_sha,
            transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            captured_at=now,
            expires_at=now + timedelta(seconds=60),
        )


# ---------------------------------------------------------------------------
# 3. Closed-Grammar Emergency Argv Validator & SubprocessNocaTransport
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "argv",
    [
        # Shape 1: task stop
        ["noca", "task", "stop", "sbx-demo", "--task-id", "task_01.a-b"],
        ["/usr/local/bin/noca", "task", "stop", "a", "--task-id", "T1"],
        [r"C:\tools\noca.exe", "task", "stop", "sbx-123456789012345", "--task-id", "t-1"],
        # Shape 2: task status
        ["noca", "task", "status", "sbx-demo", "--task-id", "task-01"],
        # Shape 3: task result
        ["noca", "task", "result", "sbx-demo", "--task-id", "task-01"],
        # Shape 4: task list
        ["noca", "task", "list", "sbx-demo"],
        # Shape 5: task events (all optional flag permutations & boundary values)
        ["noca", "task", "events", "sbx-demo", "--task-id", "task-01"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "task-01", "--after", "0"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "task-01", "--after", "2147483647"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "task-01", "--limit", "1"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "task-01", "--limit", "1000"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "task-01", "--after", "42", "--limit", "100"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "task-01", "--limit", "100", "--after", "42"],
        # Shape 6: task feedback list
        ["noca", "task", "feedback", "list", "sbx-demo", "--task-id", "task-01"],
        # Shape 7: task feedback show
        ["noca", "task", "feedback", "show", "sbx-demo", "--task-id", "task-01", "--request-id", "req-01"],
        # Shape 8: vm services status
        ["noca", "vm", "services", "status", "win11-vm_01.local", "-o", "json"],
    ],
)
def test_validate_emergency_control_argv_accepts_all_8_closed_shapes(argv: list[str]) -> None:
    assert validate_emergency_control_argv(argv) == tuple(argv)


@pytest.mark.parametrize(
    "bad_argv",
    [
        # Forbidden mutating/non-emergency subcommands
        ["noca", "task", "start", "sbx-demo", "--task-id", "t-1", "--query", "hello"],
        ["noca", "task", "start", "sbx-demo", "--task-id", "t-1"],
        ["noca", "task", "pause", "sbx-demo", "--task-id", "t-1"],
        ["noca", "task", "respond", "sbx-demo", "--task-id", "t-1", "--request-id", "r-1", "--decision", "approve"],
        ["noca", "task", "inject", "sbx-demo", "--task-id", "t-1", "--message", "hi"],
        ["noca", "task", "destroy", "sbx-demo", "--task-id", "t-1"],
        ["noca", "task", "view", "sbx-demo"],
        ["noca", "vm", "start", "win11"],
        ["noca", "vm", "services", "restart", "win11", "-o", "json"],
        # Forbidden CLI binaries & path traversal
        ["bash", "task", "list", "sbx-demo"],
        ["/bin/sh", "task", "list", "sbx-demo"],
        ["../noca", "task", "list", "sbx-demo"],
        ["/opt/../bin/noca", "task", "list", "sbx-demo"],
        ["-noca", "task", "list", "sbx-demo"],
        ["noca;id", "task", "list", "sbx-demo"],
        # --flag=value syntax
        ["noca", "task", "stop", "sbx-demo", "--task-id=t-1"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "t-1", "--after=0"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "t-1", "--limit=10"],
        ["noca", "vm", "services", "status", "win11", "-o=json"],
        # Duplicate flags & extra positionals
        ["noca", "task", "events", "sbx-demo", "--task-id", "t-1", "--after", "0", "--after", "1"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "t-1", "--limit", "10", "--limit", "20"],
        ["noca", "task", "list", "sbx-demo", "extra"],
        ["noca", "task", "stop", "sbx-demo", "--task-id", "t-1", "--force"],
        ["noca", "task", "feedback", "show", "sbx-demo", "--request-id", "r-1", "--task-id", "t-1"],
        # Shell metacharacters, whitespace, NUL/CR/LF, trailing newline
        ["noca", "task", "stop", "sbx-demo", "--task-id", "t-1;whoami"],
        ["noca", "task", "stop", "sbx-demo", "--task-id", "t-1|cat"],
        ["noca", "task", "stop", "sbx-demo", "--task-id", "$(id)"],
        ["noca", "task", "stop", "sbx-demo", "--task-id", "t-1\n"],
        ["noca", "task", "stop", "sbx-demo\r", "--task-id", "t-1"],
        ["noca", "task", "stop", "sbx-demo", "--task-id", "t-1\x00"],
        ["noca", "task", "list", "sbx demo"],
        # Leading '-' identifiers & invalid regexes
        ["noca", "task", "list", "-sbx"],
        ["noca", "task", "list", "SBX-UPPER"],
        ["noca", "task", "list", "a" * 20],
        ["noca", "task", "stop", "sbx-demo", "--task-id", "--evil"],
        ["noca", "task", "stop", "sbx-demo", "--task-id", "a" * 129],
        ["noca", "vm", "services", "status", "-vm", "-o", "json"],
        ["noca", "vm", "services", "status", "a" * 65, "-o", "json"],
        ["noca", "vm", "services", "status", "win11", "-o", "yaml"],
        # Out-of-range or malformed --after / --limit
        ["noca", "task", "events", "sbx-demo", "--task-id", "t-1", "--after", "-1"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "t-1", "--after", "01"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "t-1", "--after", "2147483648"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "t-1", "--limit", "0"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "t-1", "--limit", "1001"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "t-1", "--limit", "01"],
        ["noca", "task", "events", "sbx-demo", "--task-id", "t-1", "--unknown", "1"],
        # Non-string / malformed containers
        "noca task list sbx-demo",
        ["noca", "task", "list", 123],  # type: ignore[list-item]
        [],
    ],
)
def test_subprocess_emergency_transport_rejects_adversarial_argv_with_zero_popen(
    monkeypatch: pytest.MonkeyPatch,
    bad_argv: Any,
) -> None:
    popen_calls = 0

    def _forbid_popen(*args: Any, **kwargs: Any) -> Any:
        nonlocal popen_calls
        popen_calls += 1
        raise AssertionError("subprocess.Popen MUST NOT be called for rejected emergency argv")

    monkeypatch.setattr(subprocess, "Popen", _forbid_popen)
    transport = SubprocessNocaTransport(
        allow_live_execution=False,
        allow_emergency_control=True,
    )
    assert transport.transport_source == TransportSource.SUBPROCESS_NOCA_CLI

    with pytest.raises(NocaEmergencyArgvRejectedError):
        transport.execute(bad_argv, timeout_seconds=5.0)
    assert popen_calls == 0


def test_subprocess_default_transport_still_raises_disabled_and_emergency_allows_valid_shape(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    popen_invocations: list[tuple[list[str], dict[str, Any]]] = []

    class _FakeProc:
        def __init__(self) -> None:
            self.stdout = io.StringIO('{"tasks": []}')
            self.stderr = io.StringIO("")
            self.returncode = 0

        def poll(self) -> int:
            return 0

    def _fake_popen(cmd: list[str], **kwargs: Any) -> _FakeProc:
        popen_invocations.append((list(cmd), dict(kwargs)))
        return _FakeProc()

    monkeypatch.setattr(subprocess, "Popen", _fake_popen)

    # Default (both flags False) -> NocaDisabledError, zero Popen
    disabled = SubprocessNocaTransport()
    with pytest.raises(NocaDisabledError):
        disabled.execute(["noca", "task", "list", "sbx-demo"], timeout_seconds=5.0)
    assert len(popen_invocations) == 0

    # Emergency mode allows validated shape with shell=False
    emergency = SubprocessNocaTransport(
        allow_live_execution=False,
        allow_emergency_control=True,
    )
    res = emergency.execute(["noca", "task", "list", "sbx-demo"], timeout_seconds=5.0)
    assert res.exit_code == 0
    assert res.stdout == '{"tasks": []}'
    assert len(popen_invocations) == 1
    cmd, kwargs = popen_invocations[0]
    assert cmd == ["noca", "task", "list", "sbx-demo"]
    assert kwargs["shell"] is False


# ---------------------------------------------------------------------------
# 4. Trusted Observation Producer (NocaProtocolClient, v7.2 §5.1–§5.2)
# ---------------------------------------------------------------------------


def test_observe_task_status_valid_hash_binding_and_zero_plaintext_leak() -> None:
    transport = FakeNocaTransport()
    assert transport.transport_source == TransportSource.INJECTED_TEST_TRANSPORT
    client = NocaProtocolClient(transport)

    payload = _make_status_payload(
        task_id="task-01",
        status="running",
        revision=7,
        query="SUPER_SECRET_PROMPT_DO_NOT_RECORD",
        question="SUPER_SECRET_HIL_QUESTION_DO_NOT_RECORD",
    )
    raw_stdout = json.dumps(payload)
    transport.enqueue(
        NocaCliResult(
            argv=(),
            exit_code=0,
            stdout=raw_stdout,
            stderr="",
            duration_ms=12.5,
        )
    )

    obs = client.observe_task_status("sbx-demo", "task-01", ttl_seconds=45.0)
    assert obs.observation_kind == ObservationKind.TASK_STATUS
    assert obs.sandbox_name == "sbx-demo"
    assert obs.noca_task_id == "task-01"
    assert obs.reported_state == NocaTaskState.RUNNING
    assert obs.noca_revision == 7
    assert obs.status_exit_code == 0
    assert obs.status_error_code is None
    assert obs.status_response_sha256 == _sha256(raw_stdout)
    assert obs.list_corroborated is False
    assert obs.list_complete is False
    assert obs.list_task_count is None
    assert obs.list_response_sha256 is None
    assert obs.transport_source == TransportSource.INJECTED_TEST_TRANSPORT
    assert obs.captured_at.tzinfo == timezone.utc
    assert obs.expires_at == obs.captured_at + timedelta(seconds=45.0)
    assert obs.task_status is not None and obs.task_status.task_id == "task-01"

    # Zero prompt or HIL plaintext in persisted evidence_payload
    serialized_evidence = json.dumps(obs.evidence_payload)
    assert "SUPER_SECRET_PROMPT_DO_NOT_RECORD" not in serialized_evidence
    assert "SUPER_SECRET_HIL_QUESTION_DO_NOT_RECORD" not in serialized_evidence
    assert obs.evidence_payload["pending_hil_count"] == 1
    assert obs.evidence_payload["step_count"] == 1


def test_observe_task_status_rejects_task_id_mismatch_and_invalid_ttl_or_transport() -> None:
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)

    # Task ID mismatch rejected fail-closed
    transport.enqueue_json(_make_status_payload(task_id="wrong-task-99"))
    with pytest.raises(NocaProtocolError, match="task_id mismatch"):
        client.observe_task_status("sbx-demo", "task-01")

    # Invalid TTLs rejected before calling transport
    for bad_ttl in (14.9, 120.1, float("nan"), float("inf"), True):
        with pytest.raises(NocaEvidenceValidationError):
            client.observe_task_status("sbx-demo", "task-01", ttl_seconds=bad_ttl)  # type: ignore[arg-type]

    # Transport without valid TransportSource rejected
    class _UntaggedTransport:
        def execute(self, argv: Any, *, timeout_seconds: float, cancel_event: Any = None) -> NocaCliResult:
            raise AssertionError("should not execute")

    untagged_client = NocaProtocolClient(_UntaggedTransport())  # type: ignore[arg-type]
    with pytest.raises(NocaEvidenceValidationError, match="TransportSource"):
        untagged_client.observe_task_status("sbx-demo", "task-01")


def test_observe_defensive_absence_accepts_exit4_task_not_found_and_rejects_others() -> None:
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)

    # 1. Valid JSON envelope exit 4 + task_not_found
    err_json = json.dumps(
        {"ok": False, "error": {"code": "task_not_found", "message": "task missing", "retryable": False}}
    )
    transport.enqueue(NocaCliResult(argv=(), exit_code=4, stdout=err_json, stderr="", duration_ms=4.0))
    obs = client.observe_defensive_absence("sbx-demo", "task-missing-1", ttl_seconds=60.0)
    assert obs.observation_kind == ObservationKind.DEFENSIVE_ABSENCE
    assert obs.reported_state is None
    assert obs.noca_revision is None
    assert obs.status_exit_code == 4
    assert obs.status_error_code == "task_not_found"
    assert obs.status_response_sha256 == _sha256(err_json)
    assert obs.list_corroborated is False
    assert obs.list_complete is False
    assert obs.list_task_count is None
    assert obs.list_response_sha256 is None

    # 2. Valid Go CLI stderr exit 4 + task_not_found
    err_stderr = "Error: noca-agent: task_not_found: no such task\n"
    transport.enqueue(NocaCliResult(argv=(), exit_code=4, stdout="", stderr=err_stderr, duration_ms=3.0))
    obs_cli = client.observe_defensive_absence("sbx-demo", "task-missing-2")
    assert obs_cli.status_response_sha256 == _sha256(err_stderr)
    assert obs_cli.evidence_payload["status_digest_source"] == "stderr"

    # 3. Reject non-4 exit even if code is task_not_found
    transport.enqueue(NocaCliResult(argv=(), exit_code=1, stdout=err_json, stderr="", duration_ms=2.0))
    with pytest.raises(NocaEvidenceValidationError):
        client.observe_defensive_absence("sbx-demo", "task-missing-3")

    # 4. Reject exit 4 with different error code
    other_err = json.dumps({"ok": False, "error": {"code": "storage_busy", "message": "busy"}})
    transport.enqueue(NocaCliResult(argv=(), exit_code=4, stdout=other_err, stderr="", duration_ms=2.0))
    with pytest.raises(NocaEvidenceValidationError):
        client.observe_defensive_absence("sbx-demo", "task-missing-4")

    # 5. Reject exit 4 with malformed non-structured output
    transport.enqueue(NocaCliResult(argv=(), exit_code=4, stdout="not json", stderr="boom", duration_ms=2.0))
    with pytest.raises(NocaEvidenceValidationError):
        client.observe_defensive_absence("sbx-demo", "task-missing-5")


def test_observe_corroborated_absence_valid_complete_list_and_empty_envelope() -> None:
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)

    err_json = json.dumps({"ok": False, "error": {"code": "task_not_found", "message": "missing"}})
    list_json = json.dumps(
        {
            "tasks": [
                {"task_id": "other-task-1", "status": "completed", "query": "done"},
                {"task_id": "other-task-2", "status": "stopped", "query": "stopped"},
            ]
        }
    )
    transport.enqueue(NocaCliResult(argv=(), exit_code=4, stdout=err_json, stderr="", duration_ms=4.0))
    transport.enqueue(NocaCliResult(argv=(), exit_code=0, stdout=list_json, stderr="", duration_ms=6.0))

    obs = client.observe_corroborated_absence("sbx-demo", "task-absent-1", ttl_seconds=60.0)
    assert obs.observation_kind == ObservationKind.CORROBORATED_ABSENCE
    assert obs.reported_state is None
    assert obs.noca_revision is None
    assert obs.status_exit_code == 4
    assert obs.status_error_code == "task_not_found"
    assert obs.status_response_sha256 == _sha256(err_json)
    assert obs.list_corroborated is True
    assert obs.list_complete is True
    assert obs.list_task_count == 2
    assert obs.list_response_sha256 == _sha256(list_json)

    # Also accepts noca-agent ok=true envelope with empty tasks list
    env_list = json.dumps({"ok": True, "data": {"tasks": []}})
    transport.enqueue(NocaCliResult(argv=(), exit_code=4, stdout=err_json, stderr="", duration_ms=4.0))
    transport.enqueue(NocaCliResult(argv=(), exit_code=0, stdout=env_list, stderr="", duration_ms=5.0))
    obs_empty = client.observe_corroborated_absence("sbx-demo", "task-absent-2")
    assert obs_empty.list_task_count == 0
    assert obs_empty.list_response_sha256 == _sha256(env_list)


@pytest.mark.parametrize(
    "bad_list_payload",
    [
        {"tasks": [], "truncated": True},
        {"tasks": [], "has_more": True},
        {"tasks": [], "partial": True},
        {"tasks": [], "incomplete": True},
        {"tasks": [], "next_cursor": "cursor-2"},
        {"tasks": [], "next_page_token": "tok-2"},
        {"tasks": [], "cursor": "c1"},
        {"ok": True, "truncated": True, "data": {"tasks": []}},
        {"ok": True, "next_cursor": "c2", "data": {"tasks": []}},
        {"tasks": [{"task_id": "other-1"}], "total_count": 2},
        {"tasks": "not-a-list"},
        {"tasks": ["not-a-dict"]},
        {"tasks": [{"status": "running"}]},
        {"tasks": [{"task_id": ""}]},
    ],
)
def test_observe_corroborated_absence_rejects_paginated_truncated_or_malformed_list(
    bad_list_payload: dict[str, Any],
) -> None:
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)

    err_json = json.dumps({"ok": False, "error": {"code": "task_not_found", "message": "missing"}})
    transport.enqueue(NocaCliResult(argv=(), exit_code=4, stdout=err_json, stderr="", duration_ms=2.0))
    transport.enqueue(
        NocaCliResult(argv=(), exit_code=0, stdout=json.dumps(bad_list_payload), stderr="", duration_ms=2.0)
    )

    with pytest.raises(NocaEvidenceValidationError):
        client.observe_corroborated_absence("sbx-demo", "task-absent-x")


def test_observe_corroborated_absence_rejects_nonzero_list_and_contradictory_presence(
    caplog: pytest.LogCaptureFixture,
) -> None:
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)
    err_json = json.dumps({"ok": False, "error": {"code": "task_not_found", "message": "missing"}})

    # Non-zero list exit rejected
    transport.enqueue(NocaCliResult(argv=(), exit_code=4, stdout=err_json, stderr="", duration_ms=2.0))
    transport.enqueue(NocaCliResult(argv=(), exit_code=1, stdout="", stderr="list failed", duration_ms=2.0))
    with pytest.raises(NocaEvidenceValidationError):
        client.observe_corroborated_absence("sbx-demo", "task-absent-err")

    # Contradictory absence: status returned task_not_found, but task_id IS in task list!
    list_with_target = json.dumps(
        {"tasks": [{"task_id": "task-contradict", "status": "running", "query": "active"}]}
    )
    transport.enqueue(NocaCliResult(argv=(), exit_code=4, stdout=err_json, stderr="", duration_ms=2.0))
    transport.enqueue(NocaCliResult(argv=(), exit_code=0, stdout=list_with_target, stderr="", duration_ms=2.0))

    with caplog.at_level(logging.WARNING):
        with pytest.raises(NocaEvidenceValidationError) as exc_info:
            client.observe_corroborated_absence("sbx-demo", "task-contradict")
    assert exc_info.value.code == "contradictory_absence"
    assert any("noca.observation.contradictory_absence" in rec.message for rec in caplog.records)


def test_observe_absence_accepts_verified_outer_go_cli_exit1_task_not_found() -> None:
    """P3-0D regression: pinned outer Go CLI wraps noca-agent task_not_found as exit_code=1."""
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)
    go_cli_stderr = "Error: noca-agent: task_not_found: task nonexistent-probe-01 not found\n"

    # 1. DEFENSIVE_ABSENCE with outer Go CLI exit_code=1
    transport.enqueue(NocaCliResult(argv=(), exit_code=1, stdout="", stderr=go_cli_stderr, duration_ms=11.0))
    obs_def = client.observe_defensive_absence("noca-smoke-1", "nonexistent-probe-01", ttl_seconds=60.0)
    assert obs_def.observation_kind == ObservationKind.DEFENSIVE_ABSENCE
    assert obs_def.status_exit_code == 1
    assert obs_def.status_error_code == "task_not_found"
    assert obs_def.status_response_sha256 == _sha256(go_cli_stderr)
    assert obs_def.evidence_payload["status_digest_source"] == "stderr"
    assert obs_def.evidence_payload["status_wire_format"] == "go_cli_stderr"
    assert obs_def.list_corroborated is False

    # 2. CORROBORATED_ABSENCE with outer Go CLI exit_code=1 + clean complete list
    list_json = json.dumps({"tasks": []})
    transport.enqueue(NocaCliResult(argv=(), exit_code=1, stdout="", stderr=go_cli_stderr, duration_ms=12.0))
    transport.enqueue(NocaCliResult(argv=(), exit_code=0, stdout=list_json, stderr="", duration_ms=9.0))
    obs_cor = client.observe_corroborated_absence("noca-smoke-1", "nonexistent-probe-01", ttl_seconds=60.0)
    assert obs_cor.observation_kind == ObservationKind.CORROBORATED_ABSENCE
    assert obs_cor.status_exit_code == 1
    assert obs_cor.status_error_code == "task_not_found"
    assert obs_cor.status_response_sha256 == _sha256(go_cli_stderr)
    assert obs_cor.evidence_payload["status_wire_format"] == "go_cli_stderr"
    assert obs_cor.list_corroborated is True
    assert obs_cor.list_complete is True
    assert obs_cor.list_task_count == 0
    assert obs_cor.list_response_sha256 == _sha256(list_json)


@pytest.mark.parametrize(
    ("exit_code", "stdout", "stderr"),
    [
        # Generic / transport / sandbox failures with exit_code=1 must NEVER count as absence
        (1, "", "Error: connection refused\n"),
        (1, "", "Error: sandbox noca-smoke-1 not found\n"),
        (1, "", "Error: command timed out\n"),
        (1, "", "Error: task_not_found without structured noca-agent prefix\n"),
        (1, "", ""),
        # Other structured noca-agent error codes with exit_code=1
        (1, "", "Error: noca-agent: storage_busy: sqlite locked\n"),
        (1, "", "Error: noca-agent: runner_active: already running\n"),
        (1, "", "Error: noca-agent: invalid_arguments: bad flag\n"),
        (1, "", "Error: noca-agent: task_not_found_extra: bogus\n"),
        # Ambiguous non-empty stdout alongside Go CLI stderr
        (1, "partial stdout", "Error: noca-agent: task_not_found: missing\n"),
        # JSON envelope with exit_code=1 (inner agent always uses exit_code=4)
        (1, json.dumps({"ok": False, "error": {"code": "task_not_found", "message": "missing"}}), ""),
        # Unexpected exit codes even with structured stderr
        (0, "", "Error: noca-agent: task_not_found: missing\n"),
        (2, "", "Error: noca-agent: task_not_found: missing\n"),
        (124, "", "Error: noca-agent: task_not_found: missing\n"),
        (137, "", "Error: noca-agent: task_not_found: missing\n"),
    ],
)
def test_observe_absence_rejects_ambiguous_outer_cli_failures_fail_closed(
    exit_code: int,
    stdout: str,
    stderr: str,
) -> None:
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)

    transport.enqueue(NocaCliResult(argv=(), exit_code=exit_code, stdout=stdout, stderr=stderr, duration_ms=5.0))
    with pytest.raises(NocaEvidenceValidationError):
        client.observe_defensive_absence("noca-smoke-1", "task-ambig-1")

    transport.enqueue(NocaCliResult(argv=(), exit_code=exit_code, stdout=stdout, stderr=stderr, duration_ms=5.0))
    with pytest.raises(NocaEvidenceValidationError):
        client.observe_corroborated_absence("noca-smoke-1", "task-ambig-1")


def test_observe_corroborated_absence_outer_cli_exit1_rejects_contradictory_or_incomplete_list(
    caplog: pytest.LogCaptureFixture,
) -> None:
    transport = FakeNocaTransport()
    client = NocaProtocolClient(transport)
    go_cli_stderr = "Error: noca-agent: task_not_found: missing\n"

    # 1. Contradictory presence in task list on exit_code=1 path
    list_with_target = json.dumps(
        {"tasks": [{"task_id": "task-contradict-cli1", "status": "running", "query": "active"}]}
    )
    transport.enqueue(NocaCliResult(argv=(), exit_code=1, stdout="", stderr=go_cli_stderr, duration_ms=3.0))
    transport.enqueue(NocaCliResult(argv=(), exit_code=0, stdout=list_with_target, stderr="", duration_ms=3.0))
    with caplog.at_level(logging.WARNING):
        with pytest.raises(NocaEvidenceValidationError) as exc_info:
            client.observe_corroborated_absence("noca-smoke-1", "task-contradict-cli1")
    assert exc_info.value.code == "contradictory_absence"

    # 2. Truncated list still rejected on exit_code=1 path
    transport.enqueue(NocaCliResult(argv=(), exit_code=1, stdout="", stderr=go_cli_stderr, duration_ms=3.0))
    transport.enqueue(
        NocaCliResult(argv=(), exit_code=0, stdout=json.dumps({"tasks": [], "truncated": True}), stderr="", duration_ms=3.0)
    )
    with pytest.raises(NocaEvidenceValidationError):
        client.observe_corroborated_absence("noca-smoke-1", "task-trunc-cli1")

    # 3. Non-zero list exit still rejected on exit_code=1 path
    transport.enqueue(NocaCliResult(argv=(), exit_code=1, stdout="", stderr=go_cli_stderr, duration_ms=3.0))
    transport.enqueue(NocaCliResult(argv=(), exit_code=1, stdout="", stderr="Error: gateway down", duration_ms=3.0))
    with pytest.raises(NocaEvidenceValidationError):
        client.observe_corroborated_absence("noca-smoke-1", "task-listerr-cli1")

    # 4. Dataclass still rejects non-(1,4) absence exit codes directly
    now = datetime.now(timezone.utc)
    for bad_exit in (0, 2, 3, 5, 124):
        with pytest.raises(ValueError, match="ck_noca_observations_state_by_kind"):
            VerifiedNocaObservation(
                observation_id=uuid4(),
                sandbox_name="noca-smoke-1",
                noca_task_id="task-bad-exit",
                observation_kind=ObservationKind.DEFENSIVE_ABSENCE,
                reported_state=None,
                noca_revision=None,
                status_exit_code=bad_exit,
                status_error_code="task_not_found",
                status_response_sha256="a" * 64,
                list_corroborated=False,
                list_complete=False,
                list_task_count=None,
                list_response_sha256=None,
                transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
                captured_at=now,
                expires_at=now + timedelta(seconds=60),
            )
