"""MOD-19: Verified NVIDIA/NOCA v0.0.2 CLI protocol client and schema parsers.

Implements the exact protocol verified in Phase 0 (``tests/fixtures/noca_phase0/``) and ADR-015 §3:
- Distinguishes JSON read commands (``list``, ``status``, ``result``, ``events``,
  ``feedback list``, ``feedback show``, ``vm services status -o json``) from plain-text
  control commands (``start``, ``stop``, ``respond``, ``inject``, ``pause``).
- Never passes ``--approve-tools`` in governed Orbi execution.
- Resumes tasks explicitly via ``noca task start <sandbox> --task-id <id>`` WITHOUT ``--query``.
- Discriminates ``TOOL_APPROVAL`` (non-empty ``payload.approvals`` -> ``--decision``) vs
  ``CLARIFICATION`` / ``RECOVERY`` (empty ``payload.approvals`` -> ``--message``).
- Never infers response consumption from absence; verifies positive evidence via
  ``feedback show`` + ``events``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import math
import threading
from typing import Any
from uuid import uuid4

from orbi.modules.mod19_noca.errors import (
    NocaAgentError,
    NocaEvidenceValidationError,
    NocaProcessError,
    NocaProtocolError,
    NocaResponseConflictError,
    NocaResponseTypeMismatchError,
    NocaUnsupportedCommandError,
)
from orbi.modules.mod19_noca.models import (
    ApprovalDecision,
    NOCA_SANDBOX_NAME_PATTERN,
    NOCA_TASK_ID_PATTERN,
    NocaApprovalCall,
    NocaCliResult,
    NocaControlRequest,
    NocaEventsPage,
    NocaHilRequest,
    NocaHilRequestKind,
    NocaPositiveEvidence,
    NocaRequestStatus,
    NocaServiceLifecycleStatus,
    NocaServiceProcessStatus,
    NocaTaskEvent,
    NocaTaskState,
    NocaTaskStatus,
    NocaTaskSummary,
    ObservationKind,
    OrbiDispatchStatus,
    TransportSource,
    VerifiedNocaObservation,
)
from orbi.modules.mod19_noca.transport import NocaCommandTransport

logger = logging.getLogger(__name__)

_MIN_OBSERVATION_TTL_SECONDS = 15.0
_MAX_OBSERVATION_TTL_SECONDS = 120.0
_LIST_BOOLEAN_TRUNCATION_KEYS = ("truncated", "has_more", "partial", "incomplete")
_LIST_CURSOR_PAGINATION_KEYS = ("next_cursor", "next_page_token", "next_page", "cursor", "page_token")


def validate_task_id(task_id: str) -> str:
    cleaned = task_id.strip()
    if not NOCA_TASK_ID_PATTERN.fullmatch(cleaned):
        raise ValueError(
            "task_id must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ (1-128 chars)"
        )
    return cleaned


def validate_sandbox_name(sandbox_name: str) -> str:
    cleaned = sandbox_name.strip()
    if not NOCA_SANDBOX_NAME_PATTERN.fullmatch(cleaned):
        raise ValueError(
            "sandbox_name must be 1-19 lowercase alphanumeric/hyphen chars starting and ending with [a-z0-9]"
        )
    return cleaned


def validate_request_id(request_id: str) -> str:
    cleaned = request_id.strip()
    if not NOCA_TASK_ID_PATTERN.fullmatch(cleaned):
        raise ValueError(
            "request_id must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$"
        )
    return cleaned


def classify_hil_request_kind(request_id: str, payload: dict[str, Any]) -> NocaHilRequestKind:
    """Apply the verified Phase 0 rule: non-empty ``payload.approvals`` -> TOOL_APPROVAL."""
    approvals = payload.get("approvals")
    if isinstance(approvals, list) and len(approvals) > 0:
        return NocaHilRequestKind.TOOL_APPROVAL
    if request_id.startswith("recovery-"):
        return NocaHilRequestKind.RECOVERY
    return NocaHilRequestKind.CLARIFICATION


def _raise_structured_error(code: str, message: str, *, retryable: bool, exit_code: int) -> None:
    if code == "response_conflict":
        raise NocaResponseConflictError(message, exit_code=exit_code)
    if code == "response_type_mismatch":
        raise NocaResponseTypeMismatchError(message, exit_code=exit_code)
    raise NocaAgentError(code, message, retryable=retryable, exit_code=exit_code)


def _try_parse_json_object(raw: str) -> dict[str, Any] | None:
    text = raw.strip()
    if not text:
        return None
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _unwrap_agent_or_cli_json(result: NocaCliResult, *, command_label: str) -> dict[str, Any]:
    """Decode either outer ``noca`` Go CLI JSON or inner ``noca-agent`` envelope JSON.

    Always inspects structured error envelopes BEFORE failing on non-zero exit codes so
    exact Phase 0 error codes (``task_not_found``, ``response_conflict``,
    ``response_type_mismatch``, ``terminal_task``, ``control_pending``, etc.) are preserved.
    """
    parsed = _try_parse_json_object(result.stdout)
    if parsed is not None and isinstance(parsed.get("ok"), bool):
        if not parsed["ok"]:
            err = parsed.get("error")
            if isinstance(err, dict):
                code = str(err.get("code") or "agent_error")
                msg = str(err.get("message") or code)
                retryable = bool(err.get("retryable", False))
                _raise_structured_error(code, msg, retryable=retryable, exit_code=result.exit_code)
            raise NocaAgentError(
                "agent_error",
                f"NOCA {command_label} returned ok=false without structured error object",
                retryable=False,
                exit_code=result.exit_code,
            )
        if result.exit_code != 0:
            raise NocaProcessError(
                f"NOCA {command_label} returned ok=true with non-zero exit_code={result.exit_code}",
                exit_code=result.exit_code,
                stderr=result.stderr,
            )
        data = parsed.get("data")
        if not isinstance(data, dict):
            raise NocaProtocolError(
                f"NOCA {command_label} envelope missing JSON object 'data'"
            )
        return data

    if result.exit_code != 0:
        _raise_from_cli_failure(result, command_label=command_label)

    if parsed is None:
        raise NocaProtocolError(
            f"NOCA {command_label} expected JSON object output, got non-JSON stdout"
        )
    return parsed


def _raise_from_cli_failure(result: NocaCliResult, *, command_label: str) -> None:
    """Extract structured error code from Go CLI stderr (``noca-agent: <code>: <msg>``) or raise process error."""
    combined = (result.stderr or result.stdout or "").strip()
    marker = "noca-agent:"
    if marker in combined:
        tail = combined.split(marker, 1)[1].strip()
        code, sep, msg = tail.partition(":")
        code_clean = code.strip()
        msg_clean = msg.strip() if sep else code_clean
        if code_clean:
            retryable = code_clean in {
                "storage_busy",
                "runner_active",
                "stale_revision",
                "target_revalidation_failed",
                "operation_not_settled",
                "operation_settlement_failed",
            }
            _raise_structured_error(
                code_clean,
                msg_clean or code_clean,
                retryable=retryable,
                exit_code=result.exit_code,
            )
    raise NocaProcessError(
        f"NOCA {command_label} failed (exit_code={result.exit_code}): {combined or 'no stderr'}",
        exit_code=result.exit_code,
        stderr=result.stderr,
        retryable=False,
    )


def _check_control_result(
    result: NocaCliResult,
    *,
    command_label: str,
    expected_prefix: str | None = None,
) -> dict[str, Any] | str:
    """Validate a plain-text control command (or inner ``noca-agent`` JSON envelope)."""
    parsed = _try_parse_json_object(result.stdout)
    if parsed is not None and isinstance(parsed.get("ok"), bool):
        return _unwrap_agent_or_cli_json(result, command_label=command_label)

    if result.exit_code != 0:
        _raise_from_cli_failure(result, command_label=command_label)

    text = result.stdout.strip()
    if expected_prefix is not None and not text.startswith(expected_prefix):
        raise NocaProtocolError(
            f"NOCA {command_label} returned unexpected plain-text confirmation: {text!r} "
            f"(expected prefix {expected_prefix!r})"
        )
    return text


def parse_approval_call(raw: Any) -> NocaApprovalCall:
    if not isinstance(raw, dict):
        raise NocaProtocolError("Invalid approval entry: expected JSON object")
    call_id = raw.get("call_id")
    tool = raw.get("tool")
    args = raw.get("args")
    step_id = raw.get("step_id")
    profile = raw.get("profile")
    if not all(isinstance(v, str) and v for v in (call_id, tool, step_id, profile)):
        raise NocaProtocolError("Approval entry missing required string fields")
    if not isinstance(args, dict):
        raise NocaProtocolError("Approval entry 'args' must be a JSON object")
    scale = raw.get("coordinate_scale")
    if scale is not None and (type(scale) is not int or scale <= 0):
        raise NocaProtocolError("Approval entry 'coordinate_scale' must be a positive int")
    return NocaApprovalCall(
        call_id=call_id,
        tool=tool,
        args=dict(args),
        step_id=step_id,
        profile=profile,
        coordinate_scale=scale,
    )


def parse_hil_request(raw: Any) -> NocaHilRequest:
    if not isinstance(raw, dict):
        raise NocaProtocolError("Invalid HIL request entry: expected JSON object")
    request_id = raw.get("request_id") or raw.get("id")
    if not isinstance(request_id, str) or not request_id.strip():
        raise NocaProtocolError("HIL request missing 'id'/'request_id'")
    kind = raw.get("kind", "input")
    if kind != "input":
        raise NocaProtocolError(f"Expected HIL request kind='input', got {kind!r}")
    status_raw = raw.get("status")
    if not isinstance(status_raw, str):
        raise NocaProtocolError(f"HIL request {request_id!r} missing 'status'")
    try:
        noca_status = NocaRequestStatus(status_raw)
    except ValueError as exc:
        raise NocaProtocolError(
            f"Unsupported HIL request status {status_raw!r} for {request_id!r}"
        ) from exc
    payload = raw.get("payload")
    if not isinstance(payload, dict):
        raise NocaProtocolError(f"HIL request {request_id!r} missing object 'payload'")
    question = payload.get("question")
    if not isinstance(question, str):
        raise NocaProtocolError(f"HIL request {request_id!r} missing string 'payload.question'")
    raw_approvals = payload.get("approvals") or []
    if not isinstance(raw_approvals, list):
        raise NocaProtocolError(f"HIL request {request_id!r} 'payload.approvals' must be a list")
    approvals = tuple(parse_approval_call(item) for item in raw_approvals)
    response = raw.get("response")
    if response is not None and not isinstance(response, dict):
        raise NocaProtocolError(f"HIL request {request_id!r} 'response' must be an object or null")
    host_verified = raw.get("host_verified")
    if host_verified is not None and not isinstance(host_verified, bool):
        raise NocaProtocolError(f"HIL request {request_id!r} 'host_verified' must be a bool")
    return NocaHilRequest(
        request_id=request_id,
        noca_status=noca_status,
        request_kind=classify_hil_request_kind(request_id, payload),
        question=question,
        approvals=approvals,
        response=dict(response) if response is not None else None,
        host_verified=host_verified,
        raw_payload=dict(payload),
    )


def parse_task_status(data: dict[str, Any]) -> NocaTaskStatus:
    task_id = data.get("task_id")
    if not isinstance(task_id, str) or not task_id:
        raise NocaProtocolError("Task status payload missing 'task_id'")
    raw_state = data.get("state") or data.get("status")
    if not isinstance(raw_state, str) or not raw_state:
        raise NocaProtocolError(f"Task status for {task_id!r} missing 'state'/'status'")
    try:
        state = NocaTaskState.from_noca_value(raw_state)
    except ValueError as exc:
        raise NocaProtocolError(str(exc)) from exc
    raw_status = str(data.get("status") or raw_state)
    query = str(data.get("original_query") or data.get("query") or "")
    mode = data.get("mode") if isinstance(data.get("mode"), str) else None
    revision = int(data.get("revision", 0))
    used_requests = int(data.get("used_requests", 0))
    checkpoint = data.get("checkpoint")
    if checkpoint is not None and not isinstance(checkpoint, dict):
        raise NocaProtocolError("Task status 'checkpoint' must be an object or null")
    plan = data.get("plan")
    if plan is None:
        plan = []
    if not isinstance(plan, (list, dict)):
        raise NocaProtocolError("Task status 'plan' must be a list or object")
    final = data.get("final")
    if final is not None and not isinstance(final, dict):
        raise NocaProtocolError("Task status 'final' must be an object or null")
    steps_raw = data.get("steps") or []
    if not isinstance(steps_raw, list) or any(not isinstance(s, dict) for s in steps_raw):
        raise NocaProtocolError("Task status 'steps' must be a list of objects")
    requests_raw = data.get("requests") or []
    if not isinstance(requests_raw, list):
        raise NocaProtocolError("Task status 'requests' must be a list")

    hil_requests: list[NocaHilRequest] = []
    control_requests: list[NocaControlRequest] = []
    for item in requests_raw:
        if not isinstance(item, dict):
            raise NocaProtocolError("Task status request item must be an object")
        kind = str(item.get("kind") or "")
        if kind == "input":
            hil_requests.append(parse_hil_request(item))
        else:
            req_id = str(item.get("id") or item.get("request_id") or "")
            if not req_id:
                raise NocaProtocolError("Control request missing 'id'")
            control_requests.append(
                NocaControlRequest(
                    request_id=req_id,
                    kind=kind,
                    status=str(item.get("status") or ""),
                    payload=dict(item.get("payload") or {}) if isinstance(item.get("payload"), dict) else {},
                )
            )

    missing_raw = data.get("missing_artifacts") or []
    if not isinstance(missing_raw, list) or any(not isinstance(m, str) for m in missing_raw):
        raise NocaProtocolError("Task status 'missing_artifacts' must be a list of strings")
    reason = data.get("reason") if isinstance(data.get("reason"), str) else None
    return NocaTaskStatus(
        task_id=task_id,
        state=state,
        raw_status=raw_status,
        query=query,
        mode=mode,
        revision=revision,
        used_requests=used_requests,
        checkpoint=dict(checkpoint) if checkpoint is not None else None,
        plan=plan,
        final=dict(final) if final is not None else None,
        steps=tuple(dict(s) for s in steps_raw),
        hil_requests=tuple(hil_requests),
        control_requests=tuple(control_requests),
        missing_artifacts=tuple(missing_raw),
        reason=reason,
    )


def parse_task_list(data: dict[str, Any]) -> tuple[NocaTaskSummary, ...]:
    tasks = data.get("tasks")
    if not isinstance(tasks, list):
        raise NocaProtocolError("Task list payload missing list 'tasks'")
    summaries: list[NocaTaskSummary] = []
    for item in tasks:
        if not isinstance(item, dict):
            raise NocaProtocolError("Task list item must be a JSON object")
        task_id = item.get("task_id")
        raw_state = item.get("state") or item.get("status")
        if not isinstance(task_id, str) or not task_id or not isinstance(raw_state, str) or not raw_state:
            raise NocaProtocolError("Task summary missing 'task_id' or 'state'/'status'")
        try:
            state = NocaTaskState.from_noca_value(raw_state)
        except ValueError as exc:
            raise NocaProtocolError(str(exc)) from exc
        summaries.append(
            NocaTaskSummary(
                task_id=task_id,
                state=state,
                raw_status=str(item.get("status") or raw_state),
                query=str(item.get("original_query") or item.get("query") or ""),
                mode=item.get("mode") if isinstance(item.get("mode"), str) else None,
                revision=int(item.get("revision", 0)),
                reason=item.get("reason") if isinstance(item.get("reason"), str) else None,
            )
        )
    return tuple(summaries)


def parse_events_page(data: dict[str, Any], *, expected_after: int = 0) -> NocaEventsPage:
    raw_events = data.get("events")
    if not isinstance(raw_events, list):
        raise NocaProtocolError("Events payload missing list 'events'")
    task_id = data.get("task_id") if isinstance(data.get("task_id"), str) else None
    parsed: list[NocaTaskEvent] = []
    prev_seq = expected_after
    for item in raw_events:
        if not isinstance(item, dict):
            raise NocaProtocolError("Event entry must be a JSON object")
        seq = item.get("seq")
        kind = item.get("kind") or item.get("type")
        ev_data = item.get("data")
        if type(seq) is not int or seq <= prev_seq:
            raise NocaProtocolError(
                f"Non-monotonic event sequence {seq!r} (expected strictly > {prev_seq})"
            )
        if not isinstance(kind, str) or not kind:
            raise NocaProtocolError(f"Event seq={seq} missing 'kind'/'type'")
        if ev_data is None:
            ev_data = {}
        if not isinstance(ev_data, dict):
            raise NocaProtocolError(f"Event seq={seq} 'data' must be an object")
        wf_ctx = item.get("workflow_context")
        ev_task_id = (
            wf_ctx.get("task_id")
            if isinstance(wf_ctx, dict) and isinstance(wf_ctx.get("task_id"), str)
            else task_id
        )
        parsed.append(NocaTaskEvent(seq=seq, kind=kind, data=dict(ev_data), task_id=ev_task_id))
        prev_seq = seq
    return NocaEventsPage(task_id=task_id, events=tuple(parsed), last_seq=prev_seq)


def parse_feedback_list(data: dict[str, Any]) -> tuple[NocaHilRequest, ...]:
    raw_requests = data.get("requests")
    if not isinstance(raw_requests, list):
        raise NocaProtocolError("Feedback list payload missing list 'requests'")
    items: list[NocaHilRequest] = []
    for raw in raw_requests:
        if not isinstance(raw, dict):
            raise NocaProtocolError("Feedback list item must be an object")
        if raw.get("kind", "input") != "input":
            continue
        items.append(parse_hil_request(raw))
    return tuple(items)


def parse_service_lifecycle_status(data: dict[str, Any]) -> NocaServiceLifecycleStatus:
    state = data.get("state")
    services_raw = data.get("services")
    if not isinstance(state, str) or not state:
        raise NocaProtocolError("VM service lifecycle payload missing 'state'")
    if not isinstance(services_raw, list):
        raise NocaProtocolError("VM service lifecycle payload missing list 'services'")
    services: list[NocaServiceProcessStatus] = []
    for svc in services_raw:
        if not isinstance(svc, dict):
            raise NocaProtocolError("VM service entry must be an object")
        services.append(
            NocaServiceProcessStatus(
                name=str(svc.get("name") or ""),
                port=int(svc.get("port", 0)),
                process_id=int(svc.get("process_id", 0)),
                executable_path=str(svc.get("executable_path") or ""),
                listening=bool(svc.get("listening", False)),
                owned=bool(svc.get("owned", False)),
                live=bool(svc.get("live", False)),
                ready=bool(svc.get("ready", False)),
                diagnostic=str(svc.get("diagnostic") or ""),
            )
        )
    return NocaServiceLifecycleStatus(
        state=state,
        platform=str(data.get("platform") or ""),
        services=tuple(services),
        vm=str(data.get("vm") or ""),
        version=str(data.get("version") or ""),
        active_stage=str(data.get("active_stage") or ""),
        diagnostic=str(data.get("diagnostic") or ""),
        error=str(data.get("error") or ""),
    )


class NocaProtocolClient:
    """Protocol client speaking the exact verified NVIDIA/NOCA v0.0.2 CLI surface."""

    def __init__(
        self,
        transport: NocaCommandTransport,
        *,
        cli_binary: str = "noca",
        default_timeout_seconds: float = 30.0,
    ) -> None:
        if not cli_binary.strip():
            raise ValueError("cli_binary must not be blank")
        if default_timeout_seconds <= 0:
            raise ValueError("default_timeout_seconds must be positive")
        self._transport = transport
        self._cli_binary = cli_binary.strip()
        self._default_timeout = default_timeout_seconds

    def _run(
        self,
        args: list[str],
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaCliResult:
        return self._transport.execute(
            [self._cli_binary, *args],
            timeout_seconds=timeout_seconds or self._default_timeout,
            cancel_event=cancel_event,
        )

    # ------------------------------------------------------------------
    # JSON Read Commands (NO -o json flag on `noca task ...` per P0-01)
    # ------------------------------------------------------------------

    def list_tasks(
        self,
        sandbox_name: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> tuple[NocaTaskSummary, ...]:
        target = validate_sandbox_name(sandbox_name)
        res = self._run(
            ["task", "list", target],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        data = _unwrap_agent_or_cli_json(res, command_label="task list")
        return parse_task_list(data)

    def list_tasks_complete(
        self,
        sandbox_name: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> tuple[NocaTaskSummary, ...]:
        """Run ``noca task list`` and fail closed on any pagination or truncation indicator."""
        target = validate_sandbox_name(sandbox_name)
        res = self._run(
            ["task", "list", target],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        if res.exit_code != 0:
            raise NocaEvidenceValidationError(
                f"Complete task list requires exit_code=0, got {res.exit_code}"
            )
        raw_obj = _try_parse_json_object(res.stdout)
        if raw_obj is None:
            raise NocaEvidenceValidationError(
                "Complete task list requires valid JSON object output from noca task list"
            )
        data = _unwrap_agent_or_cli_json(res, command_label="task list")
        self._validate_unpaginated_list_payload(raw_obj, data)
        return parse_task_list(data)

    def get_task_status(
        self,
        sandbox_name: str,
        task_id: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaTaskStatus:
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        res = self._run(
            ["task", "status", target, "--task-id", tid],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        data = _unwrap_agent_or_cli_json(res, command_label="task status")
        return parse_task_status(data)

    def get_task_result(
        self,
        sandbox_name: str,
        task_id: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaTaskStatus:
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        res = self._run(
            ["task", "result", target, "--task-id", tid],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        data = _unwrap_agent_or_cli_json(res, command_label="task result")
        return parse_task_status(data)

    def get_events(
        self,
        sandbox_name: str,
        task_id: str,
        *,
        after: int = 0,
        limit: int = 100,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaEventsPage:
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        if type(after) is not int or after < 0:
            raise ValueError("after cursor must be a non-negative integer")
        if type(limit) is not int or not (1 <= limit <= 1000):
            raise ValueError("limit must be between 1 and 1000")
        res = self._run(
            [
                "task",
                "events",
                target,
                "--task-id",
                tid,
                "--after",
                str(after),
                "--limit",
                str(limit),
            ],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        data = _unwrap_agent_or_cli_json(res, command_label="task events")
        return parse_events_page(data, expected_after=after)

    def list_feedback(
        self,
        sandbox_name: str,
        task_id: str,
        *,
        pending_only: bool = False,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> tuple[NocaHilRequest, ...]:
        """List HIL input/approval requests.

        Note (Phase 0 P0-01/P0-06): NOCA ``feedback list`` returns ALL historical
        ``kind=='input'`` statuses (pending, answered, consumed, superseded). Pass
        ``pending_only=True`` to filter strictly to ``status == 'pending'``.
        """
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        res = self._run(
            ["task", "feedback", "list", target, "--task-id", tid],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        data = _unwrap_agent_or_cli_json(res, command_label="task feedback list")
        requests = parse_feedback_list(data)
        if pending_only:
            return tuple(r for r in requests if r.noca_status == NocaRequestStatus.PENDING)
        return requests

    def show_feedback(
        self,
        sandbox_name: str,
        task_id: str,
        request_id: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaHilRequest:
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        rid = validate_request_id(request_id)
        res = self._run(
            ["task", "feedback", "show", target, "--task-id", tid, "--request-id", rid],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        data = _unwrap_agent_or_cli_json(res, command_label="task feedback show")
        return parse_hil_request(data)

    # ------------------------------------------------------------------
    # Plain-Text Control Commands (ADR-015 §3: never assume JSON output)
    # ------------------------------------------------------------------

    def start_new_task(
        self,
        sandbox_name: str,
        task_id: str,
        query: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> str:
        """Start a brand-new NOCA task. NEVER passes ``--approve-tools`` (ADR-015 §4)."""
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        if not query or not query.strip():
            raise ValueError("query must not be blank for start_new_task")
        res = self._run(
            ["task", "start", target, "--task-id", tid, "--query", query],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        outcome = _check_control_result(
            res,
            command_label="task start",
            expected_prefix=f"Started harness task {tid} in sandbox {target}",
        )
        return outcome if isinstance(outcome, str) else f"Started harness task {tid} in sandbox {target}"

    def resume_task(
        self,
        sandbox_name: str,
        task_id: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> str:
        """Resume an existing paused/awaiting/interrupted task WITHOUT ``--query`` (ADR-015 §4)."""
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        res = self._run(
            ["task", "start", target, "--task-id", tid],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        outcome = _check_control_result(
            res,
            command_label="task resume",
            expected_prefix=f"Started harness task {tid} in sandbox {target}",
        )
        return outcome if isinstance(outcome, str) else f"Started harness task {tid} in sandbox {target}"

    def respond_decision(
        self,
        sandbox_name: str,
        task_id: str,
        request_id: str,
        decision: ApprovalDecision,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> dict[str, Any] | str:
        """Record an approve/deny decision for a ``TOOL_APPROVAL`` request.

        Does NOT resume the task; caller MUST follow with ``resume_task(...)``.
        """
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        rid = validate_request_id(request_id)
        if decision not in ("approve", "deny"):
            raise ValueError(f"decision must be 'approve' or 'deny', got {decision!r}")
        res = self._run(
            [
                "task",
                "respond",
                target,
                "--task-id",
                tid,
                "--request-id",
                rid,
                "--decision",
                decision,
            ],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        return _check_control_result(
            res, command_label="task respond --decision", expected_prefix="Responded"
        )

    def respond_message(
        self,
        sandbox_name: str,
        task_id: str,
        request_id: str,
        message: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> dict[str, Any] | str:
        """Record a free-text answer for a ``CLARIFICATION`` or ``RECOVERY`` request.

        Does NOT resume the task; caller MUST follow with ``resume_task(...)``.
        """
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        rid = validate_request_id(request_id)
        if not message or not message.strip():
            raise ValueError("message must not be blank")
        res = self._run(
            [
                "task",
                "respond",
                target,
                "--task-id",
                tid,
                "--request-id",
                rid,
                "--message",
                message,
            ],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        return _check_control_result(
            res, command_label="task respond --message", expected_prefix="Responded"
        )

    def stop_task(
        self,
        sandbox_name: str,
        task_id: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> str:
        """Request cooperative task stop (Tier 1 only: ``NOCA_TASK_STOP_CONFIRMED``).

        Per ADR-015 §1, exit 0 from ``noca task stop`` NEVER proves desktop input isolation.
        """
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        res = self._run(
            ["task", "stop", target, "--task-id", tid],
            timeout_seconds=timeout_seconds or max(self._default_timeout, 65.0),
            cancel_event=cancel_event,
        )
        outcome = _check_control_result(res, command_label="task stop", expected_prefix="Stopped")
        return outcome if isinstance(outcome, str) else "Stopped"

    def pause_task(
        self,
        sandbox_name: str,
        task_id: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> str:
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        res = self._run(
            ["task", "pause", target, "--task-id", tid],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        outcome = _check_control_result(res, command_label="task pause")
        return outcome if isinstance(outcome, str) else str(outcome)

    def inject_replan(
        self,
        sandbox_name: str,
        task_id: str,
        message: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> str:
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        if not message or not message.strip():
            raise ValueError("replan message must not be blank")
        res = self._run(
            ["task", "inject", target, "--task-id", tid, "--message", message],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        outcome = _check_control_result(res, command_label="task inject", expected_prefix="Injected")
        return outcome if isinstance(outcome, str) else "Injected"

    # ------------------------------------------------------------------
    # P3-0D Read-Only Runtime Diagnostics (Safe with live execution OFF)
    # ------------------------------------------------------------------

    def get_cli_version(
        self,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> dict[str, Any]:
        """Run read-only ``noca version`` and parse version string + timing."""
        res = self._run(
            ["version"],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        if res.exit_code != 0:
            _raise_from_cli_failure(res, command_label="version")
        return {
            "raw_version": res.stdout.strip(),
            "exit_code": res.exit_code,
            "duration_ms": res.duration_ms,
        }

    def get_gateway_status(
        self,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> dict[str, Any]:
        """Run read-only ``noca gateway status`` (non-mutating)."""
        res = self._run(
            ["gateway", "status"],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        fields: dict[str, str] = {}
        for line in res.stdout.splitlines():
            if ":" in line:
                k, _, v = line.partition(":")
                key = k.strip().lower().replace(" ", "_")
                if key:
                    fields[key] = v.strip()
        return {
            "exit_code": res.exit_code,
            "duration_ms": res.duration_ms,
            "fields": fields,
            "stdout": res.stdout.strip(),
            "stderr": res.stderr.strip(),
        }

    def get_router_status(
        self,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> dict[str, Any]:
        """Run read-only ``noca router status`` (non-mutating)."""
        res = self._run(
            ["router", "status"],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        raw_status_val = "unknown"
        status_val = "unknown"
        for line in res.stdout.splitlines():
            if line.strip().lower().startswith("status:"):
                raw_status_val = line.split(":", 1)[1].strip()
                status_val = raw_status_val.split()[0].lower() if raw_status_val else "unknown"
                break
        return {
            "status": status_val,
            "raw_status": raw_status_val,
            "exit_code": res.exit_code,
            "duration_ms": res.duration_ms,
            "stdout": res.stdout.strip(),
            "stderr": res.stderr.strip(),
        }

    def list_sandboxes(
        self,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> dict[str, Any]:
        """Run read-only ``noca sandbox list`` (non-mutating)."""
        res = self._run(
            ["sandbox", "list"],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        return {
            "exit_code": res.exit_code,
            "duration_ms": res.duration_ms,
            "stdout": res.stdout.strip(),
            "stderr": res.stderr.strip(),
        }

    def list_vms(
        self,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> dict[str, Any]:
        """Run read-only ``noca vm list`` (non-mutating)."""
        res = self._run(
            ["vm", "list"],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        return {
            "exit_code": res.exit_code,
            "duration_ms": res.duration_ms,
            "stdout": res.stdout.strip(),
            "stderr": res.stderr.strip(),
        }

    # ------------------------------------------------------------------
    # Target Controller Service Inspection (Tier 2 Kill-Switch Support)
    # ------------------------------------------------------------------

    def get_vm_services_status(
        self,
        vm_name: str,
        *,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaServiceLifecycleStatus:
        cleaned = vm_name.strip()
        if not cleaned:
            raise ValueError("vm_name must not be blank")
        res = self._run(
            ["vm", "services", "status", cleaned, "-o", "json"],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        data = _unwrap_agent_or_cli_json(res, command_label="vm services status")
        return parse_service_lifecycle_status(data)

    # ------------------------------------------------------------------
    # Explicitly Unsupported Native Commands (Fail-Closed per P0-01)
    # ------------------------------------------------------------------

    def destroy_task(self, sandbox_name: str, task_id: str) -> None:
        raise NocaUnsupportedCommandError(
            "noca task destroy is unsupported by native noca-agent v0.0.2 (Phase 0 P0-01)"
        )

    def view_autonomous_screenshot(self, sandbox_name: str) -> None:
        raise NocaUnsupportedCommandError(
            "noca task view is restricted to Lite sandboxes and unsupported on autonomous sandboxes (ADR-015 §6)"
        )

    # ------------------------------------------------------------------
    # Positive-Evidence Reconciliation (ADR-015 §4 / P0-04)
    # ------------------------------------------------------------------

    def verify_response_outcome(
        self,
        sandbox_name: str,
        task_id: str,
        request_id: str,
        *,
        expected_response: dict[str, Any] | None = None,
        events_after: int = 0,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaPositiveEvidence:
        """Positively verify whether a response was recorded, consumed, or superseded.

        Never infers success from exit code alone or absence from ``feedback list``.
        Combines ``feedback show`` (durable SQLite status + response payload) with
        ``events`` (``response_recorded``, ``request_consumed``, ``request_superseded``).
        """
        req = self.show_feedback(
            sandbox_name,
            task_id,
            request_id,
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        page = self.get_events(
            sandbox_name,
            task_id,
            after=events_after,
            limit=1000,
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        recorded_seq: int | None = None
        consumed_seq: int | None = None
        superseded_seq: int | None = None
        for ev in page.events:
            if ev.request_id != request_id:
                continue
            if ev.kind == "response_recorded":
                recorded_seq = ev.seq
            elif ev.kind == "request_consumed":
                consumed_seq = ev.seq
            elif ev.kind == "request_superseded":
                superseded_seq = ev.seq

        matches: bool | None = None
        if expected_response is not None and req.response is not None:
            matches = req.response == expected_response

        if req.noca_status == NocaRequestStatus.SUPERSEDED or superseded_seq is not None:
            resolved = OrbiDispatchStatus.SUPERSEDED
        elif req.noca_status == NocaRequestStatus.CONSUMED:
            if expected_response is not None and matches is False:
                resolved = OrbiDispatchStatus.UNKNOWN_OUTCOME
            else:
                resolved = OrbiDispatchStatus.CONSUMED_CONFIRMED
        elif req.noca_status == NocaRequestStatus.ANSWERED:
            if expected_response is not None and matches is False:
                resolved = OrbiDispatchStatus.UNKNOWN_OUTCOME
            elif req.response is not None:
                resolved = OrbiDispatchStatus.ANSWERED_CONFIRMED
            else:
                resolved = OrbiDispatchStatus.UNKNOWN_OUTCOME
        else:
            resolved = OrbiDispatchStatus.PENDING

        return NocaPositiveEvidence(
            request_id=request_id,
            noca_status=req.noca_status,
            recorded_response=req.response,
            response_matches_expected=matches,
            response_recorded_seq=recorded_seq,
            request_consumed_seq=consumed_seq,
            request_superseded_seq=superseded_seq,
            resolved_dispatch_status=resolved,
        )

    # ------------------------------------------------------------------
    # Phase 2 Trusted Observation Capture (v7.2 §5.1–§5.2)
    # ------------------------------------------------------------------

    def _resolve_transport_source(self) -> TransportSource:
        source = getattr(self._transport, "transport_source", None)
        if not isinstance(source, TransportSource):
            raise NocaEvidenceValidationError(
                "Configured NOCA transport does not declare a valid TransportSource"
            )
        return source

    @staticmethod
    def _validate_observation_ttl(ttl_seconds: float) -> float:
        if isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, (int, float)):
            raise NocaEvidenceValidationError("observation ttl_seconds must be a finite number")
        ttl = float(ttl_seconds)
        if not math.isfinite(ttl) or ttl < _MIN_OBSERVATION_TTL_SECONDS or ttl > _MAX_OBSERVATION_TTL_SECONDS:
            raise NocaEvidenceValidationError(
                f"observation ttl_seconds must be within [{_MIN_OBSERVATION_TTL_SECONDS}, {_MAX_OBSERVATION_TTL_SECONDS}]"
            )
        return ttl

    @staticmethod
    def _sha256_utf8(raw_text: str) -> str:
        return hashlib.sha256(raw_text.encode("utf-8")).hexdigest()

    @staticmethod
    def _extract_structured_error_code(result: NocaCliResult) -> tuple[str | None, str]:
        """Extract exact structured error code from JSON envelope or Go CLI stderr.

        Returns ``(error_code, digest_source)`` where ``digest_source`` is ``"stdout"``
        when stdout is non-empty or ``"stderr"`` when the CLI wrote exclusively to stderr.
        """
        parsed = _try_parse_json_object(result.stdout)
        if parsed is not None and isinstance(parsed.get("ok"), bool):
            if parsed["ok"]:
                return None, "stdout"
            err = parsed.get("error")
            if isinstance(err, dict):
                code = err.get("code")
                if isinstance(code, str) and code.strip():
                    return code.strip(), "stdout"
            return None, "stdout"

        combined = (result.stderr or result.stdout or "").strip()
        marker = "noca-agent:"
        if marker in combined:
            tail = combined.split(marker, 1)[1].strip()
            code, _, _ = tail.partition(":")
            code_clean = code.strip()
            if code_clean:
                return code_clean, ("stdout" if result.stdout else "stderr")
        return None, ("stdout" if result.stdout else "stderr")

    @staticmethod
    def _validate_unpaginated_list_payload(raw_obj: dict[str, Any], unwrapped_data: dict[str, Any]) -> list[dict[str, Any]]:
        """Fail closed if ``noca task list`` shows truncation, pagination, or malformed entries."""
        for container_label, container in (("envelope", raw_obj), ("data", unwrapped_data)):
            for key in _LIST_BOOLEAN_TRUNCATION_KEYS:
                if key in container:
                    val = container[key]
                    if val is not False and val is not None:
                        raise NocaEvidenceValidationError(
                            f"noca task list {container_label} indicated incomplete listing via {key}={val!r}"
                        )
            for key in _LIST_CURSOR_PAGINATION_KEYS:
                if key in container and container[key] is not None:
                    raise NocaEvidenceValidationError(
                        f"noca task list {container_label} indicated pagination via non-null {key!r}"
                    )

        tasks = unwrapped_data.get("tasks")
        if not isinstance(tasks, list):
            raise NocaEvidenceValidationError("noca task list missing JSON array 'tasks'")

        for count_key in ("total_count", "total"):
            if count_key in unwrapped_data and unwrapped_data[count_key] is not None:
                expected_total = unwrapped_data[count_key]
                if type(expected_total) is not int or expected_total != len(tasks):
                    raise NocaEvidenceValidationError(
                        f"noca task list {count_key}={expected_total!r} mismatches len(tasks)={len(tasks)}"
                    )

        validated_items: list[dict[str, Any]] = []
        for idx, item in enumerate(tasks):
            if not isinstance(item, dict):
                raise NocaEvidenceValidationError(
                    f"noca task list entry at index {idx} is not a JSON object"
                )
            item_task_id = item.get("task_id")
            if not isinstance(item_task_id, str) or not item_task_id.strip():
                raise NocaEvidenceValidationError(
                    f"noca task list entry at index {idx} missing non-empty string 'task_id'"
                )
            validated_items.append(item)
        return validated_items

    def observe_task_status(
        self,
        sandbox_name: str,
        task_id: str,
        *,
        ttl_seconds: float = 60.0,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> VerifiedNocaObservation:
        """Capture an internal ``TASK_STATUS`` observation bound to ``sandbox_name`` and ``task_id``.

        Enforces strict ``parsed.task_id == task_id``, computes canonical UTF-8 SHA-256 of
        raw stdout, records external UTC ``captured_at``, and strips prompt/query/HIL plaintext
        from ``evidence_payload`` (v7.2 §5.1).
        """
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        ttl = self._validate_observation_ttl(ttl_seconds)
        source = self._resolve_transport_source()

        res = self._run(
            ["task", "status", target, "--task-id", tid],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        captured_at = datetime.now(timezone.utc)
        if res.exit_code != 0:
            _unwrap_agent_or_cli_json(res, command_label="task status")
            raise NocaEvidenceValidationError(
                f"Expected exit_code=0 for TASK_STATUS observation, got {res.exit_code}"
            )
        data = _unwrap_agent_or_cli_json(res, command_label="task status")
        parsed = parse_task_status(data)
        if parsed.task_id != tid:
            raise NocaProtocolError(
                f"NOCA task status task_id mismatch: expected {tid!r}, got {parsed.task_id!r}"
            )

        status_sha = self._sha256_utf8(res.stdout)
        evidence_payload: dict[str, Any] = {
            "raw_status": parsed.raw_status,
            "mode": parsed.mode,
            "used_requests": parsed.used_requests,
            "step_count": len(parsed.steps),
            "pending_hil_count": len(parsed.pending_hil_requests),
            "pending_recovery_count": len(parsed.pending_recovery_requests),
            "control_request_count": len(parsed.control_requests),
            "require_reapproval": parsed.require_reapproval,
            "has_final": parsed.final is not None,
            "duration_ms": res.duration_ms,
        }
        return VerifiedNocaObservation(
            observation_id=uuid4(),
            sandbox_name=target,
            noca_task_id=tid,
            observation_kind=ObservationKind.TASK_STATUS,
            reported_state=parsed.state,
            noca_revision=parsed.revision,
            status_exit_code=0,
            status_error_code=None,
            status_response_sha256=status_sha,
            list_corroborated=False,
            list_complete=False,
            list_task_count=None,
            list_response_sha256=None,
            transport_source=source,
            captured_at=captured_at,
            expires_at=captured_at + timedelta(seconds=ttl),
            evidence_payload=evidence_payload,
            task_status=parsed,
        )

    @staticmethod
    def _validate_task_not_found_status(
        result: NocaCliResult,
        *,
        observation_label: str,
    ) -> tuple[int, str, str, str]:
        """Validate strict structured ``task_not_found`` status output from either verified wire format.

        Supported verified formats (fail closed on all others):
        1. Inner ``noca-agent`` JSON envelope (Phase 0 fixtures):
           ``exit_code == 4`` and JSON object ``{"ok": false, "error": {"code": "task_not_found", ...}}``.
        2. Outer Go CLI wrapper (``noca v0.0.2`` verified live):
           ``exit_code in (1, 4)``, empty stdout, and stderr containing the structured
           ``noca-agent: task_not_found`` marker (e.g. ``Error: noca-agent: task_not_found: ...``).

        Returns ``(verified_exit_code, digest_source, wire_format, raw_for_digest)``.
        """
        stdout_text = result.stdout or ""
        stderr_text = result.stderr or ""
        parsed = _try_parse_json_object(stdout_text)

        if parsed is not None and isinstance(parsed.get("ok"), bool):
            err = parsed.get("error")
            code = (
                err.get("code").strip()
                if isinstance(err, dict) and isinstance(err.get("code"), str)
                else None
            )
            if result.exit_code != 4 or parsed["ok"] is not False or code != "task_not_found":
                raise NocaEvidenceValidationError(
                    f"{observation_label} JSON envelope requires exit_code=4, ok=false, and "
                    f"error.code='task_not_found'; got exit_code={result.exit_code}, "
                    f"ok={parsed.get('ok')!r}, error_code={code!r}"
                )
            return 4, "stdout", "agent_json_envelope", stdout_text

        if stdout_text.strip():
            raise NocaEvidenceValidationError(
                f"{observation_label} rejected non-empty non-envelope stdout with exit_code={result.exit_code}"
            )

        error_code, _ = NocaProtocolClient._extract_structured_error_code(result)
        if result.exit_code not in (1, 4) or error_code != "task_not_found" or not stderr_text.strip():
            raise NocaEvidenceValidationError(
                f"{observation_label} requires inner JSON exit_code=4 or outer Go CLI "
                f"exit_code in (1, 4) with structured 'noca-agent: task_not_found' stderr; "
                f"got exit_code={result.exit_code}, error_code={error_code!r}"
            )

        # Ensure the stderr marker explicitly carries the structured `noca-agent:` prefix and
        # exact `task_not_found` code token (not a substring match inside free-form text).
        marker_tail = stderr_text.split("noca-agent:", 1)[1].strip() if "noca-agent:" in stderr_text else ""
        code_token = marker_tail.partition(":")[0].strip()
        if code_token != "task_not_found":
            raise NocaEvidenceValidationError(
                f"{observation_label} stderr lacked exact structured 'noca-agent: task_not_found' "
                f"token; got {code_token!r}"
            )
        return result.exit_code, "stderr", "go_cli_stderr", stderr_text

    def observe_defensive_absence(
        self,
        sandbox_name: str,
        task_id: str,
        *,
        ttl_seconds: float = 60.0,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> VerifiedNocaObservation:
        """Capture a ``DEFENSIVE_ABSENCE`` observation (solely for ``CLAIMED_NOT_LAUNCHED``).

        Fails closed unless ``noca task status`` returns either inner JSON ``exit_code == 4``
        with ``error.code == 'task_not_found'`` or outer Go CLI ``exit_code in (1, 4)`` with
        structured ``noca-agent: task_not_found`` stderr and empty stdout.
        """
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        ttl = self._validate_observation_ttl(ttl_seconds)
        source = self._resolve_transport_source()

        res = self._run(
            ["task", "status", target, "--task-id", tid],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        captured_at = datetime.now(timezone.utc)
        verified_exit, digest_source, wire_format, raw_for_digest = (
            self._validate_task_not_found_status(res, observation_label="DEFENSIVE_ABSENCE")
        )

        status_sha = self._sha256_utf8(raw_for_digest)
        return VerifiedNocaObservation(
            observation_id=uuid4(),
            sandbox_name=target,
            noca_task_id=tid,
            observation_kind=ObservationKind.DEFENSIVE_ABSENCE,
            reported_state=None,
            noca_revision=None,
            status_exit_code=verified_exit,
            status_error_code="task_not_found",
            status_response_sha256=status_sha,
            list_corroborated=False,
            list_complete=False,
            list_task_count=None,
            list_response_sha256=None,
            transport_source=source,
            captured_at=captured_at,
            expires_at=captured_at + timedelta(seconds=ttl),
            evidence_payload={
                "status_digest_source": digest_source,
                "status_wire_format": wire_format,
                "duration_ms": res.duration_ms,
            },
            task_status=None,
        )

    def observe_corroborated_absence(
        self,
        sandbox_name: str,
        task_id: str,
        *,
        ttl_seconds: float = 60.0,
        timeout_seconds: float | None = None,
        cancel_event: threading.Event | None = None,
    ) -> VerifiedNocaObservation:
        """Capture a ``CORROBORATED_ABSENCE`` observation (strict ``task_not_found`` + complete ``list``).

        Fails closed on any ambiguous status failure, non-``task_not_found`` error, non-zero
        list exit, malformed JSON, pagination/truncation indicators, missing ``task_id`` entries,
        or contradictory presence of ``task_id`` in ``task list`` (v7.2 §5.1–§5.2, P3-0D).
        """
        target = validate_sandbox_name(sandbox_name)
        tid = validate_task_id(task_id)
        ttl = self._validate_observation_ttl(ttl_seconds)
        source = self._resolve_transport_source()

        status_res = self._run(
            ["task", "status", target, "--task-id", tid],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        # Anchor captured_at to the earlier status probe so grace_deadline comparisons remain conservative
        captured_at = datetime.now(timezone.utc)
        verified_exit, digest_source, wire_format, raw_status_for_digest = (
            self._validate_task_not_found_status(status_res, observation_label="CORROBORATED_ABSENCE")
        )
        status_sha = self._sha256_utf8(raw_status_for_digest)

        list_res = self._run(
            ["task", "list", target],
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
        if list_res.exit_code != 0:
            raise NocaEvidenceValidationError(
                f"CORROBORATED_ABSENCE requires task list exit_code=0, got {list_res.exit_code}"
            )
        raw_list_obj = _try_parse_json_object(list_res.stdout)
        if raw_list_obj is None:
            raise NocaEvidenceValidationError(
                "CORROBORATED_ABSENCE requires valid JSON object output from noca task list"
            )
        try:
            unwrapped_list = _unwrap_agent_or_cli_json(list_res, command_label="task list")
        except Exception as exc:
            raise NocaEvidenceValidationError(
                f"CORROBORATED_ABSENCE failed to unwrap noca task list response: {exc}"
            ) from exc

        tasks = self._validate_unpaginated_list_payload(raw_list_obj, unwrapped_list)
        if any(item["task_id"] == tid for item in tasks):
            logger.warning(
                "noca.observation.contradictory_absence",
                extra={"sandbox_name": target, "noca_task_id": tid, "list_task_count": len(tasks)},
            )
            raise NocaEvidenceValidationError(
                f"Contradictory absence: task_id={tid!r} returned task_not_found on status "
                f"but appeared in noca task list for sandbox {target!r}",
                code="contradictory_absence",
            )

        list_sha = self._sha256_utf8(list_res.stdout)
        return VerifiedNocaObservation(
            observation_id=uuid4(),
            sandbox_name=target,
            noca_task_id=tid,
            observation_kind=ObservationKind.CORROBORATED_ABSENCE,
            reported_state=None,
            noca_revision=None,
            status_exit_code=verified_exit,
            status_error_code="task_not_found",
            status_response_sha256=status_sha,
            list_corroborated=True,
            list_complete=True,
            list_task_count=len(tasks),
            list_response_sha256=list_sha,
            transport_source=source,
            captured_at=captured_at,
            expires_at=captured_at + timedelta(seconds=ttl),
            evidence_payload={
                "status_digest_source": digest_source,
                "status_wire_format": wire_format,
                "status_duration_ms": status_res.duration_ms,
                "list_duration_ms": list_res.duration_ms,
                "list_task_count": len(tasks),
            },
            task_status=None,
        )
