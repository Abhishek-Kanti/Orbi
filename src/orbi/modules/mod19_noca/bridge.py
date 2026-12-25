"""MOD-19: Governed NOCA execution bridge coordinating PostgreSQL state and CLI protocol.

Enforces ADR-015 invariants:
- No autonomous desktop execution without explicit authorization and enabled flag.
- Two-step HIL continuation: ``respond`` followed by explicit ``start`` (resume without ``--query``).
- Positive-evidence reconciliation for ambiguous dispatch outcomes (never assume from absence).
- Expired HIL interactions preserve paused tasks and escalate (never auto-deny).
- Independent stale-runner detection compensating for NOCA's dead-runner ``running`` lag.
- Strict three-tier kill-switch separation (``NOCA_TASK_STOP_CONFIRMED`` ->
  ``CONTROLLER_ACTIVITY_DRAINED`` -> ``DESKTOP_INPUT_HALT_VERIFIED``).
- Crash recovery preserves at-rest pending HIL requests and surfaces ``recovery-*`` tasks
  requiring fresh human approval.
"""

from __future__ import annotations

from datetime import datetime, timezone
import threading
from typing import Any
from uuid import UUID

from orbi.modules.mod19_noca.errors import (
    NocaAgentError,
    NocaAmbiguousDispatchError,
    NocaAuthorizationRequiredError,
    NocaDisabledError,
    NocaError,
    NocaKillSwitchInvariantError,
    NocaNotFoundError,
    NocaResponseConflictError,
    NocaResponseTypeMismatchError,
    NocaTransportError,
    NocaUnsupportedCommandError,
)
from orbi.modules.mod19_noca.models import (
    ApprovalDecision,
    KillSwitchTier,
    NOCA_STATE_TO_EXECUTION_STATUS,
    NocaExecutionRecord,
    NocaExecutionStatus,
    NocaHilRecord,
    NocaHilRequestKind,
    NocaKillSwitchReport,
    NocaPollOutcome,
    NocaPositiveEvidence,
    NocaRequestStatus,
    NocaStaleRunnerAssessment,
    NocaTaskState,
    OrbiDispatchStatus,
)
from orbi.modules.mod19_noca.protocol import NocaProtocolClient, validate_task_id
from orbi.modules.mod19_noca.store import NocaStorePort


def _require_authorization(authorization_ref: str | None, *, action: str) -> str:
    cleaned = (authorization_ref or "").strip()
    if not cleaned:
        raise NocaAuthorizationRequiredError(
            f"Explicit authorization_ref is required before NOCA {action} (ADR-015)"
        )
    return cleaned


def _utc_now(now: datetime | None = None) -> datetime:
    if now is None:
        return datetime.now(timezone.utc)
    if now.tzinfo is None:
        return now.replace(tzinfo=timezone.utc)
    return now.astimezone(timezone.utc)


class NocaExecutionBridge:
    """Orchestrates NOCA protocol operations against authoritative PostgreSQL state."""

    def __init__(
        self,
        *,
        store: NocaStorePort,
        client: NocaProtocolClient,
        enabled: bool = False,
        stale_runner_seconds: float = 120.0,
    ) -> None:
        if stale_runner_seconds <= 0:
            raise ValueError("stale_runner_seconds must be positive")
        self._store = store
        self._client = client
        self._enabled = enabled
        self._stale_runner_seconds = stale_runner_seconds

    def _require_enabled(self) -> None:
        if not self._enabled:
            raise NocaDisabledError(
                "NocaExecutionBridge is disabled (enabled=False; live execution disabled in Phase 1)"
            )

    def _load_execution_and_sandbox(self, execution_id: UUID):
        execution = self._store.get_execution(execution_id)
        if execution is None:
            raise NocaNotFoundError(f"NOCA execution {execution_id} not found")
        sandbox = self._store.get_sandbox(execution.sandbox_id)
        if sandbox is None:
            raise NocaNotFoundError(f"NOCA sandbox {execution.sandbox_id} not found")
        return execution, sandbox

    # ------------------------------------------------------------------
    # Task Creation & Queuing
    # ------------------------------------------------------------------

    def start_execution(
        self,
        *,
        tenant_id: UUID,
        owner_user_id: UUID,
        sandbox_id: UUID,
        noca_task_id: str,
        query: str,
        authorization_ref: str,
        orbi_task_id: UUID | None = None,
        queue_only: bool = False,
        claimed_by_worker_id: str | None = None,
        lease_token: UUID | None = None,
        lease_expires_at: datetime | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaExecutionRecord:
        """Create and (unless ``queue_only``) launch a governed NOCA execution.

        Acquires PostgreSQL sandbox + desktop-target partial unique slots BEFORE dispatching
        any CLI command so two sandboxes can never control the same desktop simultaneously.
        """
        self._require_enabled()
        auth_ref = _require_authorization(authorization_ref, action="start_execution")
        tid = validate_task_id(noca_task_id)
        if not query or not query.strip():
            raise ValueError("query must not be blank")

        sandbox = self._store.get_sandbox(sandbox_id)
        if sandbox is None:
            raise NocaNotFoundError(f"NOCA sandbox {sandbox_id} not found")
        if sandbox.is_lite:
            raise NocaUnsupportedCommandError(
                "Autonomous NOCA execution cannot target a Lite sandbox (ADR-015 §3/§6)"
            )

        initial_status = (
            NocaExecutionStatus.QUEUED if queue_only else NocaExecutionStatus.STARTING
        )
        execution = self._store.create_execution(
            tenant_id=tenant_id,
            owner_user_id=owner_user_id,
            sandbox_id=sandbox.sandbox_id,
            desktop_target_id=sandbox.desktop_target_id,
            noca_task_id=tid,
            authorization_ref=auth_ref,
            initial_status=initial_status,
            orbi_task_id=orbi_task_id,
            claimed_by_worker_id=claimed_by_worker_id,
            lease_token=lease_token,
            lease_expires_at=lease_expires_at,
        )
        if queue_only:
            return execution

        try:
            self._client.start_new_task(
                sandbox.sandbox_name,
                tid,
                query,
                cancel_event=cancel_event,
            )
        except Exception as exc:
            err_code = exc.code if isinstance(exc, NocaError) else type(exc).__name__
            self._store.update_execution_state(
                execution.execution_id,
                status=NocaExecutionStatus.FAILED,
                error_code=err_code,
                error_message=str(exc),
                completed_at=_utc_now(),
            )
            raise

        now = _utc_now()
        return self._store.update_execution_state(
            execution.execution_id,
            status=NocaExecutionStatus.RUNNING,
            noca_reported_state=NocaTaskState.STARTING.value,
            last_event_at=now,
            last_polled_at=now,
            stale_runner_suspected=False,
        )

    # ------------------------------------------------------------------
    # Status, Event Polling, Drift, Recovery & Stale-Runner Detection
    # ------------------------------------------------------------------

    def assess_stale_runner(
        self,
        execution: NocaExecutionRecord,
        *,
        reported_state: NocaTaskState,
        new_events_count: int,
        now: datetime | None = None,
    ) -> NocaStaleRunnerAssessment:
        """Independently detect stale runners while NOCA still reports ``running``.

        Phase 0 P0-05 proved that after SIGKILL, read-only ``noca task status`` still
        reports ``running`` (with stale ``owner``) until a new runner claims ``runner.lock``.
        """
        current_time = _utc_now(now)
        if reported_state not in {NocaTaskState.STARTING, NocaTaskState.RUNNING}:
            return NocaStaleRunnerAssessment(
                execution_id=execution.execution_id,
                noca_reported_state=reported_state.value,
                stale_suspected=False,
                seconds_since_last_event=None,
                threshold_seconds=self._stale_runner_seconds,
                reason="task_not_in_active_running_state",
            )
        if new_events_count > 0:
            return NocaStaleRunnerAssessment(
                execution_id=execution.execution_id,
                noca_reported_state=reported_state.value,
                stale_suspected=False,
                seconds_since_last_event=0.0,
                threshold_seconds=self._stale_runner_seconds,
                reason="fresh_events_observed",
            )
        reference_ts = execution.last_event_at or execution.created_at
        if reference_ts.tzinfo is None:
            reference_ts = reference_ts.replace(tzinfo=timezone.utc)
        elapsed = max(0.0, (current_time - reference_ts).total_seconds())
        stale = elapsed >= self._stale_runner_seconds
        return NocaStaleRunnerAssessment(
            execution_id=execution.execution_id,
            noca_reported_state=reported_state.value,
            stale_suspected=stale,
            seconds_since_last_event=round(elapsed, 2),
            threshold_seconds=self._stale_runner_seconds,
            reason=(
                "no_event_progress_beyond_stale_runner_threshold"
                if stale
                else "within_freshness_window"
            ),
        )

    def poll_execution(
        self,
        execution_id: UUID,
        *,
        event_limit: int = 100,
        now: datetime | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaPollOutcome:
        """Poll NOCA status + incremental events and synchronize durable PostgreSQL state."""
        self._require_enabled()
        execution, sandbox = self._load_execution_and_sandbox(execution_id)
        current_time = _utc_now(now)

        status = self._client.get_task_status(
            sandbox.sandbox_name,
            execution.noca_task_id,
            cancel_event=cancel_event,
        )
        events_page = self._client.get_events(
            sandbox.sandbox_name,
            execution.noca_task_id,
            after=execution.last_event_seq,
            limit=event_limit,
            cancel_event=cancel_event,
        )

        # Persist all observed HIL requests (discriminated into TOOL_APPROVAL/CLARIFICATION/RECOVERY)
        persisted_hil: list[NocaHilRecord] = []
        for req in status.hil_requests:
            persisted_hil.append(
                self._store.upsert_hil_request(
                    execution_id=execution.execution_id,
                    tenant_id=execution.tenant_id,
                    request=req,
                )
            )

        # Correlate event sequences onto HIL records
        superseded_ids: list[str] = []
        drift_detected = False
        for ev in events_page.events:
            if ev.kind == "progress" and ev.data.get("reason") == "approval_target_changed":
                drift_detected = True
            rid = ev.request_id
            if rid is None:
                continue
            existing_hil = self._store.get_hil_request(execution.execution_id, rid)
            if existing_hil is None:
                continue
            if ev.kind == "response_recorded":
                self._store.update_hil_dispatch_state(
                    execution.execution_id,
                    rid,
                    orbi_dispatch_status=(
                        OrbiDispatchStatus.CONSUMED_CONFIRMED
                        if existing_hil.orbi_dispatch_status == OrbiDispatchStatus.CONSUMED_CONFIRMED
                        else OrbiDispatchStatus.ANSWERED_CONFIRMED
                    ),
                    response_recorded_seq=ev.seq,
                )
            elif ev.kind == "request_consumed":
                self._store.update_hil_dispatch_state(
                    execution.execution_id,
                    rid,
                    orbi_dispatch_status=OrbiDispatchStatus.CONSUMED_CONFIRMED,
                    noca_status=NocaRequestStatus.CONSUMED,
                    response_consumed_seq=ev.seq,
                )
            elif ev.kind == "request_superseded":
                superseded_ids.append(rid)
                self._store.update_hil_dispatch_state(
                    execution.execution_id,
                    rid,
                    orbi_dispatch_status=OrbiDispatchStatus.SUPERSEDED,
                    noca_status=NocaRequestStatus.SUPERSEDED,
                    superseded_seq=ev.seq,
                )

        if superseded_ids and any(
            r.noca_status == NocaRequestStatus.PENDING
            and r.request_kind == NocaHilRequestKind.TOOL_APPROVAL
            for r in status.hil_requests
        ):
            drift_detected = True

        recovery_required = (
            status.state == NocaTaskState.INTERRUPTED
            or len(status.pending_recovery_requests) > 0
            or (status.require_reapproval and len(status.pending_hil_requests) > 0)
        )

        mapped_status = NocaExecutionStatus(NOCA_STATE_TO_EXECUTION_STATUS[status.state.value])
        if recovery_required and not status.state.is_terminal:
            mapped_status = NocaExecutionStatus.RECOVERY_REQUIRED

        stale_assessment = self.assess_stale_runner(
            execution,
            reported_state=status.state,
            new_events_count=len(events_page.events),
            now=current_time,
        )

        new_last_event_at = current_time if events_page.events else execution.last_event_at
        updated_exec = self._store.update_execution_state(
            execution.execution_id,
            status=mapped_status,
            noca_reported_state=status.state.value,
            noca_revision=status.revision,
            last_event_seq=events_page.last_seq,
            last_event_at=new_last_event_at,
            last_polled_at=current_time,
            stale_runner_suspected=stale_assessment.stale_suspected,
            final_payload=status.final if status.state.is_terminal else None,
            completed_at=current_time if status.state.is_terminal else None,
        )

        all_hil = self._store.list_hil_requests(execution.execution_id)
        pending_hil = tuple(
            h
            for h in all_hil
            if h.noca_status == NocaRequestStatus.PENDING
            and h.orbi_dispatch_status
            in {
                OrbiDispatchStatus.PENDING,
                OrbiDispatchStatus.EXPIRED_ESCALATED,
                OrbiDispatchStatus.UNKNOWN_OUTCOME,
            }
        )
        return NocaPollOutcome(
            execution=updated_exec,
            status=status,
            new_events=events_page.events,
            pending_hil_records=pending_hil,
            superseded_request_ids=tuple(superseded_ids),
            drift_detected=drift_detected,
            recovery_required=recovery_required,
            stale_assessment=stale_assessment,
        )

    # ------------------------------------------------------------------
    # HIL Dispatch, Two-Step Resume & Positive-Evidence Reconciliation
    # ------------------------------------------------------------------

    def dispatch_hil_response(
        self,
        execution_id: UUID,
        request_id: str,
        *,
        authorization_ref: str,
        decision: ApprovalDecision | None = None,
        message: str | None = None,
        idempotency_key: str | None = None,
        resume_after_respond: bool = True,
        cancel_event: threading.Event | None = None,
    ) -> tuple[NocaHilRecord, NocaExecutionRecord]:
        """Dispatch an authorized HIL response with idempotency, positive evidence, and explicit resume.

        Enforces:
        1. ``TOOL_APPROVAL`` -> ``--decision approve|deny`` ONLY.
        2. ``CLARIFICATION`` / ``RECOVERY`` -> ``--message`` ONLY.
        3. Ambiguous transport failures trigger positive-evidence reconciliation instead of blind retry.
        4. After confirmed ``respond``, explicitly calls ``noca task start <sandbox> --task-id <id>``
           WITHOUT ``--query`` to resume the exited NOCA runner.
        """
        self._require_enabled()
        _require_authorization(authorization_ref, action="dispatch_hil_response")
        if (decision is None) == (message is None):
            raise ValueError("Exactly one of decision or message must be supplied")

        execution, sandbox = self._load_execution_and_sandbox(execution_id)
        if execution.status.is_terminal:
            raise NocaAgentError(
                "terminal_task",
                f"Cannot respond to HIL request on terminal execution ({execution.status.value})",
                retryable=False,
            )

        hil = self._store.get_hil_request(execution.execution_id, request_id)
        if hil is None:
            fetched = self._client.show_feedback(
                sandbox.sandbox_name,
                execution.noca_task_id,
                request_id,
                cancel_event=cancel_event,
            )
            hil = self._store.upsert_hil_request(
                execution_id=execution.execution_id,
                tenant_id=execution.tenant_id,
                request=fetched,
            )

        if hil.request_kind == NocaHilRequestKind.TOOL_APPROVAL:
            if decision is None:
                raise NocaResponseTypeMismatchError(
                    f"HIL request {request_id!r} is TOOL_APPROVAL and requires decision='approve'|'deny'"
                )
            expected_response: dict[str, Any] = {"decision": decision}
        else:
            if message is None or not message.strip():
                raise NocaResponseTypeMismatchError(
                    f"HIL request {request_id!r} is {hil.request_kind.value} and requires non-blank message"
                )
            expected_response = {"answer": message}

        # Idempotent / conflicting duplicate checks before hitting NOCA
        if hil.orbi_dispatch_status == OrbiDispatchStatus.SUPERSEDED or hil.noca_status == NocaRequestStatus.SUPERSEDED:
            raise NocaAgentError(
                "stale_request",
                f"HIL request {request_id!r} has already been superseded",
                retryable=False,
            )

        if hil.dispatched_response is not None and hil.orbi_dispatch_status in {
            OrbiDispatchStatus.ANSWERED_CONFIRMED,
            OrbiDispatchStatus.CONSUMED_CONFIRMED,
        }:
            if hil.dispatched_response != expected_response:
                raise NocaResponseConflictError(
                    f"Conflicting duplicate response for {request_id!r}: "
                    f"already recorded {hil.dispatched_response!r}"
                )
            if hil.orbi_dispatch_status == OrbiDispatchStatus.CONSUMED_CONFIRMED:
                return hil, execution
            if resume_after_respond:
                self._client.resume_task(
                    sandbox.sandbox_name,
                    execution.noca_task_id,
                    cancel_event=cancel_event,
                )
                execution = self._store.update_execution_state(
                    execution.execution_id,
                    status=NocaExecutionStatus.RUNNING,
                    noca_reported_state=NocaTaskState.RUNNING.value,
                    last_polled_at=_utc_now(),
                    stale_runner_suspected=False,
                )
            return hil, execution

        # Record in-flight intent before external side effect
        self._store.update_hil_dispatch_state(
            execution.execution_id,
            request_id,
            orbi_dispatch_status=OrbiDispatchStatus.DISPATCH_IN_FLIGHT,
            dispatched_response=expected_response,
            idempotency_key=idempotency_key,
        )

        try:
            if decision is not None:
                self._client.respond_decision(
                    sandbox.sandbox_name,
                    execution.noca_task_id,
                    request_id,
                    decision,
                    cancel_event=cancel_event,
                )
            else:
                assert message is not None
                self._client.respond_message(
                    sandbox.sandbox_name,
                    execution.noca_task_id,
                    request_id,
                    message,
                    cancel_event=cancel_event,
                )
        except NocaTransportError as exc:
            # Ambiguous outcome (timeout / process disconnect mid-flight): NEVER blindly retry.
            self._store.update_hil_dispatch_state(
                execution.execution_id,
                request_id,
                orbi_dispatch_status=OrbiDispatchStatus.UNKNOWN_OUTCOME,
                dispatched_response=expected_response,
                idempotency_key=idempotency_key,
            )
            evidence = self.reconcile_ambiguous_dispatch(
                execution.execution_id,
                request_id,
                expected_response=expected_response,
                cancel_event=cancel_event,
            )
            if evidence.resolved_dispatch_status == OrbiDispatchStatus.CONSUMED_CONFIRMED:
                updated_hil = self._store.get_hil_request(execution.execution_id, request_id)
                assert updated_hil is not None
                return updated_hil, execution
            if evidence.resolved_dispatch_status == OrbiDispatchStatus.ANSWERED_CONFIRMED:
                if resume_after_respond:
                    self._client.resume_task(
                        sandbox.sandbox_name,
                        execution.noca_task_id,
                        cancel_event=cancel_event,
                    )
                    execution = self._store.update_execution_state(
                        execution.execution_id,
                        status=NocaExecutionStatus.RUNNING,
                        noca_reported_state=NocaTaskState.RUNNING.value,
                        last_polled_at=_utc_now(),
                        stale_runner_suspected=False,
                    )
                updated_hil = self._store.get_hil_request(execution.execution_id, request_id)
                assert updated_hil is not None
                return updated_hil, execution
            raise NocaAmbiguousDispatchError(
                f"Ambiguous NOCA respond outcome for {request_id!r} after transport error "
                f"({exc.code}); reconciled status={evidence.resolved_dispatch_status.value}",
                request_id=request_id,
            ) from exc

        # Positive evidence verification: never trust exit code 0 alone for durable dispatch proof
        evidence = self.reconcile_ambiguous_dispatch(
            execution.execution_id,
            request_id,
            expected_response=expected_response,
            cancel_event=cancel_event,
        )
        if evidence.resolved_dispatch_status not in {
            OrbiDispatchStatus.ANSWERED_CONFIRMED,
            OrbiDispatchStatus.CONSUMED_CONFIRMED,
        }:
            raise NocaAmbiguousDispatchError(
                f"NOCA respond exited 0 for {request_id!r} without positive persistence evidence "
                f"(status={evidence.noca_status.value}, resolved={evidence.resolved_dispatch_status.value})",
                request_id=request_id,
            )

        updated_hil = self._store.get_hil_request(execution.execution_id, request_id)
        assert updated_hil is not None

        if resume_after_respond and evidence.resolved_dispatch_status == OrbiDispatchStatus.ANSWERED_CONFIRMED:
            self._client.resume_task(
                sandbox.sandbox_name,
                execution.noca_task_id,
                cancel_event=cancel_event,
            )
            now = _utc_now()
            execution = self._store.update_execution_state(
                execution.execution_id,
                status=NocaExecutionStatus.RUNNING,
                noca_reported_state=NocaTaskState.RUNNING.value,
                last_event_at=now,
                last_polled_at=now,
                stale_runner_suspected=False,
            )

        return updated_hil, execution

    def reconcile_ambiguous_dispatch(
        self,
        execution_id: UUID,
        request_id: str,
        *,
        expected_response: dict[str, Any] | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaPositiveEvidence:
        """Resolve an uncertain HIL response via positive NOCA evidence (``feedback show`` + ``events``)."""
        self._require_enabled()
        execution, sandbox = self._load_execution_and_sandbox(execution_id)
        existing = self._store.get_hil_request(execution.execution_id, request_id)
        target_expected = expected_response
        if target_expected is None and existing is not None:
            target_expected = existing.dispatched_response

        try:
            evidence = self._client.verify_response_outcome(
                sandbox.sandbox_name,
                execution.noca_task_id,
                request_id,
                expected_response=target_expected,
                events_after=0,
                cancel_event=cancel_event,
            )
        except NocaTransportError as exc:
            raise NocaAmbiguousDispatchError(
                f"Unable to collect positive evidence for {request_id!r}: {exc}",
                request_id=request_id,
            ) from exc

        if existing is not None:
            self._store.update_hil_dispatch_state(
                execution.execution_id,
                request_id,
                orbi_dispatch_status=evidence.resolved_dispatch_status,
                noca_status=evidence.noca_status,
                dispatched_response=evidence.recorded_response or existing.dispatched_response,
                response_recorded_seq=evidence.response_recorded_seq,
                response_consumed_seq=evidence.request_consumed_seq,
                superseded_seq=evidence.request_superseded_seq,
            )
        return evidence

    # ------------------------------------------------------------------
    # HIL Expiry Preservation (ADR-015 §4 — NEVER auto-deny)
    # ------------------------------------------------------------------

    def handle_expired_hil_interaction(
        self,
        execution_id: UUID,
        request_id: str,
    ) -> tuple[NocaHilRecord, NocaExecutionRecord]:
        """Handle an expired Orbi HIL interaction WITHOUT sending ``--decision deny``.

        Preserves the paused NOCA task in ``AWAITING_FEEDBACK`` and escalates the HIL
        record to ``EXPIRED_ESCALATED``.
        """
        execution = self._store.get_execution(execution_id)
        if execution is None:
            raise NocaNotFoundError(f"NOCA execution {execution_id} not found")
        hil = self._store.get_hil_request(execution.execution_id, request_id)
        if hil is None:
            raise NocaNotFoundError(
                f"HIL request {request_id!r} for execution {execution_id} not found"
            )
        updated_hil = self._store.update_hil_dispatch_state(
            execution.execution_id,
            request_id,
            orbi_dispatch_status=OrbiDispatchStatus.EXPIRED_ESCALATED,
        )
        if not execution.status.is_terminal and execution.status != NocaExecutionStatus.AWAITING_FEEDBACK:
            execution = self._store.update_execution_state(
                execution.execution_id,
                status=NocaExecutionStatus.AWAITING_FEEDBACK,
            )
        return updated_hil, execution

    # ------------------------------------------------------------------
    # Crash Recovery & Interrupted Reconciliation Foundation (ADR-015 §5)
    # ------------------------------------------------------------------

    def reconcile_interrupted_or_stale(
        self,
        execution_id: UUID,
        *,
        authorization_ref: str,
        probe_resume: bool = False,
        now: datetime | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaPollOutcome:
        """Inspect an interrupted/stale execution, preserving at-rest pending HIL interactions.

        - If the NOCA task is cleanly resting in ``awaiting_feedback``, pending HIL requests
          are preserved untouched (never auto-cancelled).
        - If ``interrupted`` or ``stale_runner_suspected`` and ``probe_resume=True``, invokes
          ``noca task start <sandbox> --task-id <id>`` (without ``--query``) so NOCA's
          ``Store.runner()`` transitions the dead owner and creates any ``recovery-<uuid>``
          prompt, then re-polls and surfaces ``RECOVERY_REQUIRED`` for fresh human approval.
        """
        self._require_enabled()
        _require_authorization(authorization_ref, action="reconcile_interrupted_or_stale")
        outcome = self.poll_execution(execution_id, now=now, cancel_event=cancel_event)

        # Clean at-rest awaiting_feedback: preserve pending HIL requests without cancelling!
        if outcome.status.state == NocaTaskState.AWAITING_FEEDBACK and outcome.pending_hil_records:
            return outcome

        needs_recovery_probe = (
            outcome.status.state == NocaTaskState.INTERRUPTED
            or outcome.stale_assessment.stale_suspected
        )
        if needs_recovery_probe and probe_resume and not outcome.status.state.is_terminal:
            _, sandbox = self._load_execution_and_sandbox(execution_id)
            self._client.resume_task(
                sandbox.sandbox_name,
                outcome.execution.noca_task_id,
                cancel_event=cancel_event,
            )
            outcome = self.poll_execution(execution_id, now=now, cancel_event=cancel_event)
        return outcome

    # ------------------------------------------------------------------
    # Three-Tier Kill-Switch Verification (ADR-015 §1)
    # ------------------------------------------------------------------

    def request_kill_switch_stop(
        self,
        execution_id: UUID,
        *,
        authorization_ref: str,
        vm_name_for_controller_check: str | None = None,
        independent_host_halt_proof: dict[str, Any] | None = None,
        cancel_event: threading.Event | None = None,
    ) -> NocaKillSwitchReport:
        """Execute and verify the three-tier kill-switch without conflating stop with isolation.

        Tier 1: ``NOCA_TASK_STOP_CONFIRMED`` — ``noca task stop`` + verified ``status == stopped``.
        Tier 2: ``CONTROLLER_ACTIVITY_DRAINED`` — verified target controller bundle ``stopped``.
        Tier 3: ``DESKTOP_INPUT_HALT_VERIFIED`` — Tier 2 PLUS independent host-side isolation proof.
        """
        self._require_enabled()
        auth_ref = _require_authorization(authorization_ref, action="request_kill_switch_stop")
        execution, sandbox = self._load_execution_and_sandbox(execution_id)

        if (
            independent_host_halt_proof is not None
            and vm_name_for_controller_check is None
            and execution.kill_switch_state.rank < KillSwitchTier.CONTROLLER_ACTIVITY_DRAINED.rank
        ):
            raise NocaKillSwitchInvariantError(
                "Cannot claim DESKTOP_INPUT_HALT_VERIFIED without CONTROLLER_ACTIVITY_DRAINED "
                "verification (ADR-015 §1)"
            )

        if execution.kill_switch_state == KillSwitchTier.NONE:
            execution = self._store.update_kill_switch_state(
                execution.execution_id,
                tier=KillSwitchTier.STOP_REQUESTED,
                evidence={"stop_requested_by": auth_ref, "stop_requested_at": _utc_now().isoformat()},
            )

        # Tier 1: Stop NOCA task and positively confirm persisted state == stopped
        if execution.kill_switch_state.rank < KillSwitchTier.NOCA_TASK_STOP_CONFIRMED.rank:
            self._client.stop_task(
                sandbox.sandbox_name,
                execution.noca_task_id,
                cancel_event=cancel_event,
            )
            post_status = self._client.get_task_status(
                sandbox.sandbox_name,
                execution.noca_task_id,
                cancel_event=cancel_event,
            )
            if post_status.state != NocaTaskState.STOPPED:
                raise NocaKillSwitchInvariantError(
                    f"noca task stop exited 0 but persisted task state is {post_status.state.value!r}, "
                    "not 'stopped'"
                )
            now = _utc_now()
            self._store.update_execution_state(
                execution.execution_id,
                status=NocaExecutionStatus.STOPPED,
                noca_reported_state=post_status.state.value,
                noca_revision=post_status.revision,
                last_polled_at=now,
                stale_runner_suspected=False,
                completed_at=now,
            )
            execution = self._store.update_kill_switch_state(
                execution.execution_id,
                tier=KillSwitchTier.NOCA_TASK_STOP_CONFIRMED,
                evidence={
                    "noca_stop_confirmed": True,
                    "noca_stopped_revision": post_status.revision,
                    "noca_stop_confirmed_at": now.isoformat(),
                },
            )

        # Tier 2: Independent controller drain / stopped verification
        if vm_name_for_controller_check is not None:
            svc_status = self._client.get_vm_services_status(
                vm_name_for_controller_check,
                cancel_event=cancel_event,
            )
            if svc_status.is_confirmed_stopped:
                execution = self._store.update_kill_switch_state(
                    execution.execution_id,
                    tier=KillSwitchTier.CONTROLLER_ACTIVITY_DRAINED,
                    evidence={
                        "controller_drained_verified": True,
                        "controller_vm": vm_name_for_controller_check,
                        "controller_state": svc_status.state,
                        "controller_checked_at": _utc_now().isoformat(),
                    },
                )
            else:
                return NocaKillSwitchReport(
                    execution_id=execution.execution_id,
                    tier=execution.kill_switch_state,
                    desktop_isolation_verified=False,
                    evidence={
                        **execution.kill_switch_evidence,
                        "controller_state": svc_status.state,
                        "controller_diagnostic": svc_status.diagnostic,
                    },
                    warning=(
                        f"NOCA task stopped, but target controller state is {svc_status.state!r}; "
                        "desktop input isolation is NOT verified."
                    ),
                )

        # Tier 3: Independent host-side desktop isolation proof (requires Tier 2 first)
        if independent_host_halt_proof is not None:
            verified_flag = bool(independent_host_halt_proof.get("verified") is True)
            proof_source = str(independent_host_halt_proof.get("source") or "").strip()
            if not verified_flag or not proof_source:
                raise NocaKillSwitchInvariantError(
                    "independent_host_halt_proof must include verified=True and non-empty source"
                )
            execution = self._store.update_kill_switch_state(
                execution.execution_id,
                tier=KillSwitchTier.DESKTOP_INPUT_HALT_VERIFIED,
                evidence={
                    "independent_host_halt_verified": True,
                    "host_halt_proof_source": proof_source,
                    "host_halt_proof": dict(independent_host_halt_proof),
                    "desktop_halt_verified_at": _utc_now().isoformat(),
                },
            )

        isolated = execution.kill_switch_state == KillSwitchTier.DESKTOP_INPUT_HALT_VERIFIED
        warning = (
            None
            if isolated
            else (
                f"Kill-switch reached {execution.kill_switch_state.value}; "
                "desktop input isolation is NOT verified without independent controller drain "
                "and host-side halt evidence (ADR-015 §1)."
            )
        )
        return NocaKillSwitchReport(
            execution_id=execution.execution_id,
            tier=execution.kill_switch_state,
            desktop_isolation_verified=isolated,
            evidence=execution.kill_switch_evidence,
            warning=warning,
        )
