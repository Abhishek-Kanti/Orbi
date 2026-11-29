"""MOD-10 M6.5 Stage 3: Durable post-turn memory extraction worker, outbox drain, and privacy lifecycle.

Architecture & invariants:
- Consumes ``MEMORY_EXTRACTION_REQUESTED`` events emitted atomically inside MOD-03's
  ``complete_task_turn`` transaction (zero crash window, zero interference with MOD-18 DeliveryService).
- Revalidates task completion, tenant, authenticated user, membership, and execution binding both
  at outbox-drain time and before job execution.
- Extracts strictly from the authenticated user's single-turn utterance (never tool outputs,
  assistant responses, or another user's messages).
- Enforces the full MOD-10 pipeline:
  snapshot validation -> Tier-1 filter -> Tier-A safety -> extractor -> Tier-B sensitivity ->
  EntityResolver -> MemoryResolutionEngine (always ``TrustTier.USER_INFERRED``,
  ``VisibilityScope.PRIVATE_USER``, ``allow_auto_supersede=False``).
- Enforces snapshot TTL measured from original job creation (never reset on retry), reclaims stale
  ``PROCESSING`` leases, and atomically scrubs ``turn_snapshot = NULL`` on ALL terminal paths
  (``COMPLETED``, ``SKIPPED``, ``EXPIRED``, and ``DEAD_LETTERED``).
- Emits strictly redacted operational logs and MOD-15 audit events (zero conversation plaintext).
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod03_tasks import OutboxEventType, TaskManager, TaskRecord, TaskStatus
from orbi.modules.mod09_authz import format_ref
from orbi.modules.mod10_memory.entity_resolver import EntityResolver
from orbi.modules.mod10_memory.errors import (
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
)
from orbi.modules.mod10_memory.extraction import (
    MemoryExtractorPort,
    evaluate_tier1_skip_filter,
)
from orbi.modules.mod10_memory.models import (
    ExtractedCandidateDraft,
    ExtractionJobStatus,
    ExtractionReconcileSummary,
    ExtractionStatus,
    ExtractionTurnInput,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    MemoryAuthContext,
    MemoryCandidateInput,
    MemoryExtractionJobRecord,
    ResolutionOutcome,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod10_memory.resolution import MemoryResolutionEngine
from orbi.modules.mod10_memory.sensitivity import (
    assess_memory_sensitivity,
    prepare_bounded_extraction_snapshot,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod10_memory")

_EXTRACTION_OUTBOX_CONSUMER = "mod10_memory_extraction"

_JOB_COLUMNS = """
    job_id,
    tenant_id,
    task_id,
    execution_id,
    owner_user_id,
    owner_principal,
    status,
    turn_snapshot,
    snapshot_expires_at,
    snapshot_scrubbed_at,
    attempt_count,
    max_attempts,
    next_attempt_at,
    claimed_by_worker_id,
    locked_until,
    last_error_code,
    last_error,
    candidates_extracted,
    committed_count,
    clarification_count,
    skipped_sensitive_count,
    completed_at,
    created_at,
    updated_at
"""


def _row_to_job(row: Mapping[str, Any]) -> MemoryExtractionJobRecord:
    return MemoryExtractionJobRecord(
        job_id=row["job_id"],
        tenant_id=row["tenant_id"],
        task_id=row["task_id"],
        execution_id=row["execution_id"],
        owner_user_id=row["owner_user_id"],
        owner_principal=str(row["owner_principal"]),
        status=ExtractionJobStatus(str(row["status"])),
        turn_snapshot=row["turn_snapshot"],
        snapshot_expires_at=row["snapshot_expires_at"],
        snapshot_scrubbed_at=row["snapshot_scrubbed_at"],
        attempt_count=int(row["attempt_count"]),
        max_attempts=int(row["max_attempts"]),
        next_attempt_at=row["next_attempt_at"],
        claimed_by_worker_id=row["claimed_by_worker_id"],
        locked_until=row["locked_until"],
        last_error_code=row["last_error_code"],
        last_error=row["last_error"],
        candidates_extracted=int(row["candidates_extracted"]),
        committed_count=int(row["committed_count"]),
        clarification_count=int(row["clarification_count"]),
        skipped_sensitive_count=int(row["skipped_sensitive_count"]),
        completed_at=row["completed_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _extract_authenticated_user_utterance(task: TaskRecord) -> str:
    """Extract ONLY the authenticated user's single-turn utterance from ``task.input_payload``.

    Never reads ``task.result_payload``, tool outputs, assistant responses, or external payloads.
    """
    payload = task.input_payload
    if not isinstance(payload, Mapping):
        return ""
    for key in ("goal", "user_message"):
        val = payload.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return ""


class MemoryExtractionWorker:
    """Durable PostgreSQL-backed MOD-10 post-turn memory extraction worker."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        task_manager: TaskManager,
        extractor: MemoryExtractorPort,
        entity_resolver: EntityResolver,
        resolution_engine: MemoryResolutionEngine,
        audit_service: AuditService,
        max_snapshot_chars: int = 4000,
        snapshot_ttl_seconds: int = 3600,
        max_attempts: int = 3,
        lease_ttl_seconds: float = 30.0,
        retry_base_delay_seconds: float = 5.0,
        retry_max_delay_seconds: float = 300.0,
        terminal_retention_days: int = 30,
        sensitive_policy: str = "skip",
    ) -> None:
        if not (64 <= max_snapshot_chars <= 4000):
            raise ValueError("max_snapshot_chars must be between 64 and 4000")
        if not (60 <= snapshot_ttl_seconds <= 86400):
            raise ValueError("snapshot_ttl_seconds must be between 60 and 86400")
        if max_attempts < 1 or max_attempts > 5:
            raise ValueError("max_attempts must be between 1 and 5")
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")
        if sensitive_policy != "skip":
            raise ValueError(
                f"Unsupported memory_extraction_sensitive_policy={sensitive_policy!r}; expected 'skip'"
            )
        self._pools = pools
        self._task_manager = task_manager
        self._extractor = extractor
        self._entity_resolver = entity_resolver
        self._resolution_engine = resolution_engine
        self._audit_service = audit_service
        self._max_snapshot_chars = int(max_snapshot_chars)
        self._snapshot_ttl_seconds = int(snapshot_ttl_seconds)
        self._max_attempts = int(max_attempts)
        self._lease_ttl_seconds = float(lease_ttl_seconds)
        self._retry_base_delay_seconds = float(retry_base_delay_seconds)
        self._retry_max_delay_seconds = float(retry_max_delay_seconds)
        self._terminal_retention_days = int(terminal_retention_days)
        self._sensitive_policy = sensitive_policy

    # ------------------------------------------------------------------
    # Public inspection helpers
    # ------------------------------------------------------------------

    def get_job(self, *, tenant_id: UUID, job_id: UUID) -> MemoryExtractionJobRecord | None:
        """Load one extraction job scoped strictly to ``tenant_id``."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_JOB_COLUMNS}
                FROM orbi_memory.memory_extraction_jobs
                WHERE tenant_id = %s AND job_id = %s
                """,
                (tenant_id, job_id),
            ).fetchone()
            return _row_to_job(row) if row is not None else None

    def get_job_for_task(
        self,
        *,
        tenant_id: UUID,
        task_id: UUID,
        execution_id: UUID,
    ) -> MemoryExtractionJobRecord | None:
        """Load the idempotent extraction job for ``(tenant_id, task_id, execution_id)``."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_JOB_COLUMNS}
                FROM orbi_memory.memory_extraction_jobs
                WHERE tenant_id = %s AND task_id = %s AND execution_id = %s
                """,
                (tenant_id, task_id, execution_id),
            ).fetchone()
            return _row_to_job(row) if row is not None else None

    # ------------------------------------------------------------------
    # Top-level bounded reconciliation pass
    # ------------------------------------------------------------------

    def reconcile_once(
        self,
        *,
        worker_id: str,
        batch_size: int = 5,
        correlation_id: UUID | None = None,
    ) -> ExtractionReconcileSummary:
        """Run one bounded pass: TTL/lease recovery -> outbox drain -> job execution -> pruning."""
        if not worker_id or not worker_id.strip():
            raise ValueError("worker_id must be non-empty")
        if batch_size < 1 or batch_size > 50:
            raise ValueError("batch_size must be between 1 and 50")

        corr_id = correlation_id or uuid4()

        # Phase A: Enforce snapshot TTL expiry (including stuck PROCESSING leases) & reclaim stale leases.
        expired_count, reclaimed_count, lease_dlq_count = self.expire_overdue_and_reclaim_stale(
            correlation_id=corr_id,
        )

        # Phase B: Drain MEMORY_EXTRACTION_REQUESTED outbox rows into idempotent durable jobs.
        outbox_drained, jobs_created, jobs_skipped_enqueue = self.drain_outbox_to_jobs(
            worker_id=worker_id,
            batch_size=batch_size,
            correlation_id=corr_id,
        )

        # Phase C: Claim and execute due PENDING/stale jobs via PostgreSQL SKIP LOCKED.
        proc = self.process_due_jobs(
            worker_id=worker_id,
            batch_size=batch_size,
            correlation_id=corr_id,
        )

        # Phase D: Prune aged scrubbed terminal metadata rows beyond retention window.
        pruned = self.prune_aged_terminal_jobs(batch_size=50)

        return ExtractionReconcileSummary(
            outbox_drained=outbox_drained,
            jobs_created=jobs_created,
            jobs_skipped_at_enqueue=jobs_skipped_enqueue,
            jobs_claimed=proc["claimed"],
            jobs_completed=proc["completed"],
            jobs_skipped=proc["skipped"],
            jobs_retried=proc["retried"],
            jobs_expired=expired_count + proc["expired"],
            jobs_dead_lettered=lease_dlq_count + proc["dead_lettered"],
            stale_leases_reclaimed=reclaimed_count,
            terminal_rows_pruned=pruned,
            candidates_committed=proc["committed"],
            candidates_clarification=proc["clarification"],
            candidates_skipped_sensitive=proc["skipped_sensitive"],
        )

    # ------------------------------------------------------------------
    # Phase A: Snapshot TTL enforcement & stale PROCESSING lease recovery
    # ------------------------------------------------------------------

    def expire_overdue_and_reclaim_stale(
        self,
        *,
        correlation_id: UUID | None = None,
    ) -> tuple[int, int, int]:
        """Scrub expired snapshots (PENDING or PROCESSING) and reclaim stale PROCESSING leases.

        Returns ``(expired_count, reclaimed_to_pending_count, dead_lettered_from_stale_count)``.
        """
        corr_id = correlation_id or uuid4()
        expired_rows: list[Mapping[str, Any]] = []
        dlq_rows: list[Mapping[str, Any]] = []
        reclaimed_rows: list[Mapping[str, Any]] = []

        with self._pools.memory_connection() as conn:
            # 1. Force EXPIRED + atomic turn_snapshot = NULL for any non-terminal job past TTL
            #    (including crashed/expired PROCESSING leases so snapshots can never linger).
            expired_rows = conn.execute(
                """
                UPDATE orbi_memory.memory_extraction_jobs
                SET status = 'EXPIRED',
                    turn_snapshot = NULL,
                    snapshot_scrubbed_at = COALESCE(snapshot_scrubbed_at, now()),
                    claimed_by_worker_id = NULL,
                    locked_until = NULL,
                    last_error_code = 'SNAPSHOT_TTL_EXPIRED',
                    last_error = 'Temporary turn snapshot expired before extraction completed',
                    completed_at = COALESCE(completed_at, now()),
                    updated_at = now()
                WHERE status IN ('PENDING', 'PROCESSING')
                  AND snapshot_expires_at IS NOT NULL
                  AND snapshot_expires_at <= now()
                RETURNING job_id, tenant_id, task_id, owner_principal
                """
            ).fetchall()

            # 2. Stale PROCESSING leases that have exhausted max_attempts -> DEAD_LETTERED + scrub.
            dlq_rows = conn.execute(
                """
                UPDATE orbi_memory.memory_extraction_jobs
                SET status = 'DEAD_LETTERED',
                    turn_snapshot = NULL,
                    snapshot_scrubbed_at = COALESCE(snapshot_scrubbed_at, now()),
                    claimed_by_worker_id = NULL,
                    locked_until = NULL,
                    last_error_code = 'LEASE_EXPIRED_MAX_ATTEMPTS',
                    last_error = 'Worker lease expired after reaching max_attempts',
                    completed_at = COALESCE(completed_at, now()),
                    updated_at = now()
                WHERE status = 'PROCESSING'
                  AND locked_until IS NOT NULL
                  AND locked_until <= now()
                  AND attempt_count >= max_attempts
                RETURNING job_id, tenant_id, task_id, owner_principal, attempt_count
                """
            ).fetchall()

            # 3. Stale PROCESSING leases still within TTL and attempt budget -> release to PENDING
            #    WITHOUT modifying snapshot_expires_at!
            reclaimed_rows = conn.execute(
                """
                UPDATE orbi_memory.memory_extraction_jobs
                SET status = 'PENDING',
                    claimed_by_worker_id = NULL,
                    locked_until = NULL,
                    next_attempt_at = now(),
                    last_error_code = 'WORKER_LEASE_EXPIRED',
                    last_error = 'Released stale worker lease for retry',
                    updated_at = now()
                WHERE status = 'PROCESSING'
                  AND locked_until IS NOT NULL
                  AND locked_until <= now()
                  AND attempt_count < max_attempts
                  AND (snapshot_expires_at IS NULL OR snapshot_expires_at > now())
                RETURNING job_id, tenant_id, task_id, owner_principal, attempt_count
                """
            ).fetchall()

            for row in expired_rows:
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=row["tenant_id"],
                    task_id=row["task_id"],
                    event_type="memory.extraction.expired",
                    actor="system:memory_extraction_worker",
                    outcome=AuditOutcome.INFO,
                    details={
                        "job_id": str(row["job_id"]),
                        "reason": "SNAPSHOT_TTL_EXPIRED",
                        "snapshot_scrubbed": True,
                    },
                    conn=conn,
                )
            for row in dlq_rows:
                self._audit_service.record_event(
                    correlation_id=corr_id,
                    tenant_id=row["tenant_id"],
                    task_id=row["task_id"],
                    event_type="memory.extraction.dead_lettered",
                    actor="system:memory_extraction_worker",
                    outcome=AuditOutcome.FAILURE,
                    details={
                        "job_id": str(row["job_id"]),
                        "attempt_count": int(row["attempt_count"]),
                        "error_code": "LEASE_EXPIRED_MAX_ATTEMPTS",
                        "snapshot_scrubbed": True,
                    },
                    conn=conn,
                )

        if expired_rows or dlq_rows or reclaimed_rows:
            log_event(
                _LOGGER,
                logging.INFO,
                "memory.extraction.reclaim",
                "Enforced extraction snapshot TTL and reclaimed stale leases",
                module="MOD-10",
                correlation_id=corr_id,
                metadata={
                    "expired": len(expired_rows),
                    "reclaimed": len(reclaimed_rows),
                    "dead_lettered": len(dlq_rows),
                },
            )
        return len(expired_rows), len(reclaimed_rows), len(dlq_rows)

    # ------------------------------------------------------------------
    # Phase B: Drain MEMORY_EXTRACTION_REQUESTED outbox -> durable jobs
    # ------------------------------------------------------------------

    def drain_outbox_to_jobs(
        self,
        *,
        worker_id: str,
        batch_size: int = 5,
        correlation_id: UUID | None = None,
    ) -> tuple[int, int, int]:
        """Claim due ``MEMORY_EXTRACTION_REQUESTED`` outbox rows and create idempotent jobs.

        Returns ``(outbox_drained, jobs_created, jobs_skipped_at_enqueue)``.
        """
        corr_id = correlation_id or uuid4()
        drained = 0
        created = 0
        skipped_enqueue = 0

        for _ in range(batch_size):
            event = self._task_manager.claim_next_delivery_event(
                consumer_name=_EXTRACTION_OUTBOX_CONSUMER,
                worker_id=worker_id,
                event_types=(OutboxEventType.MEMORY_EXTRACTION_REQUESTED,),
                lease_ttl_seconds=self._lease_ttl_seconds,
            )
            if event is None:
                break

            drained += 1
            task = self._task_manager.get_task(event.task_id)
            valid, invalid_reason = self._validate_task_binding_for_outbox(task=task, event=event)
            if not valid or task is None:
                log_event(
                    _LOGGER,
                    logging.WARNING,
                    "memory.extraction.outbox_rejected",
                    f"Skipping extraction outbox event due to binding/status check ({invalid_reason})",
                    module="MOD-10",
                    task_id=event.task_id,
                    correlation_id=corr_id,
                    metadata={"event_id": str(event.event_id), "reason": invalid_reason},
                )
                self._task_manager.ack_delivery_event(
                    consumer_name=_EXTRACTION_OUTBOX_CONSUMER,
                    event_id=event.event_id,
                    worker_id=worker_id,
                )
                continue

            # Extract strictly the authenticated user's utterance and run Tier-1 / Tier-A / Tier-B pre-checks
            # BEFORE persisting any snapshot or invoking any extractor.
            raw_utterance = _extract_authenticated_user_utterance(task)
            tier1 = evaluate_tier1_skip_filter(raw_utterance)
            prep = prepare_bounded_extraction_snapshot(
                raw_utterance,
                max_chars=self._max_snapshot_chars,
            )
            tier_b_precheck = (
                assess_memory_sensitivity(
                    prep.snapshot_text,
                    llm_flagged_sensitive=False,
                    sensitive_policy=self._sensitive_policy,
                )
                if prep.snapshot_text is not None
                else None
            )

            job_id = uuid4()
            now_utc = datetime.now(timezone.utc)
            if (
                tier1.should_skip
                or prep.snapshot_text is None
                or (tier_b_precheck is not None and tier_b_precheck.is_tier_b_sensitive)
            ):
                if tier1.should_skip:
                    skip_reason = tier1.reason
                    skipped_sens = 0
                elif prep.snapshot_text is None:
                    skip_reason = prep.skip_reason or "EMPTY_SNAPSHOT"
                    skipped_sens = 1 if prep.assessment.has_tier_a_secret else 0
                else:
                    skip_reason = "TIER_B_SENSITIVE_SKIPPED"
                    skipped_sens = 1
                inserted = self._insert_job_idempotent(
                    job_id=job_id,
                    tenant_id=task.tenant_id,
                    task_id=task.task_id,
                    execution_id=task.execution_id,
                    owner_user_id=task.owner_user_id,
                    owner_principal=task.owner_principal,
                    status=ExtractionJobStatus.SKIPPED,
                    turn_snapshot=None,
                    snapshot_expires_at=None,
                    snapshot_scrubbed_at=now_utc,
                    last_error_code=skip_reason,
                    last_error="Skipped prior to snapshot persistence",
                    skipped_sensitive_count=skipped_sens,
                    completed_at=now_utc,
                    created_at=now_utc,
                    correlation_id=corr_id,
                )
                if inserted:
                    skipped_enqueue += 1
            else:
                expires_at = now_utc + timedelta(seconds=self._snapshot_ttl_seconds)
                inserted = self._insert_job_idempotent(
                    job_id=job_id,
                    tenant_id=task.tenant_id,
                    task_id=task.task_id,
                    execution_id=task.execution_id,
                    owner_user_id=task.owner_user_id,
                    owner_principal=task.owner_principal,
                    status=ExtractionJobStatus.PENDING,
                    turn_snapshot=prep.snapshot_text,
                    snapshot_expires_at=expires_at,
                    snapshot_scrubbed_at=None,
                    last_error_code=None,
                    last_error=None,
                    skipped_sensitive_count=0,
                    completed_at=None,
                    created_at=now_utc,
                    correlation_id=corr_id,
                )
                if inserted:
                    created += 1

            self._task_manager.ack_delivery_event(
                consumer_name=_EXTRACTION_OUTBOX_CONSUMER,
                event_id=event.event_id,
                worker_id=worker_id,
            )

        return drained, created, skipped_enqueue

    def _validate_task_binding_for_outbox(
        self,
        *,
        task: TaskRecord | None,
        event: Any,
    ) -> tuple[bool, str]:
        if task is None:
            return False, "TASK_NOT_FOUND"
        if task.status != TaskStatus.COMPLETED:
            return False, f"TASK_STATUS_{task.status.value}"
        if task.tenant_id != event.tenant_id:
            return False, "TENANT_MISMATCH"
        if task.execution_id != event.execution_id:
            return False, "EXECUTION_MISMATCH"
        expected_principal = format_ref("user", task.owner_user_id)
        if task.owner_principal != expected_principal:
            return False, "OWNER_PRINCIPAL_MISMATCH"
        payload = event.payload if isinstance(event.payload, Mapping) else {}
        if payload.get("owner_user_id") and str(payload["owner_user_id"]) != str(task.owner_user_id):
            return False, "OUTBOX_OWNER_MISMATCH"
        if payload.get("tenant_id") and str(payload["tenant_id"]) != str(task.tenant_id):
            return False, "OUTBOX_TENANT_MISMATCH"
        if not self._is_tenant_member(tenant_id=task.tenant_id, user_id=task.owner_user_id):
            return False, "OWNER_NOT_TENANT_MEMBER"
        return True, "OK"

    def _is_tenant_member(self, *, tenant_id: UUID, user_id: UUID) -> bool:
        with self._pools.app_connection() as conn:
            row = conn.execute(
                """
                SELECT 1
                FROM orbi_app.tenant_memberships
                WHERE tenant_id = %s AND user_id = %s
                """,
                (tenant_id, user_id),
            ).fetchone()
            return row is not None

    def _insert_job_idempotent(
        self,
        *,
        job_id: UUID,
        tenant_id: UUID,
        task_id: UUID,
        execution_id: UUID,
        owner_user_id: UUID,
        owner_principal: str,
        status: ExtractionJobStatus,
        turn_snapshot: str | None,
        snapshot_expires_at: datetime | None,
        snapshot_scrubbed_at: datetime | None,
        last_error_code: str | None,
        last_error: str | None,
        skipped_sensitive_count: int = 0,
        completed_at: datetime | None,
        created_at: datetime,
        correlation_id: UUID,
    ) -> bool:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                INSERT INTO orbi_memory.memory_extraction_jobs (
                    job_id,
                    tenant_id,
                    task_id,
                    execution_id,
                    owner_user_id,
                    owner_principal,
                    status,
                    turn_snapshot,
                    snapshot_expires_at,
                    snapshot_scrubbed_at,
                    max_attempts,
                    last_error_code,
                    last_error,
                    skipped_sensitive_count,
                    completed_at,
                    created_at,
                    updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, task_id, execution_id) DO NOTHING
                RETURNING job_id
                """,
                (
                    job_id,
                    tenant_id,
                    task_id,
                    execution_id,
                    owner_user_id,
                    owner_principal,
                    status.value,
                    turn_snapshot,
                    snapshot_expires_at,
                    snapshot_scrubbed_at,
                    self._max_attempts,
                    last_error_code,
                    last_error,
                    int(skipped_sensitive_count),
                    completed_at,
                    created_at,
                    created_at,
                ),
            ).fetchone()
            if row is not None:
                self._audit_service.record_event(
                    correlation_id=correlation_id,
                    tenant_id=tenant_id,
                    task_id=task_id,
                    event_type=(
                        "memory.extraction.job_skipped"
                        if status == ExtractionJobStatus.SKIPPED
                        else "memory.extraction.job_enqueued"
                    ),
                    actor="system:memory_extraction_worker",
                    outcome=AuditOutcome.INFO,
                    details={
                        "job_id": str(job_id),
                        "execution_id": str(execution_id),
                        "status": status.value,
                        "reason": last_error_code,
                    },
                    conn=conn,
                )
                return True
            return False

    # ------------------------------------------------------------------
    # Phase C: Claim & process due jobs (SKIP LOCKED + full MOD-10 pipeline)
    # ------------------------------------------------------------------

    def claim_next_due_job(
        self,
        *,
        worker_id: str,
        lease_ttl_seconds: float | None = None,
        exclude_job_ids: Sequence[UUID] = (),
    ) -> MemoryExtractionJobRecord | None:
        """Atomically claim one due extraction job via PostgreSQL ``FOR UPDATE SKIP LOCKED``.

        Never alters ``snapshot_expires_at``. Any IDs passed in ``exclude_job_ids`` are excluded
        at query time so a single batch pass never claims the same retried job twice.
        """
        ttl = self._lease_ttl_seconds if lease_ttl_seconds is None else float(lease_ttl_seconds)
        excluded = list(dict.fromkeys(exclude_job_ids))
        with self._pools.memory_connection() as conn:
            if excluded:
                candidate = conn.execute(
                    """
                    SELECT job_id
                    FROM orbi_memory.memory_extraction_jobs
                    WHERE (
                        (status = 'PENDING' AND next_attempt_at <= now())
                        OR (
                            status = 'PROCESSING'
                            AND locked_until IS NOT NULL
                            AND locked_until <= now()
                        )
                    )
                      AND attempt_count < max_attempts
                      AND (snapshot_expires_at IS NULL OR snapshot_expires_at > now())
                      AND NOT (job_id = ANY(%s))
                    ORDER BY created_at ASC
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """,
                    (excluded,),
                ).fetchone()
            else:
                candidate = conn.execute(
                    """
                    SELECT job_id
                    FROM orbi_memory.memory_extraction_jobs
                    WHERE (
                        (status = 'PENDING' AND next_attempt_at <= now())
                        OR (
                            status = 'PROCESSING'
                            AND locked_until IS NOT NULL
                            AND locked_until <= now()
                        )
                    )
                      AND attempt_count < max_attempts
                      AND (snapshot_expires_at IS NULL OR snapshot_expires_at > now())
                    ORDER BY created_at ASC
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """
                ).fetchone()
            if candidate is None:
                return None

            row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_extraction_jobs
                SET status = 'PROCESSING',
                    attempt_count = attempt_count + 1,
                    claimed_by_worker_id = %s,
                    locked_until = now() + (%s::double precision * interval '1 second'),
                    updated_at = now()
                WHERE job_id = %s
                RETURNING {_JOB_COLUMNS}
                """,
                (worker_id, ttl, candidate["job_id"]),
            ).fetchone()
            assert row is not None
            return _row_to_job(row)

    def process_due_jobs(
        self,
        *,
        worker_id: str,
        batch_size: int = 5,
        correlation_id: UUID | None = None,
    ) -> dict[str, int]:
        """Claim and execute up to ``batch_size`` due extraction jobs."""
        corr_id = correlation_id or uuid4()
        counts = {
            "claimed": 0,
            "completed": 0,
            "skipped": 0,
            "retried": 0,
            "expired": 0,
            "dead_lettered": 0,
            "committed": 0,
            "clarification": 0,
            "skipped_sensitive": 0,
        }
        seen_jobs: list[UUID] = []
        for _ in range(batch_size):
            job = self.claim_next_due_job(
                worker_id=worker_id,
                exclude_job_ids=seen_jobs,
            )
            if job is None:
                break
            seen_jobs.append(job.job_id)
            counts["claimed"] += 1
            outcome = self._execute_claimed_job(job=job, worker_id=worker_id, correlation_id=corr_id)
            counts[outcome["bucket"]] += 1
            counts["committed"] += outcome["committed"]
            counts["clarification"] += outcome["clarification"]
            counts["skipped_sensitive"] += outcome["skipped_sensitive"]
        return counts

    def _execute_claimed_job(
        self,
        *,
        job: MemoryExtractionJobRecord,
        worker_id: str,
        correlation_id: UUID,
    ) -> dict[str, Any]:
        now_utc = datetime.now(timezone.utc)

        # 1. Enforce snapshot TTL before doing any work.
        if job.snapshot_expires_at is not None and job.snapshot_expires_at <= now_utc:
            self._finalize_terminal_job(
                job=job,
                worker_id=worker_id,
                status=ExtractionJobStatus.EXPIRED,
                error_code="SNAPSHOT_TTL_EXPIRED",
                error_detail="Snapshot expired before worker execution",
                correlation_id=correlation_id,
            )
            return {"bucket": "expired", "committed": 0, "clarification": 0, "skipped_sensitive": 0}

        # 2. Revalidate task completion, tenant, authenticated user, membership, and execution binding.
        task = self._task_manager.get_task(job.task_id)
        if (
            task is None
            or task.status != TaskStatus.COMPLETED
            or task.tenant_id != job.tenant_id
            or task.execution_id != job.execution_id
            or task.owner_user_id != job.owner_user_id
            or task.owner_principal != format_ref("user", job.owner_user_id)
            or task.owner_principal != job.owner_principal
            or not self._is_tenant_member(tenant_id=job.tenant_id, user_id=job.owner_user_id)
        ):
            self._finalize_terminal_job(
                job=job,
                worker_id=worker_id,
                status=ExtractionJobStatus.SKIPPED,
                error_code="TASK_BINDING_REVALIDATION_FAILED",
                error_detail="Task completion, tenant, user, or execution binding no longer valid",
                correlation_id=correlation_id,
            )
            return {"bucket": "skipped", "committed": 0, "clarification": 0, "skipped_sensitive": 0}

        # 3. Pipeline steps 1-5:
        #    snapshot validation -> Tier-1 filter -> Tier-A scrub -> deterministic Tier-B skip
        #    (Tier-B sensitive turns NEVER reach the external model extractor).
        raw_snapshot = job.turn_snapshot or ""
        if not raw_snapshot.strip() or len(raw_snapshot) > self._max_snapshot_chars:
            self._finalize_terminal_job(
                job=job,
                worker_id=worker_id,
                status=ExtractionJobStatus.SKIPPED,
                error_code="INVALID_OR_EMPTY_SNAPSHOT",
                error_detail="Turn snapshot is empty or exceeds size ceiling",
                correlation_id=correlation_id,
            )
            return {"bucket": "skipped", "committed": 0, "clarification": 0, "skipped_sensitive": 0}

        tier1 = evaluate_tier1_skip_filter(raw_snapshot)
        if tier1.should_skip:
            self._finalize_terminal_job(
                job=job,
                worker_id=worker_id,
                status=ExtractionJobStatus.SKIPPED,
                error_code=tier1.reason,
                error_detail="Skipped by Tier-1 deterministic filter",
                correlation_id=correlation_id,
            )
            return {"bucket": "skipped", "committed": 0, "clarification": 0, "skipped_sensitive": 0}

        prep = prepare_bounded_extraction_snapshot(
            raw_snapshot,
            max_chars=self._max_snapshot_chars,
        )
        if prep.snapshot_text is None:
            self._finalize_terminal_job(
                job=job,
                worker_id=worker_id,
                status=ExtractionJobStatus.SKIPPED,
                error_code=prep.skip_reason or "TIER_A_SECRET_SKIPPED",
                error_detail="Skipped by Tier-A secret pre-filter",
                skipped_sensitive_count=1 if prep.assessment.has_tier_a_secret else 0,
                correlation_id=correlation_id,
            )
            return {
                "bucket": "skipped",
                "committed": 0,
                "clarification": 0,
                "skipped_sensitive": 1 if prep.assessment.has_tier_a_secret else 0,
            }

        # Step 4-5: Deterministic Tier-B sensitivity classification BEFORE invoking MemoryExtractorPort!
        tier_b_assessment = assess_memory_sensitivity(
            prep.snapshot_text,
            llm_flagged_sensitive=False,
            sensitive_policy=self._sensitive_policy,
        )
        if tier_b_assessment.is_tier_b_sensitive:
            self._finalize_terminal_job(
                job=job,
                worker_id=worker_id,
                status=ExtractionJobStatus.SKIPPED,
                error_code="TIER_B_SENSITIVE_SKIPPED",
                error_detail="Skipped by deterministic Tier-B sensitivity policy prior to model extraction",
                skipped_sensitive_count=1,
                correlation_id=correlation_id,
            )
            return {
                "bucket": "skipped",
                "committed": 0,
                "clarification": 0,
                "skipped_sensitive": 1,
            }

        # 4. Pipeline step 6: Normal turn -> invoke MemoryExtractorPort (model or deterministic).
        extraction = self._extractor.extract(
            ExtractionTurnInput(
                user_utterance=prep.snapshot_text,
                reference_time=task.updated_at,
                task_id=job.task_id,
                correlation_id=correlation_id,
            )
        )

        if extraction.status == ExtractionStatus.SKIPPED:
            self._finalize_terminal_job(
                job=job,
                worker_id=worker_id,
                status=ExtractionJobStatus.SKIPPED,
                error_code=extraction.skip_reason or "EXTRACTOR_SKIPPED",
                error_detail="Skipped by extractor",
                skipped_sensitive_count=extraction.skipped_sensitive_count,
                correlation_id=correlation_id,
            )
            return {
                "bucket": "skipped",
                "committed": 0,
                "clarification": 0,
                "skipped_sensitive": extraction.skipped_sensitive_count,
            }

        if extraction.status == ExtractionStatus.FAILED_RETRYABLE:
            bucket = self._handle_retryable_failure(
                job=job,
                worker_id=worker_id,
                error_code=extraction.error_code or "EXTRACTION_RETRYABLE_ERROR",
                error_detail=extraction.error_detail or "Retryable extraction error",
                correlation_id=correlation_id,
            )
            return {"bucket": bucket, "committed": 0, "clarification": 0, "skipped_sensitive": 0}

        if extraction.status == ExtractionStatus.FAILED_TERMINAL:
            self._finalize_terminal_job(
                job=job,
                worker_id=worker_id,
                status=ExtractionJobStatus.DEAD_LETTERED,
                error_code=extraction.error_code or "EXTRACTION_TERMINAL_ERROR",
                error_detail=extraction.error_detail or "Terminal extraction error",
                correlation_id=correlation_id,
            )
            return {"bucket": "dead_lettered", "committed": 0, "clarification": 0, "skipped_sensitive": 0}

        # 5. Pipeline steps 5-7: Tier-B sensitivity -> EntityResolver -> MemoryResolutionEngine.
        auth_ctx = MemoryAuthContext(
            tenant_id=job.tenant_id,
            actor_user_id=job.owner_user_id,
            actor_principal=job.owner_principal,
            correlation_id=correlation_id,
        )
        committed = 0
        clarifications = 0
        skipped_sensitive = extraction.skipped_sensitive_count

        try:
            for idx, draft in enumerate(extraction.candidates):
                outcome_kind = self._apply_candidate_draft(
                    job=job,
                    auth_ctx=auth_ctx,
                    draft=draft,
                    candidate_index=idx,
                )
                if outcome_kind == "committed":
                    committed += 1
                elif outcome_kind == "clarification":
                    clarifications += 1
                elif outcome_kind == "skipped_sensitive":
                    skipped_sensitive += 1
        except MemoryAuthorizationUnavailableError:
            bucket = self._handle_retryable_failure(
                job=job,
                worker_id=worker_id,
                error_code="MEMORY_AUTHZ_UNAVAILABLE",
                error_detail="OpenFGA authorization unavailable during extraction resolution",
                correlation_id=correlation_id,
            )
            return {
                "bucket": bucket,
                "committed": committed,
                "clarification": clarifications,
                "skipped_sensitive": skipped_sensitive,
            }
        except MemoryAuthorizationError:
            self._finalize_terminal_job(
                job=job,
                worker_id=worker_id,
                status=ExtractionJobStatus.DEAD_LETTERED,
                error_code="MEMORY_AUTHZ_DENIED",
                error_detail="Authorization denied during extraction resolution",
                candidates_extracted=len(extraction.candidates),
                committed_count=committed,
                clarification_count=clarifications,
                skipped_sensitive_count=skipped_sensitive,
                correlation_id=correlation_id,
            )
            return {
                "bucket": "dead_lettered",
                "committed": committed,
                "clarification": clarifications,
                "skipped_sensitive": skipped_sensitive,
            }
        except Exception as exc:
            bucket = self._handle_retryable_failure(
                job=job,
                worker_id=worker_id,
                error_code="EXTRACTION_RESOLUTION_ERROR",
                error_detail=f"Resolution pipeline error ({type(exc).__name__})",
                correlation_id=correlation_id,
            )
            return {
                "bucket": bucket,
                "committed": committed,
                "clarification": clarifications,
                "skipped_sensitive": skipped_sensitive,
            }

        # 6. Atomic COMPLETED transition + mandatory turn_snapshot = NULL scrub!
        self._finalize_terminal_job(
            job=job,
            worker_id=worker_id,
            status=ExtractionJobStatus.COMPLETED,
            error_code=None,
            error_detail=None,
            candidates_extracted=len(extraction.candidates),
            committed_count=committed,
            clarification_count=clarifications,
            skipped_sensitive_count=skipped_sensitive,
            correlation_id=correlation_id,
        )
        return {
            "bucket": "completed",
            "committed": committed,
            "clarification": clarifications,
            "skipped_sensitive": skipped_sensitive,
        }

    def _apply_candidate_draft(
        self,
        *,
        job: MemoryExtractionJobRecord,
        auth_ctx: MemoryAuthContext,
        draft: ExtractedCandidateDraft,
        candidate_index: int,
    ) -> str:
        """Apply MOD-10 sensitivity, EntityResolver, and MemoryResolutionEngine to one draft."""
        # Defense-in-depth Tier-A & Tier-B sensitivity enforcement inside MOD-10.
        combined = f"{draft.content}\n{draft.summary}\n{draft.evidence_quote}"
        sensitivity = assess_memory_sensitivity(
            combined,
            llm_flagged_sensitive=draft.llm_flagged_sensitive,
            sensitive_policy=self._sensitive_policy,
        )
        if not sensitivity.allow_auto_persist:
            return "skipped_sensitive"

        # M7 Stage 2A anti-resurrection: suppress automatic USER_INFERRED re-extraction of tombstoned facts.
        tombstoned_id = self._resolution_engine.check_tombstoned_suppression(
            auth_ctx=auth_ctx,
            content=draft.content,
            source_task_id=job.task_id,
        )
        if tombstoned_id is not None:
            return "suppressed_tombstoned"

        provenance = f"post_turn_extraction:task:{job.task_id}:exec:{job.execution_id}"
        idem_key = f"extract:{job.tenant_id}:{job.task_id}:{job.execution_id}:cand:{candidate_index}"

        # Resolve provisional entity mentions strictly via MOD-10 EntityResolver.
        entity_res = self._entity_resolver.resolve_mentions(
            auth_ctx=auth_ctx,
            mentions=draft.provisional_mentions,
        )
        if entity_res.has_ambiguous:
            base_candidate = MemoryCandidateInput(
                content=draft.content,
                summary=draft.summary,
                subject_entity_ids=tuple(dict.fromkeys(entity_res.resolved_entity_map.values())),
                proposed_visibility=VisibilityScope.PRIVATE_USER,
                explicit_user_confirmation=False,
                category=draft.category,
                is_sensitive=False,
                source_provenance=provenance,
                trust_tier=TrustTier.USER_INFERRED,
                confidence=draft.confidence,
                source_task_id=job.task_id,
                valid_from=draft.proposed_valid_from,
                valid_to=draft.proposed_valid_to,
                allow_auto_supersede=False,
            )
            self._resolution_engine.quarantine_ambiguous_entity_candidate(
                auth_ctx=auth_ctx,
                candidate=base_candidate,
                provisional_mentions=draft.provisional_mentions,
                ambiguous_mentions=entity_res.ambiguous_mentions,
                resolved_entity_map=entity_res.resolved_entity_map,
                provisional_edges=draft.provisional_edges,
                reason="AMBIGUOUS_EXTRACTED_ENTITY_IDENTITY",
                idempotency_key=idem_key,
            )
            return "clarification"

        # Build canonical subject_entity_ids, graph_entities, and graph_edges strictly from EntityResolver.
        resolved_map = entity_res.resolved_entity_map
        subject_ids = tuple(dict.fromkeys(resolved_map.values()))
        graph_entities: list[GraphEntityAssertionInput] = []
        for pm in draft.provisional_mentions:
            eid = resolved_map.get(pm.mention_ref)
            if not eid:
                continue
            ckey = eid.split(":", 1)[1] if ":" in eid else eid
            attrs = dict(pm.attributes)
            if pm.aliases:
                attrs.setdefault("aliases", list(pm.aliases))
            graph_entities.append(
                GraphEntityAssertionInput(
                    entity_id=eid,
                    entity_type=pm.entity_type,
                    canonical_key=ckey,
                    label=pm.surface_name,
                    attributes=attrs,
                )
            )
        graph_edges: list[GraphEdgeInput] = []
        for pe in draft.provisional_edges:
            src_id = resolved_map.get(pe.from_mention_ref)
            dst_id = resolved_map.get(pe.to_mention_ref)
            if src_id and dst_id and pe.predicate.strip():
                graph_edges.append(
                    GraphEdgeInput(
                        from_entity_id=src_id,
                        predicate=pe.predicate.strip(),
                        to_entity_id=dst_id,
                        attributes=dict(pe.attributes),
                        valid_from=pe.valid_from,
                        valid_to=pe.valid_to,
                    )
                )

        # Always stamp TrustTier.USER_INFERRED, VisibilityScope.PRIVATE_USER, allow_auto_supersede=False.
        candidate = MemoryCandidateInput(
            content=draft.content,
            summary=draft.summary,
            subject_entity_ids=subject_ids,
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            explicit_user_confirmation=False,
            category=draft.category,
            is_sensitive=False,
            source_provenance=provenance,
            trust_tier=TrustTier.USER_INFERRED,
            confidence=draft.confidence,
            source_task_id=job.task_id,
            valid_from=draft.proposed_valid_from,
            valid_to=draft.proposed_valid_to,
            proposed_outcome=None,
            graph_entities=tuple(graph_entities),
            graph_edges=tuple(graph_edges),
            allow_auto_supersede=False,
        )
        res = self._resolution_engine.resolve_candidate(
            auth_ctx=auth_ctx,
            candidate=candidate,
            idempotency_key=idem_key,
        )
        if res.outcome == ResolutionOutcome.SUPPRESSED_TOMBSTONED:
            return "suppressed_tombstoned"
        if res.outcome in (ResolutionOutcome.CREATE, ResolutionOutcome.REINFORCE):
            return "committed"
        return "clarification"

    def _handle_retryable_failure(
        self,
        *,
        job: MemoryExtractionJobRecord,
        worker_id: str,
        error_code: str,
        error_detail: str,
        correlation_id: UUID,
    ) -> str:
        """Schedule bounded backoff retry WITHOUT extending snapshot_expires_at, or finalize EXPIRED/DEAD_LETTERED."""
        now_utc = datetime.now(timezone.utc)
        if job.attempt_count >= job.max_attempts:
            self._finalize_terminal_job(
                job=job,
                worker_id=worker_id,
                status=ExtractionJobStatus.DEAD_LETTERED,
                error_code=error_code,
                error_detail=error_detail,
                correlation_id=correlation_id,
            )
            return "dead_lettered"

        delay_seconds = min(
            self._retry_max_delay_seconds,
            self._retry_base_delay_seconds * (2 ** max(0, job.attempt_count - 1)),
        )
        next_attempt = now_utc + timedelta(seconds=delay_seconds)

        # If the snapshot is already expired or would expire before the next retry, expire & scrub now.
        if job.snapshot_expires_at is not None and next_attempt >= job.snapshot_expires_at:
            self._finalize_terminal_job(
                job=job,
                worker_id=worker_id,
                status=ExtractionJobStatus.EXPIRED,
                error_code="SNAPSHOT_TTL_EXPIRED",
                error_detail="Snapshot TTL elapsed before retry window",
                correlation_id=correlation_id,
            )
            return "expired"

        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_extraction_jobs
                SET status = 'PENDING',
                    next_attempt_at = %s,
                    claimed_by_worker_id = NULL,
                    locked_until = NULL,
                    last_error_code = %s,
                    last_error = %s,
                    updated_at = now()
                WHERE tenant_id = %s
                  AND job_id = %s
                  AND claimed_by_worker_id = %s
                """,
                (
                    next_attempt,
                    error_code[:80],
                    error_detail[:240],
                    job.tenant_id,
                    job.job_id,
                    worker_id,
                ),
            )
        log_event(
            _LOGGER,
            logging.WARNING,
            "memory.extraction.retry_scheduled",
            "Scheduled extraction job retry without altering snapshot TTL",
            module="MOD-10",
            task_id=job.task_id,
            correlation_id=correlation_id,
            metadata={
                "job_id": str(job.job_id),
                "attempt_count": job.attempt_count,
                "max_attempts": job.max_attempts,
                "error_code": error_code[:80],
                "backoff_seconds": delay_seconds,
            },
        )
        return "retried"

    def _finalize_terminal_job(
        self,
        *,
        job: MemoryExtractionJobRecord,
        worker_id: str,
        status: ExtractionJobStatus,
        error_code: str | None,
        error_detail: str | None,
        candidates_extracted: int = 0,
        committed_count: int = 0,
        clarification_count: int = 0,
        skipped_sensitive_count: int = 0,
        correlation_id: UUID,
    ) -> None:
        """Atomically transition a job to a terminal state AND scrub ``turn_snapshot = NULL``."""
        assert status in (
            ExtractionJobStatus.COMPLETED,
            ExtractionJobStatus.SKIPPED,
            ExtractionJobStatus.EXPIRED,
            ExtractionJobStatus.DEAD_LETTERED,
        )
        safe_code = error_code[:80] if error_code else None
        safe_detail = error_detail[:240] if error_detail else None
        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_extraction_jobs
                SET status = %s,
                    turn_snapshot = NULL,
                    snapshot_scrubbed_at = COALESCE(snapshot_scrubbed_at, now()),
                    claimed_by_worker_id = NULL,
                    locked_until = NULL,
                    last_error_code = %s,
                    last_error = %s,
                    candidates_extracted = %s,
                    committed_count = %s,
                    clarification_count = %s,
                    skipped_sensitive_count = %s,
                    completed_at = COALESCE(completed_at, now()),
                    updated_at = now()
                WHERE tenant_id = %s
                  AND job_id = %s
                  AND (claimed_by_worker_id = %s OR status = 'PROCESSING')
                """,
                (
                    status.value,
                    safe_code,
                    safe_detail,
                    int(candidates_extracted),
                    int(committed_count),
                    int(clarification_count),
                    int(skipped_sensitive_count),
                    job.tenant_id,
                    job.job_id,
                    worker_id,
                ),
            )
            audit_outcome = (
                AuditOutcome.SUCCESS
                if status == ExtractionJobStatus.COMPLETED
                else (
                    AuditOutcome.FAILURE
                    if status == ExtractionJobStatus.DEAD_LETTERED
                    else AuditOutcome.INFO
                )
            )
            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=job.tenant_id,
                task_id=job.task_id,
                event_type=f"memory.extraction.{status.value.lower()}",
                actor="system:memory_extraction_worker",
                outcome=audit_outcome,
                details={
                    "job_id": str(job.job_id),
                    "status": status.value,
                    "attempt_count": job.attempt_count,
                    "candidates_extracted": int(candidates_extracted),
                    "committed_count": int(committed_count),
                    "clarification_count": int(clarification_count),
                    "skipped_sensitive_count": int(skipped_sensitive_count),
                    "error_code": safe_code,
                    "snapshot_scrubbed": True,
                },
                conn=conn,
            )

        log_event(
            _LOGGER,
            logging.WARNING if status == ExtractionJobStatus.DEAD_LETTERED else logging.INFO,
            f"memory.extraction.{status.value.lower()}",
            f"Extraction job reached terminal state {status.value}",
            module="MOD-10",
            task_id=job.task_id,
            correlation_id=correlation_id,
            metadata={
                "job_id": str(job.job_id),
                "status": status.value,
                "attempt_count": job.attempt_count,
                "candidates_extracted": int(candidates_extracted),
                "committed_count": int(committed_count),
                "clarification_count": int(clarification_count),
                "skipped_sensitive_count": int(skipped_sensitive_count),
                "error_code": safe_code,
                "snapshot_scrubbed": True,
            },
        )

    # ------------------------------------------------------------------
    # Phase D: Bounded terminal metadata cleanup
    # ------------------------------------------------------------------

    def prune_aged_terminal_jobs(self, *, batch_size: int = 50) -> int:
        """Delete scrubbed terminal metadata rows older than ``terminal_retention_days``."""
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                """
                WITH victims AS (
                    SELECT job_id
                    FROM orbi_memory.memory_extraction_jobs
                    WHERE status IN ('COMPLETED', 'SKIPPED', 'EXPIRED', 'DEAD_LETTERED')
                      AND turn_snapshot IS NULL
                      AND completed_at IS NOT NULL
                      AND completed_at < now() - make_interval(days => %s)
                    ORDER BY completed_at ASC
                    LIMIT %s
                )
                DELETE FROM orbi_memory.memory_extraction_jobs j
                USING victims v
                WHERE j.job_id = v.job_id
                RETURNING j.job_id
                """,
                (self._terminal_retention_days, batch_size),
            ).fetchall()
            return len(rows)
