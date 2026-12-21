"""MOD-04 / CM-2: Asynchronous, lease-fenced Stage B rolling conversation summary worker.

Design & reliability invariants:
- Consumes ``CONVERSATION_SUMMARY_REQUESTED`` outbox rows emitted atomically inside MOD-03's
  ``complete_task_turn`` transaction (zero blocking of user responses; zero crash window).
- Enforces at most ONE active (``PENDING`` or ``PROCESSING``) summary job per ``conversation_id``
  via PostgreSQL partial unique index ``uq_conversation_summary_jobs_active_per_conv``.
- Strict three-phase transaction boundaries (zero DB locks held during LLM generation):
  1. Claim job in a short transaction with fresh ``lease_token`` and claim-time ``attempt_count``.
  2. Call provider-independent ``ModelAdapterPort`` outside any DB transaction.
  3. Commit inside a short transaction locking ``orbi_app.conversations`` FIRST, then
     ``orbi_app.conversation_summary_jobs``, revalidating ``lease_token``, worker ID, and
     optimistic ``summary_version`` so stale/crashed workers can never regress summary state.
- Summarizes strictly unsummarized delta messages (``summarized_through_msg_seq < msg_seq <= target``),
  stripping bulky historical tool transcripts and never treating old tool calls as active pending calls.
- If newer user messages arrive during summary generation, they remain unsummarized
  (``msg_seq > target_through_msg_seq``) and are preserved intact; if the remaining delta exceeds
  thresholds, a follow-up ``PENDING`` job is enqueued atomically after commit.
- On failure, retains existing rolling summary and usable raw history, retries with bounded backoff,
  and transitions to ``DEAD_LETTERED`` after exhausting ``max_attempts``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

import psycopg

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event, sanitize_log_text
from orbi.modules.mod03_tasks.conversations import ConversationStore
from orbi.modules.mod04_runtime.conversation_context import (
    compact_tool_observation_for_history,
    estimate_text_tokens,
)
from orbi.modules.mod04_runtime.model_adapter import ModelAdapterPort
from orbi.modules.mod04_runtime.models import (
    ModelGenerateRequest,
    ModelMessage,
    ModelRole,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod04_runtime")

_SUMMARY_JOB_COLUMNS = """
    job_id,
    conversation_id,
    tenant_id,
    owner_user_id,
    target_through_msg_seq,
    target_through_turn_seq,
    base_summary_version,
    status,
    attempt_count,
    max_attempts,
    next_attempt_at,
    claimed_by_worker_id,
    lease_token,
    locked_until,
    last_error_code,
    last_error,
    completed_at,
    created_at,
    updated_at
"""

_SUMMARIZER_SYSTEM_PROMPT = (
    "You maintain a concise, factual rolling conversation summary for a personal AI assistant.\n"
    "Rules:\n"
    "- Merge the previous rolling summary (if any) with the newly completed conversation turns below.\n"
    "- Preserve important user instructions, constraints, preferences, key decisions, unresolved "
    "questions, active/pending task status, and concrete outcomes.\n"
    "- Keep it concise and structured (bullet points), strictly factual, and within the requested length.\n"
    "- Exclude bulky raw tool logs; include only compact outcomes genuinely required for continuity.\n"
    "- NEVER treat any historical action or tool transcript as a currently pending tool call.\n"
    "- Never invent facts and never include secrets, passwords, or API tokens.\n"
    "- If newer user instructions refine or supersede earlier instructions, reflect the latest "
    "instruction clearly so stale rules do not override newer explicit user intent.\n"
    "- Output ONLY the updated rolling summary text."
)


class ConversationSummaryJobStatus(StrEnum):
    """Lifecycle states of ``orbi_app.conversation_summary_jobs``."""

    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    SUPERSEDED = "SUPERSEDED"
    DEAD_LETTERED = "DEAD_LETTERED"


@dataclass(frozen=True)
class ConversationSummaryJobRecord:
    """Durable Stage B conversation summary job row."""

    job_id: UUID
    conversation_id: UUID
    tenant_id: UUID
    owner_user_id: UUID
    target_through_msg_seq: int
    target_through_turn_seq: int
    base_summary_version: int
    status: ConversationSummaryJobStatus
    attempt_count: int
    max_attempts: int
    next_attempt_at: datetime
    claimed_by_worker_id: str | None
    lease_token: UUID | None
    locked_until: datetime | None
    last_error_code: str | None
    last_error: str | None
    completed_at: datetime | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ConversationSummaryReconcileSummary:
    """Bounded operational summary returned by ``ConversationSummaryWorker.reconcile_once``."""

    reclaimed_leases: int = 0
    lease_dead_lettered: int = 0
    outbox_drained: int = 0
    jobs_enqueued: int = 0
    jobs_processed: int = 0
    jobs_completed: int = 0
    jobs_superseded: int = 0
    jobs_retried: int = 0
    jobs_dead_lettered: int = 0
    stale_lease_rejected: int = 0


@dataclass(frozen=True)
class _ClaimedSummaryWork:
    job: ConversationSummaryJobRecord
    lease_token: UUID
    previous_summary: str | None
    previous_summarized_through_msg_seq: int
    base_summary_version: int
    delta_messages: tuple[dict[str, Any], ...]


def _row_to_job(row: Mapping[str, Any]) -> ConversationSummaryJobRecord:
    return ConversationSummaryJobRecord(
        job_id=row["job_id"],
        conversation_id=row["conversation_id"],
        tenant_id=row["tenant_id"],
        owner_user_id=row["owner_user_id"],
        target_through_msg_seq=int(row["target_through_msg_seq"]),
        target_through_turn_seq=int(row["target_through_turn_seq"]),
        base_summary_version=int(row["base_summary_version"]),
        status=ConversationSummaryJobStatus(str(row["status"])),
        attempt_count=int(row["attempt_count"]),
        max_attempts=int(row["max_attempts"]),
        next_attempt_at=row["next_attempt_at"],
        claimed_by_worker_id=row["claimed_by_worker_id"],
        lease_token=row["lease_token"],
        locked_until=row["locked_until"],
        last_error_code=row["last_error_code"],
        last_error=row["last_error"],
        completed_at=row["completed_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _format_delta_for_summarizer(
    delta_messages: Sequence[Mapping[str, Any]],
    *,
    max_input_chars: int = 12000,
) -> str:
    """Format unsummarized turns cleanly while stripping bulky tool transcripts & pending tool calls."""
    by_turn: dict[int, list[Mapping[str, Any]]] = {}
    for row in delta_messages:
        tseq = int(row["turn_seq"])
        by_turn.setdefault(tseq, []).append(row)

    lines: list[str] = []
    for tseq in sorted(by_turn.keys()):
        turn_rows = by_turn[tseq]
        has_plain_assistant = any(
            str(r["role"]) == "assistant"
            and not (r.get("tool_calls") or [])
            and str(r.get("content") or "").strip()
            for r in turn_rows
        )
        lines.append(f"[Turn {tseq}]")
        for r in turn_rows:
            role = str(r["role"])
            content = str(r.get("content") or "").strip()
            tool_calls = r.get("tool_calls") or []
            if role == "user":
                if content:
                    lines.append(f"User: {sanitize_log_text(content, max_string_len=1500)}")
            elif role == "assistant":
                if tool_calls:
                    # Never represent old tool calls as active pending calls.
                    if not has_plain_assistant and content:
                        lines.append(
                            f"Assistant: {sanitize_log_text(content, max_string_len=1200)}"
                        )
                elif content:
                    lines.append(f"Assistant: {sanitize_log_text(content, max_string_len=1500)}")
            elif role == "tool":
                # Exclude bulky historical tool transcripts; only keep a compact 1-line note if
                # the turn had no final assistant reply summarizing the outcome.
                if not has_plain_assistant and content:
                    compact = compact_tool_observation_for_history(
                        content,
                        tool_name=str(r.get("tool_name") or "tool"),
                        max_chars=220,
                    )
                    lines.append(f"Completed action note ({r.get('tool_name') or 'tool'}): {compact}")

    joined = "\n".join(lines).strip()
    if len(joined) > max_input_chars:
        joined = joined[: max_input_chars - 32].rstrip() + "\n...[older delta truncated]"
    return joined


class ConversationSummaryWorker:
    """Durable PostgreSQL-backed asynchronous Stage B rolling conversation summarizer."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        model_adapter: ModelAdapterPort,
        audit_service: AuditService,
        trigger_tokens: int = 1600,
        trigger_turns: int = 6,
        keep_recent_turns: int = 2,
        summary_max_tokens: int = 500,
        max_attempts: int = 3,
        lease_ttl_seconds: float = 30.0,
        retry_base_delay_seconds: float = 5.0,
        retry_max_delay_seconds: float = 300.0,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if max_attempts < 1 or max_attempts > 10:
            raise ValueError("max_attempts must be between 1 and 10")
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")
        self._pools = pools
        self._conversations = ConversationStore(pools)
        self._model_adapter = model_adapter
        self._audit_service = audit_service
        self._trigger_tokens = max(64, int(trigger_tokens))
        self._trigger_turns = max(2, int(trigger_turns))
        self._keep_recent_turns = max(1, int(keep_recent_turns))
        self._summary_max_tokens = max(64, int(summary_max_tokens))
        self._max_attempts = int(max_attempts)
        self._lease_ttl_seconds = float(lease_ttl_seconds)
        self._retry_base_delay_seconds = max(0.0, float(retry_base_delay_seconds))
        self._retry_max_delay_seconds = max(0.0, float(retry_max_delay_seconds))
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def get_job(self, *, tenant_id: UUID, job_id: UUID) -> ConversationSummaryJobRecord | None:
        """Load a single summary job scoped strictly to ``tenant_id``."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_SUMMARY_JOB_COLUMNS}
                FROM orbi_app.conversation_summary_jobs
                WHERE tenant_id = %s AND job_id = %s
                """,
                (tenant_id, job_id),
            ).fetchone()
            return _row_to_job(row) if row is not None else None

    def list_jobs_for_conversation(
        self,
        *,
        tenant_id: UUID,
        conversation_id: UUID,
    ) -> list[ConversationSummaryJobRecord]:
        """List summary jobs for one conversation in creation order."""
        with self._pools.app_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_SUMMARY_JOB_COLUMNS}
                FROM orbi_app.conversation_summary_jobs
                WHERE tenant_id = %s AND conversation_id = %s
                ORDER BY created_at ASC, job_id ASC
                """,
                (tenant_id, conversation_id),
            ).fetchall()
            return [_row_to_job(r) for r in rows]

    def enqueue_summary_job(
        self,
        *,
        conversation_id: UUID,
        tenant_id: UUID,
        owner_user_id: UUID,
        target_through_msg_seq: int | None = None,
        target_through_turn_seq: int | None = None,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> ConversationSummaryJobRecord | None:
        """Idempotently enqueue or coalesce a summary job for ``conversation_id``.

        - Never creates a second active (``PENDING``/``PROCESSING``) job for the same conversation.
        - If a ``PENDING`` job already exists, advances its target sequence monotonically.
        - If a ``PROCESSING`` job already exists, leaves the in-flight job's target snapshot
          untouched (preventing snapshot drift); follow-up work is chained on commit if needed.
        """
        if conn is not None:
            return self._enqueue_summary_job_tx(
                conn,
                conversation_id=conversation_id,
                tenant_id=tenant_id,
                owner_user_id=owner_user_id,
                target_through_msg_seq=target_through_msg_seq,
                target_through_turn_seq=target_through_turn_seq,
            )
        with self._pools.app_connection() as owned_conn:
            return self._enqueue_summary_job_tx(
                owned_conn,
                conversation_id=conversation_id,
                tenant_id=tenant_id,
                owner_user_id=owner_user_id,
                target_through_msg_seq=target_through_msg_seq,
                target_through_turn_seq=target_through_turn_seq,
            )

    def _enqueue_summary_job_tx(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        conversation_id: UUID,
        tenant_id: UUID,
        owner_user_id: UUID,
        target_through_msg_seq: int | None,
        target_through_turn_seq: int | None,
    ) -> ConversationSummaryJobRecord | None:
        conv_row = conn.execute(
            """
            SELECT
                conversation_id,
                tenant_id,
                owner_user_id,
                status,
                last_msg_seq,
                last_turn_seq,
                summarized_through_msg_seq,
                summarized_through_turn_seq,
                summary_version
            FROM orbi_app.conversations
            WHERE conversation_id = %s
              AND tenant_id = %s
              AND owner_user_id = %s
            FOR UPDATE
            """,
            (conversation_id, tenant_id, owner_user_id),
        ).fetchone()
        if conv_row is None or str(conv_row["status"]) != "ACTIVE":
            return None

        cur_sum_msg = int(conv_row["summarized_through_msg_seq"])
        base_version = int(conv_row["summary_version"])

        if target_through_msg_seq is None or target_through_turn_seq is None:
            stats = self._conversations.compute_unsummarized_stats(
                conversation_id=conversation_id,
                tenant_id=tenant_id,
                owner_user_id=owner_user_id,
                keep_recent_turns=self._keep_recent_turns,
                conn=conn,
            )
            eff_msg_seq = stats.target_through_msg_seq
            eff_turn_seq = stats.target_through_turn_seq
        else:
            eff_msg_seq = min(int(target_through_msg_seq), int(conv_row["last_msg_seq"]))
            eff_turn_seq = min(int(target_through_turn_seq), int(conv_row["last_turn_seq"]))

        if eff_msg_seq is None or eff_turn_seq is None or eff_msg_seq <= cur_sum_msg:
            return None

        active_row = conn.execute(
            f"""
            SELECT {_SUMMARY_JOB_COLUMNS}
            FROM orbi_app.conversation_summary_jobs
            WHERE conversation_id = %s
              AND status IN ('PENDING', 'PROCESSING')
            FOR UPDATE
            """,
            (conversation_id,),
        ).fetchone()
        if active_row is not None:
            if str(active_row["status"]) == "PENDING":
                updated = conn.execute(
                    f"""
                    UPDATE orbi_app.conversation_summary_jobs
                    SET target_through_msg_seq = GREATEST(target_through_msg_seq, %s),
                        target_through_turn_seq = GREATEST(target_through_turn_seq, %s),
                        base_summary_version = %s,
                        updated_at = now()
                    WHERE job_id = %s
                    RETURNING {_SUMMARY_JOB_COLUMNS}
                    """,
                    (eff_msg_seq, eff_turn_seq, base_version, active_row["job_id"]),
                ).fetchone()
                assert updated is not None
                return _row_to_job(updated)
            # Active job is currently PROCESSING: never mutate its snapshot mid-flight.
            return _row_to_job(active_row)

        inserted = conn.execute(
            f"""
            INSERT INTO orbi_app.conversation_summary_jobs (
                job_id,
                conversation_id,
                tenant_id,
                owner_user_id,
                target_through_msg_seq,
                target_through_turn_seq,
                base_summary_version,
                status,
                max_attempts
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, 'PENDING', %s)
            ON CONFLICT (conversation_id)
            WHERE status IN ('PENDING', 'PROCESSING')
            DO NOTHING
            RETURNING {_SUMMARY_JOB_COLUMNS}
            """,
            (
                uuid4(),
                conversation_id,
                tenant_id,
                owner_user_id,
                eff_msg_seq,
                eff_turn_seq,
                base_version,
                self._max_attempts,
            ),
        ).fetchone()
        if inserted is not None:
            return _row_to_job(inserted)
        existing = conn.execute(
            f"""
            SELECT {_SUMMARY_JOB_COLUMNS}
            FROM orbi_app.conversation_summary_jobs
            WHERE conversation_id = %s
              AND status IN ('PENDING', 'PROCESSING')
            """,
            (conversation_id,),
        ).fetchone()
        return _row_to_job(existing) if existing is not None else None

    def reclaim_expired_leases(self, *, correlation_id: UUID | None = None) -> tuple[int, int]:
        """Reclaim crashed/expired ``PROCESSING`` jobs back to ``PENDING`` or ``DEAD_LETTERED``."""
        now = self._clock()
        reclaimed = 0
        dead_lettered = 0
        with self._pools.app_connection() as conn:
            expired_rows = conn.execute(
                """
                SELECT job_id, tenant_id, conversation_id, attempt_count, max_attempts
                FROM orbi_app.conversation_summary_jobs
                WHERE status = 'PROCESSING'
                  AND locked_until IS NOT NULL
                  AND locked_until <= %s
                ORDER BY locked_until ASC
                FOR UPDATE SKIP LOCKED
                """,
                (now,),
            ).fetchall()
            for row in expired_rows:
                if int(row["attempt_count"]) >= int(row["max_attempts"]):
                    conn.execute(
                        """
                        UPDATE orbi_app.conversation_summary_jobs
                        SET status = 'DEAD_LETTERED',
                            claimed_by_worker_id = NULL,
                            lease_token = NULL,
                            locked_until = NULL,
                            last_error_code = 'LEASE_EXPIRED_MAX_ATTEMPTS',
                            last_error = 'Summary worker lease expired after exhausting max attempts',
                            completed_at = %s,
                            updated_at = %s
                        WHERE job_id = %s
                        """,
                        (now, now, row["job_id"]),
                    )
                    dead_lettered += 1
                else:
                    conn.execute(
                        """
                        UPDATE orbi_app.conversation_summary_jobs
                        SET status = 'PENDING',
                            claimed_by_worker_id = NULL,
                            lease_token = NULL,
                            locked_until = NULL,
                            next_attempt_at = %s,
                            last_error_code = 'LEASE_EXPIRED_RECLAIMED',
                            last_error = 'Reclaimed expired summary worker lease',
                            updated_at = %s
                        WHERE job_id = %s
                        """,
                        (now, now, row["job_id"]),
                    )
                    reclaimed += 1
        if reclaimed or dead_lettered:
            log_event(
                _LOGGER,
                logging.WARNING,
                "conversation.summary.leases_reclaimed",
                f"Reclaimed expired summary leases (reclaimed={reclaimed}, dlq={dead_lettered})",
                module="MOD-04",
                correlation_id=correlation_id,
                metadata={"reclaimed": reclaimed, "dead_lettered": dead_lettered},
            )
        return reclaimed, dead_lettered

    def drain_outbox_to_jobs(
        self,
        *,
        worker_id: str,
        batch_size: int = 10,
    ) -> tuple[int, int]:
        """Drain ``CONVERSATION_SUMMARY_REQUESTED`` outbox rows into idempotent summary jobs."""
        now = self._clock()
        drained = 0
        enqueued = 0
        with self._pools.app_connection() as conn:
            events = conn.execute(
                """
                SELECT event_id, tenant_id, payload
                FROM orbi_app.task_lifecycle_outbox
                WHERE event_type = 'CONVERSATION_SUMMARY_REQUESTED'
                  AND status = 'PENDING'
                ORDER BY created_at ASC
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (max(1, int(batch_size)),),
            ).fetchall()
            for ev in events:
                payload = dict(ev["payload"] or {})
                try:
                    cid = UUID(str(payload["conversation_id"]))
                    tid = UUID(str(ev["tenant_id"]))
                    uid = UUID(str(payload["owner_user_id"]))
                    raw_msg = payload.get("target_through_msg_seq")
                    raw_turn = payload.get("target_through_turn_seq")
                    job = self._enqueue_summary_job_tx(
                        conn,
                        conversation_id=cid,
                        tenant_id=tid,
                        owner_user_id=uid,
                        target_through_msg_seq=int(raw_msg) if raw_msg is not None else None,
                        target_through_turn_seq=int(raw_turn) if raw_turn is not None else None,
                    )
                    if job is not None:
                        enqueued += 1
                except Exception as exc:
                    log_event(
                        _LOGGER,
                        logging.WARNING,
                        "conversation.summary.outbox_invalid",
                        f"Skipping malformed CONVERSATION_SUMMARY_REQUESTED event ({type(exc).__name__})",
                        module="MOD-04",
                        metadata={"event_id": str(ev["event_id"]), "worker_id": worker_id},
                    )
                conn.execute(
                    """
                    UPDATE orbi_app.task_lifecycle_outbox
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = %s,
                        processed_at = %s,
                        updated_at = %s
                    WHERE event_id = %s
                    """,
                    (worker_id, now, now, ev["event_id"]),
                )
                drained += 1
        return drained, enqueued

    def _claim_next_job_tx(
        self,
        *,
        worker_id: str,
    ) -> _ClaimedSummaryWork | None:
        """Phase 1: Claim one ``PENDING`` summary job in a short tx and commit BEFORE LLM I/O."""
        now = self._clock()
        lease_token = uuid4()
        locked_until = now + timedelta(seconds=self._lease_ttl_seconds)

        with self._pools.app_connection() as conn:
            job_row = conn.execute(
                f"""
                SELECT {_SUMMARY_JOB_COLUMNS}
                FROM orbi_app.conversation_summary_jobs
                WHERE status = 'PENDING'
                  AND next_attempt_at <= %s
                ORDER BY next_attempt_at ASC, created_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """,
                (now,),
            ).fetchone()
            if job_row is None:
                return None

            claimed_row = conn.execute(
                f"""
                UPDATE orbi_app.conversation_summary_jobs
                SET status = 'PROCESSING',
                    attempt_count = attempt_count + 1,
                    claimed_by_worker_id = %s,
                    lease_token = %s,
                    locked_until = %s,
                    updated_at = %s
                WHERE job_id = %s
                RETURNING {_SUMMARY_JOB_COLUMNS}
                """,
                (worker_id, lease_token, locked_until, now, job_row["job_id"]),
            ).fetchone()
            assert claimed_row is not None
            job = _row_to_job(claimed_row)

            conv_row = conn.execute(
                """
                SELECT
                    summary_text,
                    summarized_through_msg_seq,
                    summary_version
                FROM orbi_app.conversations
                WHERE conversation_id = %s
                  AND tenant_id = %s
                  AND owner_user_id = %s
                """,
                (job.conversation_id, job.tenant_id, job.owner_user_id),
            ).fetchone()
            if conv_row is None:
                conn.execute(
                    """
                    UPDATE orbi_app.conversation_summary_jobs
                    SET status = 'SUPERSEDED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        completed_at = %s,
                        updated_at = %s
                    WHERE job_id = %s
                    """,
                    (now, now, job.job_id),
                )
                return None

            prev_seq = int(conv_row["summarized_through_msg_seq"])
            base_ver = int(conv_row["summary_version"])
            if prev_seq >= job.target_through_msg_seq:
                conn.execute(
                    """
                    UPDATE orbi_app.conversation_summary_jobs
                    SET status = 'SUPERSEDED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        completed_at = %s,
                        updated_at = %s
                    WHERE job_id = %s
                    """,
                    (now, now, job.job_id),
                )
                return None

            # Keep job.base_summary_version aligned with the snapshot we actually read!
            if job.base_summary_version != base_ver:
                updated_base = conn.execute(
                    f"""
                    UPDATE orbi_app.conversation_summary_jobs
                    SET base_summary_version = %s,
                        updated_at = %s
                    WHERE job_id = %s
                    RETURNING {_SUMMARY_JOB_COLUMNS}
                    """,
                    (base_ver, now, job.job_id),
                ).fetchone()
                assert updated_base is not None
                job = _row_to_job(updated_base)

            delta_rows = conn.execute(
                """
                SELECT
                    turn_seq,
                    msg_seq,
                    role,
                    content,
                    tool_calls,
                    tool_name
                FROM orbi_app.conversation_messages
                WHERE conversation_id = %s
                  AND tenant_id = %s
                  AND owner_user_id = %s
                  AND msg_seq > %s
                  AND msg_seq <= %s
                ORDER BY msg_seq ASC
                """,
                (
                    job.conversation_id,
                    job.tenant_id,
                    job.owner_user_id,
                    prev_seq,
                    job.target_through_msg_seq,
                ),
            ).fetchall()

        return _ClaimedSummaryWork(
            job=job,
            lease_token=lease_token,
            previous_summary=(
                str(conv_row["summary_text"]) if conv_row["summary_text"] is not None else None
            ),
            previous_summarized_through_msg_seq=prev_seq,
            base_summary_version=base_ver,
            delta_messages=tuple(dict(r) for r in delta_rows),
        )

    def _generate_summary_text(self, claimed: _ClaimedSummaryWork) -> str:
        """Phase 2: Lock-free provider-independent model call."""
        formatted_delta = _format_delta_for_summarizer(claimed.delta_messages)
        if not formatted_delta:
            return (claimed.previous_summary or "").strip()

        user_parts: list[str] = [
            f"Target maximum length: ~{self._summary_max_tokens} tokens "
            f"(~{self._summary_max_tokens * 4} characters)."
        ]
        if claimed.previous_summary and claimed.previous_summary.strip():
            user_parts.append(
                f"Previous rolling summary (through msg_seq {claimed.previous_summarized_through_msg_seq}):\n"
                f"{claimed.previous_summary.strip()}"
            )
        else:
            user_parts.append("Previous rolling summary: (none)")
        user_parts.append(
            f"Newly completed unsummarized turns (msg_seq {claimed.previous_summarized_through_msg_seq + 1}"
            f"..{claimed.job.target_through_msg_seq}):\n{formatted_delta}"
        )

        req = ModelGenerateRequest(
            messages=(
                ModelMessage(role=ModelRole.SYSTEM, content=_SUMMARIZER_SYSTEM_PROMPT),
                ModelMessage(role=ModelRole.USER, content="\n\n".join(user_parts)),
            ),
            authorized_tools=(),
            remaining_tokens=max(1024, self._summary_max_tokens * 4),
            remaining_spend_usd=0.05,
            model_profile="conversation_summary",
            metadata={
                "purpose": "conversation_summary",
                "conversation_id": str(claimed.job.conversation_id),
                "summary_job_id": str(claimed.job.job_id),
                "target_through_msg_seq": claimed.job.target_through_msg_seq,
            },
        )
        resp = self._model_adapter.generate(req)
        raw_text = str(resp.content or "").strip()
        if not raw_text:
            raise ValueError("Summary model returned empty summary text")
        max_chars = max(256, self._summary_max_tokens * 4)
        sanitized = sanitize_log_text(raw_text, max_string_len=max_chars)
        if len(sanitized) > max_chars:
            sanitized = sanitized[: max_chars - 16].rstrip() + " ...[clipped]"
        return sanitized.strip()

    def _commit_summary_tx(
        self,
        *,
        claimed: _ClaimedSummaryWork,
        worker_id: str,
        new_summary_text: str,
        correlation_id: UUID,
    ) -> str:
        """Phase 3: Canonical lock order (conversations -> job), lease-fenced & version-checked commit."""
        now = self._clock()
        token_est = estimate_text_tokens(new_summary_text)
        job = claimed.job

        with self._pools.app_connection() as conn:
            # Canonical lock ordering: lock conversations FIRST, then conversation_summary_jobs.
            conv_row = conn.execute(
                """
                SELECT
                    conversation_id,
                    status,
                    last_msg_seq,
                    last_turn_seq,
                    summarized_through_msg_seq,
                    summarized_through_turn_seq,
                    summary_version
                FROM orbi_app.conversations
                WHERE conversation_id = %s
                  AND tenant_id = %s
                  AND owner_user_id = %s
                FOR UPDATE
                """,
                (job.conversation_id, job.tenant_id, job.owner_user_id),
            ).fetchone()

            job_row = conn.execute(
                """
                SELECT status, claimed_by_worker_id, lease_token
                FROM orbi_app.conversation_summary_jobs
                WHERE job_id = %s
                FOR UPDATE
                """,
                (job.job_id,),
            ).fetchone()

            # Lease fencing: reject stale worker if lease was reclaimed or completed by another worker!
            if (
                job_row is None
                or str(job_row["status"]) != "PROCESSING"
                or job_row["claimed_by_worker_id"] != worker_id
                or job_row["lease_token"] != claimed.lease_token
            ):
                return "STALE_LEASE"

            if conv_row is None or str(conv_row["status"]) != "ACTIVE":
                conn.execute(
                    """
                    UPDATE orbi_app.conversation_summary_jobs
                    SET status = 'SUPERSEDED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        completed_at = %s,
                        updated_at = %s
                    WHERE job_id = %s
                    """,
                    (now, now, job.job_id),
                )
                return "SUPERSEDED"

            live_ver = int(conv_row["summary_version"])
            live_seq = int(conv_row["summarized_through_msg_seq"])
            if live_ver != claimed.base_summary_version or live_seq >= job.target_through_msg_seq:
                conn.execute(
                    """
                    UPDATE orbi_app.conversation_summary_jobs
                    SET status = 'SUPERSEDED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        completed_at = %s,
                        updated_at = %s
                    WHERE job_id = %s
                    """,
                    (now, now, job.job_id),
                )
                return "SUPERSEDED"

            new_version = live_ver + 1
            conn.execute(
                """
                UPDATE orbi_app.conversations
                SET summary_text = %s,
                    summarized_through_msg_seq = %s,
                    summarized_through_turn_seq = %s,
                    summary_version = %s,
                    summary_updated_at = %s,
                    summary_token_estimate = %s,
                    updated_at = %s
                WHERE conversation_id = %s
                """,
                (
                    new_summary_text,
                    job.target_through_msg_seq,
                    job.target_through_turn_seq,
                    new_version,
                    now,
                    token_est,
                    now,
                    job.conversation_id,
                ),
            )
            conn.execute(
                """
                UPDATE orbi_app.conversation_summary_jobs
                SET status = 'COMPLETED',
                    claimed_by_worker_id = NULL,
                    lease_token = NULL,
                    locked_until = NULL,
                    last_error_code = NULL,
                    last_error = NULL,
                    completed_at = %s,
                    updated_at = %s
                WHERE job_id = %s
                """,
                (now, now, job.job_id),
            )

            # Check whether newer messages arrived during generation that now warrant a follow-up job.
            if int(conv_row["last_msg_seq"]) > job.target_through_msg_seq:
                rem_stats = self._conversations.compute_unsummarized_stats(
                    conversation_id=job.conversation_id,
                    tenant_id=job.tenant_id,
                    owner_user_id=job.owner_user_id,
                    keep_recent_turns=self._keep_recent_turns,
                    conn=conn,
                )
                if rem_stats.target_through_msg_seq is not None and (
                    rem_stats.unsummarized_turns >= self._trigger_turns
                    or rem_stats.unsummarized_tokens >= self._trigger_tokens
                ):
                    self._enqueue_summary_job_tx(
                        conn,
                        conversation_id=job.conversation_id,
                        tenant_id=job.tenant_id,
                        owner_user_id=job.owner_user_id,
                        target_through_msg_seq=rem_stats.target_through_msg_seq,
                        target_through_turn_seq=rem_stats.target_through_turn_seq,
                    )

            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=job.tenant_id,
                event_type="conversation.summary.updated",
                actor=worker_id,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "conversation_id": str(job.conversation_id),
                    "job_id": str(job.job_id),
                    "summary_version": new_version,
                    "summarized_through_msg_seq": job.target_through_msg_seq,
                    "summarized_through_turn_seq": job.target_through_turn_seq,
                    "summary_token_estimate": token_est,
                },
                conn=conn,
            )

        log_event(
            _LOGGER,
            logging.INFO,
            "conversation.summary.updated",
            f"Updated rolling summary v{new_version} through msg_seq={job.target_through_msg_seq}",
            module="MOD-04",
            correlation_id=correlation_id,
            metadata={
                "conversation_id": str(job.conversation_id),
                "job_id": str(job.job_id),
                "summary_version": new_version,
                "summarized_through_msg_seq": job.target_through_msg_seq,
                "summarized_through_turn_seq": job.target_through_turn_seq,
                "summary_token_estimate": token_est,
            },
        )
        return "COMPLETED"

    def _record_failure_tx(
        self,
        *,
        claimed: _ClaimedSummaryWork,
        worker_id: str,
        error_code: str,
        error_message: str,
        correlation_id: UUID,
    ) -> str:
        """Lease-fenced failure handler: retry with backoff or DEAD_LETTERED; never drops raw history."""
        now = self._clock()
        job = claimed.job
        safe_err = sanitize_log_text(error_message, max_string_len=400)

        with self._pools.app_connection() as conn:
            job_row = conn.execute(
                """
                SELECT status, claimed_by_worker_id, lease_token, attempt_count, max_attempts
                FROM orbi_app.conversation_summary_jobs
                WHERE job_id = %s
                FOR UPDATE
                """,
                (job.job_id,),
            ).fetchone()
            if (
                job_row is None
                or str(job_row["status"]) != "PROCESSING"
                or job_row["claimed_by_worker_id"] != worker_id
                or job_row["lease_token"] != claimed.lease_token
            ):
                return "STALE_LEASE"

            attempts = int(job_row["attempt_count"])
            max_attempts = int(job_row["max_attempts"])
            if attempts >= max_attempts:
                conn.execute(
                    """
                    UPDATE orbi_app.conversation_summary_jobs
                    SET status = 'DEAD_LETTERED',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        last_error_code = %s,
                        last_error = %s,
                        completed_at = %s,
                        updated_at = %s
                    WHERE job_id = %s
                    """,
                    (error_code[:64], safe_err, now, now, job.job_id),
                )
                outcome = "DEAD_LETTERED"
            else:
                backoff = min(
                    self._retry_max_delay_seconds,
                    self._retry_base_delay_seconds * (2 ** max(0, attempts - 1)),
                )
                next_at = now + timedelta(seconds=backoff)
                conn.execute(
                    """
                    UPDATE orbi_app.conversation_summary_jobs
                    SET status = 'PENDING',
                        claimed_by_worker_id = NULL,
                        lease_token = NULL,
                        locked_until = NULL,
                        next_attempt_at = %s,
                        last_error_code = %s,
                        last_error = %s,
                        updated_at = %s
                    WHERE job_id = %s
                    """,
                    (next_at, error_code[:64], safe_err, now, job.job_id),
                )
                outcome = "RETRIED"

            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=job.tenant_id,
                event_type=(
                    "conversation.summary.dead_lettered"
                    if outcome == "DEAD_LETTERED"
                    else "conversation.summary.retry_scheduled"
                ),
                actor=worker_id,
                outcome=AuditOutcome.FAILURE,
                details={
                    "conversation_id": str(job.conversation_id),
                    "job_id": str(job.job_id),
                    "attempt_count": attempts,
                    "max_attempts": max_attempts,
                    "error_code": error_code[:64],
                },
                conn=conn,
            )
        return outcome

    def process_next_job(
        self,
        *,
        worker_id: str,
        correlation_id: UUID | None = None,
        before_commit_hook: Callable[[ConversationSummaryJobRecord], None] | None = None,
    ) -> str | None:
        """Claim and process one ready summary job with lock-free LLM execution and lease fencing."""
        corr_id = correlation_id or uuid4()
        claimed = self._claim_next_job_tx(worker_id=worker_id)
        if claimed is None:
            return None

        try:
            summary_text = self._generate_summary_text(claimed)
            if before_commit_hook is not None:
                before_commit_hook(claimed.job)
            return self._commit_summary_tx(
                claimed=claimed,
                worker_id=worker_id,
                new_summary_text=summary_text,
                correlation_id=corr_id,
            )
        except Exception as exc:
            err_code = getattr(exc, "error_code", None) or type(exc).__name__
            return self._record_failure_tx(
                claimed=claimed,
                worker_id=worker_id,
                error_code=str(err_code),
                error_message=str(exc),
                correlation_id=corr_id,
            )

    def reconcile_once(
        self,
        *,
        worker_id: str,
        batch_size: int = 5,
        correlation_id: UUID | None = None,
    ) -> ConversationSummaryReconcileSummary:
        """Run one bounded reconciliation pass: reclaim -> drain outbox -> process ready jobs."""
        if not worker_id or not worker_id.strip():
            raise ValueError("worker_id must be non-empty")
        corr_id = correlation_id or uuid4()
        reclaimed, lease_dlq = self.reclaim_expired_leases(correlation_id=corr_id)
        drained, enqueued = self.drain_outbox_to_jobs(
            worker_id=worker_id,
            batch_size=max(1, int(batch_size) * 2),
        )

        processed = 0
        completed = 0
        superseded = 0
        retried = 0
        dead_lettered = 0
        stale = 0
        for _ in range(max(1, int(batch_size))):
            res = self.process_next_job(worker_id=worker_id, correlation_id=corr_id)
            if res is None:
                break
            processed += 1
            if res == "COMPLETED":
                completed += 1
            elif res == "SUPERSEDED":
                superseded += 1
            elif res == "RETRIED":
                retried += 1
            elif res == "DEAD_LETTERED":
                dead_lettered += 1
            elif res == "STALE_LEASE":
                stale += 1

        return ConversationSummaryReconcileSummary(
            reclaimed_leases=reclaimed,
            lease_dead_lettered=lease_dlq,
            outbox_drained=drained,
            jobs_enqueued=enqueued,
            jobs_processed=processed,
            jobs_completed=completed,
            jobs_superseded=superseded,
            jobs_retried=retried,
            jobs_dead_lettered=dead_lettered,
            stale_lease_rejected=stale,
        )
