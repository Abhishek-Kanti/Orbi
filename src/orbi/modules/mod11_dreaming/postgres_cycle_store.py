"""MOD-11 Milestone 7: PostgreSQL-backed durable CycleStorePort implementation."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
import json
from typing import Any
from uuid import UUID, uuid4

from orbi.db.pool import DatabasePools
from orbi.modules.mod11_dreaming.contracts import (
    ConsolidationResult,
    CycleStageCheckpoint,
    CycleState,
    DreamingCycle,
    DreamingStage,
    MemoryCandidate,
    ProvenanceRecord,
)
from orbi.modules.mod11_dreaming.cycle_store import (
    CycleLeaseConflictError,
    StaleCycleVersionError,
)

_ACTIVE_LEASE_STATES: tuple[str, ...] = (
    CycleState.INITIALIZING.value,
    CycleState.RUNNING.value,
    CycleState.INGESTING.value,
    CycleState.EPISODE_FORMATION.value,
    CycleState.PATTERN_DISCOVERY.value,
    CycleState.EVALUATION.value,
    CycleState.CANDIDATE_GENERATION.value,
    CycleState.PROPOSING.value,
)

_STAGE_RANK_SQL = """
CASE stage
    WHEN 'EXPERIENCE_INGESTION' THEN 0
    WHEN 'EPISODE_FORMATION' THEN 1
    WHEN 'PATTERN_DISCOVERY' THEN 2
    WHEN 'EVALUATION' THEN 3
    WHEN 'CANDIDATE_GENERATION' THEN 4
    WHEN 'CONSOLIDATION_RESULT' THEN 5
    ELSE -1
END
"""


def _row_to_cycle(row: Mapping[str, Any]) -> DreamingCycle:
    raw_results = row["consolidation_results_json"]
    if isinstance(raw_results, str):
        raw_results = json.loads(raw_results)
    return DreamingCycle(
        cycle_id=row["cycle_id"],
        tenant_id=row["tenant_id"],
        actor_user_id=row["actor_user_id"],
        actor_principal=row["actor_principal"],
        state=CycleState(row["state"]),
        trigger=row["trigger"],
        window_start=row["window_start"],
        window_end=row["window_end"],
        idempotency_key=row["idempotency_key"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        experience_count=int(row["experience_count"]),
        episode_count=int(row["episode_count"]),
        pattern_count=int(row["pattern_count"]),
        candidate_count=int(row["candidate_count"]),
        consolidation_results=tuple(ConsolidationResult.from_dict(r) for r in (raw_results or ())),
        checkpoint_stage=row["checkpoint_stage"],
        error_code=row["error_code"],
        error_message=row["error_message"],
        completed_at=row["completed_at"],
        version=int(row["version"]),
        locked_by=row["locked_by"],
        lease_token=row["lease_token"],
        lease_expires_at=row["lease_expires_at"],
        retryable_failure=bool(row["retryable_failure"]),
    )


def _row_to_checkpoint(row: Mapping[str, Any]) -> CycleStageCheckpoint:
    payload = row["output_payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    return CycleStageCheckpoint(
        cycle_id=row["cycle_id"],
        tenant_id=row["tenant_id"],
        stage=DreamingStage(row["stage"]),
        stage_idempotency_key=row["stage_idempotency_key"],
        completed_at=row["completed_at"],
        output_payload=dict(payload or {}),
    )


class PostgresCycleStore:
    """Production-durable PostgreSQL CycleStorePort backed by ``orbi_memory.dreaming_*``."""

    is_durable: bool = True

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def create_cycle(self, cycle: DreamingCycle) -> DreamingCycle:
        results_json = json.dumps([r.to_dict() for r in cycle.consolidation_results])
        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_memory.dreaming_cycles (
                    cycle_id, tenant_id, actor_user_id, actor_principal, state, trigger,
                    window_start, window_end, idempotency_key,
                    experience_count, episode_count, pattern_count, candidate_count,
                    consolidation_results_json, checkpoint_stage, error_code, error_message,
                    version, locked_by, lease_token, lease_expires_at, retryable_failure,
                    created_at, updated_at, completed_at
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s, %s,
                    %s::jsonb, %s, %s, %s,
                    %s, %s, %s, %s, %s,
                    %s, %s, %s
                )
                ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
                """,
                (
                    cycle.cycle_id,
                    cycle.tenant_id,
                    cycle.actor_user_id,
                    cycle.actor_principal,
                    cycle.state.value,
                    cycle.trigger,
                    cycle.window_start,
                    cycle.window_end,
                    cycle.idempotency_key,
                    cycle.experience_count,
                    cycle.episode_count,
                    cycle.pattern_count,
                    cycle.candidate_count,
                    results_json,
                    cycle.checkpoint_stage,
                    cycle.error_code,
                    cycle.error_message,
                    cycle.version,
                    cycle.locked_by,
                    cycle.lease_token,
                    cycle.lease_expires_at,
                    cycle.retryable_failure,
                    cycle.created_at,
                    cycle.updated_at,
                    cycle.completed_at,
                ),
            )
            row = conn.execute(
                """
                SELECT * FROM orbi_memory.dreaming_cycles
                WHERE tenant_id = %s AND idempotency_key = %s
                """,
                (cycle.tenant_id, cycle.idempotency_key),
            ).fetchone()
            assert row is not None
            return _row_to_cycle(row)

    def get_cycle(self, *, tenant_id: UUID, cycle_id: UUID) -> DreamingCycle | None:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM orbi_memory.dreaming_cycles
                WHERE tenant_id = %s AND cycle_id = %s
                """,
                (tenant_id, cycle_id),
            ).fetchone()
            return _row_to_cycle(row) if row is not None else None

    def get_cycle_by_idempotency_key(
        self,
        *,
        tenant_id: UUID,
        idempotency_key: str,
    ) -> DreamingCycle | None:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM orbi_memory.dreaming_cycles
                WHERE tenant_id = %s AND idempotency_key = %s
                """,
                (tenant_id, idempotency_key),
            ).fetchone()
            return _row_to_cycle(row) if row is not None else None

    def update_cycle(
        self,
        cycle: DreamingCycle,
        *,
        expected_version: int | None = None,
    ) -> DreamingCycle:
        results_json = json.dumps([r.to_dict() for r in cycle.consolidation_results])
        with self._pools.memory_connection() as conn:
            if expected_version is not None:
                row = conn.execute(
                    """
                    UPDATE orbi_memory.dreaming_cycles
                    SET state = %s,
                        experience_count = %s,
                        episode_count = %s,
                        pattern_count = %s,
                        candidate_count = %s,
                        consolidation_results_json = %s::jsonb,
                        checkpoint_stage = %s,
                        error_code = %s,
                        error_message = %s,
                        locked_by = %s,
                        lease_token = %s,
                        lease_expires_at = %s,
                        retryable_failure = %s,
                        updated_at = %s,
                        completed_at = %s,
                        version = version + 1
                    WHERE tenant_id = %s AND cycle_id = %s AND version = %s
                    RETURNING *
                    """,
                    (
                        cycle.state.value,
                        cycle.experience_count,
                        cycle.episode_count,
                        cycle.pattern_count,
                        cycle.candidate_count,
                        results_json,
                        cycle.checkpoint_stage,
                        cycle.error_code,
                        cycle.error_message,
                        cycle.locked_by,
                        cycle.lease_token,
                        cycle.lease_expires_at,
                        cycle.retryable_failure,
                        cycle.updated_at,
                        cycle.completed_at,
                        cycle.tenant_id,
                        cycle.cycle_id,
                        expected_version,
                    ),
                ).fetchone()
                if row is None:
                    exists = conn.execute(
                        "SELECT version FROM orbi_memory.dreaming_cycles WHERE tenant_id = %s AND cycle_id = %s",
                        (cycle.tenant_id, cycle.cycle_id),
                    ).fetchone()
                    if exists is None:
                        raise KeyError(f"Unknown dreaming cycle: {cycle.cycle_id}")
                    raise StaleCycleVersionError(
                        f"Stale cycle update for {cycle.cycle_id}: expected v{expected_version}, found v{exists['version']}"
                    )
                return _row_to_cycle(row)

            row = conn.execute(
                """
                UPDATE orbi_memory.dreaming_cycles
                SET state = %s,
                    experience_count = %s,
                    episode_count = %s,
                    pattern_count = %s,
                    candidate_count = %s,
                    consolidation_results_json = %s::jsonb,
                    checkpoint_stage = %s,
                    error_code = %s,
                    error_message = %s,
                    locked_by = %s,
                    lease_token = %s,
                    lease_expires_at = %s,
                    retryable_failure = %s,
                    updated_at = %s,
                    completed_at = %s,
                    version = version + 1
                WHERE tenant_id = %s AND cycle_id = %s
                RETURNING *
                """,
                (
                    cycle.state.value,
                    cycle.experience_count,
                    cycle.episode_count,
                    cycle.pattern_count,
                    cycle.candidate_count,
                    results_json,
                    cycle.checkpoint_stage,
                    cycle.error_code,
                    cycle.error_message,
                    cycle.locked_by,
                    cycle.lease_token,
                    cycle.lease_expires_at,
                    cycle.retryable_failure,
                    cycle.updated_at,
                    cycle.completed_at,
                    cycle.tenant_id,
                    cycle.cycle_id,
                ),
            ).fetchone()
            if row is None:
                raise KeyError(f"Unknown dreaming cycle: {cycle.cycle_id}")
            return _row_to_cycle(row)

    def acquire_lease(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        worker_id: str,
        lease_ttl_seconds: int,
        now_utc: datetime,
    ) -> DreamingCycle | None:
        token = uuid4()
        expires_at = now_utc + timedelta(seconds=lease_ttl_seconds)
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                UPDATE orbi_memory.dreaming_cycles
                SET locked_by = %s,
                    lease_token = %s,
                    lease_expires_at = %s,
                    updated_at = %s,
                    version = version + 1
                WHERE tenant_id = %s
                  AND cycle_id = %s
                  AND state NOT IN ('COMPLETED', 'CANCELLED')
                  AND (lease_token IS NULL OR lease_expires_at IS NULL OR lease_expires_at <= %s OR locked_by = %s)
                RETURNING *
                """,
                (worker_id, token, expires_at, now_utc, tenant_id, cycle_id, now_utc, worker_id),
            ).fetchone()
            return _row_to_cycle(row) if row is not None else None

    def release_lease(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        lease_token: UUID,
    ) -> None:
        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.dreaming_cycles
                SET locked_by = NULL,
                    lease_token = NULL,
                    lease_expires_at = NULL,
                    version = version + 1
                WHERE tenant_id = %s AND cycle_id = %s AND lease_token = %s
                """,
                (tenant_id, cycle_id, lease_token),
            )

    def reclaim_expired_leases(self, *, now_utc: datetime) -> tuple[UUID, ...]:
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                """
                SELECT cycle_id
                FROM orbi_memory.dreaming_cycles
                WHERE state = ANY(%s)
                  AND lease_expires_at IS NOT NULL
                  AND lease_expires_at <= %s
                ORDER BY lease_expires_at ASC
                FOR UPDATE SKIP LOCKED
                """,
                (list(_ACTIVE_LEASE_STATES), now_utc),
            ).fetchall()
            reclaimed: list[UUID] = []
            for row in rows:
                cid = row["cycle_id"]
                conn.execute(
                    """
                    UPDATE orbi_memory.dreaming_cycles
                    SET state = 'RECOVERABLE',
                        locked_by = NULL,
                        lease_token = NULL,
                        lease_expires_at = NULL,
                        error_code = 'LEASE_EXPIRED',
                        error_message = 'Worker lease expired before completion',
                        updated_at = %s,
                        version = version + 1
                    WHERE cycle_id = %s
                    """,
                    (now_utc, cid),
                )
                reclaimed.append(cid)
            return tuple(reclaimed)

    def list_recoverable_cycles(
        self,
        *,
        tenant_id: UUID | None = None,
        limit: int = 20,
    ) -> Sequence[DreamingCycle]:
        with self._pools.memory_connection() as conn:
            if tenant_id is not None:
                rows = conn.execute(
                    """
                    SELECT * FROM orbi_memory.dreaming_cycles
                    WHERE tenant_id = %s
                      AND (state IN ('PENDING', 'RECOVERABLE', 'PAUSED') OR (state = 'FAILED' AND retryable_failure = TRUE))
                    ORDER BY created_at ASC, cycle_id ASC
                    LIMIT %s
                    """,
                    (tenant_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM orbi_memory.dreaming_cycles
                    WHERE state IN ('PENDING', 'RECOVERABLE', 'PAUSED')
                       OR (state = 'FAILED' AND retryable_failure = TRUE)
                    ORDER BY created_at ASC, cycle_id ASC
                    LIMIT %s
                    """,
                    (limit,),
                ).fetchall()
            return tuple(_row_to_cycle(r) for r in rows)

    def _assert_lease_in_conn(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        lease_token: UUID | None,
    ) -> None:
        if lease_token is None:
            return
        row = conn.execute(
            "SELECT lease_token, lease_expires_at FROM orbi_memory.dreaming_cycles WHERE tenant_id = %s AND cycle_id = %s FOR SHARE",
            (tenant_id, cycle_id),
        ).fetchone()
        if row is None:
            raise KeyError(f"Unknown dreaming cycle: {cycle_id}")
        if row["lease_token"] != lease_token:
            raise CycleLeaseConflictError(f"Stale or lost lease token for cycle {cycle_id}")
        exp = row.get("lease_expires_at")
        if exp is not None and exp <= datetime.now(timezone.utc):
            raise CycleLeaseConflictError(f"Expired lease token for cycle {cycle_id}")

    def save_stage_checkpoint(
        self,
        checkpoint: CycleStageCheckpoint,
        *,
        lease_token: UUID | None = None,
    ) -> CycleStageCheckpoint:
        payload_json = json.dumps(checkpoint.output_payload)
        with self._pools.memory_connection() as conn:
            self._assert_lease_in_conn(
                conn,
                tenant_id=checkpoint.tenant_id,
                cycle_id=checkpoint.cycle_id,
                lease_token=lease_token,
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.dreaming_stage_checkpoints (
                    cycle_id, tenant_id, stage, stage_idempotency_key, completed_at, output_payload
                )
                VALUES (%s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (cycle_id, stage) DO NOTHING
                """,
                (
                    checkpoint.cycle_id,
                    checkpoint.tenant_id,
                    checkpoint.stage.value,
                    checkpoint.stage_idempotency_key,
                    checkpoint.completed_at,
                    payload_json,
                ),
            )
            row = conn.execute(
                """
                SELECT * FROM orbi_memory.dreaming_stage_checkpoints
                WHERE tenant_id = %s AND cycle_id = %s AND stage = %s
                """,
                (checkpoint.tenant_id, checkpoint.cycle_id, checkpoint.stage.value),
            ).fetchone()
            assert row is not None
            return _row_to_checkpoint(row)

    def get_stage_checkpoint(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        stage: DreamingStage,
    ) -> CycleStageCheckpoint | None:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM orbi_memory.dreaming_stage_checkpoints
                WHERE tenant_id = %s AND cycle_id = %s AND stage = %s
                """,
                (tenant_id, cycle_id, stage.value),
            ).fetchone()
            return _row_to_checkpoint(row) if row is not None else None

    def get_latest_checkpoint(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
    ) -> CycleStageCheckpoint | None:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                SELECT * FROM orbi_memory.dreaming_stage_checkpoints
                WHERE tenant_id = %s AND cycle_id = %s
                ORDER BY {_STAGE_RANK_SQL} DESC
                LIMIT 1
                """,
                (tenant_id, cycle_id),
            ).fetchone()
            return _row_to_checkpoint(row) if row is not None else None

    def save_candidates_and_provenance(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
        candidates: Sequence[MemoryCandidate],
        provenance_records: Sequence[ProvenanceRecord],
        consolidation_results: Sequence[ConsolidationResult],
        lease_token: UUID | None = None,
    ) -> None:
        prov_by_cid = {r.candidate_id: r for r in provenance_records}
        res_by_cid = {r.candidate_id: r for r in consolidation_results}
        with self._pools.memory_connection() as conn:
            self._assert_lease_in_conn(
                conn,
                tenant_id=tenant_id,
                cycle_id=cycle_id,
                lease_token=lease_token,
            )
            for cand in candidates:
                prov = prov_by_cid[cand.candidate_id]
                res = res_by_cid[cand.candidate_id]
                conn.execute(
                    """
                    INSERT INTO orbi_memory.dreaming_candidates_and_provenance (
                        candidate_id, cycle_id, tenant_id, reference_key,
                        candidate_json, provenance_json, consolidation_result_json
                    )
                    VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s::jsonb)
                    ON CONFLICT (candidate_id) DO NOTHING
                    """,
                    (
                        cand.candidate_id,
                        cycle_id,
                        tenant_id,
                        prov.reference_key,
                        json.dumps(cand.to_dict()),
                        json.dumps(prov.to_dict()),
                        json.dumps(res.to_dict()),
                    ),
                )

    def get_candidates(
        self,
        *,
        tenant_id: UUID,
        cycle_id: UUID,
    ) -> Sequence[MemoryCandidate]:
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                """
                SELECT candidate_json FROM orbi_memory.dreaming_candidates_and_provenance
                WHERE tenant_id = %s AND cycle_id = %s
                ORDER BY created_at ASC, candidate_id ASC
                """,
                (tenant_id, cycle_id),
            ).fetchall()
            out: list[MemoryCandidate] = []
            for row in rows:
                payload = row["candidate_json"]
                if isinstance(payload, str):
                    payload = json.loads(payload)
                out.append(MemoryCandidate.from_dict(payload))
            return tuple(out)

    def resolve_provenance(
        self,
        *,
        tenant_id: UUID,
        reference_key: str,
    ) -> ProvenanceRecord | None:
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT provenance_json FROM orbi_memory.dreaming_candidates_and_provenance
                WHERE tenant_id = %s AND reference_key = %s
                """,
                (tenant_id, reference_key),
            ).fetchone()
            if row is None:
                return None
            payload = row["provenance_json"]
            if isinstance(payload, str):
                payload = json.loads(payload)
            return ProvenanceRecord.from_dict(payload)
