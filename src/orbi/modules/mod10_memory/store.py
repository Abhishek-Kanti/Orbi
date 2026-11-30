"""MOD-10: M6.1 PostgreSQL memory catalog, relational graph store, and tombstone deletion foundation."""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAError, TupleKey, format_ref
from orbi.modules.mod10_memory.authz_gate import BranchAuthzFilter
from orbi.modules.mod10_memory.bitemporal import build_bitemporal_sql_predicate
from orbi.modules.mod10_memory.embeddings import (
    EmbeddingPort,
    EmbeddingSpaceIdentity,
    format_pgvector_literal,
)
from orbi.modules.mod10_memory.errors import (
    EmbeddingError,
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryDeletionError,
    MemoryNotFoundError,
    MemorySharingConfirmationRequiredError,
    MemoryTenantMismatchError,
)
from orbi.modules.mod10_memory.models import (
    DeletionReconcileSummary,
    DeletionRequestRecord,
    DeletionState,
    EmbeddingReconcileSummary,
    EmbeddingSyncState,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    GraphPathProjection,
    GraphTraversalResult,
    MemoryAuthContext,
    MemoryEdgeProjection,
    MemoryEmbeddingRecord,
    MemoryEntityProjection,
    MemorySearchResult,
    MemoryUnit,
    ResolutionOrigin,
    SyncState,
    TemporalConstraint,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod10_memory.policy import MemoryVisibilityPolicy
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_LOGGER = logging.getLogger("orbi.mod10_memory")

_MEMORY_UNIT_COLUMNS = """
    memory_unit_id,
    tenant_id,
    created_by_user_id,
    owner_principal,
    subject_entity_ids,
    visibility_scope,
    sharing_basis,
    is_sensitive,
    content,
    summary,
    content_hash,
    source_provenance,
    corroborating_provenance,
    confirmation_count,
    last_confirmed_at,
    trust_tier,
    confidence,
    source_task_id,
    resolution_origin,
    valid_from,
    valid_to,
    recorded_from,
    recorded_to,
    superseded_by,
    deletion_state,
    deleted_at,
    deletion_request_id,
    sync_state,
    embedding_sync_state,
    created_at,
    updated_at
"""

_EMBEDDING_COLUMNS = """
    embedding_id,
    tenant_id,
    memory_unit_id,
    embedding_provider,
    embedding_model,
    embedding_config_hash,
    embedding_dim,
    content_hash,
    created_at,
    updated_at
"""

_DELETION_REQUEST_COLUMNS = """
    deletion_request_id,
    tenant_id,
    requested_by_user_id,
    requested_by_principal,
    target_memory_unit_ids,
    status,
    deletion_dependency_manifest,
    pg_lexical_done,
    vector_done,
    graph_recomputed_done,
    openfga_done,
    last_error,
    completed_at,
    created_at,
    updated_at
"""


_CANONICAL_HASH_TOKEN_RE = re.compile(r"[a-z0-9]+")


def compute_memory_content_hash(content: str) -> str:
    """Compute canonical SHA-256 hex digest of normalized memory content.

    Used strictly as an ingestion-time duplicate-detection signal within a single scope
    and for redacted audit digests — NEVER as a cross-scope or fusion merge key.
    """
    normalized = " ".join(content.strip().split())
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def compute_canonical_memory_content_hash(content: str) -> str:
    """Compute case- and punctuation-insensitive SHA-256 digest for tombstone anti-resurrection."""
    tokens = _CANONICAL_HASH_TOKEN_RE.findall(content.lower())
    normalized = " ".join(tokens) if tokens else " ".join(content.strip().lower().split())
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def _row_to_memory_unit(row: Mapping[str, Any]) -> MemoryUnit:
    return MemoryUnit(
        memory_unit_id=row["memory_unit_id"],
        tenant_id=row["tenant_id"],
        created_by_user_id=row["created_by_user_id"],
        owner_principal=row["owner_principal"],
        subject_entity_ids=tuple(row["subject_entity_ids"] or ()),
        visibility_scope=VisibilityScope(row["visibility_scope"]),
        sharing_basis=row["sharing_basis"],
        is_sensitive=bool(row["is_sensitive"]),
        content=row["content"],
        summary=row["summary"],
        content_hash=row["content_hash"],
        source_provenance=row["source_provenance"],
        corroborating_provenance=tuple(row["corroborating_provenance"] or ()),
        confirmation_count=int(row["confirmation_count"]),
        last_confirmed_at=row["last_confirmed_at"],
        trust_tier=TrustTier(row["trust_tier"]),
        confidence=float(row["confidence"]),
        source_task_id=row["source_task_id"],
        resolution_origin=ResolutionOrigin(row["resolution_origin"]),
        valid_from=row["valid_from"],
        valid_to=row["valid_to"],
        recorded_from=row["recorded_from"],
        recorded_to=row["recorded_to"],
        superseded_by=row["superseded_by"],
        deletion_state=DeletionState(row["deletion_state"]),
        deleted_at=row["deleted_at"],
        deletion_request_id=row["deletion_request_id"],
        sync_state=SyncState(row["sync_state"]),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        embedding_sync_state=EmbeddingSyncState(
            row.get("embedding_sync_state") or EmbeddingSyncState.PENDING.value
        ),
    )


def _row_to_embedding_record(row: Mapping[str, Any]) -> MemoryEmbeddingRecord:
    return MemoryEmbeddingRecord(
        embedding_id=row["embedding_id"],
        tenant_id=row["tenant_id"],
        memory_unit_id=row["memory_unit_id"],
        embedding_provider=row["embedding_provider"],
        embedding_model=row["embedding_model"],
        embedding_config_hash=row["embedding_config_hash"],
        embedding_dim=int(row["embedding_dim"]),
        content_hash=row["content_hash"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def build_memory_embedding_text(*, summary: str | None, content: str | None) -> str:
    """Build deterministic document text for embedding a ``MemoryUnit``."""
    clean_content = (content or "").strip()
    clean_summary = (summary or "").strip()
    if clean_summary and clean_content and clean_summary != clean_content:
        return f"{clean_summary}\n{clean_content}"
    return clean_content or clean_summary


def _row_to_deletion_request(row: Mapping[str, Any]) -> DeletionRequestRecord:
    return DeletionRequestRecord(
        deletion_request_id=row["deletion_request_id"],
        tenant_id=row["tenant_id"],
        requested_by_user_id=row["requested_by_user_id"],
        requested_by_principal=row["requested_by_principal"],
        target_memory_unit_ids=tuple(row["target_memory_unit_ids"] or ()),
        status=DeletionState(row["status"]),
        deletion_dependency_manifest=dict(row["deletion_dependency_manifest"] or {}),
        pg_lexical_done=bool(row["pg_lexical_done"]),
        vector_done=bool(row["vector_done"]),
        graph_recomputed_done=bool(row["graph_recomputed_done"]),
        openfga_done=bool(row["openfga_done"]),
        last_error=row["last_error"],
        completed_at=row["completed_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


class MemoryFoundationStore:
    """M6.1 authoritative memory catalog, relational graph, and tombstone deletion foundation."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        authz_service: AuthorizationService,
        audit_service: AuditService,
        visibility_policy: MemoryVisibilityPolicy | None = None,
        embedding_adapter: EmbeddingPort | None = None,
    ) -> None:
        self._pools = pools
        self._authz_service = authz_service
        self._audit_service = audit_service
        self._visibility_policy = visibility_policy or MemoryVisibilityPolicy()
        self._authz_gate = BranchAuthzFilter(pools, authz_service=authz_service)
        self._embedding_adapter = embedding_adapter

    @property
    def pools(self) -> DatabasePools:
        """Expose underlying ``DatabasePools`` for MOD-10 retrieval branch wiring."""
        return self._pools

    @property
    def embedding_adapter(self) -> EmbeddingPort | None:
        """Return configured provider-independent ``EmbeddingPort``, if enabled."""
        return self._embedding_adapter

    @property
    def authz_gate(self) -> BranchAuthzFilter:
        """Expose the Stage-3 pre-fusion PostgreSQL tombstone + OpenFGA gate."""
        return self._authz_gate

    @property
    def visibility_policy(self) -> MemoryVisibilityPolicy:
        """Expose the deterministic visibility policy."""
        return self._visibility_policy

    def create_memory_unit(
        self,
        *,
        tenant_id: UUID,
        created_by_user_id: UUID,
        content: str,
        summary: str = "",
        subject_entity_ids: Sequence[str] = (),
        proposed_visibility: VisibilityScope | None = None,
        explicit_user_confirmation: bool = False,
        approved_sharing_rule_id: str | None = None,
        category: str | None = None,
        is_sensitive: bool = False,
        custom_reader_user_ids: Sequence[UUID] = (),
        source_provenance: str = "user:direct",
        trust_tier: TrustTier = TrustTier.USER_EXPLICIT,
        confidence: float = 1.0,
        source_task_id: UUID | None = None,
        valid_from: datetime | None = None,
        valid_to: datetime | None = None,
        graph_entities: Sequence[GraphEntityAssertionInput] = (),
        graph_edges: Sequence[GraphEdgeInput] = (),
        correlation_id: UUID | None = None,
    ) -> MemoryUnit:
        """Persist a new ``MemoryUnit`` with coordinated tenant checks, OpenFGA tuples, and audit."""
        cleaned_content = content.strip()
        if not cleaned_content:
            raise ValueError("Memory content must not be empty")
        if not (0.0 <= confidence <= 1.0):
            raise ValueError("confidence must be between 0.0 and 1.0")
        if valid_from is not None and (valid_from.tzinfo is None or valid_from.utcoffset() is None):
            raise ValueError("valid_from must be timezone-aware")
        if valid_to is not None and (valid_to.tzinfo is None or valid_to.utcoffset() is None):
            raise ValueError("valid_to must be timezone-aware")

        corr_id = correlation_id or uuid4()
        now_utc = datetime.now(timezone.utc)
        resolved_valid_from = valid_from or now_utc
        if valid_to is not None and valid_to < resolved_valid_from:
            raise ValueError("valid_to must be >= valid_from")

        # 1. Deterministic MOD-10 visibility classification (defaults to PRIVATE_USER).
        decision = self._visibility_policy.evaluate(
            tenant_id=tenant_id,
            proposed_visibility=proposed_visibility,
            explicit_user_confirmation=explicit_user_confirmation,
            approved_sharing_rule_id=approved_sharing_rule_id,
            category=category,
            is_sensitive=is_sensitive,
            custom_reader_user_ids=custom_reader_user_ids,
        )
        if decision.requires_user_confirmation:
            raise MemorySharingConfirmationRequiredError(
                f"Sharing memory requires explicit user confirmation or an approved rule ({decision.reason})"
            )

        resolved_visibility = decision.resolved_visibility
        sharing_basis = decision.sharing_basis
        owner_principal = format_ref("user", created_by_user_id)
        tenant_ref = format_ref("tenant", tenant_id)

        # 2. Verify MOD-09 sharing authorization before creating any shared/custom-ACL memory.
        if resolved_visibility in (VisibilityScope.SHARED_TENANT, VisibilityScope.CUSTOM_ACL):
            share_authz = self._authz_service.authorize_memory_share(
                tenant_id=tenant_id,
                user_id=created_by_user_id,
                correlation_id=corr_id,
            )
            if share_authz.failed_closed:
                raise MemoryAuthorizationUnavailableError(
                    f"Cannot verify sharing authorization fail-closed: {share_authz.reason}"
                )
            if not share_authz.allowed:
                raise MemoryAuthorizationError(
                    f"Contributor {owner_principal} is not authorized to share in {tenant_ref}"
                )

        memory_unit_id = uuid4()
        content_hash = compute_memory_content_hash(cleaned_content)
        normalized_subjects = list(
            dict.fromkeys(s.strip() for s in subject_entity_ids if isinstance(s, str) and s.strip())
        )
        normalized_custom_readers = [
            str(uid) for uid in dict.fromkeys(custom_reader_user_ids)
        ]
        resolved_summary = summary.strip() or cleaned_content[:240]
        outbox_event_id = uuid4()
        embedding_outbox_event_id = uuid4()

        # 3. Short atomic PostgreSQL transaction FIRST (zero OpenFGA HTTP I/O inside transaction).
        #    Commits memory_units + graph projections + durable ACL_UPDATE outbox + MOD-15 audit.
        with self._pools.memory_connection() as conn:
            # Explicit transactional tenant membership checks (in addition to composite FK).
            self._require_tenant_member(conn, tenant_id=tenant_id, user_id=created_by_user_id)
            if resolved_visibility == VisibilityScope.CUSTOM_ACL:
                for reader_uid in dict.fromkeys(custom_reader_user_ids):
                    self._require_tenant_member(conn, tenant_id=tenant_id, user_id=reader_uid)

            row = conn.execute(
                f"""
                INSERT INTO orbi_memory.memory_units (
                    memory_unit_id,
                    tenant_id,
                    created_by_user_id,
                    owner_principal,
                    subject_entity_ids,
                    visibility_scope,
                    sharing_basis,
                    is_sensitive,
                    content,
                    summary,
                    content_hash,
                    source_provenance,
                    corroborating_provenance,
                    confirmation_count,
                    trust_tier,
                    confidence,
                    source_task_id,
                    resolution_origin,
                    valid_from,
                    valid_to,
                    recorded_from,
                    deletion_state,
                    sync_state
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    '[]'::jsonb, 1, %s, %s, %s, %s, %s, %s, %s, 'ACTIVE', 'PENDING_OUTBOX'
                )
                RETURNING {_MEMORY_UNIT_COLUMNS}
                """,
                (
                    memory_unit_id,
                    tenant_id,
                    created_by_user_id,
                    owner_principal,
                    normalized_subjects,
                    resolved_visibility.value,
                    sharing_basis,
                    is_sensitive,
                    cleaned_content,
                    resolved_summary,
                    content_hash,
                    source_provenance,
                    trust_tier.value,
                    float(confidence),
                    source_task_id,
                    ResolutionOrigin.CREATE.value,
                    resolved_valid_from,
                    valid_to,
                    now_utc,
                ),
            ).fetchone()
            assert row is not None
            unit = _row_to_memory_unit(row)

            self._write_graph_projections(
                conn,
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                graph_entities=graph_entities,
                graph_edges=graph_edges,
            )

            outbox_payload: dict[str, Any] = {
                "memory_unit_id": str(memory_unit_id),
                "content_hash": content_hash,
                "graph_entity_count": len(graph_entities),
                "graph_edge_count": len(graph_edges),
            }
            if resolved_visibility == VisibilityScope.CUSTOM_ACL and normalized_custom_readers:
                outbox_payload["custom_reader_user_ids"] = normalized_custom_readers

            conn.execute(
                """
                INSERT INTO orbi_memory.memory_sync_outbox (
                    event_id,
                    tenant_id,
                    memory_unit_id,
                    op_type,
                    payload,
                    status
                )
                VALUES (%s, %s, %s, 'ACL_UPDATE', %s, 'PENDING')
                """,
                (
                    outbox_event_id,
                    tenant_id,
                    memory_unit_id,
                    Jsonb(outbox_payload),
                ),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_sync_outbox (
                    event_id,
                    tenant_id,
                    memory_unit_id,
                    op_type,
                    payload,
                    status
                )
                VALUES (%s, %s, %s, 'UPSERT', %s, 'PENDING')
                """,
                (
                    embedding_outbox_event_id,
                    tenant_id,
                    memory_unit_id,
                    Jsonb(
                        {
                            "memory_unit_id": str(memory_unit_id),
                            "content_hash": content_hash,
                            "operation": "EMBEDDING_UPSERT",
                        }
                    ),
                ),
            )

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=tenant_id,
                task_id=source_task_id,
                event_type="memory.unit.created",
                actor=owner_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "memory_unit_id": str(memory_unit_id),
                    "visibility_scope": resolved_visibility.value,
                    "sharing_basis": sharing_basis,
                    "trust_tier": trust_tier.value,
                    "is_sensitive": is_sensitive,
                    "content_hash": content_hash,
                    "subject_count": len(normalized_subjects),
                    "graph_entity_count": len(graph_entities),
                    "graph_edge_count": len(graph_edges),
                    "outbox_event_id": str(outbox_event_id),
                    "embedding_outbox_event_id": str(embedding_outbox_event_id),
                },
                conn=conn,
            )

        # 4. Immediate post-commit OpenFGA convergence driven from latest PG state via outbox.
        #    If OpenFGA fails/times out, the durable PENDING outbox row remains for reconciliation
        #    and Gate B (OpenFGA) stays fail-closed (zero unauthorized exposure).
        self.sync_acl_outbox_event(
            tenant_id=tenant_id,
            event_id=outbox_event_id,
            worker_id="inline:create_memory_unit",
            actor=owner_principal,
            correlation_id=corr_id,
        )

        # 5. Best-effort post-commit embedding sync (strictly outside PG transaction; provider
        #    failures NEVER fail memory creation and leave UPSERT PENDING for retry).
        if self._embedding_adapter is not None:
            self.sync_embedding_outbox_event(
                tenant_id=tenant_id,
                event_id=embedding_outbox_event_id,
                worker_id="inline:create_memory_unit",
                actor=owner_principal,
                correlation_id=corr_id,
                reraise_on_failure=False,
            )

        refreshed = self.get_memory_unit(memory_unit_id)
        if refreshed is not None:
            unit = refreshed

        log_event(
            _LOGGER,
            logging.INFO,
            "memory.unit.created",
            "Created governed MemoryUnit in orbi_memory",
            module="MOD-10",
            task_id=source_task_id,
            correlation_id=corr_id,
            metadata={
                "memory_unit_id": str(memory_unit_id),
                "visibility_scope": resolved_visibility.value,
                "sharing_basis": sharing_basis,
                "trust_tier": trust_tier.value,
                "is_sensitive": is_sensitive,
                "sync_state": unit.sync_state.value,
                "graph_entity_count": len(graph_entities),
                "graph_edge_count": len(graph_edges),
            },
        )
        return unit

    def _derive_desired_tuples(
        self,
        unit: MemoryUnit | None,
        *,
        custom_reader_user_ids: Sequence[str] = (),
    ) -> set[TupleKey]:
        """Derive exact desired OpenFGA tuples strictly from latest authoritative PG state."""
        if unit is None or unit.deletion_state != DeletionState.ACTIVE:
            return set()

        mem_ref = format_ref("memory_unit", unit.memory_unit_id)
        tenant_ref = format_ref("tenant", unit.tenant_id)
        desired: set[TupleKey] = {
            TupleKey(user=unit.owner_principal, relation="owner_principal", object=mem_ref),
            TupleKey(user=tenant_ref, relation="tenant", object=mem_ref),
        }
        if unit.visibility_scope == VisibilityScope.SHARED_TENANT:
            desired.add(TupleKey(user=tenant_ref, relation="shared_tenant", object=mem_ref))
        elif unit.visibility_scope == VisibilityScope.CUSTOM_ACL:
            for raw_uid in dict.fromkeys(custom_reader_user_ids):
                desired.add(
                    TupleKey(
                        user=format_ref("user", raw_uid),
                        relation="reader",
                        object=mem_ref,
                    )
                )
        return desired

    def _converge_memory_acl_to_latest_state(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        custom_reader_user_ids: Sequence[str] = (),
        actor: str = "system:memory_acl_reconciler",
        correlation_id: UUID | None = None,
    ) -> tuple[int, int]:
        """Converge OpenFGA tuples to the latest authoritative PostgreSQL state (revoke-first)."""
        unit = self.get_memory_unit(memory_unit_id)
        if unit is not None and unit.tenant_id != tenant_id:
            raise MemoryTenantMismatchError("Outbox event tenant_id does not match MemoryUnit")

        desired = self._derive_desired_tuples(
            unit,
            custom_reader_user_ids=custom_reader_user_ids,
        )
        mem_ref = format_ref("memory_unit", memory_unit_id)
        current = set(self._authz_service.read_object_tuples(obj=mem_ref))

        to_delete = sorted(current - desired, key=lambda t: (t.object, t.relation, t.user))
        to_write = sorted(desired - current, key=lambda t: (t.object, t.relation, t.user))

        # Fail-closed ordering: always revoke obsolete tuples BEFORE writing any new tuples.
        if to_delete:
            self._authz_service.delete_entity_tuples(
                deletes=to_delete,
                actor=actor,
                correlation_id=correlation_id,
            )
        if to_write:
            self._authz_service.register_entity_tuples(
                writes=to_write,
                actor=actor,
                correlation_id=correlation_id,
            )
        return len(to_delete), len(to_write)

    def sync_acl_outbox_event(
        self,
        *,
        tenant_id: UUID,
        event_id: UUID,
        worker_id: str = "inline:memory_acl_sync",
        actor: str = "system:memory_acl_sync",
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        correlation_id: UUID | None = None,
    ) -> bool:
        """Claim and execute a single ``memory_sync_outbox`` ACL convergence event."""
        corr_id = correlation_id or uuid4()

        # Short claim transaction (no OpenFGA network I/O held under DB lock).
        with self._pools.memory_connection() as conn:
            claimed = conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'PROCESSING',
                    claimed_by_worker_id = %s,
                    locked_until = now() + (%s::double precision * interval '1 second'),
                    updated_at = now()
                WHERE tenant_id = %s
                  AND event_id = %s
                  AND status IN ('PENDING', 'PROCESSING')
                  AND (status = 'PENDING' OR locked_until IS NULL OR locked_until <= now())
                RETURNING event_id, tenant_id, memory_unit_id, payload, attempt_count
                """,
                (worker_id, float(lease_ttl_seconds), tenant_id, event_id),
            ).fetchone()
        if claimed is None:
            return False

        return self._execute_claimed_acl_event(
            claimed=claimed,
            worker_id=worker_id,
            actor=actor,
            max_attempts=max_attempts,
            correlation_id=corr_id,
            reraise_on_failure=True,
        )

    def reconcile_pending_acl_sync(
        self,
        *,
        worker_id: str = "mod10-acl-reconciler",
        batch_size: int = 20,
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        ignore_backoff: bool = False,
        correlation_id: UUID | None = None,
    ) -> dict[str, int]:
        """Claim due/stale-lease ACL outbox events via SKIP LOCKED and converge OpenFGA state."""
        corr_id = correlation_id or uuid4()
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")

        # 1. Atomically claim a batch of due/expired-lease outbox rows and release DB lock.
        with self._pools.memory_connection() as conn:
            backoff_clause = "" if ignore_backoff else "AND next_attempt_at <= now()"
            rows = conn.execute(
                f"""
                WITH due AS (
                    SELECT event_id
                    FROM orbi_memory.memory_sync_outbox
                    WHERE op_type = 'ACL_UPDATE'
                      AND (
                          (status = 'PENDING' {backoff_clause})
                          OR (status = 'PROCESSING' AND (locked_until IS NULL OR locked_until <= now()))
                      )
                    ORDER BY created_at ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE orbi_memory.memory_sync_outbox o
                SET status = 'PROCESSING',
                    claimed_by_worker_id = %s,
                    locked_until = now() + (%s::double precision * interval '1 second'),
                    updated_at = now()
                FROM due
                WHERE o.event_id = due.event_id
                RETURNING o.event_id, o.tenant_id, o.memory_unit_id, o.payload, o.attempt_count
                """,
                (int(batch_size), worker_id, float(lease_ttl_seconds)),
            ).fetchall()

        processed = 0
        failed = 0
        dead_lettered = 0
        for claimed in rows:
            ok = self._execute_claimed_acl_event(
                claimed=claimed,
                worker_id=worker_id,
                actor=f"system:{worker_id}",
                max_attempts=max_attempts,
                correlation_id=corr_id,
                reraise_on_failure=False,
            )
            if ok:
                processed += 1
            else:
                failed += 1
                if int(claimed["attempt_count"]) + 1 >= max_attempts:
                    dead_lettered += 1

        return {
            "claimed": len(rows),
            "processed": processed,
            "failed": failed,
            "dead_lettered": dead_lettered,
        }

    def _execute_claimed_acl_event(
        self,
        *,
        claimed: Mapping[str, Any],
        worker_id: str,
        actor: str,
        max_attempts: int,
        correlation_id: UUID,
        reraise_on_failure: bool,
    ) -> bool:
        event_id: UUID = claimed["event_id"]
        tenant_id: UUID = claimed["tenant_id"]
        memory_unit_id: UUID = claimed["memory_unit_id"]
        payload = dict(claimed["payload"] or {})
        custom_readers = tuple(str(uid) for uid in (payload.get("custom_reader_user_ids") or ()))

        try:
            deleted_count, written_count = self._converge_memory_acl_to_latest_state(
                tenant_id=tenant_id,
                memory_unit_id=memory_unit_id,
                custom_reader_user_ids=custom_readers,
                actor=actor,
                correlation_id=correlation_id,
            )
        except Exception as exc:
            next_attempt = int(claimed["attempt_count"]) + 1
            exhausted = next_attempt >= max_attempts
            new_outbox_status = "DEAD_LETTERED" if exhausted else "PENDING"
            backoff_seconds = min(60.0, float(2 ** min(next_attempt, 6)))
            err_text = f"{type(exc).__name__}: {exc}"[:400]

            with self._pools.memory_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = %s,
                        attempt_count = %s,
                        next_attempt_at = now() + (%s::double precision * interval '1 second'),
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        last_error = %s,
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (new_outbox_status, next_attempt, backoff_seconds, err_text, tenant_id, event_id),
                )
                if exhausted:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_units
                        SET sync_state = 'FAILED_DLQ',
                            updated_at = now()
                        WHERE tenant_id = %s
                          AND memory_unit_id = %s
                          AND deletion_state = 'ACTIVE'
                        """,
                        (tenant_id, memory_unit_id),
                    )
                    self._audit_service.record_event(
                        correlation_id=correlation_id,
                        tenant_id=tenant_id,
                        event_type="memory.acl.dead_lettered",
                        actor=actor,
                        outcome=AuditOutcome.FAILURE,
                        details={
                            "event_id": str(event_id),
                            "memory_unit_id": str(memory_unit_id),
                            "attempt_count": next_attempt,
                            "error": err_text,
                        },
                        conn=conn,
                    )

            log_event(
                _LOGGER,
                logging.ERROR if exhausted else logging.WARNING,
                "memory.acl.sync_failed",
                f"Failed OpenFGA ACL sync for memory_unit ({new_outbox_status})",
                module="MOD-10",
                correlation_id=correlation_id,
                metadata={
                    "event_id": str(event_id),
                    "memory_unit_id": str(memory_unit_id),
                    "worker_id": worker_id,
                    "attempt_count": next_attempt,
                    "status": new_outbox_status,
                    "error_type": type(exc).__name__,
                },
            )
            if reraise_on_failure:
                if isinstance(exc, OpenFGAError):
                    raise MemoryAuthorizationUnavailableError(
                        f"OpenFGA ACL sync failed after PostgreSQL commit (queued in outbox {event_id}): {exc}"
                    ) from exc
                raise MemoryAuthorizationUnavailableError(
                    f"ACL sync failed after PostgreSQL commit (queued in outbox {event_id}): {exc}"
                ) from exc
            return False

        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'PROCESSED',
                    claimed_by_worker_id = NULL,
                    locked_until = NULL,
                    last_error = NULL,
                    processed_at = now(),
                    updated_at = now()
                WHERE tenant_id = %s AND event_id = %s
                """,
                (tenant_id, event_id),
            )
            remaining = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s
                  AND memory_unit_id = %s
                  AND op_type = 'ACL_UPDATE'
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()
            if remaining is not None and int(remaining["cnt"]) == 0:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET sync_state = 'SYNCED',
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND memory_unit_id = %s
                      AND deletion_state = 'ACTIVE'
                    """,
                    (tenant_id, memory_unit_id),
                )

        log_event(
            _LOGGER,
            logging.INFO,
            "memory.acl.synced",
            "Converged OpenFGA tuples from authoritative PostgreSQL memory state",
            module="MOD-10",
            correlation_id=correlation_id,
            metadata={
                "event_id": str(event_id),
                "memory_unit_id": str(memory_unit_id),
                "worker_id": worker_id,
                "tuples_deleted": deleted_count,
                "tuples_written": written_count,
            },
        )
        return True

    def get_memory_embedding(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        identity: EmbeddingSpaceIdentity,
    ) -> MemoryEmbeddingRecord | None:
        """Fetch persisted embedding metadata for one exact ``(provider, model, config_hash)`` space."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_EMBEDDING_COLUMNS}
                FROM orbi_memory.memory_embeddings
                WHERE tenant_id = %s
                  AND memory_unit_id = %s
                  AND embedding_provider = %s
                  AND embedding_model = %s
                  AND embedding_config_hash = %s
                """,
                (
                    tenant_id,
                    memory_unit_id,
                    identity.provider,
                    identity.model,
                    identity.config_hash,
                ),
            ).fetchone()
            return _row_to_embedding_record(row) if row is not None else None

    def list_memory_embeddings(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
    ) -> list[MemoryEmbeddingRecord]:
        """List all persisted embedding rows for ``memory_unit_id`` within ``tenant_id``."""
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_EMBEDDING_COLUMNS}
                FROM orbi_memory.memory_embeddings
                WHERE tenant_id = %s AND memory_unit_id = %s
                ORDER BY created_at ASC, embedding_id ASC
                """,
                (tenant_id, memory_unit_id),
            ).fetchall()
            return [_row_to_embedding_record(r) for r in rows]

    def sync_embedding_outbox_event(
        self,
        *,
        tenant_id: UUID,
        event_id: UUID,
        embedding_adapter: EmbeddingPort | None = None,
        worker_id: str = "inline:memory_embedding_sync",
        actor: str = "system:memory_embedding_sync",
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        correlation_id: UUID | None = None,
        reraise_on_failure: bool = False,
    ) -> str:
        """Claim and execute a single ``op_type = 'UPSERT'`` embedding outbox event.

        Returns one of ``'indexed'``, ``'skipped'``, ``'failed'``, or ``'not_claimed'``.
        Provider network calls run strictly outside PostgreSQL transactions.
        """
        adapter = embedding_adapter or self._embedding_adapter
        if adapter is None:
            return "not_claimed"
        corr_id = correlation_id or uuid4()

        with self._pools.memory_connection() as conn:
            claimed = conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'PROCESSING',
                    claimed_by_worker_id = %s,
                    locked_until = now() + (%s::double precision * interval '1 second'),
                    updated_at = now()
                WHERE tenant_id = %s
                  AND event_id = %s
                  AND op_type = 'UPSERT'
                  AND status IN ('PENDING', 'PROCESSING')
                  AND (status = 'PENDING' OR locked_until IS NULL OR locked_until <= now())
                RETURNING event_id, tenant_id, memory_unit_id, payload, attempt_count
                """,
                (worker_id, float(lease_ttl_seconds), tenant_id, event_id),
            ).fetchone()
        if claimed is None:
            return "not_claimed"

        return self._execute_claimed_embedding_event(
            claimed=claimed,
            adapter=adapter,
            worker_id=worker_id,
            actor=actor,
            max_attempts=max_attempts,
            correlation_id=corr_id,
            reraise_on_failure=reraise_on_failure,
        )

    def reconcile_pending_embeddings(
        self,
        *,
        embedding_adapter: EmbeddingPort | None = None,
        worker_id: str = "mod10-embedding-reconciler",
        batch_size: int = 20,
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        ignore_backoff: bool = False,
        include_dead_lettered: bool = False,
        tenant_id: UUID | None = None,
        correlation_id: UUID | None = None,
    ) -> EmbeddingReconcileSummary:
        """Claim due/stale-lease ``UPSERT`` embedding outbox rows via ``SKIP LOCKED`` and index safely."""
        adapter = embedding_adapter or self._embedding_adapter
        if adapter is None:
            raise ValueError("An EmbeddingPort adapter must be configured or supplied")
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")
        corr_id = correlation_id or uuid4()

        tenant_filter = "AND tenant_id = %s" if tenant_id is not None else ""
        if include_dead_lettered:
            with self._pools.memory_connection() as conn:
                dlq_params: list[Any] = []
                if tenant_id is not None:
                    dlq_params.append(tenant_id)
                conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PENDING',
                        attempt_count = 0,
                        next_attempt_at = now(),
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        updated_at = now()
                    WHERE op_type = 'UPSERT'
                      AND status = 'DEAD_LETTERED'
                      {tenant_filter}
                    """,
                    tuple(dlq_params),
                )

        # 1. Atomically claim a batch of due/expired-lease UPSERT rows and release DB lock.
        with self._pools.memory_connection() as conn:
            backoff_clause = "" if ignore_backoff else "AND next_attempt_at <= now()"
            params: list[Any] = []
            if tenant_id is not None:
                params.append(tenant_id)
            params.extend([int(batch_size), worker_id, float(lease_ttl_seconds)])
            rows = conn.execute(
                f"""
                WITH due AS (
                    SELECT event_id
                    FROM orbi_memory.memory_sync_outbox
                    WHERE op_type = 'UPSERT'
                      {tenant_filter}
                      AND (
                          (status = 'PENDING' {backoff_clause})
                          OR (status = 'PROCESSING' AND (locked_until IS NULL OR locked_until <= now()))
                      )
                    ORDER BY created_at ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE orbi_memory.memory_sync_outbox o
                SET status = 'PROCESSING',
                    claimed_by_worker_id = %s,
                    locked_until = now() + (%s::double precision * interval '1 second'),
                    updated_at = now()
                FROM due
                WHERE o.event_id = due.event_id
                RETURNING o.event_id, o.tenant_id, o.memory_unit_id, o.payload, o.attempt_count
                """,
                tuple(params),
            ).fetchall()

        indexed = 0
        skipped = 0
        failed = 0
        dead_lettered = 0
        for claimed in rows:
            outcome = self._execute_claimed_embedding_event(
                claimed=claimed,
                adapter=adapter,
                worker_id=worker_id,
                actor=f"system:{worker_id}",
                max_attempts=max_attempts,
                correlation_id=corr_id,
                reraise_on_failure=False,
            )
            if outcome == "indexed":
                indexed += 1
            elif outcome == "skipped":
                skipped += 1
            else:
                failed += 1
                if int(claimed["attempt_count"]) + 1 >= max_attempts:
                    dead_lettered += 1

        return EmbeddingReconcileSummary(
            claimed=len(rows),
            indexed=indexed,
            skipped_stale_or_deleted=skipped,
            failed=failed,
            dead_lettered=dead_lettered,
        )

    def _execute_claimed_embedding_event(
        self,
        *,
        claimed: Mapping[str, Any],
        adapter: EmbeddingPort,
        worker_id: str,
        actor: str,
        max_attempts: int,
        correlation_id: UUID,
        reraise_on_failure: bool,
    ) -> str:
        event_id: UUID = claimed["event_id"]
        tenant_id: UUID = claimed["tenant_id"]
        memory_unit_id: UUID = claimed["memory_unit_id"]
        payload = dict(claimed["payload"] or {})
        expected_payload_hash = (
            str(payload["content_hash"]) if payload.get("content_hash") is not None else None
        )
        identity = adapter.identity

        # 1. Read authoritative MemoryUnit snapshot OUTSIDE any write lock.
        unit_snapshot = self.get_memory_unit(memory_unit_id)
        if (
            unit_snapshot is None
            or unit_snapshot.tenant_id != tenant_id
            or unit_snapshot.deletion_state != DeletionState.ACTIVE
            or unit_snapshot.content is None
        ):
            with self._pools.memory_connection() as conn:
                conn.execute(
                    """
                    DELETE FROM orbi_memory.memory_embeddings
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    """,
                    (tenant_id, memory_unit_id),
                )
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND event_id = %s
                      AND status = 'PROCESSING'
                      AND claimed_by_worker_id = %s
                    """,
                    (tenant_id, event_id, worker_id),
                )
            return "skipped"

        if expected_payload_hash is not None and unit_snapshot.content_hash != expected_payload_hash:
            # Stale outbox event referencing an older content_hash — do NOT embed or mark INDEXED.
            with self._pools.memory_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND event_id = %s
                      AND status = 'PROCESSING'
                      AND claimed_by_worker_id = %s
                    """,
                    (tenant_id, event_id, worker_id),
                )
            return "skipped"

        snapshot_hash = unit_snapshot.content_hash
        doc_text = build_memory_embedding_text(
            summary=unit_snapshot.summary,
            content=unit_snapshot.content,
        )

        # 2. Provider network call strictly OUTSIDE any PostgreSQL transaction.
        try:
            vectors = adapter.embed_documents([doc_text])
            if len(vectors) != 1:
                raise EmbeddingError(
                    f"Embedding adapter returned {len(vectors)} vectors for 1 document"
                )
            vector_literal = format_pgvector_literal(
                vectors[0],
                expected_dim=identity.dimensions,
            )
        except Exception as exc:
            next_attempt = int(claimed["attempt_count"]) + 1
            exhausted = next_attempt >= max_attempts
            new_outbox_status = "DEAD_LETTERED" if exhausted else "PENDING"
            backoff_seconds = min(60.0, float(2 ** min(next_attempt, 6)))
            # Never embed raw memory text or secrets in last_error.
            err_text = f"{type(exc).__name__}: {str(exc)[:240]}"

            with self._pools.memory_connection() as conn:
                out_row = conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = %s,
                        attempt_count = %s,
                        next_attempt_at = now() + (%s::double precision * interval '1 second'),
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        last_error = %s,
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND event_id = %s
                      AND status = 'PROCESSING'
                      AND claimed_by_worker_id = %s
                    RETURNING event_id
                    """,
                    (
                        new_outbox_status,
                        next_attempt,
                        backoff_seconds,
                        err_text,
                        tenant_id,
                        event_id,
                        worker_id,
                    ),
                ).fetchone()
                if out_row is not None and exhausted:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_units
                        SET embedding_sync_state = 'FAILED_DLQ',
                            updated_at = now()
                        WHERE tenant_id = %s
                          AND memory_unit_id = %s
                          AND deletion_state = 'ACTIVE'
                          AND content_hash = %s
                        """,
                        (tenant_id, memory_unit_id, snapshot_hash),
                    )
                    self._audit_service.record_event(
                        correlation_id=correlation_id,
                        tenant_id=tenant_id,
                        event_type="memory.embedding.dead_lettered",
                        actor=actor,
                        outcome=AuditOutcome.FAILURE,
                        details={
                            "event_id": str(event_id),
                            "memory_unit_id": str(memory_unit_id),
                            "embedding_provider": identity.provider,
                            "embedding_model": identity.model,
                            "attempt_count": next_attempt,
                            "error_type": type(exc).__name__,
                        },
                        conn=conn,
                    )

            log_event(
                _LOGGER,
                logging.ERROR if exhausted else logging.WARNING,
                "memory.embedding.sync_failed",
                f"Failed memory embedding sync ({new_outbox_status})",
                module="MOD-10",
                correlation_id=correlation_id,
                metadata={
                    "event_id": str(event_id),
                    "memory_unit_id": str(memory_unit_id),
                    "worker_id": worker_id,
                    "embedding_provider": identity.provider,
                    "embedding_model": identity.model,
                    "attempt_count": next_attempt,
                    "status": new_outbox_status,
                    "error_type": type(exc).__name__,
                },
            )
            if reraise_on_failure:
                raise
            return "failed"

        # 3. Short atomic commit TX: revalidate lease ownership, active tombstone state, and content_hash.
        with self._pools.memory_connection() as conn:
            outbox_lock = conn.execute(
                """
                SELECT status, claimed_by_worker_id
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND event_id = %s
                FOR UPDATE
                """,
                (tenant_id, event_id),
            ).fetchone()
            if (
                outbox_lock is None
                or outbox_lock["status"] != "PROCESSING"
                or outbox_lock["claimed_by_worker_id"] != worker_id
            ):
                # Stale worker whose lease was superseded — abort without mutating newer state.
                return "skipped"

            live_unit = conn.execute(
                """
                SELECT tenant_id, content_hash, deletion_state, content
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND memory_unit_id = %s
                FOR UPDATE
                """,
                (tenant_id, memory_unit_id),
            ).fetchone()

            if (
                live_unit is None
                or live_unit["deletion_state"] != DeletionState.ACTIVE.value
                or live_unit["content"] is None
            ):
                # Memory was tombstoned/deleted during provider call — scrub and never mark INDEXED.
                conn.execute(
                    """
                    DELETE FROM orbi_memory.memory_embeddings
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    """,
                    (tenant_id, memory_unit_id),
                )
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (tenant_id, event_id),
                )
                return "skipped"

            if live_unit["content_hash"] != snapshot_hash:
                # Newer content replaced snapshot_hash during provider call — do NOT overwrite or mark INDEXED.
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (tenant_id, event_id),
                )
                return "skipped"

            persisted = conn.execute(
                """
                INSERT INTO orbi_memory.memory_embeddings (
                    embedding_id,
                    tenant_id,
                    memory_unit_id,
                    embedding_provider,
                    embedding_model,
                    embedding_config_hash,
                    embedding_dim,
                    content_hash,
                    embedding
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::vector)
                ON CONFLICT (
                    tenant_id,
                    memory_unit_id,
                    embedding_provider,
                    embedding_model,
                    embedding_config_hash
                ) DO UPDATE
                    SET content_hash = EXCLUDED.content_hash,
                        embedding_dim = EXCLUDED.embedding_dim,
                        embedding = EXCLUDED.embedding,
                        updated_at = now()
                RETURNING embedding_id
                """,
                (
                    uuid4(),
                    tenant_id,
                    memory_unit_id,
                    identity.provider,
                    identity.model,
                    identity.config_hash,
                    identity.dimensions,
                    snapshot_hash,
                    vector_literal,
                ),
            ).fetchone()
            if persisted is None:
                raise EmbeddingError("Failed to persist memory_embeddings row")

            # Mark INDEXED ONLY after matching content_hash & embedding space persisted successfully.
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET embedding_sync_state = 'INDEXED',
                    updated_at = now()
                WHERE tenant_id = %s
                  AND memory_unit_id = %s
                  AND deletion_state = 'ACTIVE'
                  AND content_hash = %s
                """,
                (tenant_id, memory_unit_id, snapshot_hash),
            )
            conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'PROCESSED',
                    claimed_by_worker_id = NULL,
                    locked_until = NULL,
                    last_error = NULL,
                    processed_at = now(),
                    updated_at = now()
                WHERE tenant_id = %s AND event_id = %s
                """,
                (tenant_id, event_id),
            )

        log_event(
            _LOGGER,
            logging.INFO,
            "memory.embedding.indexed",
            "Indexed validated 1024-d memory embedding in orbi_memory",
            module="MOD-10",
            correlation_id=correlation_id,
            metadata={
                "event_id": str(event_id),
                "memory_unit_id": str(memory_unit_id),
                "worker_id": worker_id,
                "embedding_provider": identity.provider,
                "embedding_model": identity.model,
                "embedding_config_hash": identity.config_hash[:12],
            },
        )
        return "indexed"

    def get_memory_unit(self, memory_unit_id: UUID) -> MemoryUnit | None:
        """Fetch raw ``MemoryUnit`` row from PostgreSQL (internal/admin inspection only)."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"SELECT {_MEMORY_UNIT_COLUMNS} FROM orbi_memory.memory_units WHERE memory_unit_id = %s",
                (memory_unit_id,),
            ).fetchone()
            return _row_to_memory_unit(row) if row is not None else None

    def get_authorized_memory_units(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate_ids: Sequence[UUID],
        active_belief_only: bool = True,
    ) -> tuple[list[MemoryUnit], bool, str]:
        """Fetch only active, OpenFGA-authorized ``MemoryUnit`` records for ``auth_ctx``."""
        gate = self._authz_gate.filter_authorized_active_ids(
            auth_ctx=auth_ctx,
            candidate_ids=candidate_ids,
            active_belief_only=active_belief_only,
        )
        if gate.failed_closed or not gate.authorized_ids:
            return [], gate.failed_closed, gate.reason

        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_MEMORY_UNIT_COLUMNS}
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                  AND deletion_state = 'ACTIVE'
                """,
                (auth_ctx.tenant_id, list(gate.authorized_ids)),
            ).fetchall()
        by_id = {r["memory_unit_id"]: _row_to_memory_unit(r) for r in rows}
        ordered = [by_id[mid] for mid in gate.authorized_ids if mid in by_id]
        return ordered, False, gate.reason

    def search_authorized_memories(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        query: str | None = None,
        subject_entity_ids: Sequence[str] = (),
        visibility_scope: VisibilityScope | None = None,
        temporal_mode: TemporalQueryMode = TemporalQueryMode.CURRENT,
        as_of: datetime | None = None,
        valid_from: datetime | None = None,
        valid_to: datetime | None = None,
        limit: int = 10,
    ) -> MemorySearchResult:
        """M6.2 authorized PostgreSQL memory lookup (non-hybrid; strictly gated by BranchAuthzFilter).

        Never queries ``memory_resolution_candidates`` (quarantined proposals have zero visibility).
        """
        if limit < 1 or limit > 100:
            raise ValueError("limit must be between 1 and 100")
        for dt_name, dt_val in (("as_of", as_of), ("valid_from", valid_from), ("valid_to", valid_to)):
            if dt_val is not None and (dt_val.tzinfo is None or dt_val.utcoffset() is None):
                raise ValueError(f"{dt_name} must be timezone-aware")

        constraint = TemporalConstraint(
            mode=temporal_mode,
            target_ts=as_of,
            range_start=valid_from,
            range_end=valid_to,
        )
        bt_clauses, bt_params, active_belief_only = build_bitemporal_sql_predicate(
            constraint,
            table_alias="u",
        )
        clauses: list[str] = [
            "u.tenant_id = %s",
            "(u.visibility_scope <> 'private_user' OR u.owner_principal = %s)",
            *bt_clauses,
        ]
        params: list[Any] = [auth_ctx.tenant_id, auth_ctx.actor_principal, *bt_params]

        if visibility_scope is not None:
            clauses.append("u.visibility_scope = %s")
            params.append(visibility_scope.value)

        normalized_subjects = [
            s.strip() for s in subject_entity_ids if isinstance(s, str) and s.strip()
        ]
        if normalized_subjects:
            clauses.append("u.subject_entity_ids && %s::text[]")
            params.append(normalized_subjects)

        raw_query = (query or "").strip()
        tokens = [tok for tok in raw_query.split() if tok]
        if tokens:
            token_clauses: list[str] = []
            for tok in tokens[:8]:
                escaped = tok.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                like_pat = f"%{escaped}%"
                token_clauses.append(
                    "(COALESCE(u.content, '') ILIKE %s ESCAPE '\\' OR COALESCE(u.summary, '') ILIKE %s ESCAPE '\\')"
                )
                params.extend([like_pat, like_pat])
            clauses.append("(" + " AND ".join(token_clauses) + ")")

        # Over-fetch moderately so post-OpenFGA filtering can still fill `limit`.
        fetch_cap = min(max(limit * 4, 40), 400)
        sql = f"""
            SELECT u.memory_unit_id
            FROM orbi_memory.memory_units u
            WHERE {" AND ".join(clauses)}
            ORDER BY u.updated_at DESC, u.created_at DESC, u.memory_unit_id ASC
            LIMIT %s
        """
        params.append(fetch_cap)

        with self._pools.memory_connection() as conn:
            cand_rows = conn.execute(sql, tuple(params)).fetchall()

        candidate_ids = [r["memory_unit_id"] for r in cand_rows]
        if not candidate_ids:
            return MemorySearchResult(
                items=(),
                temporal_mode=temporal_mode,
                failed_closed=False,
                reason="OK",
            )

        units, failed_closed, reason = self.get_authorized_memory_units(
            auth_ctx=auth_ctx,
            candidate_ids=candidate_ids,
            active_belief_only=active_belief_only,
        )
        if failed_closed:
            return MemorySearchResult(
                items=(),
                temporal_mode=temporal_mode,
                failed_closed=True,
                reason=reason,
            )
        return MemorySearchResult(
            items=tuple(units[:limit]),
            temporal_mode=temporal_mode,
            failed_closed=False,
            reason="OK",
        )

    def get_deletion_request(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
    ) -> DeletionRequestRecord | None:
        """Fetch a persisted ``DeletionRequestRecord`` within ``tenant_id``."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_DELETION_REQUEST_COLUMNS}
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            return _row_to_deletion_request(row) if row is not None else None

    def _resolve_verified_deletion_lineage(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        requested_target_ids: Sequence[UUID],
        lock_rows: bool = False,
        max_hops: int = 64,
    ) -> tuple[tuple[UUID, ...], tuple[UUID, ...], dict[UUID, Mapping[str, Any]]]:
        """Walk verified backward ``superseded_by`` predecessors within strict tenant/owner bounds.

        Returns ``(all_target_ids, predecessor_ids, rows_by_id)`` where:
        - ``all_target_ids`` begins with ``requested_target_ids`` followed by every verified
          same-tenant, same-owner, same-creator backward predecessor whose ``deletion_state``
          is not already ``COMPLETED``.
        - Already-``COMPLETED`` same-owner predecessors are still traversed through (in case an
          older ancestor was never scrubbed) without re-targeting or mutating the completed row.
        - Never crosses tenant, ``owner_principal``, or ``created_by_user_id`` boundaries and
          never follows unrelated memories.
        """
        requested = tuple(dict.fromkeys(requested_target_ids))
        lock_sql = "FOR UPDATE" if lock_rows else ""
        seed_rows = conn.execute(
            f"""
            SELECT memory_unit_id,
                   tenant_id,
                   owner_principal,
                   created_by_user_id,
                   content,
                   content_hash,
                   superseded_by,
                   deletion_state,
                   deletion_request_id
            FROM orbi_memory.memory_units
            WHERE memory_unit_id = ANY(%s)
            ORDER BY memory_unit_id ASC
            {lock_sql}
            """,
            (list(requested),),
        ).fetchall()
        if len(seed_rows) != len(requested):
            found = {r["memory_unit_id"] for r in seed_rows}
            missing = [str(m) for m in requested if m not in found]
            raise MemoryNotFoundError(f"Unknown memory_unit_id(s): {', '.join(missing)}")

        rows_by_id: dict[UUID, Mapping[str, Any]] = {}
        for row in seed_rows:
            if row["tenant_id"] != tenant_id:
                raise MemoryTenantMismatchError("Cannot delete a MemoryUnit from another tenant")
            rows_by_id[row["memory_unit_id"]] = row

        visited: set[UUID] = set(requested)
        frontier: list[UUID] = list(requested)
        discovered_predecessors: list[UUID] = []

        hops = 0
        while frontier and hops < max_hops:
            hops += 1
            pred_rows = conn.execute(
                f"""
                SELECT memory_unit_id,
                       tenant_id,
                       owner_principal,
                       created_by_user_id,
                       content,
                       content_hash,
                       superseded_by,
                       deletion_state,
                       deletion_request_id
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                  AND superseded_by = ANY(%s)
                ORDER BY memory_unit_id ASC
                {lock_sql}
                """,
                (tenant_id, frontier),
            ).fetchall()
            next_frontier: list[UUID] = []
            for pred in pred_rows:
                pred_id: UUID = pred["memory_unit_id"]
                child_id: UUID | None = pred["superseded_by"]
                if pred_id in visited or child_id is None:
                    continue
                child = rows_by_id.get(child_id)
                if child is None:
                    continue
                # Strict verified lineage ownership & tenant boundary check.
                if (
                    pred["tenant_id"] != tenant_id
                    or pred["tenant_id"] != child["tenant_id"]
                    or pred["owner_principal"] != child["owner_principal"]
                    or pred["created_by_user_id"] != child["created_by_user_id"]
                ):
                    continue
                visited.add(pred_id)
                rows_by_id[pred_id] = pred
                next_frontier.append(pred_id)
                if pred["deletion_state"] != DeletionState.COMPLETED.value:
                    discovered_predecessors.append(pred_id)
            frontier = next_frontier

        all_target_ids = (*requested, *discovered_predecessors)
        return all_target_ids, tuple(discovered_predecessors), rows_by_id

    def create_deletion_request(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        target_memory_unit_ids: Sequence[UUID],
        idempotency_key: str | None = None,
    ) -> DeletionRequestRecord:
        """Phase 1 of durable deletion: authorize full verified lineage and persist ``REQUESTED`` + manifest."""
        corr_id = auth_ctx.correlation_id or uuid4()
        requested_targets = tuple(dict.fromkeys(target_memory_unit_ids))
        if not requested_targets:
            raise ValueError("target_memory_unit_ids must not be empty")

        if idempotency_key:
            with self._pools.memory_connection() as conn:
                processed = conn.execute(
                    """
                    SELECT result_payload
                    FROM orbi_memory.memory_sync_processed_events
                    WHERE consumer_name = 'mod10_deletion_request'
                      AND idempotency_key = %s
                      AND tenant_id = %s
                    """,
                    (idempotency_key, auth_ctx.tenant_id),
                ).fetchone()
                if processed is not None:
                    existing_req_id = processed["result_payload"].get("deletion_request_id")
                    if existing_req_id:
                        existing = self.get_deletion_request(
                            tenant_id=auth_ctx.tenant_id,
                            deletion_request_id=UUID(str(existing_req_id)),
                        )
                        if existing is not None:
                            return existing

        # 1. Fail-closed MOD-09 deleter authorization check on EVERY requested target BEFORE any DB read/write.
        openfga_tuples_by_unit: dict[str, list[dict[str, str]]] = {}
        all_openfga_tuples: list[dict[str, str]] = []
        authorized_ids: set[UUID] = set()
        for mid in requested_targets:
            authz = self._authz_service.authorize_memory_mutation(
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
                memory_unit_id=mid,
                relation="deleter",
                correlation_id=corr_id,
            )
            if authz.failed_closed:
                raise MemoryAuthorizationUnavailableError(
                    f"Cannot verify deletion authorization fail-closed: {authz.reason}"
                )
            if not authz.allowed:
                raise MemoryAuthorizationError(
                    f"Actor {auth_ctx.actor_principal} lacks deleter permission on memory_unit:{mid}"
                )
            authorized_ids.add(mid)
            tuples = self._authz_service.read_object_tuples(obj=format_ref("memory_unit", mid))
            serialized = [t.to_api_dict() for t in tuples]
            openfga_tuples_by_unit[str(mid)] = serialized
            all_openfga_tuples.extend(serialized)

        # 2. Discover verified same-owner/same-tenant backward supersession predecessors (read-only).
        with self._pools.memory_connection() as conn:
            self._require_tenant_member(
                conn,
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
            )
            _, discovered_predecessors, _ = self._resolve_verified_deletion_lineage(
                conn,
                tenant_id=auth_ctx.tenant_id,
                requested_target_ids=requested_targets,
                lock_rows=False,
            )

        # 3. Fail-closed MOD-09 deleter authorization check on EVERY discovered predecessor BEFORE any DB write.
        for pred_id in discovered_predecessors:
            if pred_id in authorized_ids:
                continue
            authz = self._authz_service.authorize_memory_mutation(
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
                memory_unit_id=pred_id,
                relation="deleter",
                correlation_id=corr_id,
            )
            if authz.failed_closed:
                raise MemoryAuthorizationUnavailableError(
                    f"Cannot verify deletion authorization fail-closed on predecessor memory_unit:{pred_id}: {authz.reason}"
                )
            if not authz.allowed:
                raise MemoryAuthorizationError(
                    f"Actor {auth_ctx.actor_principal} lacks deleter permission on superseded predecessor memory_unit:{pred_id}"
                )
            authorized_ids.add(pred_id)
            tuples = self._authz_service.read_object_tuples(obj=format_ref("memory_unit", pred_id))
            serialized = [t.to_api_dict() for t in tuples]
            openfga_tuples_by_unit[str(pred_id)] = serialized
            all_openfga_tuples.extend(serialized)

        with self._pools.memory_connection() as conn:
            self._require_tenant_member(
                conn,
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
            )
            targets, locked_predecessors, rows_by_id = self._resolve_verified_deletion_lineage(
                conn,
                tenant_id=auth_ctx.tenant_id,
                requested_target_ids=requested_targets,
                lock_rows=True,
            )
            unauthorized_concurrent = [mid for mid in targets if mid not in authorized_ids]
            if unauthorized_concurrent:
                raise MemoryDeletionError(
                    "Concurrent supersession lineage changed during deletion authorization; retry required"
                )
            unit_rows = [rows_by_id[mid] for mid in targets]

            # Idempotent replay if all lineage units already belong to one existing deletion request.
            existing_req_ids = {
                urow["deletion_request_id"]
                for urow in unit_rows
                if urow["deletion_state"] != DeletionState.ACTIVE.value
                and urow["deletion_request_id"] is not None
            }
            if len(existing_req_ids) == 1 and all(
                urow["deletion_state"] != DeletionState.ACTIVE.value for urow in unit_rows
            ):
                existing_id = next(iter(existing_req_ids))
                req_row = conn.execute(
                    f"""
                    SELECT {_DELETION_REQUEST_COLUMNS}
                    FROM orbi_memory.memory_deletion_requests
                    WHERE tenant_id = %s AND deletion_request_id = %s
                    """,
                    (auth_ctx.tenant_id, existing_id),
                ).fetchone()
                if req_row is not None:
                    return _row_to_deletion_request(req_row)

            assertion_rows = conn.execute(
                """
                SELECT assertion_id, entity_id, memory_unit_id
                FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (auth_ctx.tenant_id, list(targets)),
            ).fetchall()
            edge_source_rows = conn.execute(
                """
                SELECT edge_id, memory_unit_id
                FROM orbi_memory.memory_edge_sources
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (auth_ctx.tenant_id, list(targets)),
            ).fetchall()
            embedding_rows = conn.execute(
                """
                SELECT embedding_id, memory_unit_id
                FROM orbi_memory.memory_embeddings
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (auth_ctx.tenant_id, list(targets)),
            ).fetchall()

            # Strictly non-plaintext manifest (hashes & identifiers only; zero content/summary).
            manifest = {
                "target_memory_unit_ids": [str(m) for m in targets],
                "requested_target_memory_unit_ids": [str(m) for m in requested_targets],
                "lineage_predecessor_memory_unit_ids": [str(m) for m in locked_predecessors],
                "content_hashes": {
                    str(r["memory_unit_id"]): str(r["content_hash"]) for r in unit_rows
                },
                "canonical_content_hashes": {
                    str(r["memory_unit_id"]): compute_canonical_memory_content_hash(str(r["content"]))
                    for r in unit_rows
                    if isinstance(r.get("content"), str) and r["content"].strip()
                },
                "embedding_ids": sorted({str(r["embedding_id"]) for r in embedding_rows}),
                "graph_assertion_ids": sorted({str(r["assertion_id"]) for r in assertion_rows}),
                "graph_entity_ids": sorted({str(r["entity_id"]) for r in assertion_rows}),
                "graph_edge_ids": sorted({str(r["edge_id"]) for r in edge_source_rows}),
                "openfga_tuple_keys": all_openfga_tuples,
                "openfga_tuples_by_unit": openfga_tuples_by_unit,
            }

            deletion_request_id = uuid4()
            req_row = conn.execute(
                f"""
                INSERT INTO orbi_memory.memory_deletion_requests (
                    deletion_request_id,
                    tenant_id,
                    requested_by_user_id,
                    requested_by_principal,
                    target_memory_unit_ids,
                    status,
                    deletion_dependency_manifest
                )
                VALUES (%s, %s, %s, %s, %s, 'REQUESTED', %s)
                RETURNING {_DELETION_REQUEST_COLUMNS}
                """,
                (
                    deletion_request_id,
                    auth_ctx.tenant_id,
                    auth_ctx.actor_user_id,
                    auth_ctx.actor_principal,
                    list(targets),
                    Jsonb(manifest),
                ),
            ).fetchone()
            assert req_row is not None

            # Immediately transition all lineage units out of ACTIVE -> REQUESTED (blocked by Gate A!).
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET deletion_state = 'REQUESTED',
                    deletion_request_id = %s,
                    updated_at = now()
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                  AND deletion_state != 'COMPLETED'
                """,
                (deletion_request_id, auth_ctx.tenant_id, list(targets)),
            )

            if idempotency_key:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_processed_events (
                        consumer_name, idempotency_key, tenant_id, result_payload
                    )
                    VALUES ('mod10_deletion_request', %s, %s, %s)
                    ON CONFLICT (consumer_name, idempotency_key) DO NOTHING
                    """,
                    (
                        idempotency_key,
                        auth_ctx.tenant_id,
                        Jsonb({"deletion_request_id": str(deletion_request_id)}),
                    ),
                )

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=auth_ctx.tenant_id,
                event_type="memory.deletion.requested",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.INFO,
                details={
                    "deletion_request_id": str(deletion_request_id),
                    "requested_target_memory_unit_ids": [str(m) for m in requested_targets],
                    "lineage_predecessor_memory_unit_ids": [str(m) for m in locked_predecessors],
                    "target_memory_unit_ids": [str(m) for m in targets],
                    "content_hashes": manifest["content_hashes"],
                    "graph_assertion_count": len(manifest["graph_assertion_ids"]),
                    "graph_edge_count": len(manifest["graph_edge_ids"]),
                    "openfga_tuple_count": len(all_openfga_tuples),
                },
                conn=conn,
            )
            return _row_to_deletion_request(req_row)

    def advance_deletion_to_pending_propagation(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        actor: str = "system:memory_deletion_worker",
        exclude_candidate_id: UUID | None = None,
        correlation_id: UUID | None = None,
    ) -> tuple[DeletionRequestRecord, UUID | None]:
        """Phase 2 of durable deletion: scrub plaintext, set ``PENDING_PROPAGATION``, enqueue ``DELETE`` outbox."""
        corr_id = correlation_id or uuid4()
        with self._pools.memory_connection() as conn:
            req_row = conn.execute(
                f"""
                SELECT {_DELETION_REQUEST_COLUMNS}
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                FOR UPDATE
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            if req_row is None:
                raise MemoryNotFoundError(f"Unknown deletion_request_id: {deletion_request_id}")
            req = _row_to_deletion_request(req_row)
            if req.status == DeletionState.COMPLETED:
                return req, None

            target_ids = list(req.target_memory_unit_ids)
            if target_ids:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET deletion_state = 'PENDING_PROPAGATION',
                        deleted_at = COALESCE(deleted_at, now()),
                        deletion_request_id = %s,
                        content = NULL,
                        summary = NULL,
                        source_provenance = NULL,
                        corroborating_provenance = '[]'::jsonb,
                        subject_entity_ids = '{}'::text[],
                        sync_state = 'PENDING_OUTBOX',
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND memory_unit_id = ANY(%s)
                      AND deletion_state != 'COMPLETED'
                    """,
                    (deletion_request_id, tenant_id, target_ids),
                )
                # Cancel any pending/processing non-DELETE outbox events (UPSERT, ACL_UPDATE, RETIRE_BELIEF)
                # across the entire lineage so stale events cannot restore deleted data or tuples.
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND memory_unit_id = ANY(%s)
                      AND op_type <> 'DELETE'
                      AND status IN ('PENDING', 'PROCESSING')
                    """,
                    (tenant_id, target_ids),
                )

            existing_outbox = conn.execute(
                """
                SELECT event_id
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s
                  AND op_type = 'DELETE'
                  AND payload ->> 'deletion_request_id' = %s
                  AND status IN ('PENDING', 'PROCESSING')
                ORDER BY created_at ASC
                LIMIT 1
                """,
                (tenant_id, str(deletion_request_id)),
            ).fetchone()

            outbox_event_id: UUID | None = None
            if existing_outbox is not None:
                outbox_event_id = existing_outbox["event_id"]
            elif target_ids:
                outbox_event_id = uuid4()
                delete_payload: dict[str, Any] = {
                    "deletion_request_id": str(deletion_request_id),
                    "target_memory_unit_ids": [str(m) for m in target_ids],
                    "deletion_dependency_manifest": req.deletion_dependency_manifest,
                }
                if exclude_candidate_id is not None:
                    delete_payload["exclude_candidate_id"] = str(exclude_candidate_id)
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_outbox (
                        event_id,
                        tenant_id,
                        memory_unit_id,
                        op_type,
                        payload,
                        status
                    )
                    VALUES (%s, %s, %s, 'DELETE', %s, 'PENDING')
                    """,
                    (
                        outbox_event_id,
                        tenant_id,
                        target_ids[0],
                        Jsonb(delete_payload),
                    ),
                )

            updated_row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_deletion_requests
                SET status = 'PENDING_PROPAGATION',
                    pg_lexical_done = TRUE,
                    last_error = NULL,
                    updated_at = now()
                WHERE tenant_id = %s AND deletion_request_id = %s
                RETURNING {_DELETION_REQUEST_COLUMNS}
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            assert updated_row is not None
            updated = _row_to_deletion_request(updated_row)

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=tenant_id,
                event_type="memory.deletion.pending_propagation",
                actor=actor,
                outcome=AuditOutcome.INFO,
                details={
                    "deletion_request_id": str(deletion_request_id),
                    "target_memory_unit_ids": [str(m) for m in target_ids],
                    "outbox_event_id": str(outbox_event_id) if outbox_event_id else None,
                    "content_hashes": req.deletion_dependency_manifest.get("content_hashes"),
                },
                conn=conn,
            )
            return updated, outbox_event_id

    def initiate_durable_deletion(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        target_memory_unit_ids: Sequence[UUID],
        idempotency_key: str | None = None,
        execute_inline: bool = True,
        max_attempts: int = 5,
        exclude_candidate_id: UUID | None = None,
    ) -> DeletionRequestRecord:
        """Run durable deletion Phases 1->2 (and optionally attempt inline Phase 3 propagation)."""
        corr_id = auth_ctx.correlation_id or uuid4()
        req = self.create_deletion_request(
            auth_ctx=auth_ctx,
            target_memory_unit_ids=target_memory_unit_ids,
            idempotency_key=idempotency_key,
        )
        if req.status == DeletionState.COMPLETED:
            return req

        req, outbox_event_id = self.advance_deletion_to_pending_propagation(
            tenant_id=auth_ctx.tenant_id,
            deletion_request_id=req.deletion_request_id,
            actor=auth_ctx.actor_principal,
            exclude_candidate_id=exclude_candidate_id,
            correlation_id=corr_id,
        )
        if execute_inline and outbox_event_id is not None:
            self.execute_deletion_outbox_event(
                tenant_id=auth_ctx.tenant_id,
                event_id=outbox_event_id,
                worker_id="inline:initiate_durable_deletion",
                actor=auth_ctx.actor_principal,
                max_attempts=max_attempts,
                correlation_id=corr_id,
            )
            refreshed = self.get_deletion_request(
                tenant_id=auth_ctx.tenant_id,
                deletion_request_id=req.deletion_request_id,
            )
            if refreshed is not None:
                return refreshed
        return req

    def execute_deletion_outbox_event(
        self,
        *,
        tenant_id: UUID,
        event_id: UUID,
        worker_id: str = "mod10-deletion-worker",
        actor: str = "system:memory_deletion_worker",
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        correlation_id: UUID | None = None,
    ) -> bool:
        """Claim and execute one ``DELETE`` outbox event with zero-retrievability verification."""
        corr_id = correlation_id or uuid4()
        with self._pools.memory_connection() as conn:
            claimed = conn.execute(
                """
                UPDATE orbi_memory.memory_sync_outbox
                SET status = 'PROCESSING',
                    claimed_by_worker_id = %s,
                    locked_until = now() + (%s::double precision * interval '1 second'),
                    updated_at = now()
                WHERE tenant_id = %s
                  AND event_id = %s
                  AND op_type = 'DELETE'
                  AND status IN ('PENDING', 'PROCESSING')
                  AND (status = 'PENDING' OR locked_until IS NULL OR locked_until <= now())
                RETURNING event_id, tenant_id, memory_unit_id, payload, attempt_count
                """,
                (worker_id, float(lease_ttl_seconds), tenant_id, event_id),
            ).fetchone()
        if claimed is None:
            return False

        return self._execute_claimed_deletion_event(
            claimed=claimed,
            worker_id=worker_id,
            actor=actor,
            max_attempts=max_attempts,
            correlation_id=corr_id,
        )

    def reconcile_pending_deletions(
        self,
        *,
        worker_id: str = "mod10-deletion-reconciler",
        batch_size: int = 20,
        lease_ttl_seconds: float = 30.0,
        max_attempts: int = 5,
        ignore_backoff: bool = False,
        include_failed_reconciliation: bool = False,
        tenant_id: UUID | None = None,
        correlation_id: UUID | None = None,
    ) -> DeletionReconcileSummary:
        """Recover crashed ``REQUESTED`` deletions, process due ``DELETE`` outbox rows, and optionally retry failed reconciliations."""
        corr_id = correlation_id or uuid4()
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0")

        advanced_from_requested = 0
        tenant_filter = "AND tenant_id = %s" if tenant_id is not None else ""

        # 1. Recover any deletions stuck in REQUESTED (crash between Phase 1 and Phase 2).
        with self._pools.memory_connection() as conn:
            req_params: list[Any] = []
            if tenant_id is not None:
                req_params.append(tenant_id)
            req_params.append(int(batch_size))
            requested_rows = conn.execute(
                f"""
                SELECT tenant_id, deletion_request_id
                FROM orbi_memory.memory_deletion_requests
                WHERE status = 'REQUESTED'
                  {tenant_filter}
                ORDER BY created_at ASC
                LIMIT %s
                """,
                tuple(req_params),
            ).fetchall()
        for rrow in requested_rows:
            self.advance_deletion_to_pending_propagation(
                tenant_id=rrow["tenant_id"],
                deletion_request_id=rrow["deletion_request_id"],
                actor=f"system:{worker_id}",
                correlation_id=corr_id,
            )
            advanced_from_requested += 1

        # 2. Optionally requeue FAILED_REQUIRES_RECONCILIATION rows from their persisted manifest.
        if include_failed_reconciliation:
            with self._pools.memory_connection() as conn:
                fail_params: list[Any] = []
                if tenant_id is not None:
                    fail_params.append(tenant_id)
                fail_params.append(int(batch_size))
                failed_rows = conn.execute(
                    f"""
                    SELECT tenant_id, deletion_request_id
                    FROM orbi_memory.memory_deletion_requests
                    WHERE status = 'FAILED_REQUIRES_RECONCILIATION'
                      {tenant_filter}
                    ORDER BY updated_at ASC
                    LIMIT %s
                    """,
                    tuple(fail_params),
                ).fetchall()
            for frow in failed_rows:
                self.advance_deletion_to_pending_propagation(
                    tenant_id=frow["tenant_id"],
                    deletion_request_id=frow["deletion_request_id"],
                    actor=f"system:{worker_id}",
                    correlation_id=corr_id,
                )

        # 3. Claim due/expired-lease DELETE outbox events via SKIP LOCKED.
        with self._pools.memory_connection() as conn:
            backoff_clause = "" if ignore_backoff else "AND next_attempt_at <= now()"
            claim_params: list[Any] = []
            if tenant_id is not None:
                claim_params.append(tenant_id)
            claim_params.extend([int(batch_size), worker_id, float(lease_ttl_seconds)])
            claimed_rows = conn.execute(
                f"""
                WITH due AS (
                    SELECT event_id
                    FROM orbi_memory.memory_sync_outbox
                    WHERE op_type = 'DELETE'
                      {tenant_filter}
                      AND (
                          (status = 'PENDING' {backoff_clause})
                          OR (status = 'PROCESSING' AND (locked_until IS NULL OR locked_until <= now()))
                      )
                    ORDER BY created_at ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE orbi_memory.memory_sync_outbox o
                SET status = 'PROCESSING',
                    claimed_by_worker_id = %s,
                    locked_until = now() + (%s::double precision * interval '1 second'),
                    updated_at = now()
                FROM due
                WHERE o.event_id = due.event_id
                RETURNING o.event_id, o.tenant_id, o.memory_unit_id, o.payload, o.attempt_count
                """,
                tuple(claim_params),
            ).fetchall()

        completed = 0
        retried = 0
        failed_reconciliation = 0
        for claimed in claimed_rows:
            ok = self._execute_claimed_deletion_event(
                claimed=claimed,
                worker_id=worker_id,
                actor=f"system:{worker_id}",
                max_attempts=max_attempts,
                correlation_id=corr_id,
            )
            if ok:
                completed += 1
            else:
                if int(claimed["attempt_count"]) + 1 >= max_attempts:
                    failed_reconciliation += 1
                else:
                    retried += 1

        return DeletionReconcileSummary(
            advanced_from_requested=advanced_from_requested,
            claimed=len(claimed_rows),
            completed=completed,
            retried=retried,
            failed_reconciliation=failed_reconciliation,
        )

    def _verify_zero_retrievability(
        self,
        *,
        tenant_id: UUID,
        target_ids: Sequence[UUID],
        requested_by_user_id: UUID,
        requested_by_principal: str,
        correlation_id: UUID,
    ) -> None:
        """DOC-HLD-001 §6 Step 7: assert full lineage has zero surviving plaintext, indices, outbox ops, or retrievability."""
        if not target_ids:
            return
        unique_targets = list(dict.fromkeys(target_ids))
        with self._pools.memory_connection() as conn:
            unit_rows = conn.execute(
                """
                SELECT memory_unit_id,
                       deletion_state,
                       content,
                       summary,
                       source_provenance,
                       cardinality(subject_entity_ids) AS subject_count,
                       search_tsv::text AS search_tsv_text,
                       recorded_from
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, unique_targets),
            ).fetchall()
            if len(unit_rows) != len(unique_targets):
                found = {r["memory_unit_id"] for r in unit_rows}
                missing = [str(m) for m in unique_targets if m not in found]
                raise MemoryDeletionError(
                    f"Zero-retrievability verification failed: missing tombstone rows {missing}"
                )

            bad_units: list[str] = []
            recorded_timestamps: list[datetime] = []
            for row in unit_rows:
                tsv_text = str(row["search_tsv_text"] or "").strip()
                if (
                    row["deletion_state"] == DeletionState.ACTIVE.value
                    or row["content"] is not None
                    or row["summary"] is not None
                    or row["source_provenance"] is not None
                    or int(row["subject_count"] or 0) > 0
                    or bool(tsv_text)
                ):
                    bad_units.append(str(row["memory_unit_id"]))
                rec_ts = row.get("recorded_from")
                if isinstance(rec_ts, datetime) and rec_ts not in recorded_timestamps:
                    recorded_timestamps.append(rec_ts)
            if bad_units:
                raise MemoryDeletionError(
                    f"Zero-retrievability verification failed: unscrubbed units {bad_units}"
                )

            rem_assertions = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, unique_targets),
            ).fetchone()
            rem_edge_sources = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_memory.memory_edge_sources
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, unique_targets),
            ).fetchone()
            rem_embeddings = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_memory.memory_embeddings
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, unique_targets),
            ).fetchone()
            rem_non_delete_outbox = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                  AND op_type <> 'DELETE'
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (tenant_id, unique_targets),
            ).fetchone()
            if (rem_assertions and int(rem_assertions["cnt"]) > 0) or (
                rem_edge_sources and int(rem_edge_sources["cnt"]) > 0
            ):
                raise MemoryDeletionError(
                    "Zero-retrievability verification failed: residual graph assertions or edge sources remain"
                )
            if rem_embeddings and int(rem_embeddings["cnt"]) > 0:
                raise MemoryDeletionError(
                    "Zero-retrievability verification failed: residual memory_embeddings rows remain"
                )
            if rem_non_delete_outbox and int(rem_non_delete_outbox["cnt"]) > 0:
                raise MemoryDeletionError(
                    "Zero-retrievability verification failed: pending non-DELETE outbox events remain"
                )

            # Verify zero retrievability across CURRENT, HISTORICAL, RANGE, and system-time as_of_recorded_ts.
            now_utc = datetime.now(timezone.utc)
            temporal_checks: list[tuple[str, TemporalConstraint]] = [
                ("CURRENT", TemporalConstraint(mode=TemporalQueryMode.CURRENT)),
                ("HISTORICAL", TemporalConstraint(mode=TemporalQueryMode.HISTORICAL)),
                ("RANGE", TemporalConstraint(mode=TemporalQueryMode.RANGE)),
            ]
            for rec_ts in recorded_timestamps:
                temporal_checks.append(
                    (
                        f"HISTORICAL(as_of_recorded_ts={rec_ts.isoformat()})",
                        TemporalConstraint(
                            mode=TemporalQueryMode.HISTORICAL,
                            as_of_recorded_ts=rec_ts,
                        ),
                    )
                )
            for label, constraint in temporal_checks:
                bt_clauses, bt_params, _ = build_bitemporal_sql_predicate(
                    constraint,
                    now_utc=now_utc,
                    table_alias="u",
                )
                surviving = conn.execute(
                    f"""
                    SELECT u.memory_unit_id
                    FROM orbi_memory.memory_units u
                    WHERE u.tenant_id = %s
                      AND u.memory_unit_id = ANY(%s)
                      AND {" AND ".join(bt_clauses)}
                    """,
                    (tenant_id, unique_targets, *bt_params),
                ).fetchall()
                if surviving:
                    raise MemoryDeletionError(
                        f"Zero-retrievability verification failed under {label}: "
                        f"{[str(r['memory_unit_id']) for r in surviving]}"
                    )

        for mid in unique_targets:
            surviving_tuples = self._authz_service.read_object_tuples(
                obj=format_ref("memory_unit", mid)
            )
            if surviving_tuples:
                raise MemoryDeletionError(
                    f"Zero-retrievability verification failed: OpenFGA tuples remain on memory_unit:{mid}"
                )

        gate = self._authz_gate.filter_authorized_active_ids(
            auth_ctx=MemoryAuthContext(
                tenant_id=tenant_id,
                actor_user_id=requested_by_user_id,
                actor_principal=requested_by_principal,
                correlation_id=correlation_id,
            ),
            candidate_ids=unique_targets,
            active_belief_only=False,
        )
        if gate.failed_closed:
            raise MemoryDeletionError(
                f"Zero-retrievability verification failed closed: {gate.reason}"
            )
        if gate.authorized_ids:
            raise MemoryDeletionError(
                f"Zero-retrievability verification failed: BranchAuthzFilter still authorized {gate.authorized_ids}"
            )

    def _execute_claimed_deletion_event(
        self,
        *,
        claimed: Mapping[str, Any],
        worker_id: str,
        actor: str,
        max_attempts: int,
        correlation_id: UUID,
    ) -> bool:
        event_id: UUID = claimed["event_id"]
        tenant_id: UUID = claimed["tenant_id"]
        payload = dict(claimed["payload"] or {})
        raw_req_id = payload.get("deletion_request_id")
        if not raw_req_id:
            return False
        deletion_request_id = UUID(str(raw_req_id))

        try:
            req = self.get_deletion_request(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
            )
            if req is None:
                raise MemoryNotFoundError(f"Unknown deletion_request_id: {deletion_request_id}")

            # Prune graph projections + remove OpenFGA tuples + verify zero retrievability.
            self._prune_graph_and_openfga_for_request(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
                actor=actor,
                correlation_id=correlation_id,
            )
            self._verify_zero_retrievability(
                tenant_id=tenant_id,
                target_ids=req.target_memory_unit_ids,
                requested_by_user_id=req.requested_by_user_id,
                requested_by_principal=req.requested_by_principal,
                correlation_id=correlation_id,
            )
            # Mark outbox row PROCESSED and finalize COMPLETED state + redacted audit.
            raw_exclude = payload.get("exclude_candidate_id")
            exclude_cand_id = UUID(str(raw_exclude)) if raw_exclude else None
            self._finalize_completed_deletion(
                tenant_id=tenant_id,
                deletion_request_id=deletion_request_id,
                event_id=event_id,
                exclude_candidate_id=exclude_cand_id,
                correlation_id=correlation_id,
            )
            return True
        except Exception as exc:
            next_attempt = int(claimed["attempt_count"]) + 1
            exhausted = next_attempt >= max_attempts
            new_outbox_status = "DEAD_LETTERED" if exhausted else "PENDING"
            backoff_seconds = min(60.0, float(2 ** min(next_attempt, 6)))
            # Strictly error class/summary only — never embed memory plaintext.
            err_text = f"{type(exc).__name__}: {str(exc)[:240]}"

            with self._pools.memory_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = %s,
                        attempt_count = %s,
                        next_attempt_at = now() + (%s::double precision * interval '1 second'),
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        last_error = %s,
                        updated_at = now()
                    WHERE tenant_id = %s AND event_id = %s
                    """,
                    (new_outbox_status, next_attempt, backoff_seconds, err_text, tenant_id, event_id),
                )
                req_row = conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_deletion_requests
                    SET status = %s,
                        last_error = %s,
                        updated_at = now()
                    WHERE tenant_id = %s AND deletion_request_id = %s
                    RETURNING {_DELETION_REQUEST_COLUMNS}
                    """,
                    (
                        (
                            DeletionState.FAILED_REQUIRES_RECONCILIATION.value
                            if exhausted
                            else DeletionState.PENDING_PROPAGATION.value
                        ),
                        err_text,
                        tenant_id,
                        deletion_request_id,
                    ),
                ).fetchone()
                if exhausted and req_row is not None:
                    t_ids = list(req_row["target_memory_unit_ids"] or ())
                    if t_ids:
                        conn.execute(
                            """
                            UPDATE orbi_memory.memory_units
                            SET deletion_state = 'FAILED_REQUIRES_RECONCILIATION',
                                sync_state = 'FAILED_DLQ',
                                updated_at = now()
                            WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                            """,
                            (tenant_id, t_ids),
                        )
                    self._audit_service.record_event(
                        correlation_id=correlation_id,
                        tenant_id=tenant_id,
                        event_type="memory.deletion.failed_reconciliation",
                        actor=actor,
                        outcome=AuditOutcome.FAILURE,
                        details={
                            "deletion_request_id": str(deletion_request_id),
                            "event_id": str(event_id),
                            "target_memory_unit_ids": [str(m) for m in t_ids],
                            "attempt_count": next_attempt,
                            "error_type": type(exc).__name__,
                        },
                        conn=conn,
                    )

            log_event(
                _LOGGER,
                logging.ERROR if exhausted else logging.WARNING,
                "memory.deletion.propagation_failed",
                f"Deletion propagation failed ({new_outbox_status})",
                module="MOD-10",
                correlation_id=correlation_id,
                metadata={
                    "deletion_request_id": str(deletion_request_id),
                    "event_id": str(event_id),
                    "worker_id": worker_id,
                    "attempt_count": next_attempt,
                    "status": new_outbox_status,
                    "error_type": type(exc).__name__,
                },
            )
            return False

    def _prune_graph_and_openfga_for_request(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        actor: str,
        correlation_id: UUID,
    ) -> dict[str, int]:
        """Idempotently prune graph projections and remove OpenFGA tuples for a deletion request."""
        with self._pools.memory_connection() as conn:
            req_row = conn.execute(
                f"""
                SELECT {_DELETION_REQUEST_COLUMNS}
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                FOR UPDATE
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            if req_row is None:
                raise MemoryNotFoundError(f"Unknown deletion_request_id: {deletion_request_id}")
            req = _row_to_deletion_request(req_row)

            target_ids = list(req.target_memory_unit_ids)
            pruned_edge_sources = 0
            pruned_assertions = 0
            pruned_orphan_edges = 0
            pruned_orphan_entities = 0

            if target_ids:
                affected_edge_rows = conn.execute(
                    """
                    SELECT DISTINCT edge_id
                    FROM orbi_memory.memory_edge_sources
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                ).fetchall()
                affected_edge_ids = [r["edge_id"] for r in affected_edge_rows]

                affected_entity_rows = conn.execute(
                    """
                    SELECT DISTINCT entity_id
                    FROM orbi_memory.memory_entity_assertions
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                ).fetchall()
                affected_entity_ids = {r["entity_id"] for r in affected_entity_rows}

                # Also include manifest entity/edge IDs so re-runs after partial crashes clean orphans.
                for raw_eid in req.deletion_dependency_manifest.get("graph_entity_ids") or ():
                    affected_entity_ids.add(str(raw_eid))
                for raw_edge in req.deletion_dependency_manifest.get("graph_edge_ids") or ():
                    try:
                        uid_edge = UUID(str(raw_edge))
                        if uid_edge not in affected_edge_ids:
                            affected_edge_ids.append(uid_edge)
                    except ValueError:
                        pass

                if affected_edge_ids:
                    endpoint_rows = conn.execute(
                        """
                        SELECT from_entity_id, to_entity_id
                        FROM orbi_memory.memory_edges
                        WHERE tenant_id = %s AND edge_id = ANY(%s)
                        """,
                        (tenant_id, affected_edge_ids),
                    ).fetchall()
                    for er in endpoint_rows:
                        affected_entity_ids.add(er["from_entity_id"])
                        affected_entity_ids.add(er["to_entity_id"])

                pruned_edge_sources = conn.execute(
                    """
                    DELETE FROM orbi_memory.memory_edge_sources
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                ).rowcount

                pruned_assertions = conn.execute(
                    """
                    DELETE FROM orbi_memory.memory_entity_assertions
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                ).rowcount

                pruned_embeddings = conn.execute(
                    """
                    DELETE FROM orbi_memory.memory_embeddings
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                ).rowcount

                # Cancel any pending/processing non-DELETE outbox events (UPSERT, ACL_UPDATE, RETIRE_BELIEF)
                # for tombstoned targets so stale events cannot restore deleted data or OpenFGA tuples.
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND memory_unit_id = ANY(%s)
                      AND op_type <> 'DELETE'
                      AND status IN ('PENDING', 'PROCESSING')
                    """,
                    (tenant_id, target_ids),
                )

                if affected_edge_ids:
                    pruned_orphan_edges = conn.execute(
                        """
                        DELETE FROM orbi_memory.memory_edges e
                        WHERE e.tenant_id = %s
                          AND e.edge_id = ANY(%s)
                          AND NOT EXISTS (
                              SELECT 1
                              FROM orbi_memory.memory_edge_sources s
                              WHERE s.tenant_id = e.tenant_id AND s.edge_id = e.edge_id
                          )
                        """,
                        (tenant_id, affected_edge_ids),
                    ).rowcount

                if affected_entity_ids:
                    pruned_orphan_entities = conn.execute(
                        """
                        DELETE FROM orbi_memory.memory_entities ent
                        WHERE ent.tenant_id = %s
                          AND ent.entity_id = ANY(%s)
                          AND NOT EXISTS (
                              SELECT 1
                              FROM orbi_memory.memory_entity_assertions a
                              WHERE a.tenant_id = ent.tenant_id AND a.entity_id = ent.entity_id
                          )
                          AND NOT EXISTS (
                              SELECT 1
                              FROM orbi_memory.memory_edges e
                              WHERE e.tenant_id = ent.tenant_id
                                AND (e.from_entity_id = ent.entity_id OR e.to_entity_id = ent.entity_id)
                          )
                        """,
                        (tenant_id, list(affected_entity_ids)),
                    ).rowcount

            conn.execute(
                """
                UPDATE orbi_memory.memory_deletion_requests
                SET pg_lexical_done = TRUE,
                    vector_done = TRUE,
                    graph_recomputed_done = TRUE,
                    updated_at = now()
                WHERE tenant_id = %s AND deletion_request_id = %s
                """,
                (tenant_id, deletion_request_id),
            )

        # OpenFGA tuple removal outside DB transaction (idempotent & concurrent-safe).
        tuples_to_delete: list[TupleKey] = []
        for raw_tk in req.deletion_dependency_manifest.get("openfga_tuple_keys") or ():
            if isinstance(raw_tk, Mapping):
                tuples_to_delete.append(
                    TupleKey(
                        user=str(raw_tk["user"]),
                        relation=str(raw_tk["relation"]),
                        object=str(raw_tk["object"]),
                    )
                )
        for mid in req.target_memory_unit_ids:
            tuples_to_delete.extend(
                self._authz_service.read_object_tuples(obj=format_ref("memory_unit", mid))
            )
        if tuples_to_delete:
            self._authz_service.delete_entity_tuples(
                deletes=tuples_to_delete,
                actor=actor,
                correlation_id=correlation_id,
            )

        with self._pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_deletion_requests
                SET openfga_done = TRUE,
                    updated_at = now()
                WHERE tenant_id = %s AND deletion_request_id = %s
                """,
                (tenant_id, deletion_request_id),
            )

        return {
            "pruned_edge_sources": pruned_edge_sources,
            "pruned_assertions": pruned_assertions,
            "pruned_orphan_edges": pruned_orphan_edges,
            "pruned_orphan_entities": pruned_orphan_entities,
        }

    def has_tombstoned_content_hash(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        content_hash: str,
        canonical_content_hash: str | None = None,
    ) -> UUID | None:
        """Return a tombstoned ``memory_unit_id`` matching exact or canonical hash for ``(tenant_id, user_id)``."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT memory_unit_id
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                  AND created_by_user_id = %s
                  AND content_hash = %s
                  AND deletion_state != 'ACTIVE'
                ORDER BY deleted_at DESC NULLS LAST, updated_at DESC
                LIMIT 1
                """,
                (tenant_id, user_id, content_hash),
            ).fetchone()
            if row is not None:
                return row["memory_unit_id"]
            if canonical_content_hash:
                req_row = conn.execute(
                    """
                    SELECT kv.key AS matched_unit_id
                    FROM orbi_memory.memory_deletion_requests r
                    CROSS JOIN LATERAL jsonb_each_text(
                        COALESCE(r.deletion_dependency_manifest -> 'canonical_content_hashes', '{}'::jsonb)
                    ) AS kv
                    WHERE r.tenant_id = %s
                      AND r.requested_by_user_id = %s
                      AND r.status != 'FAILED_REQUIRES_RECONCILIATION'
                      AND kv.value = %s
                    ORDER BY r.updated_at DESC
                    LIMIT 1
                    """,
                    (tenant_id, user_id, canonical_content_hash),
                ).fetchone()
                if req_row is not None and req_row.get("matched_unit_id"):
                    try:
                        return UUID(str(req_row["matched_unit_id"]))
                    except ValueError:
                        return None
            return None

    def _finalize_completed_deletion(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        event_id: UUID | None,
        exclude_candidate_id: UUID | None = None,
        correlation_id: UUID,
    ) -> DeletionRequestRecord:
        with self._pools.memory_connection() as conn:
            req_row = conn.execute(
                f"""
                SELECT {_DELETION_REQUEST_COLUMNS}
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                FOR UPDATE
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            assert req_row is not None
            req = _row_to_deletion_request(req_row)
            target_ids = list(req.target_memory_unit_ids)
            raw_manifest_hashes = req.deletion_dependency_manifest.get("content_hashes")
            deleted_hashes: set[str] = set()
            if isinstance(raw_manifest_hashes, Mapping):
                deleted_hashes.update(
                    str(v) for v in raw_manifest_hashes.values() if isinstance(v, str) and v.strip()
                )
            elif isinstance(raw_manifest_hashes, list):
                deleted_hashes.update(
                    str(h) for h in raw_manifest_hashes if isinstance(h, str) and h.strip()
                )
            raw_canon_hashes = req.deletion_dependency_manifest.get("canonical_content_hashes")
            deleted_canonical_hashes: set[str] = set()
            if isinstance(raw_canon_hashes, Mapping):
                deleted_canonical_hashes.update(
                    str(v) for v in raw_canon_hashes.values() if isinstance(v, str) and v.strip()
                )

            if target_ids:
                hash_rows = conn.execute(
                    """
                    SELECT content_hash
                    FROM orbi_memory.memory_units
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                ).fetchall()
                for hrow in hash_rows:
                    if hrow.get("content_hash"):
                        deleted_hashes.add(str(hrow["content_hash"]))
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET deletion_state = 'COMPLETED',
                        sync_state = 'SYNCED',
                        updated_at = now()
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                )
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND op_type = 'DELETE'
                      AND (
                          (event_id = %s)
                          OR (payload ->> 'deletion_request_id' = %s)
                      )
                      AND status IN ('PENDING', 'PROCESSING')
                    """,
                    (tenant_id, event_id, str(deletion_request_id)),
                )

            # Discard stale PENDING_CLARIFICATION candidates linked to deleted memory units or matching content hashes.
            discarded_candidate_ids: list[str] = []
            if target_ids or deleted_hashes:
                pending_cands = conn.execute(
                    """
                    SELECT candidate_id, created_by_user_id, conflicting_memory_unit_ids, proposed_content, interaction_id
                    FROM orbi_memory.memory_resolution_candidates
                    WHERE tenant_id = %s
                      AND status = 'PENDING_CLARIFICATION'
                    FOR UPDATE
                    """,
                    (tenant_id,),
                ).fetchall()
                target_id_set = set(target_ids)
                for crow in pending_cands:
                    cid = crow["candidate_id"]
                    if exclude_candidate_id is not None and cid == exclude_candidate_id:
                        continue
                    c_conflicts = set(crow["conflicting_memory_unit_ids"] or ())
                    refs_deleted = bool(c_conflicts & target_id_set)
                    proposed_txt = str(crow["proposed_content"] or "")
                    matches_deleted_hash = crow["created_by_user_id"] == req.requested_by_user_id and (
                        (bool(deleted_hashes) and compute_memory_content_hash(proposed_txt) in deleted_hashes)
                        or (
                            bool(deleted_canonical_hashes)
                            and compute_canonical_memory_content_hash(proposed_txt)
                            in deleted_canonical_hashes
                        )
                    )
                    if refs_deleted or matches_deleted_hash:
                        conn.execute(
                            """
                            UPDATE orbi_memory.memory_resolution_candidates
                            SET status = 'REJECTED_DISCARDED',
                                resolution_reason = 'TARGET_MEMORY_DELETED',
                                updated_at = now()
                            WHERE tenant_id = %s
                              AND candidate_id = %s
                              AND status = 'PENDING_CLARIFICATION'
                            """,
                            (tenant_id, cid),
                        )
                        discarded_candidate_ids.append(str(cid))
                if discarded_candidate_ids:
                    self._audit_service.record_event(
                        correlation_id=correlation_id,
                        tenant_id=tenant_id,
                        event_type="memory.clarification.discarded_after_deletion",
                        actor=req.requested_by_principal,
                        outcome=AuditOutcome.INFO,
                        details={
                            "deletion_request_id": str(deletion_request_id),
                            "discarded_candidate_ids": discarded_candidate_ids,
                            "target_memory_unit_ids": [str(m) for m in target_ids],
                        },
                        conn=conn,
                    )

            updated_row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_deletion_requests
                SET status = 'COMPLETED',
                    pg_lexical_done = TRUE,
                    vector_done = TRUE,
                    graph_recomputed_done = TRUE,
                    openfga_done = TRUE,
                    last_error = NULL,
                    completed_at = COALESCE(completed_at, now()),
                    updated_at = now()
                WHERE tenant_id = %s AND deletion_request_id = %s
                RETURNING {_DELETION_REQUEST_COLUMNS}
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            assert updated_row is not None
            completed_req = _row_to_deletion_request(updated_row)

            self._audit_service.record_event(
                correlation_id=correlation_id,
                tenant_id=tenant_id,
                event_type="memory.forgotten",
                actor=req.requested_by_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "deletion_request_id": str(deletion_request_id),
                    "target_memory_unit_ids": [str(m) for m in target_ids],
                    "content_hashes": req.deletion_dependency_manifest.get("content_hashes"),
                },
                conn=conn,
            )

        predecessor_ids = req.deletion_dependency_manifest.get("lineage_predecessor_memory_unit_ids") or ()
        log_event(
            _LOGGER,
            logging.INFO,
            "memory.deletion.completed",
            f"Completed verified memory deletion ({len(target_ids)} unit(s))",
            module="MOD-10",
            correlation_id=correlation_id,
            metadata={
                "deletion_request_id": str(deletion_request_id),
                "outcome": DeletionState.COMPLETED.value,
                "target_count": len(target_ids),
                "lineage_predecessor_count": len(predecessor_ids),
                "target_memory_unit_ids": [str(m) for m in target_ids],
            },
        )
        return completed_req

    def attach_graph_facts(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        memory_unit_id: UUID,
        graph_entities: Sequence[GraphEntityAssertionInput] = (),
        graph_edges: Sequence[GraphEdgeInput] = (),
    ) -> None:
        """Attach additional source-attributed graph facts to an existing active ``MemoryUnit``."""
        authz = self._authz_service.authorize_memory_mutation(
            tenant_id=auth_ctx.tenant_id,
            user_id=auth_ctx.actor_user_id,
            memory_unit_id=memory_unit_id,
            relation="curator",
            correlation_id=auth_ctx.correlation_id,
        )
        if authz.failed_closed:
            raise MemoryAuthorizationUnavailableError(
                f"Cannot verify curator permission fail-closed: {authz.reason}"
            )
        if not authz.allowed:
            raise MemoryAuthorizationError(
                f"Actor {auth_ctx.actor_principal} lacks curator permission on memory_unit:{memory_unit_id}"
            )

        with self._pools.memory_connection() as conn:
            existing = conn.execute(
                """
                SELECT tenant_id, deletion_state
                FROM orbi_memory.memory_units
                WHERE memory_unit_id = %s
                FOR UPDATE
                """,
                (memory_unit_id,),
            ).fetchone()
            if existing is None:
                raise MemoryNotFoundError(f"Unknown memory_unit_id: {memory_unit_id}")
            if existing["tenant_id"] != auth_ctx.tenant_id:
                raise MemoryTenantMismatchError("MemoryUnit belongs to a different tenant")
            if existing["deletion_state"] != DeletionState.ACTIVE.value:
                raise ValueError(
                    f"Cannot attach graph facts to non-ACTIVE memory_unit ({existing['deletion_state']})"
                )

            self._write_graph_projections(
                conn,
                tenant_id=auth_ctx.tenant_id,
                memory_unit_id=memory_unit_id,
                graph_entities=graph_entities,
                graph_edges=graph_edges,
            )

    def traverse_authorized_graph(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        seed_entity_ids: Sequence[str],
        max_hops: int = 2,
        active_belief_only: bool = True,
    ) -> GraphTraversalResult:
        """Traverse 1..max_hops tenant graph edges enforcing pre-fusion source-level authz & tombstones."""
        if max_hops < 1 or max_hops > 2:
            raise ValueError("max_hops must be 1 or 2")
        seeds = tuple(dict.fromkeys(s.strip() for s in seed_entity_ids if s and s.strip()))
        if not seeds:
            return GraphTraversalResult(entities=(), edges=(), paths=(), reason="EMPTY_SEEDS")

        with self._pools.memory_connection() as conn:
            # 1. Expand candidate edges up to max_hops strictly within auth_ctx.tenant_id.
            frontier: set[str] = set(seeds)
            visited_entities: set[str] = set(seeds)
            candidate_edge_rows: dict[UUID, Mapping[str, Any]] = {}

            for _hop in range(max_hops):
                if not frontier:
                    break
                rows = conn.execute(
                    """
                    SELECT edge_id, tenant_id, from_entity_id, predicate, to_entity_id
                    FROM orbi_memory.memory_edges
                    WHERE tenant_id = %s
                      AND (from_entity_id = ANY(%s) OR to_entity_id = ANY(%s))
                    """,
                    (auth_ctx.tenant_id, list(frontier), list(frontier)),
                ).fetchall()
                next_frontier: set[str] = set()
                for row in rows:
                    candidate_edge_rows[row["edge_id"]] = row
                    for endpoint in (row["from_entity_id"], row["to_entity_id"]):
                        if endpoint not in visited_entities:
                            visited_entities.add(endpoint)
                            next_frontier.add(endpoint)
                frontier = next_frontier

            # 2. Fetch all candidate edge sources and entity assertions within auth_ctx.tenant_id.
            edge_source_rows: list[Mapping[str, Any]] = []
            if candidate_edge_rows:
                edge_source_rows = conn.execute(
                    """
                    SELECT edge_id, memory_unit_id, attributes
                    FROM orbi_memory.memory_edge_sources
                    WHERE tenant_id = %s
                      AND edge_id = ANY(%s)
                    ORDER BY created_at ASC, memory_unit_id ASC
                    """,
                    (auth_ctx.tenant_id, list(candidate_edge_rows.keys())),
                ).fetchall()

            entity_rows = conn.execute(
                """
                SELECT tenant_id, entity_id, entity_type, canonical_key
                FROM orbi_memory.memory_entities
                WHERE tenant_id = %s
                  AND entity_id = ANY(%s)
                """,
                (auth_ctx.tenant_id, list(visited_entities)),
            ).fetchall()

            assertion_rows = conn.execute(
                """
                SELECT entity_id, memory_unit_id, label, attributes
                FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s
                  AND entity_id = ANY(%s)
                ORDER BY created_at ASC, memory_unit_id ASC
                """,
                (auth_ctx.tenant_id, list(visited_entities)),
            ).fetchall()

        # 3. Collect every contributing source memory_unit_id and run mandatory Stage-3 gate.
        all_source_ids: list[UUID] = []
        for r in edge_source_rows:
            if r["memory_unit_id"] is not None:
                all_source_ids.append(r["memory_unit_id"])
        for r in assertion_rows:
            if r["memory_unit_id"] is not None:
                all_source_ids.append(r["memory_unit_id"])

        if not all_source_ids:
            return GraphTraversalResult(
                entities=(),
                edges=(),
                paths=(),
                failed_closed=False,
                reason="NO_PROVENANCE_SOURCES",
            )

        gate = self._authz_gate.filter_authorized_active_ids(
            auth_ctx=auth_ctx,
            candidate_ids=all_source_ids,
            active_belief_only=active_belief_only,
        )
        if gate.failed_closed:
            return GraphTraversalResult(
                entities=(),
                edges=(),
                paths=(),
                failed_closed=True,
                reason=gate.reason,
            )

        authorized_set = set(gate.authorized_ids)
        if not authorized_set:
            return GraphTraversalResult(
                entities=(),
                edges=(),
                paths=(),
                failed_closed=False,
                reason="AUTHZ_DENIED",
            )

        # 4. Project edges strictly from authorized active sources (drop edges with 0 sources).
        sources_by_edge: dict[UUID, list[tuple[UUID, dict[str, Any]]]] = {}
        for r in edge_source_rows:
            mid = r["memory_unit_id"]
            if mid in authorized_set:
                sources_by_edge.setdefault(r["edge_id"], []).append(
                    (mid, dict(r["attributes"] or {}))
                )

        authorized_edges: dict[UUID, MemoryEdgeProjection] = {}
        for edge_id, edge_row in candidate_edge_rows.items():
            surviving = sources_by_edge.get(edge_id)
            if not surviving:
                continue
            authorized_edges[edge_id] = MemoryEdgeProjection(
                edge_id=edge_id,
                tenant_id=edge_row["tenant_id"],
                from_entity_id=edge_row["from_entity_id"],
                predicate=edge_row["predicate"],
                to_entity_id=edge_row["to_entity_id"],
                attributes_by_source=tuple(surviving),
                source_memory_unit_ids=tuple(mid for mid, _ in surviving),
            )

        # 5. Compute reachable paths strictly over authorized edges (per-hop validation).
        adj: dict[str, list[tuple[str, MemoryEdgeProjection]]] = {}
        for proj in authorized_edges.values():
            adj.setdefault(proj.from_entity_id, []).append((proj.to_entity_id, proj))
            adj.setdefault(proj.to_entity_id, []).append((proj.from_entity_id, proj))

        paths: list[GraphPathProjection] = []
        reachable_entities: set[str] = set(seeds)
        reachable_edge_ids: set[UUID] = set()
        seen_path_keys: set[tuple[tuple[str, ...], tuple[UUID, ...]]] = set()

        def _dfs(
            curr: str,
            entity_seq: tuple[str, ...],
            edge_seq: tuple[MemoryEdgeProjection, ...],
            depth: int,
        ) -> None:
            if depth >= max_hops:
                return
            for nxt, edge_proj in adj.get(curr, ()):
                if nxt in entity_seq:
                    continue
                new_entities = (*entity_seq, nxt)
                new_edges = (*edge_seq, edge_proj)
                path_key = (new_entities, tuple(e.edge_id for e in new_edges))
                if path_key not in seen_path_keys:
                    seen_path_keys.add(path_key)
                    path_sources = tuple(
                        dict.fromkeys(
                            mid for e in new_edges for mid in e.source_memory_unit_ids
                        )
                    )
                    paths.append(
                        GraphPathProjection(
                            entity_ids=new_entities,
                            edges=new_edges,
                            source_memory_unit_ids=path_sources,
                        )
                    )
                    reachable_entities.update(new_entities)
                    reachable_edge_ids.update(e.edge_id for e in new_edges)
                _dfs(nxt, new_entities, new_edges, depth + 1)

        for seed in seeds:
            _dfs(seed, (seed,), (), 0)

        # 6. Project entities strictly from authorized active assertions (zero permission unioning).
        assertions_by_entity: dict[str, list[tuple[UUID, str, dict[str, Any]]]] = {}
        for r in assertion_rows:
            mid = r["memory_unit_id"]
            if mid in authorized_set:
                assertions_by_entity.setdefault(r["entity_id"], []).append(
                    (mid, str(r["label"] or ""), dict(r["attributes"] or {}))
                )

        authorized_entities: list[MemoryEntityProjection] = []
        for erow in entity_rows:
            eid = erow["entity_id"]
            if eid not in reachable_entities:
                continue
            ent_assertions = assertions_by_entity.get(eid, [])
            incident_sources = [
                mid
                for edge_id in reachable_edge_ids
                if authorized_edges[edge_id].from_entity_id == eid
                or authorized_edges[edge_id].to_entity_id == eid
                for mid in authorized_edges[edge_id].source_memory_unit_ids
            ]
            combined_sources = tuple(
                dict.fromkeys([*(mid for mid, _, _ in ent_assertions), *incident_sources])
            )
            if not combined_sources:
                continue
            labels = tuple(dict.fromkeys(lbl for _, lbl, _ in ent_assertions if lbl))
            attrs = tuple((mid, attr) for mid, _, attr in ent_assertions if attr)
            authorized_entities.append(
                MemoryEntityProjection(
                    tenant_id=erow["tenant_id"],
                    entity_id=eid,
                    entity_type=erow["entity_type"],
                    canonical_key=erow["canonical_key"],
                    labels=labels,
                    attributes_by_source=attrs,
                    source_memory_unit_ids=combined_sources,
                )
            )

        surviving_edges = tuple(
            authorized_edges[eid] for eid in authorized_edges if eid in reachable_edge_ids
        )
        return GraphTraversalResult(
            entities=tuple(authorized_entities),
            edges=surviving_edges,
            paths=tuple(paths),
            failed_closed=False,
            reason="OK",
        )

    def mark_memory_pending_deletion(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        memory_unit_id: UUID,
    ) -> DeletionRequestRecord:
        """Authorize deletion, capture non-plaintext manifest, scrub plaintext, and set tombstone."""
        corr_id = auth_ctx.correlation_id or uuid4()

        # 1. Fail-closed MOD-09 deleter authorization check before any mutation.
        authz = self._authz_service.authorize_memory_mutation(
            tenant_id=auth_ctx.tenant_id,
            user_id=auth_ctx.actor_user_id,
            memory_unit_id=memory_unit_id,
            relation="deleter",
            correlation_id=corr_id,
        )
        if authz.failed_closed:
            raise MemoryAuthorizationUnavailableError(
                f"Cannot verify deletion authorization fail-closed: {authz.reason}"
            )
        if not authz.allowed:
            raise MemoryAuthorizationError(
                f"Actor {auth_ctx.actor_principal} lacks deleter permission on memory_unit:{memory_unit_id}"
            )

        mem_ref = format_ref("memory_unit", memory_unit_id)
        openfga_tuples = self._authz_service.read_object_tuples(obj=mem_ref)

        with self._pools.memory_connection() as conn:
            self._require_tenant_member(
                conn,
                tenant_id=auth_ctx.tenant_id,
                user_id=auth_ctx.actor_user_id,
            )
            unit_row = conn.execute(
                """
                SELECT memory_unit_id, tenant_id, content_hash, deletion_state
                FROM orbi_memory.memory_units
                WHERE memory_unit_id = %s
                FOR UPDATE
                """,
                (memory_unit_id,),
            ).fetchone()
            if unit_row is None:
                raise MemoryNotFoundError(f"Unknown memory_unit_id: {memory_unit_id}")
            if unit_row["tenant_id"] != auth_ctx.tenant_id:
                raise MemoryTenantMismatchError("Cannot delete a MemoryUnit from another tenant")

            assertion_rows = conn.execute(
                """
                SELECT assertion_id, entity_id
                FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s AND memory_unit_id = %s
                """,
                (auth_ctx.tenant_id, memory_unit_id),
            ).fetchall()
            edge_source_rows = conn.execute(
                """
                SELECT edge_id
                FROM orbi_memory.memory_edge_sources
                WHERE tenant_id = %s AND memory_unit_id = %s
                """,
                (auth_ctx.tenant_id, memory_unit_id),
            ).fetchall()

            # Pre-scrub non-plaintext deletion_dependency_manifest (zero conversational plaintext).
            manifest = {
                "target_memory_unit_ids": [str(memory_unit_id)],
                "content_hash": unit_row["content_hash"],
                "graph_assertion_ids": [str(r["assertion_id"]) for r in assertion_rows],
                "graph_entity_ids": sorted({str(r["entity_id"]) for r in assertion_rows}),
                "graph_edge_ids": sorted({str(r["edge_id"]) for r in edge_source_rows}),
                "openfga_tuple_keys": [t.to_api_dict() for t in openfga_tuples],
            }

            deletion_request_id = uuid4()
            req_row = conn.execute(
                f"""
                INSERT INTO orbi_memory.memory_deletion_requests (
                    deletion_request_id,
                    tenant_id,
                    requested_by_user_id,
                    requested_by_principal,
                    target_memory_unit_ids,
                    status,
                    deletion_dependency_manifest
                )
                VALUES (%s, %s, %s, %s, %s, 'PENDING_PROPAGATION', %s)
                RETURNING {_DELETION_REQUEST_COLUMNS}
                """,
                (
                    deletion_request_id,
                    auth_ctx.tenant_id,
                    auth_ctx.actor_user_id,
                    auth_ctx.actor_principal,
                    [memory_unit_id],
                    Jsonb(manifest),
                ),
            ).fetchone()
            assert req_row is not None

            # Scrub plaintext & subject references atomically while retaining tombstone row.
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET deletion_state = 'PENDING_PROPAGATION',
                    deleted_at = now(),
                    deletion_request_id = %s,
                    content = NULL,
                    summary = NULL,
                    source_provenance = NULL,
                    corroborating_provenance = '[]'::jsonb,
                    subject_entity_ids = '{}'::text[],
                    sync_state = 'PENDING_OUTBOX',
                    updated_at = now()
                WHERE tenant_id = %s AND memory_unit_id = %s
                """,
                (deletion_request_id, auth_ctx.tenant_id, memory_unit_id),
            )

            conn.execute(
                """
                INSERT INTO orbi_memory.memory_sync_outbox (
                    event_id,
                    tenant_id,
                    memory_unit_id,
                    op_type,
                    payload,
                    status
                )
                VALUES (%s, %s, %s, 'DELETE', %s, 'PENDING')
                """,
                (
                    uuid4(),
                    auth_ctx.tenant_id,
                    memory_unit_id,
                    Jsonb(
                        {
                            "deletion_request_id": str(deletion_request_id),
                            "deletion_dependency_manifest": manifest,
                        }
                    ),
                ),
            )

            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=auth_ctx.tenant_id,
                event_type="memory.deletion.pending_propagation",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.INFO,
                details={
                    "deletion_request_id": str(deletion_request_id),
                    "memory_unit_id": str(memory_unit_id),
                    "content_hash": unit_row["content_hash"],
                    "graph_assertion_count": len(manifest["graph_assertion_ids"]),
                    "graph_edge_count": len(manifest["graph_edge_ids"]),
                    "openfga_tuple_count": len(manifest["openfga_tuple_keys"]),
                },
                conn=conn,
            )

            return _row_to_deletion_request(req_row)

    def prune_graph_projections_and_complete_deletion(
        self,
        *,
        tenant_id: UUID,
        deletion_request_id: UUID,
        actor: str = "system:memory_deletion_worker",
        correlation_id: UUID | None = None,
    ) -> DeletionRequestRecord:
        """Explicitly prune graph sources/assertions, remove OpenFGA tuples, and complete tombstone.

        Because deletion keeps tombstone rows in ``memory_units`` rather than physically deleting
        them, graph projections MUST be pruned explicitly (never relying on ``ON DELETE CASCADE``).
        """
        corr_id = correlation_id or uuid4()

        with self._pools.memory_connection() as conn:
            req_row = conn.execute(
                f"""
                SELECT {_DELETION_REQUEST_COLUMNS}
                FROM orbi_memory.memory_deletion_requests
                WHERE tenant_id = %s AND deletion_request_id = %s
                FOR UPDATE
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            if req_row is None:
                raise MemoryNotFoundError(f"Unknown deletion_request_id: {deletion_request_id}")
            req = _row_to_deletion_request(req_row)

            target_ids = list(req.target_memory_unit_ids)
            pruned_edge_sources = 0
            pruned_assertions = 0
            pruned_orphan_edges = 0
            pruned_orphan_entities = 0

            if target_ids:
                # Explicitly capture affected edges & entities before removing source links.
                affected_edge_rows = conn.execute(
                    """
                    SELECT DISTINCT edge_id
                    FROM orbi_memory.memory_edge_sources
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                ).fetchall()
                affected_edge_ids = [r["edge_id"] for r in affected_edge_rows]

                affected_entity_rows = conn.execute(
                    """
                    SELECT DISTINCT entity_id
                    FROM orbi_memory.memory_entity_assertions
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                ).fetchall()
                affected_entity_ids = {r["entity_id"] for r in affected_entity_rows}

                if affected_edge_ids:
                    endpoint_rows = conn.execute(
                        """
                        SELECT from_entity_id, to_entity_id
                        FROM orbi_memory.memory_edges
                        WHERE tenant_id = %s AND edge_id = ANY(%s)
                        """,
                        (tenant_id, affected_edge_ids),
                    ).fetchall()
                    for er in endpoint_rows:
                        affected_entity_ids.add(er["from_entity_id"])
                        affected_entity_ids.add(er["to_entity_id"])

                # 1. Explicitly prune memory_edge_sources and memory_entity_assertions.
                pruned_edge_sources = conn.execute(
                    """
                    DELETE FROM orbi_memory.memory_edge_sources
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                ).rowcount

                pruned_assertions = conn.execute(
                    """
                    DELETE FROM orbi_memory.memory_entity_assertions
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                ).rowcount

                pruned_embeddings = conn.execute(
                    """
                    DELETE FROM orbi_memory.memory_embeddings
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                ).rowcount

                # Cancel any pending/processing non-DELETE outbox events (UPSERT, ACL_UPDATE, RETIRE_BELIEF)
                # for tombstoned targets so stale events cannot restore deleted data or OpenFGA tuples.
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        last_error = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND memory_unit_id = ANY(%s)
                      AND op_type <> 'DELETE'
                      AND status IN ('PENDING', 'PROCESSING')
                    """,
                    (tenant_id, target_ids),
                )

                # 2. Explicitly prune edges left with zero surviving sources (preserve shared edges).
                if affected_edge_ids:
                    pruned_orphan_edges = conn.execute(
                        """
                        DELETE FROM orbi_memory.memory_edges e
                        WHERE e.tenant_id = %s
                          AND e.edge_id = ANY(%s)
                          AND NOT EXISTS (
                              SELECT 1
                              FROM orbi_memory.memory_edge_sources s
                              WHERE s.tenant_id = e.tenant_id AND s.edge_id = e.edge_id
                          )
                        """,
                        (tenant_id, affected_edge_ids),
                    ).rowcount

                # 3. Explicitly prune entities left with zero assertions and zero incident edges.
                if affected_entity_ids:
                    pruned_orphan_entities = conn.execute(
                        """
                        DELETE FROM orbi_memory.memory_entities ent
                        WHERE ent.tenant_id = %s
                          AND ent.entity_id = ANY(%s)
                          AND NOT EXISTS (
                              SELECT 1
                              FROM orbi_memory.memory_entity_assertions a
                              WHERE a.tenant_id = ent.tenant_id AND a.entity_id = ent.entity_id
                          )
                          AND NOT EXISTS (
                              SELECT 1
                              FROM orbi_memory.memory_edges e
                              WHERE e.tenant_id = ent.tenant_id
                                AND (e.from_entity_id = ent.entity_id OR e.to_entity_id = ent.entity_id)
                          )
                        """,
                        (tenant_id, list(affected_entity_ids)),
                    ).rowcount

            # Commit PG graph pruning before OpenFGA HTTP I/O (zero DB locks held over network).
            conn.execute(
                """
                UPDATE orbi_memory.memory_deletion_requests
                SET graph_recomputed_done = TRUE,
                    updated_at = now()
                WHERE tenant_id = %s AND deletion_request_id = %s
                """,
                (tenant_id, deletion_request_id),
            )

        # 4. Remove OpenFGA tuples outside the PG transaction (idempotent & concurrent-safe).
        tuples_to_delete: list[TupleKey] = []
        for raw_tk in req.deletion_dependency_manifest.get("openfga_tuple_keys") or ():
            if isinstance(raw_tk, Mapping):
                tuples_to_delete.append(
                    TupleKey(
                        user=str(raw_tk["user"]),
                        relation=str(raw_tk["relation"]),
                        object=str(raw_tk["object"]),
                    )
                )
        for mid in target_ids:
            tuples_to_delete.extend(
                self._authz_service.read_object_tuples(obj=format_ref("memory_unit", mid))
            )
        if tuples_to_delete:
            self._authz_service.delete_entity_tuples(
                deletes=tuples_to_delete,
                actor=actor,
                correlation_id=corr_id,
            )

        # 5. Finalize terminal COMPLETED tombstone, outbox state, and redacted MOD-15 audit.
        with self._pools.memory_connection() as conn:
            if target_ids:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET deletion_state = 'COMPLETED',
                        sync_state = 'SYNCED',
                        updated_at = now()
                    WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                    """,
                    (tenant_id, target_ids),
                )
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET status = 'PROCESSED',
                        claimed_by_worker_id = NULL,
                        locked_until = NULL,
                        processed_at = now(),
                        updated_at = now()
                    WHERE tenant_id = %s
                      AND memory_unit_id = ANY(%s)
                      AND op_type = 'DELETE'
                      AND status IN ('PENDING', 'PROCESSING')
                    """,
                    (tenant_id, target_ids),
                )

            updated_req_row = conn.execute(
                f"""
                UPDATE orbi_memory.memory_deletion_requests
                SET status = 'COMPLETED',
                    pg_lexical_done = TRUE,
                    vector_done = TRUE,
                    graph_recomputed_done = TRUE,
                    openfga_done = TRUE,
                    completed_at = now(),
                    updated_at = now()
                WHERE tenant_id = %s AND deletion_request_id = %s
                RETURNING {_DELETION_REQUEST_COLUMNS}
                """,
                (tenant_id, deletion_request_id),
            ).fetchone()
            assert updated_req_row is not None
            completed_req = _row_to_deletion_request(updated_req_row)

            # 6. Append redacted MOD-15 MEMORY_FORGOTTEN audit event (zero plaintext).
            self._audit_service.record_event(
                correlation_id=corr_id,
                tenant_id=tenant_id,
                event_type="memory.forgotten",
                actor=req.requested_by_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "deletion_request_id": str(deletion_request_id),
                    "target_memory_unit_ids": [str(m) for m in target_ids],
                    "content_hash": req.deletion_dependency_manifest.get("content_hash"),
                    "pruned_edge_sources": pruned_edge_sources,
                    "pruned_assertions": pruned_assertions,
                    "pruned_orphan_edges": pruned_orphan_edges,
                    "pruned_orphan_entities": pruned_orphan_entities,
                },
                conn=conn,
            )

        log_event(
            _LOGGER,
            logging.INFO,
            "memory.forgotten",
            "Completed explicit memory deletion and graph projection pruning",
            module="MOD-10",
            correlation_id=corr_id,
            metadata={
                "deletion_request_id": str(deletion_request_id),
                "target_count": len(target_ids),
                "pruned_edge_sources": pruned_edge_sources,
                "pruned_assertions": pruned_assertions,
                "pruned_orphan_edges": pruned_orphan_edges,
                "pruned_orphan_entities": pruned_orphan_entities,
            },
        )
        return completed_req

    def _require_tenant_member(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        user_id: UUID,
    ) -> None:
        row = conn.execute(
            """
            SELECT 1
            FROM orbi_app.tenant_memberships
            WHERE tenant_id = %s AND user_id = %s
            """,
            (tenant_id, user_id),
        ).fetchone()
        if row is None:
            raise MemoryTenantMismatchError(
                f"User {user_id} does not belong to tenant {tenant_id}"
            )

    def _write_graph_projections(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        graph_entities: Sequence[GraphEntityAssertionInput],
        graph_edges: Sequence[GraphEdgeInput],
    ) -> None:
        for ent in graph_entities:
            eid = ent.entity_id.strip()
            etype = ent.entity_type.strip()
            ckey = ent.canonical_key.strip()
            if not eid or not etype or not ckey:
                raise ValueError("Graph entity_id, entity_type, and canonical_key must be non-empty")
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entities (
                    tenant_id, entity_id, entity_type, canonical_key
                )
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (tenant_id, entity_id) DO UPDATE
                    SET updated_at = now()
                """,
                (tenant_id, eid, etype, ckey),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entity_assertions (
                    assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, entity_id, memory_unit_id) DO UPDATE
                    SET label = EXCLUDED.label,
                        attributes = EXCLUDED.attributes,
                        updated_at = now()
                """,
                (
                    uuid4(),
                    tenant_id,
                    eid,
                    memory_unit_id,
                    ent.label.strip(),
                    Jsonb(dict(ent.attributes)),
                ),
            )

        for edge in graph_edges:
            from_id = edge.from_entity_id.strip()
            pred = edge.predicate.strip()
            to_id = edge.to_entity_id.strip()
            if not from_id or not pred or not to_id:
                raise ValueError("Graph edge endpoints and predicate must be non-empty")

            # Verify both endpoints exist inside this exact tenant (in addition to composite FK).
            found = conn.execute(
                """
                SELECT entity_id
                FROM orbi_memory.memory_entities
                WHERE tenant_id = %s AND entity_id = ANY(%s)
                """,
                (tenant_id, [from_id, to_id]),
            ).fetchall()
            found_ids = {r["entity_id"] for r in found}
            if from_id not in found_ids or to_id not in found_ids:
                raise MemoryTenantMismatchError(
                    f"Graph edge endpoints ({from_id!r}, {to_id!r}) must exist in tenant {tenant_id}"
                )

            edge_row = conn.execute(
                """
                INSERT INTO orbi_memory.memory_edges (
                    edge_id, tenant_id, from_entity_id, predicate, to_entity_id
                )
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, from_entity_id, predicate, to_entity_id) DO UPDATE
                    SET updated_at = now()
                RETURNING edge_id
                """,
                (uuid4(), tenant_id, from_id, pred, to_id),
            ).fetchone()
            assert edge_row is not None
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_edge_sources (
                    tenant_id, edge_id, memory_unit_id, attributes, valid_from, valid_to
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (edge_id, memory_unit_id) DO UPDATE
                    SET attributes = EXCLUDED.attributes,
                        valid_from = EXCLUDED.valid_from,
                        valid_to = EXCLUDED.valid_to
                """,
                (
                    tenant_id,
                    edge_row["edge_id"],
                    memory_unit_id,
                    Jsonb(dict(edge.attributes)),
                    edge.valid_from,
                    edge.valid_to,
                ),
            )
