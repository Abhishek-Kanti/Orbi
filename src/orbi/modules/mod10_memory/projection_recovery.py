"""MOD-10 M6.7 Stage 3: Capability-gated internal operator recovery service for DLQ graph events.

Security & Concurrency Architecture (Approved Stage 3 v9):
- Isolated from ``MemoryFoundationStore`` (not wired into agent tools, retrieval, or unauthenticated ingress).
- Requires an unforgeable HMAC-SHA256-signed, short-TTL (<= 60s), action/tenant/event-scoped
  ``OperatorInvocationCapability`` minted exclusively by ``ProjectionOperatorCapabilityIssuer``.
- Dual defense-in-depth authorization: OpenFGA ``tenant#admin`` (outside DB TX) AND PostgreSQL
  ``orbi_app.tenant_memberships.role = 'OWNER'`` (inside DB TX).
- Authoritative PostgreSQL wall-clock expiry validation using ``SELECT clock_timestamp()``
  (NEVER ``now()`` / ``transaction_timestamp()``), executed:
  (1) pre-lookup (preserving non-disclosure),
  (2) post-lock BEFORE L8 single-use consumption INSERT, and
  (3) immediately AFTER successful L8 INSERT and BEFORE protected L7 mutation + MOD-15 audit
      (zero blocking locks acquired after the second clock check).
- Two-stage candidate discovery & revalidation:
  - Stage A: unlocked, tenant-scoped hint discovery (zero locks, uniform ``MemoryNotFoundError``).
  - Stage B: canonical locking (Replay: ``L2 -> L7``; Repair: ``L1 ASC -> L2 -> L3.5 -> L4 ASC -> L7``)
    with full 9-field identity/routing equality check, mutable ``status == 'DEAD_LETTERED'``
    check, and bounded rollback/retry (``MAX_DISCOVERY_RETRIES = 3``) on identity or referencing-request
    membership drift.
- Option A receipt semantics: Replay and Repair NEVER mutate ``memory_deletion_target_states``;
  only ``GraphProjectionSyncWorker`` receipt reconciliation owns ``VERIFIED_ABSENT`` transitions.
- Dedicated non-lifecycle audit namespace ``memory.dlq.graph_projection_*`` (never ``memory.projection.%``).
"""

from __future__ import annotations

import hashlib
import hmac
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Literal
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import AuthorizationService, format_ref
from orbi.modules.mod10_memory.errors import (
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryDeletionError,
    MemoryNotFoundError,
    MemoryProjectionRepairError,
)
from orbi.modules.mod10_memory.projection_diagnostics import (
    MAX_PRIOR_LAST_ERROR_LEN,
    MAX_REPLAY_HISTORY_ENTRIES,
    parse_and_resanitize_stored_error,
    validate_and_sanitize_operator_reason,
)
from orbi.modules.mod10_memory.store import (
    _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
    _WHITESPACE_TRIM_CHARS,
    MemoryFoundationStore,
    _is_non_blank,
    _parse_audit_generation_id,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService
from orbi.security.canonical import canonicalize_json_bytes, normalize_utc_timestamp

OperatorAction = Literal["LIST_DLQ", "REPLAY_DLQ", "REPAIR_DLQ_GENERATION"]
_VALID_OPERATOR_ACTIONS: frozenset[str] = frozenset(
    {"LIST_DLQ", "REPLAY_DLQ", "REPAIR_DLQ_GENERATION"}
)
_OPERATOR_KEY_DOMAIN = b"orbi:mod10:projection_operator:v1"
CAPABILITY_CONSUMER_NAME = "mod10_projection_operator_cap"
MAX_CAPABILITY_TTL_SECONDS = 60
MAX_CAPABILITY_CLOCK_SKEW_SECONDS = 5
MAX_DISCOVERY_RETRIES = 3
_MAX_PROJECTION_NAME_LEN = 128
_SAFE_PROJECTION_NAME_RE = re.compile(r"^[A-Za-z0-9._:/-]+$")
_TERMINAL_RECEIPT_STATUSES: frozenset[str] = frozenset(
    {"VERIFIED_ABSENT", "DECOMMISSIONED_VERIFIED"}
)


def _derive_operator_hmac_key(master_secret: str) -> bytes:
    cleaned = master_secret.strip() if isinstance(master_secret, str) else ""
    if len(cleaned) < 16:
        raise ValueError("Operator capability HMAC secret must be at least 16 non-whitespace chars")
    return hmac.new(
        cleaned.encode("utf-8"),
        _OPERATOR_KEY_DOMAIN,
        hashlib.sha256,
    ).digest()


def _validate_projection_name_scope(raw: str | None) -> str | None:
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise ValueError("projection_name must be a string")
    cleaned = raw.strip(_WHITESPACE_TRIM_CHARS)
    if not cleaned or len(cleaned) > _MAX_PROJECTION_NAME_LEN:
        raise ValueError(
            f"projection_name must be 1..{_MAX_PROJECTION_NAME_LEN} non-whitespace characters"
        )
    if _SAFE_PROJECTION_NAME_RE.fullmatch(cleaned) is None:
        raise ValueError("projection_name contains invalid characters")
    return cleaned


def _capability_signing_payload(
    *,
    capability_id: UUID,
    tenant_id: UUID,
    operator_user_id: UUID,
    operator_principal: str,
    allowed_action: str,
    target_event_id: UUID | None,
    allowed_projection_name: str | None,
    issued_at: datetime,
    expires_at: datetime,
    correlation_id: UUID,
) -> bytes:
    return canonicalize_json_bytes(
        {
            "capability_id": str(capability_id),
            "tenant_id": str(tenant_id),
            "operator_user_id": str(operator_user_id),
            "operator_principal": operator_principal,
            "allowed_action": allowed_action,
            "target_event_id": str(target_event_id) if target_event_id is not None else None,
            "allowed_projection_name": allowed_projection_name,
            "issued_at": normalize_utc_timestamp(issued_at),
            "expires_at": normalize_utc_timestamp(expires_at),
            "correlation_id": str(correlation_id),
        }
    )


@dataclass(frozen=True)
class OperatorInvocationCapability:
    """Short-lived, HMAC-signed, scope-bound capability for privileged DLQ recovery operations."""

    capability_id: UUID
    tenant_id: UUID
    operator_user_id: UUID
    operator_principal: str
    allowed_action: OperatorAction
    target_event_id: UUID | None
    allowed_projection_name: str | None
    issued_at: datetime
    expires_at: datetime
    correlation_id: UUID
    signature: str


@dataclass(frozen=True)
class DeadLetteredGraphProjectionEvent:
    """Sanitized read-only DTO returned by ``list_dead_lettered_events`` (never exposes raw payload)."""

    event_id: UUID
    event_seq: int
    tenant_id: UUID
    memory_unit_id: UUID
    op_type: str
    target_projection_name: str
    generation_id: int | None
    source_version: int
    attempt_count: int
    status: str
    error_category: str
    last_error_summary: str | None
    referencing_deletion_request_ids: tuple[UUID, ...]
    repair_eligibility: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class GraphProjectionReplayResult:
    """Result of a single-use audited in-place ``DEAD_LETTERED -> PENDING`` replay."""

    event_id: UUID
    event_seq: int
    tenant_id: UUID
    memory_unit_id: UUID
    op_type: str
    target_projection_name: str
    generation_id: int
    source_version: int
    status: str
    attempt_count: int
    capability_id: UUID
    referencing_deletion_request_ids: tuple[UUID, ...]


@dataclass(frozen=True)
class GraphProjectionGenerationRepairResult:
    """Result of an audited Case-1 deterministic ``NULL -> G`` generation metadata repair."""

    event_id: UUID
    event_seq: int
    tenant_id: UUID
    memory_unit_id: UUID
    target_projection_name: str
    repaired_generation_id: int
    source_version: int
    status: str
    capability_id: UUID
    referencing_deletion_request_ids: tuple[UUID, ...]


@dataclass(frozen=True)
class _StageASnapshot:
    event_id: UUID
    event_seq: int
    tenant_id: UUID
    memory_unit_id: UUID
    op_type: str
    target_consumer: str
    target_projection_name: str | None
    generation_id: int | None
    source_version: int
    hint_status: str
    hint_referencing_request_ids: tuple[UUID, ...] = ()


class _StageBDriftRetry(Exception):
    """Internal control-flow signal: roll back TX cleanly and retry from Stage A."""


class ProjectionOperatorCapabilityIssuer:
    """Trusted internal control-plane issuer for short-TTL ``OperatorInvocationCapability`` tokens.

    Must ONLY be held by trusted bootstrap/control-plane code or a future authenticated admin
    facade — NEVER attached to ``MemoryFoundationStore``, ``AgentRuntime``, or LLM tools.
    """

    def __init__(
        self,
        *,
        operator_hmac_secret: str,
        now_provider: Callable[[], datetime] | None = None,
    ) -> None:
        self._hmac_key = _derive_operator_hmac_key(operator_hmac_secret)
        self._now = now_provider or (lambda: datetime.now(timezone.utc))

    def issue(
        self,
        *,
        tenant_id: UUID,
        operator_user_id: UUID,
        allowed_action: OperatorAction,
        target_event_id: UUID | None = None,
        allowed_projection_name: str | None = None,
        ttl_seconds: float = 30.0,
        issued_at: datetime | None = None,
        correlation_id: UUID | None = None,
    ) -> OperatorInvocationCapability:
        """Mint an HMAC-SHA256-signed capability bound to tenant, operator, action, and optional target."""
        if allowed_action not in _VALID_OPERATOR_ACTIONS:
            raise ValueError(f"Unsupported allowed_action: {allowed_action!r}")
        if allowed_action in ("REPLAY_DLQ", "REPAIR_DLQ_GENERATION") and target_event_id is None:
            raise ValueError(f"{allowed_action} capability requires non-null target_event_id")
        if ttl_seconds <= 0 or ttl_seconds > MAX_CAPABILITY_TTL_SECONDS:
            raise ValueError(
                f"ttl_seconds must satisfy 0 < ttl_seconds <= {MAX_CAPABILITY_TTL_SECONDS}"
            )

        cleaned_proj = _validate_projection_name_scope(allowed_projection_name)
        principal = format_ref("user", operator_user_id)
        iss = issued_at if issued_at is not None else self._now()
        if iss.tzinfo is None or iss.utcoffset() is None:
            raise ValueError("issued_at must be timezone-aware")
        exp = iss + timedelta(seconds=float(ttl_seconds))
        cap_id = uuid4()
        corr_id = correlation_id or uuid4()

        payload = _capability_signing_payload(
            capability_id=cap_id,
            tenant_id=tenant_id,
            operator_user_id=operator_user_id,
            operator_principal=principal,
            allowed_action=allowed_action,
            target_event_id=target_event_id,
            allowed_projection_name=cleaned_proj,
            issued_at=iss,
            expires_at=exp,
            correlation_id=corr_id,
        )
        sig = hmac.new(self._hmac_key, payload, hashlib.sha256).hexdigest()
        return OperatorInvocationCapability(
            capability_id=cap_id,
            tenant_id=tenant_id,
            operator_user_id=operator_user_id,
            operator_principal=principal,
            allowed_action=allowed_action,
            target_event_id=target_event_id,
            allowed_projection_name=cleaned_proj,
            issued_at=iss,
            expires_at=exp,
            correlation_id=corr_id,
            signature=sig,
        )


class GraphProjectionRecoveryOperatorService:
    """Dedicated capability-gated internal service for DLQ graph-projection inspection, replay, and repair."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        store: MemoryFoundationStore,
        authz_service: AuthorizationService,
        audit_service: AuditService,
        operator_hmac_secret: str,
        authorized_projection_names: frozenset[str] | None = None,
        on_after_stage_a: Callable[[int, Mapping[str, Any]], None] | None = None,
        on_before_l8_consume: Callable[[int, OperatorInvocationCapability], None] | None = None,
        on_after_l8_consume: Callable[[int, OperatorInvocationCapability], None] | None = None,
    ) -> None:
        self._pools = pools
        self._store = store
        self._authz_service = authz_service
        self._audit_service = audit_service
        self._hmac_key = _derive_operator_hmac_key(operator_hmac_secret)
        self._authorized_projection_names = (
            frozenset(_validate_projection_name_scope(p) or "" for p in authorized_projection_names)
            if authorized_projection_names is not None
            else None
        )
        self._on_after_stage_a = on_after_stage_a
        self._on_before_l8_consume = on_before_l8_consume
        self._on_after_l8_consume = on_after_l8_consume

    def _verify_capability_pre_tx(
        self,
        capability: OperatorInvocationCapability,
        *,
        expected_action: OperatorAction,
        expected_event_id: UUID | None = None,
        requested_projection_name: str | None = None,
    ) -> str:
        """Verify HMAC signature, structural TTL/scope invariants, and OpenFGA ``tenant#admin`` (outside DB locks)."""
        if not isinstance(capability, OperatorInvocationCapability):
            raise MemoryAuthorizationError("Valid OperatorInvocationCapability is required")
        if capability.allowed_action != expected_action:
            raise MemoryAuthorizationError(
                f"Capability action {capability.allowed_action!r} does not authorize {expected_action!r}"
            )
        if not isinstance(capability.signature, str) or not capability.signature:
            raise MemoryAuthorizationError("Missing capability signature")

        # Validate principal binding strictly against format_ref("user", operator_user_id).
        try:
            canonical_principal = format_ref("user", capability.operator_user_id)
        except ValueError as exc:
            raise MemoryAuthorizationError(f"Invalid operator_user_id: {exc}") from exc
        if capability.operator_principal != canonical_principal:
            raise MemoryAuthorizationError("Capability operator_principal does not match operator_user_id")

        # Pure clock-independent structural TTL bounds: 0 < expires_at - issued_at <= 60s.
        if (
            capability.issued_at.tzinfo is None
            or capability.issued_at.utcoffset() is None
            or capability.expires_at.tzinfo is None
            or capability.expires_at.utcoffset() is None
        ):
            raise MemoryAuthorizationError("Capability timestamps must be timezone-aware")
        ttl = capability.expires_at - capability.issued_at
        if ttl <= timedelta(0) or ttl > timedelta(seconds=MAX_CAPABILITY_TTL_SECONDS):
            raise MemoryAuthorizationError(
                f"Capability TTL must satisfy 0 < ttl <= {MAX_CAPABILITY_TTL_SECONDS}s"
            )

        if expected_event_id is not None:
            if capability.target_event_id is None or capability.target_event_id != expected_event_id:
                raise MemoryAuthorizationError(
                    "Capability target_event_id does not match requested event_id"
                )

        if capability.allowed_projection_name is not None:
            try:
                _validate_projection_name_scope(capability.allowed_projection_name)
            except ValueError as exc:
                raise MemoryAuthorizationError(f"Invalid capability projection scope: {exc}") from exc
            if (
                requested_projection_name is not None
                and requested_projection_name != capability.allowed_projection_name
            ):
                raise MemoryAuthorizationError(
                    "Requested projection_name is outside capability scope"
                )

        if self._authorized_projection_names is not None:
            scoped_proj = requested_projection_name or capability.allowed_projection_name
            if scoped_proj is not None and scoped_proj not in self._authorized_projection_names:
                raise MemoryAuthorizationError("Projection is outside service authorized scope")

        # Constant-time HMAC-SHA256 verification.
        payload = _capability_signing_payload(
            capability_id=capability.capability_id,
            tenant_id=capability.tenant_id,
            operator_user_id=capability.operator_user_id,
            operator_principal=capability.operator_principal,
            allowed_action=capability.allowed_action,
            target_event_id=capability.target_event_id,
            allowed_projection_name=capability.allowed_projection_name,
            issued_at=capability.issued_at,
            expires_at=capability.expires_at,
            correlation_id=capability.correlation_id,
        )
        expected_sig = hmac.new(self._hmac_key, payload, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(capability.signature, expected_sig):
            raise MemoryAuthorizationError("Invalid capability signature")

        # Defense-in-depth OpenFGA tenant#admin check (outside any DB transaction!).
        authz = self._authz_service.authorize_tenant_admin(
            tenant_id=capability.tenant_id,
            user_id=capability.operator_user_id,
            action=expected_action,
            projection_name=requested_projection_name or capability.allowed_projection_name,
            correlation_id=capability.correlation_id,
        )
        if authz.failed_closed:
            raise MemoryAuthorizationUnavailableError(
                f"Cannot verify tenant admin authorization fail-closed: {authz.reason}"
            )
        if not authz.allowed:
            raise MemoryAuthorizationError(
                f"Operator {canonical_principal} lacks OpenFGA tenant#admin permission"
            )
        return canonical_principal

    @staticmethod
    def _require_tenant_owner(
        conn: psycopg.Connection[dict[str, Any]],
        *,
        tenant_id: UUID,
        user_id: UUID,
    ) -> None:
        row = conn.execute(
            """
            SELECT 1
            FROM orbi_app.tenant_memberships
            WHERE tenant_id = %s
              AND user_id = %s
              AND role = 'OWNER'
            """,
            (tenant_id, user_id),
        ).fetchone()
        if row is None:
            raise MemoryAuthorizationError(
                "Operator lacks authoritative PostgreSQL OWNER membership in tenant"
            )

    @staticmethod
    def _assert_db_clock_valid(
        conn: psycopg.Connection[dict[str, Any]],
        capability: OperatorInvocationCapability,
        *,
        stage_label: str,
    ) -> datetime:
        """Enforce all three capability time invariants against PostgreSQL ``clock_timestamp()``.

        NEVER uses ``now()`` or ``transaction_timestamp()`` so waiting on locks or L8 unique-key
        conflicts cannot allow an expired capability to succeed.
        """
        row = conn.execute("SELECT clock_timestamp() AS db_now").fetchone()
        assert row is not None
        db_now: datetime = row["db_now"]
        ttl = capability.expires_at - capability.issued_at
        if ttl <= timedelta(0) or ttl > timedelta(seconds=MAX_CAPABILITY_TTL_SECONDS):
            raise MemoryAuthorizationError(f"Capability TTL invalid at {stage_label}")
        if capability.issued_at > db_now + timedelta(seconds=MAX_CAPABILITY_CLOCK_SKEW_SECONDS):
            raise MemoryAuthorizationError(
                f"Capability issued_at exceeds allowed clock-skew tolerance at {stage_label}"
            )
        if capability.expires_at <= db_now:
            raise MemoryAuthorizationError(f"Capability expired at {stage_label}")
        return db_now

    def _is_visible_to_capability(
        self,
        row: Mapping[str, Any] | None,
        capability: OperatorInvocationCapability,
    ) -> bool:
        if row is None:
            return False
        if row["tenant_id"] != capability.tenant_id:
            return False
        if str(row["target_consumer"]) != "GRAPH_PROJECTION":
            return False
        pname = row.get("target_projection_name")
        if capability.allowed_projection_name is not None and pname != capability.allowed_projection_name:
            return False
        if (
            self._authorized_projection_names is not None
            and pname not in self._authorized_projection_names
        ):
            return False
        return True

    @staticmethod
    def _stage_b_matches_stage_a(
        stage_a: _StageASnapshot,
        locked_outbox: Mapping[str, Any],
        locked_unit: Mapping[str, Any] | None,
        tenant_id: UUID,
    ) -> bool:
        """Complete 9-field Stage A -> Stage B identity & routing equality check."""
        if locked_unit is None:
            return False
        if locked_unit["tenant_id"] != tenant_id:
            return False
        if locked_unit["memory_unit_id"] != locked_outbox["memory_unit_id"]:
            return False
        return (
            locked_outbox["event_id"] == stage_a.event_id
            and int(locked_outbox["event_seq"]) == stage_a.event_seq
            and locked_outbox["tenant_id"] == stage_a.tenant_id
            and locked_outbox["memory_unit_id"] == stage_a.memory_unit_id
            and str(locked_outbox["op_type"]) == stage_a.op_type
            and str(locked_outbox["target_consumer"]) == stage_a.target_consumer
            and locked_outbox.get("target_projection_name") == stage_a.target_projection_name
            and locked_outbox.get("generation_id") == stage_a.generation_id
            and int(locked_outbox["source_version"]) == stage_a.source_version
        )

    def list_dead_lettered_events(
        self,
        *,
        capability: OperatorInvocationCapability,
        projection_name: str | None = None,
        generation_id: int | None = None,
        memory_unit_id: UUID | None = None,
        limit: int = 50,
    ) -> tuple[DeadLetteredGraphProjectionEvent, ...]:
        """Inspect tenant-scoped ``DEAD_LETTERED`` ``GRAPH_PROJECTION`` events with sanitized summaries only."""
        if limit < 1 or limit > 200:
            raise ValueError("limit must be between 1 and 200")
        cleaned_proj = _validate_projection_name_scope(projection_name)
        if generation_id is not None and generation_id < 1:
            raise ValueError("generation_id must be >= 1")

        self._verify_capability_pre_tx(
            capability,
            expected_action="LIST_DLQ",
            requested_projection_name=cleaned_proj,
        )

        effective_proj = cleaned_proj or capability.allowed_projection_name
        clauses = [
            "o.tenant_id = %s",
            "o.target_consumer = 'GRAPH_PROJECTION'",
            "o.status = 'DEAD_LETTERED'",
        ]
        params: list[Any] = [capability.tenant_id]
        if effective_proj is not None:
            clauses.append("o.target_projection_name = %s")
            params.append(effective_proj)
        if self._authorized_projection_names is not None:
            clauses.append("o.target_projection_name = ANY(%s)")
            params.append(sorted(self._authorized_projection_names))
        if generation_id is not None:
            clauses.append("o.generation_id = %s")
            params.append(int(generation_id))
        if memory_unit_id is not None:
            clauses.append("o.memory_unit_id = %s")
            params.append(memory_unit_id)
        params.append(int(limit))

        with self._pools.memory_connection() as conn:
            self._require_tenant_owner(
                conn,
                tenant_id=capability.tenant_id,
                user_id=capability.operator_user_id,
            )
            self._assert_db_clock_valid(conn, capability, stage_label="list_dlq")

            rows = conn.execute(
                f"""
                SELECT o.event_id,
                       o.event_seq,
                       o.tenant_id,
                       o.memory_unit_id,
                       o.op_type,
                       o.target_projection_name,
                       o.generation_id,
                       o.source_version,
                       o.attempt_count,
                       o.status,
                       o.last_error,
                       o.created_at,
                       o.updated_at
                FROM orbi_memory.memory_sync_outbox o
                WHERE {" AND ".join(clauses)}
                ORDER BY o.updated_at DESC, o.event_seq DESC
                LIMIT %s
                """,
                tuple(params),
            ).fetchall()

            results: list[DeadLetteredGraphProjectionEvent] = []
            for r in rows:
                uid: UUID = r["memory_unit_id"]
                req_rows = conn.execute(
                    """
                    SELECT deletion_request_id
                    FROM orbi_memory.memory_deletion_requests
                    WHERE tenant_id = %s
                      AND status != 'COMPLETED'
                      AND %s = ANY(target_memory_unit_ids)
                    ORDER BY deletion_request_id ASC
                    """,
                    (capability.tenant_id, uid),
                ).fetchall()
                ref_req_ids = tuple(rr["deletion_request_id"] for rr in req_rows)
                err_cat, err_summary = parse_and_resanitize_stored_error(
                    r["last_error"], max_length=MAX_PRIOR_LAST_ERROR_LEN
                )
                if r["generation_id"] is not None:
                    eligibility = "NOT_APPLICABLE"
                elif str(r["op_type"]) != "GRAPH_DELETE" or not ref_req_ids:
                    eligibility = "UNRECOVERABLE_ESCALATION_REQUIRED"
                else:
                    eligibility = "REQUIRES_AUTHORITATIVE_PROOF_CHECK"

                results.append(
                    DeadLetteredGraphProjectionEvent(
                        event_id=r["event_id"],
                        event_seq=int(r["event_seq"]),
                        tenant_id=r["tenant_id"],
                        memory_unit_id=uid,
                        op_type=str(r["op_type"]),
                        target_projection_name=str(r["target_projection_name"]),
                        generation_id=int(r["generation_id"]) if r["generation_id"] is not None else None,
                        source_version=int(r["source_version"]),
                        attempt_count=int(r["attempt_count"]),
                        status=str(r["status"]),
                        error_category=err_cat,
                        last_error_summary=err_summary,
                        referencing_deletion_request_ids=ref_req_ids,
                        repair_eligibility=eligibility,
                        created_at=r["created_at"],
                        updated_at=r["updated_at"],
                    )
                )
        return tuple(results)

    def replay_dead_lettered_event(
        self,
        *,
        capability: OperatorInvocationCapability,
        event_id: UUID,
        reason: str,
    ) -> GraphProjectionReplayResult:
        """Controlled, audited, single-use in-place ``DEAD_LETTERED -> PENDING`` replay (v9).

        - Preserves ``event_id``, ``event_seq``, ``tenant_id``, ``memory_unit_id``,
          ``target_projection_name``, ``generation_id``, and ``source_version``.
        - Option A receipt semantics: NEVER mutates ``memory_deletion_target_states``.
        - Enforces Stage A -> Stage B 9-field revalidation, bounded rollback/retry, and
          dual PostgreSQL ``clock_timestamp()`` checks around L8 consumption.
        """
        sanitized_reason = validate_and_sanitize_operator_reason(reason)
        canonical_actor = self._verify_capability_pre_tx(
            capability,
            expected_action="REPLAY_DLQ",
            expected_event_id=event_id,
        )

        for attempt in range(1, MAX_DISCOVERY_RETRIES + 1):
            resolved_projection_name: str | None = None
            try:
                with self._pools.memory_connection() as conn:
                    self._require_tenant_owner(
                        conn,
                        tenant_id=capability.tenant_id,
                        user_id=capability.operator_user_id,
                    )
                    # Pre-lookup DB wall-clock gate (preserves non-disclosure on expired capabilities).
                    self._assert_db_clock_valid(conn, capability, stage_label="replay_pre_lookup")

                    # Stage A: Unlocked tenant-scoped candidate discovery (hints only, zero locks).
                    hint_row = conn.execute(
                        """
                        SELECT event_id,
                               event_seq,
                               tenant_id,
                               memory_unit_id,
                               op_type,
                               target_consumer,
                               target_projection_name,
                               generation_id,
                               source_version,
                               status
                        FROM orbi_memory.memory_sync_outbox
                        WHERE tenant_id = %s AND event_id = %s
                        """,
                        (capability.tenant_id, event_id),
                    ).fetchone()
                    if not self._is_visible_to_capability(hint_row, capability):
                        raise MemoryNotFoundError(
                            f"Unknown dead-lettered graph projection event: {event_id}"
                        )
                    assert hint_row is not None
                    stage_a = _StageASnapshot(
                        event_id=hint_row["event_id"],
                        event_seq=int(hint_row["event_seq"]),
                        tenant_id=hint_row["tenant_id"],
                        memory_unit_id=hint_row["memory_unit_id"],
                        op_type=str(hint_row["op_type"]),
                        target_consumer=str(hint_row["target_consumer"]),
                        target_projection_name=hint_row["target_projection_name"],
                        generation_id=(
                            int(hint_row["generation_id"])
                            if hint_row["generation_id"] is not None
                            else None
                        ),
                        source_version=int(hint_row["source_version"]),
                        hint_status=str(hint_row["status"]),
                    )

                    if self._on_after_stage_a is not None:
                        self._on_after_stage_a(
                            attempt,
                            {
                                "operation": "REPLAY_DLQ",
                                "event_id": stage_a.event_id,
                                "memory_unit_id": stage_a.memory_unit_id,
                                "generation_id": stage_a.generation_id,
                                "source_version": stage_a.source_version,
                            },
                        )

                    # Stage B: Canonical locking (L2 FOR SHARE -> L7 FOR UPDATE).
                    locked_unit = conn.execute(
                        """
                        SELECT memory_unit_id, tenant_id, deletion_state, deleted_at, source_version
                        FROM orbi_memory.memory_units
                        WHERE tenant_id = %s AND memory_unit_id = %s
                        FOR SHARE
                        """,
                        (capability.tenant_id, stage_a.memory_unit_id),
                    ).fetchone()
                    locked_outbox = conn.execute(
                        """
                        SELECT event_id,
                               event_seq,
                               tenant_id,
                               memory_unit_id,
                               op_type,
                               target_consumer,
                               target_projection_name,
                               generation_id,
                               source_version,
                               status,
                               attempt_count,
                               last_error,
                               payload
                        FROM orbi_memory.memory_sync_outbox
                        WHERE tenant_id = %s AND event_id = %s
                        FOR UPDATE
                        """,
                        (capability.tenant_id, event_id),
                    ).fetchone()

                    # Check 1 (Non-Disclosure Visibility Gate FIRST).
                    if not self._is_visible_to_capability(locked_outbox, capability):
                        raise MemoryNotFoundError(
                            f"Unknown dead-lettered graph projection event: {event_id}"
                        )
                    assert locked_outbox is not None

                    # Check 2 (Complete 9-field identity & routing equality comparison).
                    if not self._stage_b_matches_stage_a(
                        stage_a, locked_outbox, locked_unit, capability.tenant_id
                    ):
                        raise _StageBDriftRetry()
                    assert locked_unit is not None

                    # Check 3 (Mutable lifecycle state validation).
                    if str(locked_outbox["status"]) != "DEAD_LETTERED":
                        raise MemoryDeletionError(
                            f"Event {event_id} is not DEAD_LETTERED (current status={locked_outbox['status']})"
                        )

                    # Check 4 (Replay-specific invariants).
                    raw_gen = locked_outbox["generation_id"]
                    if raw_gen is None or int(raw_gen) < 1:
                        raise MemoryDeletionError(
                            f"Cannot replay event {event_id} with NULL or invalid generation_id; repair required first"
                        )
                    gen_id = int(raw_gen)
                    source_ver = int(locked_outbox["source_version"])
                    if source_ver < 1:
                        raise MemoryDeletionError("Invalid source_version on DLQ event")
                    op_type = str(locked_outbox["op_type"])
                    if op_type == "GRAPH_DELETE":
                        if str(locked_unit["deletion_state"]) == "COMPLETED":
                            raise MemoryDeletionError(
                                "Cannot replay GRAPH_DELETE for a COMPLETED memory unit"
                            )
                        if str(locked_unit["deletion_state"]) == "ACTIVE":
                            raise MemoryDeletionError(
                                "Cannot replay GRAPH_DELETE for an ACTIVE memory unit"
                            )

                    ref_req_rows = conn.execute(
                        """
                        SELECT deletion_request_id
                        FROM orbi_memory.memory_deletion_requests
                        WHERE tenant_id = %s
                          AND status != 'COMPLETED'
                          AND %s = ANY(target_memory_unit_ids)
                        ORDER BY deletion_request_id ASC
                        """,
                        (capability.tenant_id, stage_a.memory_unit_id),
                    ).fetchall()
                    ref_req_ids = tuple(r["deletion_request_id"] for r in ref_req_rows)

                    # Stage C: Dual clock_timestamp() around L8 single-use consumption!
                    if self._on_before_l8_consume is not None:
                        self._on_before_l8_consume(attempt, capability)

                    # (1) First post-lock PostgreSQL wall-clock check.
                    self._assert_db_clock_valid(conn, capability, stage_label="replay_pre_l8")

                    # (2) L8 single-use consumption INSERT (can block on concurrent duplicate capability_id).
                    consumed = conn.execute(
                        """
                        INSERT INTO orbi_memory.memory_sync_processed_events (
                            consumer_name,
                            idempotency_key,
                            tenant_id,
                            processed_at,
                            result_payload
                        )
                        VALUES (%s, %s, %s, clock_timestamp(), %s)
                        ON CONFLICT (consumer_name, idempotency_key) DO NOTHING
                        RETURNING 1
                        """,
                        (
                            CAPABILITY_CONSUMER_NAME,
                            str(capability.capability_id),
                            capability.tenant_id,
                            Jsonb(
                                {
                                    "capability_id": str(capability.capability_id),
                                    "allowed_action": capability.allowed_action,
                                    "target_event_id": str(event_id),
                                    "issued_at": capability.issued_at.isoformat(),
                                    "expires_at": capability.expires_at.isoformat(),
                                }
                            ),
                        ),
                    ).fetchone()
                    if consumed is None:
                        raise MemoryAuthorizationError(
                            "Operator capability has already been consumed"
                        )

                    if self._on_after_l8_consume is not None:
                        self._on_after_l8_consume(attempt, capability)

                    # (3) Second post-L8 PostgreSQL wall-clock check immediately BEFORE protected mutation!
                    # Zero blocking locks may be acquired after this check.
                    db_now_post_l8 = self._assert_db_clock_valid(
                        conn, capability, stage_label="replay_post_l8"
                    )

                    # Prepare re-sanitized replay metadata (bounded to last MAX_REPLAY_HISTORY_ENTRIES).
                    prior_cat, prior_summary = parse_and_resanitize_stored_error(
                        locked_outbox["last_error"], max_length=MAX_PRIOR_LAST_ERROR_LEN
                    )
                    updated_payload = dict(locked_outbox["payload"] or {})
                    raw_hist = updated_payload.get("replay_history")
                    history = list(raw_hist) if isinstance(raw_hist, list) else []
                    history.append(
                        {
                            "replayed_at": db_now_post_l8.isoformat(),
                            "capability_id": str(capability.capability_id),
                            "actor": canonical_actor,
                            "reason": sanitized_reason,
                            "prior_attempt_count": int(locked_outbox["attempt_count"]),
                            "prior_last_error": {
                                "error_category": prior_cat,
                                "summary": prior_summary,
                            },
                        }
                    )
                    updated_payload["replay_history"] = history[-MAX_REPLAY_HISTORY_ENTRIES:]

                    # (4) Protected L7 UPDATE (already locked FOR UPDATE; zero new blocking locks!).
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_sync_outbox
                        SET status = 'PENDING',
                            attempt_count = 0,
                            next_attempt_at = now(),
                            claimed_by_worker_id = NULL,
                            lease_token = NULL,
                            locked_until = NULL,
                            payload = %s,
                            updated_at = now()
                        WHERE tenant_id = %s AND event_id = %s
                        """,
                        (Jsonb(updated_payload), capability.tenant_id, event_id),
                    )

                    # (5) Immutable MOD-15 audit (non-lifecycle namespace memory.dlq.graph_projection_*).
                    self._audit_service.record_event(
                        correlation_id=capability.correlation_id,
                        tenant_id=capability.tenant_id,
                        event_type="memory.dlq.graph_projection_replayed",
                        actor=canonical_actor,
                        outcome=AuditOutcome.SUCCESS,
                        details={
                            "event_id": str(event_id),
                            "event_seq": stage_a.event_seq,
                            "memory_unit_id": str(stage_a.memory_unit_id),
                            "op_type": op_type,
                            "projection_name": str(locked_outbox["target_projection_name"]),
                            "generation_id": gen_id,
                            "source_version": source_ver,
                            "capability_id": str(capability.capability_id),
                            "reason": sanitized_reason,
                            "prior_attempt_count": int(locked_outbox["attempt_count"]),
                            "prior_last_error": {
                                "error_category": prior_cat,
                                "summary": prior_summary,
                            },
                            "referencing_deletion_request_ids": [str(r) for r in ref_req_ids],
                        },
                        conn=conn,
                    )

                    return GraphProjectionReplayResult(
                        event_id=event_id,
                        event_seq=stage_a.event_seq,
                        tenant_id=capability.tenant_id,
                        memory_unit_id=stage_a.memory_unit_id,
                        op_type=op_type,
                        target_projection_name=str(locked_outbox["target_projection_name"]),
                        generation_id=gen_id,
                        source_version=source_ver,
                        status="PENDING",
                        attempt_count=0,
                        capability_id=capability.capability_id,
                        referencing_deletion_request_ids=ref_req_ids,
                    )
            except _StageBDriftRetry:
                if attempt >= MAX_DISCOVERY_RETRIES:
                    raise MemoryDeletionError(
                        "Concurrent candidate identity drift exceeded bounded retries during replay; retry required"
                    )
                continue

        raise MemoryDeletionError("Replay retry loop terminated unexpectedly")

    def repair_dead_lettered_delete_generation(
        self,
        *,
        capability: OperatorInvocationCapability,
        event_id: UUID,
        reason: str,
    ) -> GraphProjectionGenerationRepairResult:
        """Case-1 deterministic metadata repair (``generation_id: NULL -> G``) on a ``DEAD_LETTERED GRAPH_DELETE`` row.

        - Leaves ``status = 'DEAD_LETTERED'`` (repair and replay remain two distinct audited steps).
        - NEVER mutates ``memory_deletion_target_states`` or sets ``VERIFIED_ABSENT``.
        - Fails closed (``MemoryProjectionRepairError``) on any ambiguity, deleted target, payload
          conflict, ``v_del`` mismatch, or non-singleton generation proof (Case 2).
        """
        sanitized_reason = validate_and_sanitize_operator_reason(reason)
        canonical_actor = self._verify_capability_pre_tx(
            capability,
            expected_action="REPAIR_DLQ_GENERATION",
            expected_event_id=event_id,
        )

        def _audit_denial(reason_code: str, projection_name: str | None = None) -> None:
            self._audit_service.record_event(
                correlation_id=capability.correlation_id,
                tenant_id=capability.tenant_id,
                event_type="memory.dlq.graph_projection_operation_denied",
                actor=canonical_actor,
                outcome=AuditOutcome.DENIED,
                details={
                    "action": "REPAIR_DLQ_GENERATION",
                    "event_id": str(event_id),
                    "projection_name": projection_name,
                    "capability_id": str(capability.capability_id),
                    "denial_code": reason_code,
                    "reason": sanitized_reason,
                },
            )

        for attempt in range(1, MAX_DISCOVERY_RETRIES + 1):
            resolved_projection_name: str | None = None
            try:
                with self._pools.memory_connection() as conn:
                    self._require_tenant_owner(
                        conn,
                        tenant_id=capability.tenant_id,
                        user_id=capability.operator_user_id,
                    )
                    self._assert_db_clock_valid(conn, capability, stage_label="repair_pre_lookup")

                    # Stage A: Unlocked tenant-scoped candidate discovery (zero locks).
                    hint_row = conn.execute(
                        """
                        SELECT event_id,
                               event_seq,
                               tenant_id,
                               memory_unit_id,
                               op_type,
                               target_consumer,
                               target_projection_name,
                               generation_id,
                               source_version,
                               status
                        FROM orbi_memory.memory_sync_outbox
                        WHERE tenant_id = %s AND event_id = %s
                        """,
                        (capability.tenant_id, event_id),
                    ).fetchone()
                    if not self._is_visible_to_capability(hint_row, capability):
                        raise MemoryNotFoundError(
                            f"Unknown dead-lettered graph projection event: {event_id}"
                        )
                    assert hint_row is not None

                    hint_uid: UUID = hint_row["memory_unit_id"]
                    hint_req_rows = conn.execute(
                        """
                        SELECT deletion_request_id
                        FROM orbi_memory.memory_deletion_requests
                        WHERE tenant_id = %s
                          AND status != 'COMPLETED'
                          AND %s = ANY(target_memory_unit_ids)
                        ORDER BY deletion_request_id ASC
                        """,
                        (capability.tenant_id, hint_uid),
                    ).fetchall()
                    hint_req_ids = tuple(r["deletion_request_id"] for r in hint_req_rows)

                    stage_a = _StageASnapshot(
                        event_id=hint_row["event_id"],
                        event_seq=int(hint_row["event_seq"]),
                        tenant_id=hint_row["tenant_id"],
                        memory_unit_id=hint_uid,
                        op_type=str(hint_row["op_type"]),
                        target_consumer=str(hint_row["target_consumer"]),
                        target_projection_name=hint_row["target_projection_name"],
                        generation_id=(
                            int(hint_row["generation_id"])
                            if hint_row["generation_id"] is not None
                            else None
                        ),
                        source_version=int(hint_row["source_version"]),
                        hint_status=str(hint_row["status"]),
                        hint_referencing_request_ids=hint_req_ids,
                    )

                    if self._on_after_stage_a is not None:
                        self._on_after_stage_a(
                            attempt,
                            {
                                "operation": "REPAIR_DLQ_GENERATION",
                                "event_id": stage_a.event_id,
                                "memory_unit_id": stage_a.memory_unit_id,
                                "generation_id": stage_a.generation_id,
                                "source_version": stage_a.source_version,
                                "hint_referencing_request_ids": stage_a.hint_referencing_request_ids,
                            },
                        )

                    # Stage B: Canonical locking:
                    # L1 (referencing deletion requests ASC FOR SHARE) -> L2 (unit FOR SHARE)
                    # -> L3.5 (advisory shared) -> L4 (all targets ASC FOR SHARE) -> L7 (outbox FOR UPDATE).
                    locked_req_rows: list[dict[str, Any]] = []
                    if stage_a.hint_referencing_request_ids:
                        locked_req_rows = conn.execute(
                            """
                            SELECT deletion_request_id, status, target_memory_unit_ids
                            FROM orbi_memory.memory_deletion_requests
                            WHERE tenant_id = %s
                              AND deletion_request_id = ANY(%s)
                            ORDER BY deletion_request_id ASC
                            FOR SHARE
                            """,
                            (capability.tenant_id, list(stage_a.hint_referencing_request_ids)),
                        ).fetchall()

                    locked_unit = conn.execute(
                        """
                        SELECT memory_unit_id, tenant_id, deletion_state, deleted_at, source_version
                        FROM orbi_memory.memory_units
                        WHERE tenant_id = %s AND memory_unit_id = %s
                        FOR SHARE
                        """,
                        (capability.tenant_id, stage_a.memory_unit_id),
                    ).fetchone()

                    conn.execute(
                        "SELECT pg_advisory_xact_lock_shared(%s, %s)",
                        (
                            _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
                            _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
                        ),
                    )
                    locked_targets = conn.execute(
                        """
                        SELECT projection_name,
                               projection_kind,
                               backend_type,
                               status,
                               active_generation_id,
                               serving_generation_id,
                               decommissioned_at,
                               decommission_proof,
                               decommission_reason,
                               last_verified_at,
                               last_drift_count,
                               created_at,
                               updated_at
                        FROM orbi_memory.memory_projection_targets
                        ORDER BY projection_name ASC
                        FOR SHARE
                        """
                    ).fetchall()

                    locked_outbox = conn.execute(
                        """
                        SELECT event_id,
                               event_seq,
                               tenant_id,
                               memory_unit_id,
                               op_type,
                               target_consumer,
                               target_projection_name,
                               generation_id,
                               source_version,
                               status,
                               attempt_count,
                               last_error,
                               payload
                        FROM orbi_memory.memory_sync_outbox
                        WHERE tenant_id = %s AND event_id = %s
                        FOR UPDATE
                        """,
                        (capability.tenant_id, event_id),
                    ).fetchone()

                    # Check 1 (Non-Disclosure Visibility Gate FIRST).
                    if not self._is_visible_to_capability(locked_outbox, capability):
                        raise MemoryNotFoundError(
                            f"Unknown dead-lettered graph projection event: {event_id}"
                        )
                    assert locked_outbox is not None

                    # Check 2 (Complete 9-field identity & routing equality comparison).
                    if not self._stage_b_matches_stage_a(
                        stage_a, locked_outbox, locked_unit, capability.tenant_id
                    ):
                        raise _StageBDriftRetry()
                    assert locked_unit is not None

                    # Check 2b (Referencing deletion-request membership stability under L1 + L2 FOR SHARE).
                    current_req_rows = conn.execute(
                        """
                        SELECT deletion_request_id
                        FROM orbi_memory.memory_deletion_requests
                        WHERE tenant_id = %s
                          AND status != 'COMPLETED'
                          AND %s = ANY(target_memory_unit_ids)
                        ORDER BY deletion_request_id ASC
                        """,
                        (capability.tenant_id, stage_a.memory_unit_id),
                    ).fetchall()
                    current_req_ids = tuple(r["deletion_request_id"] for r in current_req_rows)
                    locked_non_completed_reqs = [
                        r for r in locked_req_rows if str(r["status"]) != "COMPLETED"
                    ]
                    locked_non_completed_ids = tuple(
                        r["deletion_request_id"] for r in locked_non_completed_reqs
                    )
                    if current_req_ids != locked_non_completed_ids:
                        raise _StageBDriftRetry()

                    # Check 3 (Mutable lifecycle state).
                    pname = str(locked_outbox["target_projection_name"] or "").strip(
                        _WHITESPACE_TRIM_CHARS
                    )
                    resolved_projection_name = pname or None
                    if str(locked_outbox["status"]) != "DEAD_LETTERED":
                        raise MemoryProjectionRepairError(
                            f"Event {event_id} is not DEAD_LETTERED (status={locked_outbox['status']})"
                        )

                    # Check 4 (Repair-specific strict Case-1 deterministic proof).
                    if str(locked_outbox["op_type"]) != "GRAPH_DELETE":
                        raise MemoryProjectionRepairError(
                            "Generation repair is permitted only for DEAD_LETTERED GRAPH_DELETE events"
                        )
                    if locked_outbox["generation_id"] is not None:
                        raise MemoryProjectionRepairError(
                            "Event already has a non-NULL generation_id; repair is not applicable"
                        )
                    if (
                        str(locked_unit["deletion_state"]) == "ACTIVE"
                        or locked_unit["deleted_at"] is None
                    ):
                        raise MemoryProjectionRepairError(
                            "Cannot repair GRAPH_DELETE metadata for an ACTIVE/unscrubbed memory unit"
                        )
                    if int(locked_unit["source_version"]) != int(locked_outbox["source_version"]):
                        raise MemoryProjectionRepairError(
                            "Outbox source_version does not match authoritative frozen v_del on memory_unit"
                        )
                    if not locked_non_completed_reqs:
                        raise MemoryProjectionRepairError(
                            "No active non-COMPLETED deletion request references this unit"
                        )

                    targets_by_name = {str(t["projection_name"]): t for t in locked_targets}
                    if pname not in targets_by_name:
                        raise MemoryProjectionRepairError(
                            f"Projection target {pname!r} is missing/deleted; cannot deterministically repair"
                        )

                    # Reject if any memory.projection.target_deleted audit exists for pname.
                    deleted_audit = conn.execute(
                        """
                        SELECT 1
                        FROM orbi_app.audit_events
                        WHERE event_type = 'memory.projection.target_deleted'
                          AND btrim(COALESCE(details ->> 'projection_name', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
                        LIMIT 1
                        """,
                        (pname,),
                    ).fetchone()
                    if deleted_audit is not None:
                        raise MemoryProjectionRepairError(
                            f"Projection {pname!r} has historical target_deleted audit evidence; escalate"
                        )

                    # Evaluate full 5-source inventory across ALL locked referencing requests.
                    unsatisfied_gens: set[int] = set()
                    for req_row in locked_non_completed_reqs:
                        req_id: UUID = req_row["deletion_request_id"]
                        req_units = tuple(
                            sorted(dict.fromkeys(req_row["target_memory_unit_ids"] or ()), key=str)
                        )
                        inventory = self._store._collect_deletion_generation_dependencies(
                            conn,
                            tenant_id=capability.tenant_id,
                            deletion_request_id=req_id,
                            target_unit_ids=req_units,
                            locked_target_rows=locked_targets,
                        )
                        # Reject if ANY other unestablished blocker exists for pname (or <UNKNOWN>).
                        for blk in inventory["unestablished_blockers"]:
                            blk_proj = blk.get("projection_name")
                            blk_reason = blk.get("reason")
                            blk_eid = blk.get("event_id")
                            if (
                                blk_eid == str(event_id)
                                and blk_reason == "outbox_generation_id_null"
                                and blk_proj == pname
                            ):
                                continue
                            if blk_proj in (pname, "<UNKNOWN>"):
                                raise MemoryProjectionRepairError(
                                    f"Other unestablished blocker ({blk_reason}) prevents deterministic repair"
                                )

                        for dep_proj, dep_gen in inventory["dependencies"]:
                            if dep_proj != pname:
                                continue
                            if dep_gen < 1:
                                raise MemoryProjectionRepairError(
                                    "Unestablished generation_id=0 dependency prevents deterministic repair"
                                )
                            if not self._store._is_generation_decommissioned_with_valid_proof(
                                conn,
                                target_row=targets_by_name.get(pname),
                                projection_name=pname,
                                generation_id=dep_gen,
                                deletion_request_id=req_id,
                                tenant_id=capability.tenant_id,
                                target_unit_ids=req_units,
                            ):
                                unsatisfied_gens.add(dep_gen)

                    if len(unsatisfied_gens) != 1:
                        raise MemoryProjectionRepairError(
                            f"Ambiguous candidate generation set for {pname!r} (count={len(unsatisfied_gens)}); escalation required"
                        )
                    repaired_gen = next(iter(unsatisfied_gens))

                    # Require at least one locked referencing request to hold a non-terminal receipt for (pname, repaired_gen).
                    receipt_match = conn.execute(
                        """
                        SELECT 1
                        FROM orbi_memory.memory_deletion_target_states
                        WHERE tenant_id = %s
                          AND deletion_request_id = ANY(%s)
                          AND projection_name = %s
                          AND generation_id = %s
                          AND status NOT IN ('VERIFIED_ABSENT', 'DECOMMISSIONED_VERIFIED')
                        LIMIT 1
                        """,
                        (
                            capability.tenant_id,
                            list(locked_non_completed_ids),
                            pname,
                            repaired_gen,
                        ),
                    ).fetchone()
                    if receipt_match is None:
                        raise MemoryProjectionRepairError(
                            "No non-terminal deletion target receipt exists for candidate generation"
                        )

                    # Revalidate payload generation & deletion_request_id fields (zero guessing).
                    raw_payload = dict(locked_outbox["payload"] or {})
                    if "generation_id" in raw_payload and raw_payload["generation_id"] is not None:
                        parsed_pgen, pgen_err = _parse_audit_generation_id(
                            raw_payload["generation_id"], allow_zero=False
                        )
                        if pgen_err is not None or parsed_pgen != repaired_gen:
                            raise MemoryProjectionRepairError(
                                "Payload generation_id conflicts with authoritative singleton generation"
                            )
                    if (
                        "deletion_request_id" in raw_payload
                        and raw_payload["deletion_request_id"] is not None
                    ):
                        try:
                            payload_req_uuid = UUID(str(raw_payload["deletion_request_id"]))
                        except (ValueError, TypeError) as exc:
                            raise MemoryProjectionRepairError(
                                "Malformed deletion_request_id in outbox payload"
                            ) from exc
                        if payload_req_uuid not in locked_non_completed_ids:
                            raise MemoryProjectionRepairError(
                                "Payload deletion_request_id does not match any active referencing deletion request"
                            )

                    # Stage C: Dual clock_timestamp() around L8 single-use consumption!
                    if self._on_before_l8_consume is not None:
                        self._on_before_l8_consume(attempt, capability)

                    # (1) First post-lock PostgreSQL wall-clock check.
                    self._assert_db_clock_valid(conn, capability, stage_label="repair_pre_l8")

                    # (2) L8 single-use consumption INSERT.
                    consumed = conn.execute(
                        """
                        INSERT INTO orbi_memory.memory_sync_processed_events (
                            consumer_name,
                            idempotency_key,
                            tenant_id,
                            processed_at,
                            result_payload
                        )
                        VALUES (%s, %s, %s, clock_timestamp(), %s)
                        ON CONFLICT (consumer_name, idempotency_key) DO NOTHING
                        RETURNING 1
                        """,
                        (
                            CAPABILITY_CONSUMER_NAME,
                            str(capability.capability_id),
                            capability.tenant_id,
                            Jsonb(
                                {
                                    "capability_id": str(capability.capability_id),
                                    "allowed_action": capability.allowed_action,
                                    "target_event_id": str(event_id),
                                    "issued_at": capability.issued_at.isoformat(),
                                    "expires_at": capability.expires_at.isoformat(),
                                }
                            ),
                        ),
                    ).fetchone()
                    if consumed is None:
                        raise MemoryAuthorizationError(
                            "Operator capability has already been consumed"
                        )

                    if self._on_after_l8_consume is not None:
                        self._on_after_l8_consume(attempt, capability)

                    # (3) Second post-L8 PostgreSQL wall-clock check immediately BEFORE protected mutation!
                    db_now_post_l8 = self._assert_db_clock_valid(
                        conn, capability, stage_label="repair_post_l8"
                    )

                    # (4) Protected L7 UPDATE (already locked FOR UPDATE; keeps status = 'DEAD_LETTERED'!).
                    raw_payload["generation_id"] = repaired_gen
                    raw_payload["metadata_repair"] = {
                        "repaired_at": db_now_post_l8.isoformat(),
                        "repaired_generation_id": repaired_gen,
                        "capability_id": str(capability.capability_id),
                        "actor": canonical_actor,
                        "reason": sanitized_reason,
                        "referencing_deletion_request_ids": [
                            str(rid) for rid in locked_non_completed_ids
                        ],
                    }
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_sync_outbox
                        SET generation_id = %s,
                            payload = %s,
                            updated_at = now()
                        WHERE tenant_id = %s AND event_id = %s
                        """,
                        (repaired_gen, Jsonb(raw_payload), capability.tenant_id, event_id),
                    )

                    # (5) Immutable MOD-15 audit (non-lifecycle namespace memory.dlq.graph_projection_*).
                    self._audit_service.record_event(
                        correlation_id=capability.correlation_id,
                        tenant_id=capability.tenant_id,
                        event_type="memory.dlq.graph_projection_generation_repaired",
                        actor=canonical_actor,
                        outcome=AuditOutcome.SUCCESS,
                        details={
                            "event_id": str(event_id),
                            "event_seq": stage_a.event_seq,
                            "memory_unit_id": str(stage_a.memory_unit_id),
                            "projection_name": pname,
                            "repaired_generation_id": repaired_gen,
                            "source_version": int(locked_outbox["source_version"]),
                            "capability_id": str(capability.capability_id),
                            "reason": sanitized_reason,
                            "referencing_deletion_request_ids": [
                                str(rid) for rid in locked_non_completed_ids
                            ],
                        },
                        conn=conn,
                    )

                    return GraphProjectionGenerationRepairResult(
                        event_id=event_id,
                        event_seq=stage_a.event_seq,
                        tenant_id=capability.tenant_id,
                        memory_unit_id=stage_a.memory_unit_id,
                        target_projection_name=pname,
                        repaired_generation_id=repaired_gen,
                        source_version=int(locked_outbox["source_version"]),
                        status="DEAD_LETTERED",
                        capability_id=capability.capability_id,
                        referencing_deletion_request_ids=locked_non_completed_ids,
                    )
            except _StageBDriftRetry:
                if attempt >= MAX_DISCOVERY_RETRIES:
                    _audit_denial("BOUNDED_DRIFT_RETRIES_EXHAUSTED")
                    raise MemoryDeletionError(
                        "Concurrent candidate or deletion-request drift exceeded bounded retries during repair; retry required"
                    )
                continue
            except MemoryProjectionRepairError:
                _audit_denial("REPAIR_PROOF_FAILED", projection_name=resolved_projection_name)
                raise

        raise MemoryDeletionError("Repair retry loop terminated unexpectedly")
