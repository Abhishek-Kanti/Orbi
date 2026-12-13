"""MOD-10 M6.7 Stage 4: Isolated global platform-operator projection decommission service.

Security, Concurrency & Crash-Consistency Architecture:
- Strictly isolated from ``MemoryFoundationStore``, LLM tools, and retrieval paths.
- Global platform-operator authorization (G.1): dual defense-in-depth requiring BOTH
  direct OpenFGA ``user:<uid>#projection_operator@platform:global`` (strictly isolated
  from tenant ``OWNER`` / ``tenant#admin``) AND active PostgreSQL ``orbi_app.platform_operators``
  + ``orbi_app.users.status = 'ACTIVE'``, gated by a short-lived (<= 60s), action-bound,
  single-use HMAC-SHA256 ``GlobalProjectionOperatorCapability`` (distinct key domain).
- Authoritative PostgreSQL wall-clock expiry validation using ``SELECT clock_timestamp()``
  (NEVER transaction-start ``now()``) pre-lookup, pre-L8, and post-L8 with zero blocking
  locks acquired after the second clock check.
- Crash-consistent durable state machine for irreversible ``adapter.seal_generation``
  (Investigation C):
  ``REQUESTED -> SEALING -> SEALED_NOT_EMPTY / SEALED_VERIFIED -> COMMITTED``
  (plus ``FAILED_PRE_SEAL`` and ``SUPERSEDED_BY_BREAK_GLASS``).
  Capability ``C1`` is consumed atomically in TX 1 (``REQUESTED``) BEFORE any irreversible
  adapter seal; crash recovery (``recover_incomplete_decommission_ops`` and explicit
  ``resume_decommission_verified_empty``) converges after arbitrary crashes without ever
  unsealing or fabricating ``VERIFIED_EMPTY`` before atomic TX 4 commit.
- Post-lock monotonic audit timestamping (Investigation B):
  ``audit_ts = GREATEST(clock_timestamp(), max_evidence_ts + interval '1 microsecond')``
  so immutable MOD-15 proofs always dominate prior target, build, outbox, and audit rows
  even across ``L3.5 EXCLUSIVE`` lock waits.
- Separate projection-wide break-glass scope (G.2):
  ``decommission_generation_break_glass`` (``SINGLE_GENERATION``) never clears NULL-gen
  outbox blockers; only ``decommission_entire_projection_break_glass``
  (``ENTIRE_PROJECTION_DESTROYED``) inventories, quiesces, cancels, and audits them.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Literal
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod09_authz import AuthorizationService, format_ref
from orbi.modules.mod10_memory.errors import (
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryNotFoundError,
    MemoryProjectionDecommissionError,
)
from orbi.modules.mod10_memory.ports import DerivedGraphProjectionSyncPort
from orbi.modules.mod10_memory.projection_diagnostics import (
    format_projection_error,
    sanitize_projection_diagnostic_text,
    validate_and_sanitize_operator_reason,
    validate_projection_empty_report,
)
from orbi.modules.mod10_memory.store import (
    _IN_PROGRESS_BUILD_STATUSES,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID,
    _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID,
    _WHITESPACE_TRIM_CHARS,
    _is_non_blank,
    _parse_audit_generation_id,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService
from orbi.security.canonical import canonicalize_json_bytes, normalize_utc_timestamp

_LOGGER = logging.getLogger("orbi.mod10_memory.projection_decommission")

GlobalProjectionOperatorAction = Literal[
    "DECOMMISSION_VERIFIED_EMPTY",
    "RESUME_DECOMMISSION_VERIFIED_EMPTY",
    "DECOMMISSION_BREAK_GLASS_GENERATION",
    "DECOMMISSION_BREAK_GLASS_ENTIRE_PROJECTION",
    "REGISTER_PROJECTION_TARGET",
    "START_PROJECTION_REBUILD",
    "CANCEL_PROJECTION_REBUILD",
    "PROMOTE_PROJECTION_TARGET",
    "DRAIN_PROJECTION_TARGET",
    "ROLLBACK_PROJECTION_TARGET",
]
GlobalDecommissionAction = GlobalProjectionOperatorAction
_NO_GENERATION_GLOBAL_ACTIONS: frozenset[str] = frozenset(
    {
        "DECOMMISSION_BREAK_GLASS_ENTIRE_PROJECTION",
        "REGISTER_PROJECTION_TARGET",
        "START_PROJECTION_REBUILD",
        "CANCEL_PROJECTION_REBUILD",
        "DRAIN_PROJECTION_TARGET",
    }
)
_OPTIONAL_GENERATION_GLOBAL_ACTIONS: frozenset[str] = frozenset(
    {"ROLLBACK_PROJECTION_TARGET"}
)
_VALID_GLOBAL_ACTIONS: frozenset[str] = frozenset(
    {
        "DECOMMISSION_VERIFIED_EMPTY",
        "RESUME_DECOMMISSION_VERIFIED_EMPTY",
        "DECOMMISSION_BREAK_GLASS_GENERATION",
        "DECOMMISSION_BREAK_GLASS_ENTIRE_PROJECTION",
        "REGISTER_PROJECTION_TARGET",
        "START_PROJECTION_REBUILD",
        "CANCEL_PROJECTION_REBUILD",
        "PROMOTE_PROJECTION_TARGET",
        "DRAIN_PROJECTION_TARGET",
        "ROLLBACK_PROJECTION_TARGET",
    }
)
_GLOBAL_OPERATOR_KEY_DOMAIN = b"orbi:mod10:global_projection_operator:v1"
MAX_GLOBAL_CAPABILITY_TTL_SECONDS = 60
MAX_GLOBAL_CAPABILITY_CLOCK_SKEW_SECONDS = 5
_MAX_PROJECTION_NAME_LEN = 128
_SAFE_PROJECTION_NAME_RE = re.compile(r"^[A-Za-z0-9._:/-]+$")
_INCOMPLETE_OP_STATUSES: tuple[str, ...] = (
    "REQUESTED",
    "SEALING",
    "SEALED_NOT_EMPTY",
    "SEALED_VERIFIED",
)
_OP_STATUS_RANK: dict[str, int] = {
    "REQUESTED": 0,
    "SEALING": 1,
    "SEALED_NOT_EMPTY": 2,
    "SEALED_VERIFIED": 3,
}
_TERMINAL_OP_STATUSES: frozenset[str] = frozenset(
    {"COMMITTED", "FAILED_PRE_SEAL", "SUPERSEDED_BY_BREAK_GLASS"}
)
_TERMINAL_RECEIPT_STATUSES: frozenset[str] = frozenset(
    {"VERIFIED_ABSENT", "DECOMMISSIONED_VERIFIED"}
)


def _derive_global_operator_hmac_key(master_secret: str) -> bytes:
    cleaned = master_secret.strip() if isinstance(master_secret, str) else ""
    if len(cleaned) < 16:
        raise ValueError(
            "Global operator capability HMAC secret must be at least 16 non-whitespace chars"
        )
    return hmac.new(
        cleaned.encode("utf-8"),
        _GLOBAL_OPERATOR_KEY_DOMAIN,
        hashlib.sha256,
    ).digest()


def _validate_projection_name(raw: str) -> str:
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


def _global_capability_signing_payload(
    *,
    capability_id: UUID,
    operator_user_id: UUID,
    operator_principal: str,
    allowed_action: str,
    projection_name: str,
    generation_id: int | None,
    target_decommission_op_id: UUID | None,
    issued_at: datetime,
    expires_at: datetime,
    correlation_id: UUID,
) -> bytes:
    return canonicalize_json_bytes(
        {
            "capability_id": str(capability_id),
            "operator_user_id": str(operator_user_id),
            "operator_principal": operator_principal,
            "allowed_action": allowed_action,
            "projection_name": projection_name,
            "generation_id": generation_id,
            "target_decommission_op_id": (
                str(target_decommission_op_id) if target_decommission_op_id is not None else None
            ),
            "issued_at": normalize_utc_timestamp(issued_at),
            "expires_at": normalize_utc_timestamp(expires_at),
            "correlation_id": str(correlation_id),
        }
    )


@dataclass(frozen=True)
class GlobalProjectionOperatorCapability:
    """Short-lived, HMAC-signed, global platform-operator capability for projection decommissioning."""

    capability_id: UUID
    operator_user_id: UUID
    operator_principal: str
    allowed_action: GlobalDecommissionAction
    projection_name: str
    generation_id: int | None
    target_decommission_op_id: UUID | None
    issued_at: datetime
    expires_at: datetime
    correlation_id: UUID
    signature: str


@dataclass(frozen=True)
class ProjectionDecommissionOpRecord:
    """Durable state-machine record from ``orbi_memory.memory_projection_decommission_ops``."""

    decommission_op_id: UUID
    projection_name: str
    generation_id: int
    action: str
    status: str
    initiated_by_user_id: UUID
    initiated_by_principal: str
    capability_id: UUID
    resume_capability_id: UUID | None
    correlation_id: UUID
    target_created_at_snapshot: datetime
    build_id_snapshot: UUID | None
    reason: str | None
    sealed_at: datetime | None
    verified_empty_at: datetime | None
    verified_empty_evidence: dict[str, Any] | None
    attempt_count: int
    last_error: str | None
    committed_at: datetime | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ProjectionDecommissionResult:
    """Outcome of a committed verified-empty or break-glass projection decommission operation."""

    projection_name: str
    generation_id: int | None
    scope: str
    decommission_proof: str
    decommission_op_id: UUID | None
    capability_id: UUID
    audit_event_id: UUID
    audit_created_at: datetime
    transitioned_receipt_count: int
    cancelled_outbox_count: int = 0
    cleared_null_gen_event_ids: tuple[UUID, ...] = ()
    superseded_op_ids: tuple[UUID, ...] = ()
    destroyed_through_generation_id: int | None = None


@dataclass(frozen=True)
class DecommissionRecoverySummary:
    """Summary counts from ``recover_incomplete_decommission_ops``."""

    scanned: int
    committed: int
    aborted_pre_seal: int
    sealed_not_empty: int
    still_incomplete: int
    failed: int


def _row_to_decomm_op(row: Mapping[str, Any]) -> ProjectionDecommissionOpRecord:
    return ProjectionDecommissionOpRecord(
        decommission_op_id=row["decommission_op_id"],
        projection_name=str(row["projection_name"]),
        generation_id=int(row["generation_id"]),
        action=str(row["action"]),
        status=str(row["status"]),
        initiated_by_user_id=row["initiated_by_user_id"],
        initiated_by_principal=str(row["initiated_by_principal"]),
        capability_id=row["capability_id"],
        resume_capability_id=row.get("resume_capability_id"),
        correlation_id=row["correlation_id"],
        target_created_at_snapshot=row["target_created_at_snapshot"],
        build_id_snapshot=row.get("build_id_snapshot"),
        reason=row.get("reason"),
        sealed_at=row.get("sealed_at"),
        verified_empty_at=row.get("verified_empty_at"),
        verified_empty_evidence=(
            dict(row["verified_empty_evidence"])
            if isinstance(row.get("verified_empty_evidence"), Mapping)
            else None
        ),
        attempt_count=int(row["attempt_count"]),
        last_error=row.get("last_error"),
        committed_at=row.get("committed_at"),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


_DECOMM_OP_COLUMNS = """
    decommission_op_id,
    projection_name,
    generation_id,
    action,
    status,
    initiated_by_user_id,
    initiated_by_principal,
    capability_id,
    resume_capability_id,
    correlation_id,
    target_created_at_snapshot,
    build_id_snapshot,
    reason,
    sealed_at,
    verified_empty_at,
    verified_empty_evidence,
    attempt_count,
    last_error,
    committed_at,
    created_at,
    updated_at
"""


class GlobalProjectionOperatorCapabilityIssuer:
    """Trusted internal issuer minting short-lived global platform-operator capabilities.

    Note: Internal capability issuance enforces cryptographic action binding and single-use
    replay protection at the service boundary; it does NOT substitute for external human
    operator SSO/session authentication (deferred outside Stage 4).
    """

    def __init__(self, *, hmac_secret: str) -> None:
        self._hmac_key = _derive_global_operator_hmac_key(hmac_secret)

    def issue(
        self,
        *,
        operator_user_id: UUID,
        allowed_action: GlobalDecommissionAction,
        projection_name: str,
        generation_id: int | None = None,
        target_decommission_op_id: UUID | None = None,
        ttl_seconds: int = MAX_GLOBAL_CAPABILITY_TTL_SECONDS,
        issued_at: datetime | None = None,
        correlation_id: UUID | None = None,
    ) -> GlobalProjectionOperatorCapability:
        if allowed_action not in _VALID_GLOBAL_ACTIONS:
            raise ValueError(f"Unsupported global operator action: {allowed_action!r}")
        if not isinstance(ttl_seconds, int) or isinstance(ttl_seconds, bool) or not (
            1 <= ttl_seconds <= MAX_GLOBAL_CAPABILITY_TTL_SECONDS
        ):
            raise ValueError(
                f"ttl_seconds must be an integer between 1 and {MAX_GLOBAL_CAPABILITY_TTL_SECONDS}"
            )
        pname = _validate_projection_name(projection_name)
        if allowed_action in _NO_GENERATION_GLOBAL_ACTIONS:
            if generation_id is not None:
                raise ValueError(f"generation_id must be None for {allowed_action}")
            if target_decommission_op_id is not None:
                raise ValueError(f"target_decommission_op_id must be None for {allowed_action}")
        elif allowed_action in _OPTIONAL_GENERATION_GLOBAL_ACTIONS:
            if generation_id is not None and (
                not isinstance(generation_id, int)
                or isinstance(generation_id, bool)
                or generation_id < 1
            ):
                raise ValueError(f"generation_id must be None or >= 1 for {allowed_action}")
            if target_decommission_op_id is not None:
                raise ValueError(f"target_decommission_op_id must be None for {allowed_action}")
        else:
            if (
                not isinstance(generation_id, int)
                or isinstance(generation_id, bool)
                or generation_id < 1
            ):
                raise ValueError(f"generation_id >= 1 is required for {allowed_action}")
            if allowed_action == "RESUME_DECOMMISSION_VERIFIED_EMPTY":
                if target_decommission_op_id is None:
                    raise ValueError(
                        "target_decommission_op_id is required for RESUME_DECOMMISSION_VERIFIED_EMPTY"
                    )
            elif target_decommission_op_id is not None:
                raise ValueError(
                    f"target_decommission_op_id must be None for {allowed_action}"
                )

        operator_principal = format_ref("user", operator_user_id)
        cap_id = uuid4()
        corr_id = correlation_id or uuid4()
        now_utc = issued_at or datetime.now(timezone.utc)
        if now_utc.tzinfo is None:
            raise ValueError("issued_at must be timezone-aware")
        expires_at = now_utc + timedelta(seconds=ttl_seconds)

        payload = _global_capability_signing_payload(
            capability_id=cap_id,
            operator_user_id=operator_user_id,
            operator_principal=operator_principal,
            allowed_action=allowed_action,
            projection_name=pname,
            generation_id=generation_id,
            target_decommission_op_id=target_decommission_op_id,
            issued_at=now_utc,
            expires_at=expires_at,
            correlation_id=corr_id,
        )
        sig = hmac.new(self._hmac_key, payload, hashlib.sha256).hexdigest()
        return GlobalProjectionOperatorCapability(
            capability_id=cap_id,
            operator_user_id=operator_user_id,
            operator_principal=operator_principal,
            allowed_action=allowed_action,
            projection_name=pname,
            generation_id=generation_id,
            target_decommission_op_id=target_decommission_op_id,
            issued_at=now_utc,
            expires_at=expires_at,
            correlation_id=corr_id,
            signature=sig,
        )


class GlobalProjectionOperatorAuthGuard:
    """Shared global platform-operator capability verification, dual-clock L8 consumption, and audit guard.

    Reused across Stage 4 decommissioning and Stage 5 projection lifecycle/rebuild services
    so HMAC verification, OpenFGA ``platform:global#projection_operator`` checks, PostgreSQL
    ``orbi_app.platform_operators`` checks, dual ``clock_timestamp()`` L8 replay protection,
    durable denial auditing, and post-evidence ``audit_ts`` computation stay in one place.
    """

    def __init__(
        self,
        pools: DatabasePools,
        *,
        authz_service: AuthorizationService,
        audit_service: AuditService,
        hmac_secret: str,
        denial_event_type: str = "memory.decommission.graph_projection_denied",
        on_before_l8_insert: Callable[[], None] | None = None,
        on_after_l8_insert: Callable[[], None] | None = None,
    ) -> None:
        self._pools = pools
        self._authz_service = authz_service
        self._audit_service = audit_service
        self._hmac_key = _derive_global_operator_hmac_key(hmac_secret)
        self._denial_event_type = denial_event_type
        self._on_before_l8_insert = on_before_l8_insert
        self._on_after_l8_insert = on_after_l8_insert

    def audit_denial(
        self,
        *,
        correlation_id: UUID,
        actor: str,
        action: str,
        projection_name: str | None,
        generation_id: int | None,
        reason_code: str,
        capability_id: UUID | None = None,
        decommission_op_id: UUID | None = None,
    ) -> None:
        """Emit non-lifecycle denial audit (never under ``memory.projection.%``)."""
        self._audit_service.record_event(
            correlation_id=correlation_id,
            tenant_id=None,
            event_type=self._denial_event_type,
            actor=actor if _is_non_blank(actor) else "unknown:platform_operator",
            outcome=AuditOutcome.DENIED,
            details={
                "action": action,
                "projection_name": projection_name,
                "generation_id": generation_id,
                "reason_code": reason_code,
                "capability_id": str(capability_id) if capability_id is not None else None,
                "decommission_op_id": (
                    str(decommission_op_id) if decommission_op_id is not None else None
                ),
            },
        )

    @staticmethod
    def validate_db_clock_window(
        capability: GlobalProjectionOperatorCapability,
        db_now: datetime,
    ) -> str | None:
        if capability.issued_at.tzinfo is None or capability.expires_at.tzinfo is None:
            return "INVALID_TIMESTAMP_TZ"
        ttl = (capability.expires_at - capability.issued_at).total_seconds()
        if ttl <= 0.0 or ttl > float(MAX_GLOBAL_CAPABILITY_TTL_SECONDS):
            return "CAPABILITY_TTL_OUT_OF_RANGE"
        if capability.issued_at > db_now + timedelta(
            seconds=MAX_GLOBAL_CAPABILITY_CLOCK_SKEW_SECONDS
        ):
            return "CAPABILITY_ISSUED_IN_FUTURE"
        if capability.expires_at <= db_now:
            return "CAPABILITY_EXPIRED"
        return None

    def verify_capability_pre_tx(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        expected_action: GlobalProjectionOperatorAction,
        expected_projection_name: str,
        expected_generation_id: int | None,
        expected_op_id: UUID | None = None,
    ) -> str:
        """Verify HMAC signature, scope binding, PG ``clock_timestamp()``, and OpenFGA ``platform_operator``."""
        if not isinstance(capability, GlobalProjectionOperatorCapability):
            raise MemoryAuthorizationError("Invalid global operator capability object")

        corr_id = capability.correlation_id
        actor = capability.operator_principal
        try:
            expected_principal = format_ref("user", capability.operator_user_id)
        except ValueError as exc:
            self.audit_denial(
                correlation_id=corr_id,
                actor=str(capability.operator_user_id),
                action=expected_action,
                projection_name=expected_projection_name,
                generation_id=expected_generation_id,
                reason_code="INVALID_OPERATOR_PRINCIPAL",
                capability_id=capability.capability_id,
                decommission_op_id=expected_op_id,
            )
            raise MemoryAuthorizationError("Invalid operator principal") from exc

        if actor != expected_principal:
            self.audit_denial(
                correlation_id=corr_id,
                actor=expected_principal,
                action=expected_action,
                projection_name=expected_projection_name,
                generation_id=expected_generation_id,
                reason_code="PRINCIPAL_MISMATCH",
                capability_id=capability.capability_id,
                decommission_op_id=expected_op_id,
            )
            raise MemoryAuthorizationError(
                "Capability operator_principal does not match operator_user_id"
            )

        if capability.allowed_action != expected_action:
            self.audit_denial(
                correlation_id=corr_id,
                actor=expected_principal,
                action=expected_action,
                projection_name=expected_projection_name,
                generation_id=expected_generation_id,
                reason_code="ACTION_SCOPE_MISMATCH",
                capability_id=capability.capability_id,
                decommission_op_id=expected_op_id,
            )
            raise MemoryAuthorizationError(
                f"Capability action {capability.allowed_action!r} not valid for {expected_action!r}"
            )

        pname = _validate_projection_name(expected_projection_name)
        if capability.projection_name != pname:
            self.audit_denial(
                correlation_id=corr_id,
                actor=expected_principal,
                action=expected_action,
                projection_name=pname,
                generation_id=expected_generation_id,
                reason_code="PROJECTION_SCOPE_MISMATCH",
                capability_id=capability.capability_id,
                decommission_op_id=expected_op_id,
            )
            raise MemoryAuthorizationError("Capability projection_name scope mismatch")

        if capability.generation_id != expected_generation_id:
            self.audit_denial(
                correlation_id=corr_id,
                actor=expected_principal,
                action=expected_action,
                projection_name=pname,
                generation_id=expected_generation_id,
                reason_code="GENERATION_SCOPE_MISMATCH",
                capability_id=capability.capability_id,
                decommission_op_id=expected_op_id,
            )
            raise MemoryAuthorizationError("Capability generation_id scope mismatch")

        if capability.target_decommission_op_id != expected_op_id:
            self.audit_denial(
                correlation_id=corr_id,
                actor=expected_principal,
                action=expected_action,
                projection_name=pname,
                generation_id=expected_generation_id,
                reason_code="OP_ID_SCOPE_MISMATCH",
                capability_id=capability.capability_id,
                decommission_op_id=expected_op_id,
            )
            raise MemoryAuthorizationError("Capability target_decommission_op_id scope mismatch")

        signing_bytes = _global_capability_signing_payload(
            capability_id=capability.capability_id,
            operator_user_id=capability.operator_user_id,
            operator_principal=capability.operator_principal,
            allowed_action=capability.allowed_action,
            projection_name=capability.projection_name,
            generation_id=capability.generation_id,
            target_decommission_op_id=capability.target_decommission_op_id,
            issued_at=capability.issued_at,
            expires_at=capability.expires_at,
            correlation_id=capability.correlation_id,
        )
        expected_sig = hmac.new(self._hmac_key, signing_bytes, hashlib.sha256).hexdigest()
        if not isinstance(capability.signature, str) or not hmac.compare_digest(
            capability.signature, expected_sig
        ):
            self.audit_denial(
                correlation_id=corr_id,
                actor=expected_principal,
                action=expected_action,
                projection_name=pname,
                generation_id=expected_generation_id,
                reason_code="INVALID_CAPABILITY_SIGNATURE",
                capability_id=capability.capability_id,
                decommission_op_id=expected_op_id,
            )
            raise MemoryAuthorizationError("Invalid global operator capability signature")

        with self._pools.memory_connection() as conn:
            clock_row = conn.execute(
                """
                SELECT clock_timestamp() AS db_now,
                       EXISTS (
                           SELECT 1
                           FROM orbi_memory.memory_global_operator_consumed_capabilities
                           WHERE capability_id = %s
                       ) AS already_consumed
                """,
                (capability.capability_id,),
            ).fetchone()
            assert clock_row is not None
            db_now: datetime = clock_row["db_now"]
            already_consumed = bool(clock_row["already_consumed"])
            pg_operator_active = self.require_pg_active_platform_operator(
                conn, user_id=capability.operator_user_id
            )
        if already_consumed:
            self.audit_denial(
                correlation_id=corr_id,
                actor=expected_principal,
                action=expected_action,
                projection_name=pname,
                generation_id=expected_generation_id,
                reason_code="CAPABILITY_ALREADY_CONSUMED",
                capability_id=capability.capability_id,
                decommission_op_id=expected_op_id,
            )
            raise MemoryAuthorizationError("Global operator capability has already been consumed")
        clock_err = self.validate_db_clock_window(capability, db_now)
        if clock_err is not None:
            self.audit_denial(
                correlation_id=corr_id,
                actor=expected_principal,
                action=expected_action,
                projection_name=pname,
                generation_id=expected_generation_id,
                reason_code=clock_err,
                capability_id=capability.capability_id,
                decommission_op_id=expected_op_id,
            )
            raise MemoryAuthorizationError(f"Global operator capability rejected: {clock_err}")

        authz_res = self._authz_service.authorize_platform_projection_operator(
            user_id=capability.operator_user_id,
            action=expected_action,
            projection_name=pname,
            correlation_id=corr_id,
        )
        if authz_res.failed_closed:
            raise MemoryAuthorizationUnavailableError(
                f"Cannot verify global platform-operator authorization fail-closed: {authz_res.reason}"
            )
        if not authz_res.allowed:
            self.audit_denial(
                correlation_id=corr_id,
                actor=expected_principal,
                action=expected_action,
                projection_name=pname,
                generation_id=expected_generation_id,
                reason_code="OPENFGA_PLATFORM_OPERATOR_DENIED",
                capability_id=capability.capability_id,
                decommission_op_id=expected_op_id,
            )
            raise MemoryAuthorizationError(
                f"Principal {expected_principal} lacks platform:global#projection_operator permission"
            )
        if not pg_operator_active:
            self.audit_denial(
                correlation_id=corr_id,
                actor=expected_principal,
                action=expected_action,
                projection_name=pname,
                generation_id=expected_generation_id,
                reason_code="PG_PLATFORM_OPERATOR_DENIED",
                capability_id=capability.capability_id,
                decommission_op_id=expected_op_id,
            )
            raise MemoryAuthorizationError(
                f"User {capability.operator_user_id} is not an active PostgreSQL platform operator"
            )
        return pname

    @staticmethod
    def require_pg_active_platform_operator(
        conn: psycopg.Connection[dict[str, Any]],
        *,
        user_id: UUID,
    ) -> bool:
        row = conn.execute(
            """
            SELECT 1
            FROM orbi_app.platform_operators po
            JOIN orbi_app.users u ON u.user_id = po.user_id
            WHERE po.user_id = %s
              AND po.status = 'ACTIVE'
              AND u.status = 'ACTIVE'
            """,
            (user_id,),
        ).fetchone()
        return row is not None

    def consume_global_capability_with_dual_clock_check(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        capability: GlobalProjectionOperatorCapability,
        on_before_l8_insert: Callable[[], None] | None = None,
        on_after_l8_insert: Callable[[], None] | None = None,
    ) -> datetime:
        """Enforce dual ``SELECT clock_timestamp()`` bracketing L8 single-use INSERT.

        Zero blocking locks may be acquired by the caller after this returns.
        """
        before_hook = on_before_l8_insert or self._on_before_l8_insert
        if before_hook is not None:
            before_hook()

        row1 = conn.execute("SELECT clock_timestamp() AS db_now").fetchone()
        assert row1 is not None
        err1 = self.validate_db_clock_window(capability, row1["db_now"])
        if err1 is not None:
            raise MemoryAuthorizationError(f"Global operator capability rejected pre-L8: {err1}")

        inserted = conn.execute(
            """
            INSERT INTO orbi_memory.memory_global_operator_consumed_capabilities (
                capability_id,
                allowed_action,
                projection_name,
                generation_id,
                operator_user_id,
                issued_at,
                expires_at,
                consumed_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, clock_timestamp())
            ON CONFLICT (capability_id) DO NOTHING
            RETURNING 1
            """,
            (
                capability.capability_id,
                capability.allowed_action,
                capability.projection_name,
                capability.generation_id,
                capability.operator_user_id,
                capability.issued_at,
                capability.expires_at,
            ),
        ).fetchone()
        if inserted is None:
            raise MemoryAuthorizationError("Global operator capability has already been consumed")

        after_hook = on_after_l8_insert or self._on_after_l8_insert
        if after_hook is not None:
            after_hook()

        row2 = conn.execute("SELECT clock_timestamp() AS db_now").fetchone()
        assert row2 is not None
        db_now_2: datetime = row2["db_now"]
        err2 = self.validate_db_clock_window(capability, db_now_2)
        if err2 is not None:
            raise MemoryAuthorizationError(
                f"Global operator capability expired during L8 wait: {err2}"
            )
        return db_now_2

    @staticmethod
    def compute_strict_post_evidence_audit_ts(
        conn: psycopg.Connection[dict[str, Any]],
        *,
        projection_name: str,
        generation_id: int | None,
        target_row: Mapping[str, Any] | None,
        extra_timestamps: tuple[datetime, ...] = (),
    ) -> datetime:
        """Compute ``GREATEST(clock_timestamp(), max_evidence_ts + 1us)`` under locks."""
        candidates: list[datetime] = list(extra_timestamps)
        if target_row is not None:
            for col in ("created_at", "updated_at", "decommissioned_at", "last_verified_at"):
                ts = target_row.get(col)
                if isinstance(ts, datetime):
                    candidates.append(ts)

        if generation_id is not None:
            b_row = conn.execute(
                """
                SELECT MAX(
                    GREATEST(
                        started_at,
                        COALESCE(updated_at, started_at),
                        COALESCE(completed_at, started_at)
                    )
                ) AS max_ts
                FROM orbi_memory.memory_projection_builds
                WHERE projection_name = %s AND generation_id = %s
                """,
                (projection_name, generation_id),
            ).fetchone()
            o_row = conn.execute(
                """
                SELECT MAX(
                    GREATEST(
                        created_at,
                        updated_at,
                        COALESCE(processed_at, created_at)
                    )
                ) AS max_ts
                FROM orbi_memory.memory_sync_outbox
                WHERE target_consumer = 'GRAPH_PROJECTION'
                  AND target_projection_name = %s
                  AND generation_id = %s
                """,
                (projection_name, generation_id),
            ).fetchone()
        else:
            b_row = conn.execute(
                """
                SELECT MAX(
                    GREATEST(
                        started_at,
                        COALESCE(updated_at, started_at),
                        COALESCE(completed_at, started_at)
                    )
                ) AS max_ts
                FROM orbi_memory.memory_projection_builds
                WHERE projection_name = %s
                """,
                (projection_name,),
            ).fetchone()
            o_row = conn.execute(
                """
                SELECT MAX(
                    GREATEST(
                        created_at,
                        updated_at,
                        COALESCE(processed_at, created_at)
                    )
                ) AS max_ts
                FROM orbi_memory.memory_sync_outbox
                WHERE target_consumer = 'GRAPH_PROJECTION'
                  AND target_projection_name = %s
                """,
                (projection_name,),
            ).fetchone()

        a_row = conn.execute(
            """
            SELECT MAX(created_at) AS max_ts
            FROM orbi_app.audit_events
            WHERE event_type LIKE 'memory.projection.%%'
              AND btrim(COALESCE(details ->> 'projection_name', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
            """,
            (projection_name,),
        ).fetchone()

        for row in (b_row, o_row, a_row):
            if row is not None and isinstance(row.get("max_ts"), datetime):
                candidates.append(row["max_ts"])

        max_evidence_ts = max(candidates) if candidates else None
        ts_row = conn.execute(
            """
            SELECT GREATEST(
                clock_timestamp(),
                COALESCE(%s::timestamptz + interval '1 microsecond', clock_timestamp())
            ) AS audit_ts
            """,
            (max_evidence_ts,),
        ).fetchone()
        assert ts_row is not None
        return ts_row["audit_ts"]


class GraphProjectionDecommissionService:
    """Isolated global platform-operator service for crash-consistent projection decommissioning."""

    def __init__(
        self,
        pools: DatabasePools,
        *,
        authz_service: AuthorizationService,
        audit_service: AuditService,
        adapters: Mapping[str, DerivedGraphProjectionSyncPort] | None = None,
        hmac_secret: str,
        adapter_timeout_seconds: float = 5.0,
        # Deterministic test hooks (strictly None in production):
        on_after_tx1_requested: Callable[[UUID], None] | None = None,
        on_after_tx2_sealing: Callable[[UUID], None] | None = None,
        on_after_seal_before_verify: Callable[[UUID], None] | None = None,
        on_after_tx3_sealed_verified: Callable[[UUID], None] | None = None,
        on_before_l35_lock: Callable[[], None] | None = None,
        on_before_l8_insert: Callable[[], None] | None = None,
        on_after_l8_insert: Callable[[], None] | None = None,
    ) -> None:
        if adapter_timeout_seconds <= 0.0:
            raise ValueError("adapter_timeout_seconds must be > 0")
        self._pools = pools
        self._authz_service = authz_service
        self._audit_service = audit_service
        self._adapters: dict[str, DerivedGraphProjectionSyncPort] = (
            dict(adapters) if adapters else {}
        )
        self._auth_guard = GlobalProjectionOperatorAuthGuard(
            pools,
            authz_service=authz_service,
            audit_service=audit_service,
            hmac_secret=hmac_secret,
            denial_event_type="memory.decommission.graph_projection_denied",
        )
        self._hmac_key = self._auth_guard._hmac_key
        self._adapter_timeout_seconds = float(adapter_timeout_seconds)
        self._on_after_tx1_requested = on_after_tx1_requested
        self._on_after_tx2_sealing = on_after_tx2_sealing
        self._on_after_seal_before_verify = on_after_seal_before_verify
        self._on_after_tx3_sealed_verified = on_after_tx3_sealed_verified
        self._on_before_l35_lock = on_before_l35_lock
        self._on_before_l8_insert = on_before_l8_insert
        self._on_after_l8_insert = on_after_l8_insert

    # ------------------------------------------------------------------
    # Internal capability, clock, authorization, and audit helpers (delegated)
    # ------------------------------------------------------------------

    def _audit_denial(
        self,
        *,
        correlation_id: UUID,
        actor: str,
        action: str,
        projection_name: str | None,
        generation_id: int | None,
        reason_code: str,
        capability_id: UUID | None = None,
        decommission_op_id: UUID | None = None,
    ) -> None:
        self._auth_guard.audit_denial(
            correlation_id=correlation_id,
            actor=actor,
            action=action,
            projection_name=projection_name,
            generation_id=generation_id,
            reason_code=reason_code,
            capability_id=capability_id,
            decommission_op_id=decommission_op_id,
        )

    @staticmethod
    def _validate_db_clock_window(
        capability: GlobalProjectionOperatorCapability,
        db_now: datetime,
    ) -> str | None:
        return GlobalProjectionOperatorAuthGuard.validate_db_clock_window(capability, db_now)

    def _verify_capability_pre_tx(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        expected_action: GlobalProjectionOperatorAction,
        expected_projection_name: str,
        expected_generation_id: int | None,
        expected_op_id: UUID | None = None,
    ) -> str:
        return self._auth_guard.verify_capability_pre_tx(
            capability,
            expected_action=expected_action,
            expected_projection_name=expected_projection_name,
            expected_generation_id=expected_generation_id,
            expected_op_id=expected_op_id,
        )

    def _require_pg_active_platform_operator(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        user_id: UUID,
    ) -> bool:
        return self._auth_guard.require_pg_active_platform_operator(conn, user_id=user_id)

    def _consume_global_capability_with_dual_clock_check(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        capability: GlobalProjectionOperatorCapability,
    ) -> datetime:
        return self._auth_guard.consume_global_capability_with_dual_clock_check(
            conn,
            capability=capability,
            on_before_l8_insert=self._on_before_l8_insert,
            on_after_l8_insert=self._on_after_l8_insert,
        )

    @staticmethod
    def _compute_strict_post_evidence_audit_ts(
        conn: psycopg.Connection[dict[str, Any]],
        *,
        projection_name: str,
        generation_id: int | None,
        target_row: Mapping[str, Any] | None,
        extra_timestamps: tuple[datetime, ...] = (),
    ) -> datetime:
        return GlobalProjectionOperatorAuthGuard.compute_strict_post_evidence_audit_ts(
            conn,
            projection_name=projection_name,
            generation_id=generation_id,
            target_row=target_row,
            extra_timestamps=extra_timestamps,
        )

    @staticmethod
    def _lookup_unique_build_id(
        conn: psycopg.Connection[dict[str, Any]],
        *,
        projection_name: str,
        generation_id: int,
    ) -> UUID | None:
        rows = conn.execute(
            """
            SELECT DISTINCT build_id
            FROM orbi_memory.memory_projection_builds
            WHERE projection_name = %s AND generation_id = %s
            """,
            (projection_name, generation_id),
        ).fetchall()
        if len(rows) == 1:
            return rows[0]["build_id"]
        return None

    # ------------------------------------------------------------------
    # Read / Inspection API
    # ------------------------------------------------------------------

    def get_decommission_op(
        self,
        *,
        decommission_op_id: UUID,
    ) -> ProjectionDecommissionOpRecord | None:
        """Fetch one durable decommission operation record by ID."""
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                f"""
                SELECT {_DECOMM_OP_COLUMNS}
                FROM orbi_memory.memory_projection_decommission_ops
                WHERE decommission_op_id = %s
                """,
                (decommission_op_id,),
            ).fetchone()
        return _row_to_decomm_op(row) if row is not None else None

    def list_incomplete_decommission_ops(
        self,
        *,
        projection_name: str | None = None,
        limit: int = 100,
    ) -> tuple[ProjectionDecommissionOpRecord, ...]:
        """List all non-terminal decommission operations requiring observability or recovery."""
        if limit < 1:
            raise ValueError("limit must be >= 1")
        clauses = ["status = ANY(%s)"]
        params: list[Any] = [list(_INCOMPLETE_OP_STATUSES)]
        if projection_name is not None:
            clauses.append("projection_name = %s")
            params.append(_validate_projection_name(projection_name))
        params.append(int(limit))
        with self._pools.memory_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT {_DECOMM_OP_COLUMNS}
                FROM orbi_memory.memory_projection_decommission_ops
                WHERE {" AND ".join(clauses)}
                ORDER BY updated_at ASC, decommission_op_id ASC
                LIMIT %s
                """,
                tuple(params),
            ).fetchall()
        return tuple(_row_to_decomm_op(r) for r in rows)

    # ------------------------------------------------------------------
    # VERIFIED_EMPTY Decommission (Crash-Consistent 4-TX State Machine)
    # ------------------------------------------------------------------

    def decommission_generation_verified_empty(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        projection_name: str,
        generation_id: int,
        reason: str | None = None,
    ) -> ProjectionDecommissionResult:
        """Execute crash-consistent ``VERIFIED_EMPTY`` decommissioning for ``(projection_name, generation_id)``.

        State machine: ``REQUESTED -> SEALING -> SEALED_NOT_EMPTY / SEALED_VERIFIED -> COMMITTED``
        (with ``FAILED_PRE_SEAL`` if invalidated before sealing).
        """
        if not isinstance(generation_id, int) or isinstance(generation_id, bool) or generation_id < 1:
            raise ValueError("generation_id must be a positive integer")
        validated_reason = (
            validate_and_sanitize_operator_reason(reason) if reason is not None else None
        )
        pname = self._verify_capability_pre_tx(
            capability,
            expected_action="DECOMMISSION_VERIFIED_EMPTY",
            expected_projection_name=projection_name,
            expected_generation_id=generation_id,
            expected_op_id=None,
        )
        if pname not in self._adapters:
            raise MemoryProjectionDecommissionError(
                f"No live derived graph adapter registered for {pname!r}; cannot verify empty",
                code="NO_ADAPTER_REGISTERED",
                retryable=False,
            )

        # TX 1: Consume capability C1 and persist REQUESTED BEFORE touching the adapter!
        op_record = self._tx1_initiate_verified_empty_op(
            capability=capability,
            projection_name=pname,
            generation_id=generation_id,
            reason=validated_reason,
        )
        if self._on_after_tx1_requested is not None:
            self._on_after_tx1_requested(op_record.decommission_op_id)

        return self._drive_verified_empty_op(
            decommission_op_id=op_record.decommission_op_id,
            resume_capability=None,
            recovered_by=None,
        )

    def resume_decommission_verified_empty(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        decommission_op_id: UUID,
    ) -> ProjectionDecommissionResult:
        """Explicitly resume an incomplete verified-empty decommission op with a fresh capability C2."""
        if not isinstance(capability, GlobalProjectionOperatorCapability):
            raise MemoryAuthorizationError("Invalid global operator capability object")
        # Authenticate & authorize capability BEFORE querying op existence (prevents existence oracle!).
        pname = self._verify_capability_pre_tx(
            capability,
            expected_action="RESUME_DECOMMISSION_VERIFIED_EMPTY",
            expected_projection_name=capability.projection_name,
            expected_generation_id=capability.generation_id,
            expected_op_id=decommission_op_id,
        )
        existing = self.get_decommission_op(decommission_op_id=decommission_op_id)
        if existing is None:
            raise MemoryNotFoundError(f"Unknown decommission_op_id: {decommission_op_id}")
        if existing.projection_name != pname or existing.generation_id != capability.generation_id:
            self._audit_denial(
                correlation_id=capability.correlation_id,
                actor=capability.operator_principal,
                action="RESUME_DECOMMISSION_VERIFIED_EMPTY",
                projection_name=pname,
                generation_id=capability.generation_id,
                reason_code="OP_TARGET_SCOPE_MISMATCH",
                capability_id=capability.capability_id,
                decommission_op_id=decommission_op_id,
            )
            raise MemoryAuthorizationError(
                "Capability projection/generation scope does not match decommission_op_id"
            )
        if existing.status == "FAILED_PRE_SEAL":
            raise MemoryProjectionDecommissionError(
                "Cannot resume an operation that aborted prior to sealing (FAILED_PRE_SEAL)",
                code="OP_ABORTED_PRE_SEAL",
                retryable=False,
                decommission_op_id=str(decommission_op_id),
            )
        if existing.status == "SUPERSEDED_BY_BREAK_GLASS":
            raise MemoryProjectionDecommissionError(
                "Operation was already superseded by break-glass decommissioning",
                code="OP_SUPERSEDED",
                retryable=False,
                decommission_op_id=str(decommission_op_id),
            )
        return self._drive_verified_empty_op(
            decommission_op_id=decommission_op_id,
            resume_capability=capability,
            recovered_by=capability.operator_principal,
        )

    def recover_incomplete_decommission_ops(
        self,
        *,
        batch_size: int = 20,
        projection_name: str | None = None,
        correlation_id: UUID | None = None,
    ) -> DecommissionRecoverySummary:
        """Bounded automatic crash-recovery reconciler for already-authorized incomplete ops.

        Advances ``REQUESTED`` / ``SEALING`` / ``SEALED_NOT_EMPTY`` / ``SEALED_VERIFIED`` ops
        bound to an already-consumed ``C1`` capability in ``memory_global_operator_consumed_capabilities``,
        converging safely even after ``C1``'s 60-second TTL has elapsed.
        """
        _ = correlation_id
        incomplete = self.list_incomplete_decommission_ops(
            projection_name=projection_name,
            limit=batch_size,
        )
        committed = 0
        aborted_pre_seal = 0
        sealed_not_empty = 0
        still_incomplete = 0
        failed = 0

        for op in incomplete:
            try:
                self._drive_verified_empty_op(
                    decommission_op_id=op.decommission_op_id,
                    resume_capability=None,
                    recovered_by="system:projection_decommission_reconciler",
                )
                committed += 1
            except MemoryProjectionDecommissionError as exc:
                if exc.code == "ABORTED_PRE_SEAL":
                    aborted_pre_seal += 1
                elif exc.code == "GENERATION_NOT_EMPTY_AFTER_SEAL":
                    sealed_not_empty += 1
                elif exc.code == "OP_SUPERSEDED":
                    # Legitimately superseded concurrently by an authorized break-glass op.
                    continue
                elif exc.retryable:
                    still_incomplete += 1
                else:
                    failed += 1
            except Exception:
                failed += 1

        return DecommissionRecoverySummary(
            scanned=len(incomplete),
            committed=committed,
            aborted_pre_seal=aborted_pre_seal,
            sealed_not_empty=sealed_not_empty,
            still_incomplete=still_incomplete,
            failed=failed,
        )

    def _validate_verified_empty_pg_preconditions(
        self,
        conn: psycopg.Connection[dict[str, Any]],
        *,
        target_row: Mapping[str, Any] | None,
        projection_name: str,
        generation_id: int,
    ) -> str | None:
        if target_row is None:
            return "TARGET_NOT_FOUND"
        active_gen = int(target_row["active_generation_id"] or 0)
        if generation_id > active_gen:
            terminal_build = conn.execute(
                """
                SELECT 1
                FROM orbi_memory.memory_projection_builds
                WHERE projection_name = %s
                  AND generation_id = %s
                  AND status IN ('CANCELLED', 'FAILED')
                LIMIT 1
                """,
                (projection_name, generation_id),
            ).fetchone()
            if terminal_build is None:
                return "GENERATION_ABOVE_ACTIVE"
        serving_gen = target_row.get("serving_generation_id")
        if serving_gen is not None and int(serving_gen) == generation_id:
            return "GENERATION_CURRENTLY_SERVING"
        if generation_id == active_gen:
            if str(target_row["status"]) not in ("DRAINING", "DISABLED"):
                return "TARGET_MUST_BE_DRAINING_OR_DISABLED"
            if serving_gen is not None:
                return "TARGET_STILL_SERVING"
            any_active_build = conn.execute(
                """
                SELECT 1
                FROM orbi_memory.memory_projection_builds
                WHERE projection_name = %s
                  AND status = ANY(%s)
                LIMIT 1
                """,
                (projection_name, list(_IN_PROGRESS_BUILD_STATUSES)),
            ).fetchone()
            if any_active_build is not None:
                return "ACTIVE_BUILD_IN_PROGRESS"
        else:
            gen_active_build = conn.execute(
                """
                SELECT 1
                FROM orbi_memory.memory_projection_builds
                WHERE projection_name = %s
                  AND generation_id = %s
                  AND status = ANY(%s)
                LIMIT 1
                """,
                (projection_name, generation_id, list(_IN_PROGRESS_BUILD_STATUSES)),
            ).fetchone()
            if gen_active_build is not None:
                return "ACTIVE_BUILD_IN_PROGRESS"

        pending_outbox = conn.execute(
            """
            SELECT 1
            FROM orbi_memory.memory_sync_outbox
            WHERE target_consumer = 'GRAPH_PROJECTION'
              AND target_projection_name = %s
              AND (generation_id = %s OR generation_id IS NULL)
              AND status IN ('PENDING', 'PROCESSING')
            LIMIT 1
            """,
            (projection_name, generation_id),
        ).fetchone()
        if pending_outbox is not None:
            return "PENDING_OR_PROCESSING_OUTBOX_EXISTS"
        return None

    def _tx1_initiate_verified_empty_op(
        self,
        *,
        capability: GlobalProjectionOperatorCapability,
        projection_name: str,
        generation_id: int,
        reason: str | None,
    ) -> ProjectionDecommissionOpRecord:
        """TX 1: ``L3.5 EXCLUSIVE -> L4 -> L4.5 -> L5 -> L7 -> L8 (dual clock) -> INSERT REQUESTED``."""
        if self._on_before_l35_lock is not None:
            self._on_before_l35_lock()
        denial_reason_code: str | None = None
        try:
            with self._pools.memory_connection() as conn:
                conn.execute(
                    "SELECT pg_advisory_xact_lock(%s, %s)",
                    (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
                )
                if not self._require_pg_active_platform_operator(
                    conn, user_id=capability.operator_user_id
                ):
                    denial_reason_code = "PG_PLATFORM_OPERATOR_DENIED"
                    raise MemoryAuthorizationError(
                        f"User {capability.operator_user_id} is not an active PostgreSQL platform operator"
                    )
                target_row = conn.execute(
                    """
                    SELECT projection_name, status, active_generation_id, serving_generation_id,
                           decommissioned_at, decommission_proof, created_at, updated_at
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    FOR UPDATE
                    """,
                    (projection_name,),
                ).fetchone()
                if target_row is None:
                    raise MemoryNotFoundError(f"Unknown projection target: {projection_name!r}")

                existing_active = conn.execute(
                    f"""
                    SELECT {_DECOMM_OP_COLUMNS}
                    FROM orbi_memory.memory_projection_decommission_ops
                    WHERE projection_name = %s
                      AND generation_id = %s
                      AND status = ANY(%s)
                    FOR UPDATE
                    """,
                    (projection_name, generation_id, list(_INCOMPLETE_OP_STATUSES)),
                ).fetchone()
                if existing_active is not None:
                    raise MemoryProjectionDecommissionError(
                        f"Verified-empty decommission already in progress for ({projection_name!r}, gen={generation_id})",
                        code="DECOMMISSION_ALREADY_IN_PROGRESS",
                        retryable=True,
                        decommission_op_id=str(existing_active["decommission_op_id"]),
                    )

                # Prevent overwriting existing decommission proof (e.g. OPERATOR_ATTESTED_DESTROYED)
                # or duplicating an already-committed op for this exact target incarnation.
                if (
                    generation_id == int(target_row["active_generation_id"] or 0)
                    and target_row.get("decommission_proof") is not None
                ):
                    raise MemoryProjectionDecommissionError(
                        f"Generation ({projection_name!r}, gen={generation_id}) is already decommissioned "
                        f"with proof {target_row['decommission_proof']!r}",
                        code="ALREADY_DECOMMISSIONED",
                        retryable=False,
                    )
                existing_committed = conn.execute(
                    """
                    SELECT decommission_op_id
                    FROM orbi_memory.memory_projection_decommission_ops
                    WHERE projection_name = %s
                      AND generation_id = %s
                      AND status = 'COMMITTED'
                      AND target_created_at_snapshot = %s
                    LIMIT 1
                    """,
                    (projection_name, generation_id, target_row["created_at"]),
                ).fetchone()
                if existing_committed is not None:
                    raise MemoryProjectionDecommissionError(
                        f"Generation ({projection_name!r}, gen={generation_id}) already has a COMMITTED "
                        "verified-empty decommission operation for this incarnation",
                        code="ALREADY_DECOMMISSIONED",
                        retryable=False,
                        decommission_op_id=str(existing_committed["decommission_op_id"]),
                    )

                pre_err = self._validate_verified_empty_pg_preconditions(
                    conn,
                    target_row=target_row,
                    projection_name=projection_name,
                    generation_id=generation_id,
                )
                if pre_err is not None:
                    raise MemoryProjectionDecommissionError(
                        f"Preconditions failed for verified-empty decommission: {pre_err}",
                        code=pre_err,
                        retryable=(pre_err in ("PENDING_OR_PROCESSING_OUTBOX_EXISTS", "ACTIVE_BUILD_IN_PROGRESS")),
                    )

                build_id_snapshot = self._lookup_unique_build_id(
                    conn, projection_name=projection_name, generation_id=generation_id
                )

                # Consume C1 under dual clock_timestamp() checks; zero blocking locks after this!
                denial_reason_code = "CAPABILITY_REPLAY_OR_EXPIRED"
                db_now_2 = self._consume_global_capability_with_dual_clock_check(
                    conn, capability=capability
                )
                denial_reason_code = None

                op_id = uuid4()
                row = conn.execute(
                    f"""
                    INSERT INTO orbi_memory.memory_projection_decommission_ops (
                        decommission_op_id,
                        projection_name,
                        generation_id,
                        action,
                        status,
                        initiated_by_user_id,
                        initiated_by_principal,
                        capability_id,
                        correlation_id,
                        target_created_at_snapshot,
                        build_id_snapshot,
                        reason,
                        attempt_count,
                        created_at,
                        updated_at
                    )
                    VALUES (%s, %s, %s, 'DECOMMISSION_VERIFIED_EMPTY', 'REQUESTED', %s, %s, %s, %s, %s, %s, %s, 1, %s, %s)
                    RETURNING {_DECOMM_OP_COLUMNS}
                    """,
                    (
                        op_id,
                        projection_name,
                        generation_id,
                        capability.operator_user_id,
                        capability.operator_principal,
                        capability.capability_id,
                        capability.correlation_id,
                        target_row["created_at"],
                        build_id_snapshot,
                        reason,
                        db_now_2,
                        db_now_2,
                    ),
                ).fetchone()
                assert row is not None

                # Non-lifecycle audit (never memory.projection.%).
                self._audit_service.record_event(
                    correlation_id=capability.correlation_id,
                    tenant_id=None,
                    event_type="memory.decommission.graph_projection_requested",
                    actor=capability.operator_principal,
                    outcome=AuditOutcome.INFO,
                    details={
                        "decommission_op_id": str(op_id),
                        "projection_name": projection_name,
                        "generation_id": generation_id,
                        "capability_id": str(capability.capability_id),
                        "target_created_at": target_row["created_at"].isoformat(),
                    },
                    conn=conn,
                    created_at=db_now_2,
                )
                return _row_to_decomm_op(row)
        except MemoryAuthorizationError:
            self._audit_denial(
                correlation_id=capability.correlation_id,
                actor=capability.operator_principal,
                action="DECOMMISSION_VERIFIED_EMPTY",
                projection_name=projection_name,
                generation_id=generation_id,
                reason_code=denial_reason_code or "AUTHORIZATION_DENIED",
                capability_id=capability.capability_id,
            )
            raise

    def _tx2_transition_requested_to_sealing(
        self,
        *,
        decommission_op_id: UUID,
    ) -> ProjectionDecommissionOpRecord:
        """TX 2: ``L3.5 EXCLUSIVE -> L4 -> L4.5 -> L5 -> L7`` crossing irreversible ``SEALING`` boundary."""
        aborted_reason: str | None = None
        with self._pools.memory_connection() as conn:
            conn.execute(
                "SELECT pg_advisory_xact_lock(%s, %s)",
                (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
            )
            op_meta = conn.execute(
                """
                SELECT projection_name
                FROM orbi_memory.memory_projection_decommission_ops
                WHERE decommission_op_id = %s
                """,
                (decommission_op_id,),
            ).fetchone()
            if op_meta is None:
                raise MemoryNotFoundError(f"Unknown decommission_op_id: {decommission_op_id}")
            pname = str(op_meta["projection_name"])
            target_row = conn.execute(
                """
                SELECT projection_name, status, active_generation_id, serving_generation_id,
                       created_at, updated_at
                FROM orbi_memory.memory_projection_targets
                WHERE projection_name = %s
                FOR UPDATE
                """,
                (pname,),
            ).fetchone()
            op_row = conn.execute(
                f"""
                SELECT {_DECOMM_OP_COLUMNS}
                FROM orbi_memory.memory_projection_decommission_ops
                WHERE decommission_op_id = %s
                FOR UPDATE
                """,
                (decommission_op_id,),
            ).fetchone()
            assert op_row is not None
            op = _row_to_decomm_op(op_row)
            if op.status != "REQUESTED":
                return op

            abort_reason: str | None = None
            if not self._require_pg_active_platform_operator(conn, user_id=op.initiated_by_user_id):
                abort_reason = "OPERATOR_REVOKED_BEFORE_SEAL"
            elif target_row is None or target_row["created_at"] != op.target_created_at_snapshot:
                abort_reason = "TARGET_INCARNATION_CHANGED_BEFORE_SEAL"
            else:
                abort_reason = self._validate_verified_empty_pg_preconditions(
                    conn,
                    target_row=target_row,
                    projection_name=op.projection_name,
                    generation_id=op.generation_id,
                )

            if abort_reason is not None:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_projection_decommission_ops
                    SET status = 'FAILED_PRE_SEAL',
                        last_error = %s,
                        updated_at = clock_timestamp()
                    WHERE decommission_op_id = %s
                    """,
                    (sanitize_projection_diagnostic_text(abort_reason), decommission_op_id),
                )
                self._audit_service.record_event(
                    correlation_id=op.correlation_id,
                    tenant_id=None,
                    event_type="memory.decommission.graph_projection_aborted_pre_seal",
                    actor=op.initiated_by_principal,
                    outcome=AuditOutcome.DENIED,
                    details={
                        "decommission_op_id": str(decommission_op_id),
                        "projection_name": op.projection_name,
                        "generation_id": op.generation_id,
                        "reason": abort_reason,
                    },
                    conn=conn,
                )
                aborted_reason = abort_reason
            else:
                updated = conn.execute(
                    f"""
                    UPDATE orbi_memory.memory_projection_decommission_ops
                    SET status = 'SEALING',
                        updated_at = clock_timestamp()
                    WHERE decommission_op_id = %s
                    RETURNING {_DECOMM_OP_COLUMNS}
                    """,
                    (decommission_op_id,),
                ).fetchone()
                assert updated is not None
                return _row_to_decomm_op(updated)

        # Raise AFTER committing FAILED_PRE_SEAL so pre-seal abort persists durably!
        raise MemoryProjectionDecommissionError(
            f"Aborted before adapter seal: {aborted_reason}",
            code="ABORTED_PRE_SEAL",
            retryable=False,
            decommission_op_id=str(decommission_op_id),
        )

    def _tx3_checkpoint_op(
        self,
        *,
        decommission_op_id: UUID,
        projection_name: str,
        new_status: str,
        sealed_confirmed: bool,
        verified_empty_confirmed: bool,
        evidence: Mapping[str, Any] | None,
        error_summary: str | None,
        increment_attempt: bool = False,
    ) -> ProjectionDecommissionOpRecord:
        """TX 3: ``L3.5 SHARED -> L4[P] FOR SHARE -> L4.5[op] FOR UPDATE`` checkpointing adapter results."""
        with self._pools.memory_connection() as conn:
            conn.execute(
                "SELECT pg_advisory_xact_lock_shared(%s, %s)",
                (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
            )
            conn.execute(
                """
                SELECT projection_name
                FROM orbi_memory.memory_projection_targets
                WHERE projection_name = %s
                FOR SHARE
                """,
                (projection_name,),
            ).fetchone()
            op_row = conn.execute(
                f"""
                SELECT {_DECOMM_OP_COLUMNS}
                FROM orbi_memory.memory_projection_decommission_ops
                WHERE decommission_op_id = %s
                FOR UPDATE
                """,
                (decommission_op_id,),
            ).fetchone()
            if op_row is None:
                raise MemoryNotFoundError(f"Unknown decommission_op_id: {decommission_op_id}")
            current_status = str(op_row["status"])
            if current_status in _TERMINAL_OP_STATUSES or current_status == "REQUESTED":
                return _row_to_decomm_op(op_row)

            # Enforce strict monotonic forward progression so a slower concurrent worker
            # can NEVER regress SEALED_VERIFIED / SEALED_NOT_EMPTY back to SEALING!
            cur_rank = _OP_STATUS_RANK.get(current_status, 0)
            new_rank = _OP_STATUS_RANK.get(new_status, 0)
            if new_rank < cur_rank:
                return _row_to_decomm_op(op_row)

            effective_status = new_status
            updated = conn.execute(
                f"""
                UPDATE orbi_memory.memory_projection_decommission_ops
                SET status = %s,
                    sealed_at = CASE WHEN %s THEN COALESCE(sealed_at, clock_timestamp()) ELSE sealed_at END,
                    verified_empty_at = CASE WHEN %s THEN COALESCE(verified_empty_at, clock_timestamp()) ELSE verified_empty_at END,
                    verified_empty_evidence = COALESCE(%s, verified_empty_evidence),
                    attempt_count = CASE WHEN %s THEN attempt_count + 1 ELSE attempt_count END,
                    last_error = %s,
                    updated_at = clock_timestamp()
                WHERE decommission_op_id = %s
                RETURNING {_DECOMM_OP_COLUMNS}
                """,
                (
                    effective_status,
                    bool(sealed_confirmed),
                    bool(verified_empty_confirmed),
                    Jsonb(dict(evidence)) if evidence is not None else None,
                    bool(increment_attempt),
                    sanitize_projection_diagnostic_text(error_summary) if error_summary else None,
                    decommission_op_id,
                ),
            ).fetchone()
            assert updated is not None
            return _row_to_decomm_op(updated)

    def _resolve_terminal_op_if_any(
        self,
        op: ProjectionDecommissionOpRecord,
    ) -> ProjectionDecommissionResult | None:
        if op.status == "COMMITTED":
            return self._load_committed_result(op)
        if op.status == "FAILED_PRE_SEAL":
            raise MemoryProjectionDecommissionError(
                "Operation aborted prior to sealing",
                code="ABORTED_PRE_SEAL",
                retryable=False,
                decommission_op_id=str(op.decommission_op_id),
            )
        if op.status == "SUPERSEDED_BY_BREAK_GLASS":
            raise MemoryProjectionDecommissionError(
                "Operation superseded by break-glass decommissioning",
                code="OP_SUPERSEDED",
                retryable=False,
                decommission_op_id=str(op.decommission_op_id),
            )
        return None

    def _drive_verified_empty_op(
        self,
        *,
        decommission_op_id: UUID,
        resume_capability: GlobalProjectionOperatorCapability | None,
        recovered_by: str | None,
    ) -> ProjectionDecommissionResult:
        op = self.get_decommission_op(decommission_op_id=decommission_op_id)
        if op is None:
            raise MemoryNotFoundError(f"Unknown decommission_op_id: {decommission_op_id}")
        terminal_res = self._resolve_terminal_op_if_any(op)
        if terminal_res is not None:
            return terminal_res

        # Step 2: REQUESTED -> SEALING
        if op.status == "REQUESTED":
            op = self._tx2_transition_requested_to_sealing(decommission_op_id=decommission_op_id)
            terminal_res = self._resolve_terminal_op_if_any(op)
            if terminal_res is not None:
                return terminal_res
            if self._on_after_tx2_sealing is not None:
                self._on_after_tx2_sealing(op.decommission_op_id)

        # Step 3: External Adapter I/O — ZERO DB locks held!
        adapter = self._adapters.get(op.projection_name)
        if adapter is None:
            self._tx3_checkpoint_op(
                decommission_op_id=op.decommission_op_id,
                projection_name=op.projection_name,
                new_status=op.status,
                sealed_confirmed=False,
                verified_empty_confirmed=False,
                evidence=None,
                error_summary=f"[ADAPTER_UNAVAILABLE] No adapter registered for {op.projection_name!r}",
                increment_attempt=True,
            )
            raise MemoryProjectionDecommissionError(
                f"No adapter registered for {op.projection_name!r}",
                code="ADAPTER_UNAVAILABLE",
                retryable=True,
                decommission_op_id=str(op.decommission_op_id),
            )

        try:
            # Always run idempotent seal_generation when in SEALING or SEALED_NOT_EMPTY;
            # on SEALED_VERIFIED recovery, re-verify live verify_generation_empty directly
            # (confirming the permanent seal still holds!).
            if op.status in ("SEALING", "SEALED_NOT_EMPTY"):
                seal_res = adapter.seal_generation(
                    projection_name=op.projection_name,
                    generation_id=op.generation_id,
                    timeout_seconds=self._adapter_timeout_seconds,
                )
                if (
                    not seal_res.sealed
                    or seal_res.projection_name != op.projection_name
                    or seal_res.generation_id != op.generation_id
                ):
                    raise MemoryProjectionDecommissionError(
                        "Adapter seal_generation returned unsealed or mismatched scope",
                        code="ADAPTER_SEAL_FAILED",
                        retryable=True,
                        decommission_op_id=str(op.decommission_op_id),
                    )
                if self._on_after_seal_before_verify is not None:
                    self._on_after_seal_before_verify(op.decommission_op_id)

            empty_res = adapter.verify_generation_empty(
                projection_name=op.projection_name,
                generation_id=op.generation_id,
                timeout_seconds=self._adapter_timeout_seconds,
            )
        except MemoryProjectionDecommissionError as exc:
            self._tx3_checkpoint_op(
                decommission_op_id=op.decommission_op_id,
                projection_name=op.projection_name,
                new_status=op.status,
                sealed_confirmed=False,
                verified_empty_confirmed=False,
                evidence=None,
                error_summary=str(exc),
                increment_attempt=True,
            )
            raise
        except Exception as exc:
            _, err_text = format_projection_error(exc)
            self._tx3_checkpoint_op(
                decommission_op_id=op.decommission_op_id,
                projection_name=op.projection_name,
                new_status=op.status,
                sealed_confirmed=False,
                verified_empty_confirmed=False,
                evidence=None,
                error_summary=err_text,
                increment_attempt=True,
            )
            raise MemoryProjectionDecommissionError(
                f"Adapter verification failed during decommission: {err_text}",
                code="ADAPTER_VERIFICATION_FAILED",
                retryable=True,
                decommission_op_id=str(op.decommission_op_id),
            ) from exc

        evidence_dict = {
            "generation_sealed": bool(getattr(empty_res, "generation_sealed", False)),
            "empty": bool(getattr(empty_res, "empty", False)),
            "remaining_tenant_count": int(getattr(empty_res, "remaining_tenant_count", -1)),
            "remaining_unit_count": int(getattr(empty_res, "remaining_unit_count", -1)),
            "remaining_assertion_count": int(getattr(empty_res, "remaining_assertion_count", -1)),
            "remaining_edge_source_count": int(getattr(empty_res, "remaining_edge_source_count", -1)),
            "remaining_entity_count": int(getattr(empty_res, "remaining_entity_count", -1)),
            "remaining_edge_count": int(getattr(empty_res, "remaining_edge_count", -1)),
        }
        empty_ok, empty_err = validate_projection_empty_report(
            empty_res,
            expected_projection_name=op.projection_name,
            expected_generation_id=op.generation_id,
        )
        if not empty_ok:
            if getattr(empty_res, "generation_sealed", False) is True and getattr(empty_res, "empty", True) is False:
                self._tx3_checkpoint_op(
                    decommission_op_id=op.decommission_op_id,
                    projection_name=op.projection_name,
                    new_status="SEALED_NOT_EMPTY",
                    sealed_confirmed=True,
                    verified_empty_confirmed=False,
                    evidence=evidence_dict,
                    error_summary=empty_err or "GENERATION_NOT_EMPTY",
                    increment_attempt=True,
                )
                raise MemoryProjectionDecommissionError(
                    f"Generation ({op.projection_name!r}, gen={op.generation_id}) is permanently sealed "
                    f"but still non-empty: {empty_err}",
                    code="GENERATION_NOT_EMPTY_AFTER_SEAL",
                    retryable=True,
                    decommission_op_id=str(op.decommission_op_id),
                )
            self._tx3_checkpoint_op(
                decommission_op_id=op.decommission_op_id,
                projection_name=op.projection_name,
                new_status=op.status,
                sealed_confirmed=bool(getattr(empty_res, "generation_sealed", False)),
                verified_empty_confirmed=False,
                evidence=evidence_dict,
                error_summary=empty_err or "ADAPTER_INVALID_RESPONSE",
                increment_attempt=True,
            )
            raise MemoryProjectionDecommissionError(
                f"Invalid adapter empty verification report: {empty_err}",
                code="ADAPTER_INVALID_RESPONSE",
                retryable=True,
                decommission_op_id=str(op.decommission_op_id),
            )

        # TX 3b: Checkpoint SEALED_VERIFIED durably before TX 4.
        if op.status != "SEALED_VERIFIED":
            op = self._tx3_checkpoint_op(
                decommission_op_id=op.decommission_op_id,
                projection_name=op.projection_name,
                new_status="SEALED_VERIFIED",
                sealed_confirmed=True,
                verified_empty_confirmed=True,
                evidence=evidence_dict,
                error_summary=None,
                increment_attempt=False,
            )
            terminal_res = self._resolve_terminal_op_if_any(op)
            if terminal_res is not None:
                return terminal_res
            if self._on_after_tx3_sealed_verified is not None:
                self._on_after_tx3_sealed_verified(op.decommission_op_id)

        # TX 4: Atomic Finalization (target + receipts + op COMMITTED + MOD-15 audit + optional C2 consumption).
        return self._tx4_commit_verified_empty_op(
            decommission_op_id=op.decommission_op_id,
            evidence_dict=evidence_dict,
            resume_capability=resume_capability,
            recovered_by=recovered_by,
        )

    def _tx4_commit_verified_empty_op(
        self,
        *,
        decommission_op_id: UUID,
        evidence_dict: Mapping[str, Any],
        resume_capability: GlobalProjectionOperatorCapability | None,
        recovered_by: str | None,
    ) -> ProjectionDecommissionResult:
        """TX 4: ``L3.5 EXCLUSIVE -> L4 -> L4.5 -> L5 -> L6 ASC -> L7 [-> L8 C2] -> COMMITTED``."""
        if self._on_before_l35_lock is not None:
            self._on_before_l35_lock()
        denial_reason_code: str | None = None
        try:
            with self._pools.memory_connection() as conn:
                conn.execute(
                    "SELECT pg_advisory_xact_lock(%s, %s)",
                    (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
                )
                op_meta = conn.execute(
                    """
                    SELECT projection_name
                    FROM orbi_memory.memory_projection_decommission_ops
                    WHERE decommission_op_id = %s
                    """,
                    (decommission_op_id,),
                ).fetchone()
                if op_meta is None:
                    raise MemoryNotFoundError(f"Unknown decommission_op_id: {decommission_op_id}")
                pname = str(op_meta["projection_name"])

                target_row = conn.execute(
                    """
                    SELECT projection_name, status, active_generation_id, serving_generation_id,
                           decommissioned_at, decommission_proof, last_verified_at, created_at, updated_at
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    FOR UPDATE
                    """,
                    (pname,),
                ).fetchone()

                op_row = conn.execute(
                    f"""
                    SELECT {_DECOMM_OP_COLUMNS}
                    FROM orbi_memory.memory_projection_decommission_ops
                    WHERE decommission_op_id = %s
                    FOR UPDATE
                    """,
                    (decommission_op_id,),
                ).fetchone()
                assert op_row is not None
                op = _row_to_decomm_op(op_row)

                if op.status == "COMMITTED":
                    return self._load_committed_result(op, conn=conn)
                if op.status == "SUPERSEDED_BY_BREAK_GLASS":
                    raise MemoryProjectionDecommissionError(
                        "Operation superseded by break-glass decommissioning",
                        code="OP_SUPERSEDED",
                        retryable=False,
                        decommission_op_id=str(decommission_op_id),
                    )
                if op.status != "SEALED_VERIFIED":
                    raise MemoryProjectionDecommissionError(
                        f"Cannot finalize op in status {op.status!r}",
                        code="INVALID_OP_STATUS",
                        retryable=False,
                        decommission_op_id=str(decommission_op_id),
                    )

                if target_row is None or target_row["created_at"] != op.target_created_at_snapshot:
                    raise MemoryProjectionDecommissionError(
                        "Target was deleted or recreated while decommission operation was in flight",
                        code="TARGET_INCARNATION_CHANGED",
                        retryable=False,
                        decommission_op_id=str(decommission_op_id),
                    )

                # Verify FK-linked C1 exists in L8 consumed capabilities.
                cap_row = conn.execute(
                    """
                    SELECT capability_id
                    FROM orbi_memory.memory_global_operator_consumed_capabilities
                    WHERE capability_id = %s
                    """,
                    (op.capability_id,),
                ).fetchone()
                if cap_row is None:
                    denial_reason_code = "MISSING_CONSUMED_INITIATING_CAPABILITY"
                    raise MemoryAuthorizationError(
                        "Consumed initiating capability missing for decommission operation"
                    )

                pre_err = self._validate_verified_empty_pg_preconditions(
                    conn,
                    target_row=target_row,
                    projection_name=op.projection_name,
                    generation_id=op.generation_id,
                )
                if pre_err is not None:
                    raise MemoryProjectionDecommissionError(
                        f"Finalization preconditions failed: {pre_err}",
                        code=pre_err,
                        retryable=True,
                        decommission_op_id=str(decommission_op_id),
                    )

                # Lock L6 non-terminal receipts in deterministic ASC order before optional L8 C2 consumption!
                receipt_rows = conn.execute(
                    """
                    SELECT deletion_request_id, tenant_id, status
                    FROM orbi_memory.memory_deletion_target_states
                    WHERE projection_name = %s
                      AND generation_id = %s
                      AND status NOT IN ('VERIFIED_ABSENT', 'DECOMMISSIONED_VERIFIED')
                    ORDER BY deletion_request_id ASC
                    FOR UPDATE
                    """,
                    (op.projection_name, op.generation_id),
                ).fetchall()

                # Optional explicit operator resume capability C2 consumed atomically with dual clock check.
                extra_ts: list[datetime] = []
                if resume_capability is not None:
                    if not self._require_pg_active_platform_operator(
                        conn, user_id=resume_capability.operator_user_id
                    ):
                        denial_reason_code = "PG_PLATFORM_OPERATOR_DENIED"
                        raise MemoryAuthorizationError(
                            f"User {resume_capability.operator_user_id} is not an active PostgreSQL platform operator"
                        )
                    denial_reason_code = "CAPABILITY_REPLAY_OR_EXPIRED"
                    db_now_2 = self._consume_global_capability_with_dual_clock_check(
                        conn, capability=resume_capability
                    )
                    denial_reason_code = None
                    extra_ts.append(db_now_2)

                audit_ts = self._compute_strict_post_evidence_audit_ts(
                    conn,
                    projection_name=op.projection_name,
                    generation_id=op.generation_id,
                    target_row=target_row,
                    extra_timestamps=tuple(extra_ts),
                )

                # 1. Update memory_projection_targets if G == active_generation_id.
                if int(target_row["active_generation_id"] or 0) == op.generation_id:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_projection_targets
                        SET status = 'DISABLED',
                            serving_generation_id = NULL,
                            decommissioned_at = %s,
                            decommission_proof = 'VERIFIED_EMPTY',
                            decommission_reason = %s,
                            last_verified_at = %s,
                            last_drift_count = 0,
                            updated_at = %s
                        WHERE projection_name = %s
                        """,
                        (audit_ts, op.reason, audit_ts, audit_ts, op.projection_name),
                    )

                # 2. Transition eligible non-terminal deletion receipts -> DECOMMISSIONED_VERIFIED
                #    (never overwriting VERIFIED_ABSENT!).
                transitioned_count = 0
                if receipt_rows:
                    req_ids = [r["deletion_request_id"] for r in receipt_rows]
                    transitioned_count = conn.execute(
                        """
                        UPDATE orbi_memory.memory_deletion_target_states
                        SET status = 'DECOMMISSIONED_VERIFIED',
                            last_error = NULL,
                            updated_at = %s
                        WHERE projection_name = %s
                          AND generation_id = %s
                          AND deletion_request_id = ANY(%s)
                          AND status NOT IN ('VERIFIED_ABSENT', 'DECOMMISSIONED_VERIFIED')
                        """,
                        (audit_ts, op.projection_name, op.generation_id, req_ids),
                    ).rowcount

                # 3. Transition durable op -> COMMITTED.
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_projection_decommission_ops
                    SET status = 'COMMITTED',
                        resume_capability_id = COALESCE(resume_capability_id, %s),
                        verified_empty_evidence = %s,
                        committed_at = %s,
                        last_error = NULL,
                        updated_at = %s
                    WHERE decommission_op_id = %s
                    """,
                    (
                        resume_capability.capability_id if resume_capability is not None else None,
                        Jsonb(dict(evidence_dict)),
                        audit_ts,
                        audit_ts,
                        op.decommission_op_id,
                    ),
                )

                # 4. Append immutable MOD-15 lifecycle proof at exact post-evidence audit_ts!
                audit_details: dict[str, Any] = {
                    "projection_name": op.projection_name,
                    "generation_id": str(op.generation_id),
                    "decommission_proof": "VERIFIED_EMPTY",
                    "decommission_op_id": str(op.decommission_op_id),
                    "capability_id": str(op.capability_id),
                    "target_created_at": op.target_created_at_snapshot.isoformat(),
                    "transitioned_receipt_count": int(transitioned_count),
                    "verified_empty_evidence": dict(evidence_dict),
                }
                if op.build_id_snapshot is not None:
                    audit_details["build_id"] = str(op.build_id_snapshot)
                if op.reason is not None:
                    audit_details["reason"] = op.reason
                if resume_capability is not None:
                    audit_details["resume_capability_id"] = str(resume_capability.capability_id)
                    audit_details["resumed_by"] = resume_capability.operator_principal
                elif recovered_by is not None:
                    audit_details["recovered_by"] = recovered_by

                audit_event_id = self._audit_service.record_event(
                    correlation_id=(
                        resume_capability.correlation_id
                        if resume_capability is not None
                        else op.correlation_id
                    ),
                    tenant_id=None,
                    event_type="memory.projection.decommissioned",
                    actor=op.initiated_by_principal,
                    outcome=AuditOutcome.SUCCESS,
                    details=audit_details,
                    conn=conn,
                    created_at=audit_ts,
                )
        except MemoryAuthorizationError:
            if resume_capability is not None:
                self._audit_denial(
                    correlation_id=resume_capability.correlation_id,
                    actor=resume_capability.operator_principal,
                    action="RESUME_DECOMMISSION_VERIFIED_EMPTY",
                    projection_name=resume_capability.projection_name,
                    generation_id=resume_capability.generation_id,
                    reason_code=denial_reason_code or "AUTHORIZATION_DENIED",
                    capability_id=resume_capability.capability_id,
                    decommission_op_id=decommission_op_id,
                )
            raise

        log_event(
            _LOGGER,
            logging.INFO,
            "memory.projection.decommissioned",
            f"Committed VERIFIED_EMPTY decommission for ({op.projection_name}, gen={op.generation_id})",
            module="MOD-10",
            correlation_id=op.correlation_id,
            metadata={
                "decommission_op_id": str(op.decommission_op_id),
                "projection_name": op.projection_name,
                "generation_id": op.generation_id,
                "transitioned_receipt_count": int(transitioned_count),
            },
        )
        return ProjectionDecommissionResult(
            projection_name=op.projection_name,
            generation_id=op.generation_id,
            scope="SINGLE_GENERATION",
            decommission_proof="VERIFIED_EMPTY",
            decommission_op_id=op.decommission_op_id,
            capability_id=op.capability_id,
            audit_event_id=audit_event_id,
            audit_created_at=audit_ts,
            transitioned_receipt_count=int(transitioned_count),
        )

    def _load_committed_result(
        self,
        op: ProjectionDecommissionOpRecord,
        *,
        conn: psycopg.Connection[dict[str, Any]] | None = None,
    ) -> ProjectionDecommissionResult:
        def _query(c: psycopg.Connection[dict[str, Any]]) -> dict[str, Any] | None:
            return c.execute(
                """
                SELECT audit_event_id, created_at, details
                FROM orbi_app.audit_events
                WHERE event_type = 'memory.projection.decommissioned'
                  AND outcome = 'SUCCESS'
                  AND details ->> 'decommission_op_id' = %s
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (str(op.decommission_op_id),),
            ).fetchone()

        if conn is not None:
            arow = _query(conn)
        else:
            with self._pools.memory_connection() as own_conn:
                arow = _query(own_conn)
        assert arow is not None
        dmap = arow["details"] if isinstance(arow["details"], Mapping) else {}
        return ProjectionDecommissionResult(
            projection_name=op.projection_name,
            generation_id=op.generation_id,
            scope="SINGLE_GENERATION",
            decommission_proof="VERIFIED_EMPTY",
            decommission_op_id=op.decommission_op_id,
            capability_id=op.capability_id,
            audit_event_id=arow["audit_event_id"],
            audit_created_at=arow["created_at"],
            transitioned_receipt_count=int(dmap.get("transitioned_receipt_count") or 0),
        )

    # ------------------------------------------------------------------
    # Break-Glass Decommissioning (Single-Gen & G.2 Entire-Projection)
    # ------------------------------------------------------------------

    def decommission_generation_break_glass(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        projection_name: str,
        generation_id: int,
        reason: str,
    ) -> ProjectionDecommissionResult:
        """Single-generation ``OPERATOR_ATTESTED_DESTROYED`` break-glass (NEVER clears NULL-gen rows)."""
        if not isinstance(generation_id, int) or isinstance(generation_id, bool) or generation_id < 1:
            raise ValueError("generation_id must be a positive integer")
        validated_reason = validate_and_sanitize_operator_reason(reason)
        pname = self._verify_capability_pre_tx(
            capability,
            expected_action="DECOMMISSION_BREAK_GLASS_GENERATION",
            expected_projection_name=projection_name,
            expected_generation_id=generation_id,
            expected_op_id=None,
        )
        return self._execute_break_glass_tx(
            capability=capability,
            projection_name=pname,
            generation_id=generation_id,
            entire_projection=False,
            reason=validated_reason,
        )

    def decommission_entire_projection_break_glass(
        self,
        capability: GlobalProjectionOperatorCapability,
        *,
        projection_name: str,
        reason: str,
    ) -> ProjectionDecommissionResult:
        """Projection-wide ``ENTIRE_PROJECTION_DESTROYED`` break-glass (G.2: inventories & resolves NULL-gen blockers)."""
        validated_reason = validate_and_sanitize_operator_reason(reason)
        pname = self._verify_capability_pre_tx(
            capability,
            expected_action="DECOMMISSION_BREAK_GLASS_ENTIRE_PROJECTION",
            expected_projection_name=projection_name,
            expected_generation_id=None,
            expected_op_id=None,
        )
        return self._execute_break_glass_tx(
            capability=capability,
            projection_name=pname,
            generation_id=None,
            entire_projection=True,
            reason=validated_reason,
        )

    def _execute_break_glass_tx(
        self,
        *,
        capability: GlobalProjectionOperatorCapability,
        projection_name: str,
        generation_id: int | None,
        entire_projection: bool,
        reason: str,
    ) -> ProjectionDecommissionResult:
        """Single atomic break-glass TX: ``L3.5 EXCLUSIVE -> L4 -> L4.5 -> L5 -> L6 ASC -> L7 ASC -> L8``."""
        if self._on_before_l35_lock is not None:
            self._on_before_l35_lock()

        quiescing_active_ids: list[UUID] = []
        denial_reason_code: str | None = None
        try:
            with self._pools.memory_connection() as conn:
                conn.execute(
                    "SELECT pg_advisory_xact_lock(%s, %s)",
                    (_PROJECTION_REGISTRY_ADVISORY_LOCK_CLASSID, _PROJECTION_REGISTRY_ADVISORY_LOCK_OBJID),
                )
                if not self._require_pg_active_platform_operator(
                    conn, user_id=capability.operator_user_id
                ):
                    denial_reason_code = "PG_PLATFORM_OPERATOR_DENIED"
                    raise MemoryAuthorizationError(
                        f"User {capability.operator_user_id} is not an active PostgreSQL platform operator"
                    )

                target_row = conn.execute(
                    """
                    SELECT projection_name, status, active_generation_id, serving_generation_id,
                           decommissioned_at, decommission_proof, last_verified_at, created_at, updated_at
                    FROM orbi_memory.memory_projection_targets
                    WHERE projection_name = %s
                    FOR UPDATE
                    """,
                    (projection_name,),
                ).fetchone()
                if target_row is None and not entire_projection:
                    raise MemoryNotFoundError(f"Unknown projection target: {projection_name!r}")

                # Lock any open verified-empty decommission ops (L4.5) so we can supersede them atomically.
                if entire_projection:
                    active_ops = conn.execute(
                        """
                        SELECT decommission_op_id
                        FROM orbi_memory.memory_projection_decommission_ops
                        WHERE projection_name = %s
                          AND status = ANY(%s)
                        ORDER BY decommission_op_id ASC
                        FOR UPDATE
                        """,
                        (projection_name, list(_INCOMPLETE_OP_STATUSES)),
                    ).fetchall()
                else:
                    assert generation_id is not None
                    active_ops = conn.execute(
                        """
                        SELECT decommission_op_id
                        FROM orbi_memory.memory_projection_decommission_ops
                        WHERE projection_name = %s
                          AND generation_id = %s
                          AND status = ANY(%s)
                        ORDER BY decommission_op_id ASC
                        FOR UPDATE
                        """,
                        (projection_name, generation_id, list(_INCOMPLETE_OP_STATUSES)),
                    ).fetchall()
                superseded_op_ids = tuple(r["decommission_op_id"] for r in active_ops)

                # L5: Validate target status & zero active builds.
                if target_row is not None:
                    active_gen = int(target_row["active_generation_id"] or 0)
                    serving_gen = target_row.get("serving_generation_id")
                    if entire_projection:
                        if str(target_row["status"]) not in ("DRAINING", "DISABLED"):
                            raise MemoryProjectionDecommissionError(
                                "Target must be DRAINING or DISABLED before ENTIRE_PROJECTION_DESTROYED break-glass",
                                code="TARGET_MUST_BE_DRAINING_OR_DISABLED",
                                retryable=False,
                            )
                        if serving_gen is not None:
                            raise MemoryProjectionDecommissionError(
                                "Cannot destroy projection while serving_generation_id is set",
                                code="TARGET_STILL_SERVING",
                                retryable=False,
                            )
                    else:
                        assert generation_id is not None
                        if generation_id > active_gen:
                            terminal_build = conn.execute(
                                """
                                SELECT 1
                                FROM orbi_memory.memory_projection_builds
                                WHERE projection_name = %s
                                  AND generation_id = %s
                                  AND status IN ('CANCELLED', 'FAILED')
                                LIMIT 1
                                """,
                                (projection_name, generation_id),
                            ).fetchone()
                            if terminal_build is None:
                                raise MemoryProjectionDecommissionError(
                                    "generation_id exceeds target active_generation_id",
                                    code="GENERATION_ABOVE_ACTIVE",
                                    retryable=False,
                                )
                        if serving_gen is not None and int(serving_gen) == generation_id:
                            raise MemoryProjectionDecommissionError(
                                "Cannot decommission generation while it is serving_generation_id",
                                code="GENERATION_CURRENTLY_SERVING",
                                retryable=False,
                            )
                        if generation_id == active_gen:
                            if str(target_row["status"]) not in ("DRAINING", "DISABLED"):
                                raise MemoryProjectionDecommissionError(
                                    "Target must be DRAINING or DISABLED before decommissioning active generation",
                                    code="TARGET_MUST_BE_DRAINING_OR_DISABLED",
                                    retryable=False,
                                )
                            if serving_gen is not None:
                                raise MemoryProjectionDecommissionError(
                                    "Cannot decommission active generation while serving_generation_id is set",
                                    code="TARGET_STILL_SERVING",
                                    retryable=False,
                                )

                if entire_projection or (
                    target_row is not None and generation_id == int(target_row["active_generation_id"] or 0)
                ):
                    active_build = conn.execute(
                        """
                        SELECT 1
                        FROM orbi_memory.memory_projection_builds
                        WHERE projection_name = %s
                          AND status = ANY(%s)
                        LIMIT 1
                        """,
                        (projection_name, list(_IN_PROGRESS_BUILD_STATUSES)),
                    ).fetchone()
                else:
                    active_build = conn.execute(
                        """
                        SELECT 1
                        FROM orbi_memory.memory_projection_builds
                        WHERE projection_name = %s
                          AND generation_id = %s
                          AND status = ANY(%s)
                        LIMIT 1
                        """,
                        (projection_name, generation_id, list(_IN_PROGRESS_BUILD_STATUSES)),
                    ).fetchone()
                if active_build is not None:
                    raise MemoryProjectionDecommissionError(
                        "Cannot execute break-glass decommission while an active build is in progress",
                        code="ACTIVE_BUILD_IN_PROGRESS",
                        retryable=True,
                    )

                # L6: Lock eligible non-terminal deletion receipts ASC.
                if entire_projection:
                    receipt_rows = conn.execute(
                        """
                        SELECT deletion_request_id, generation_id
                        FROM orbi_memory.memory_deletion_target_states
                        WHERE projection_name = %s
                          AND status NOT IN ('VERIFIED_ABSENT', 'DECOMMISSIONED_VERIFIED')
                        ORDER BY deletion_request_id ASC, generation_id ASC
                        FOR UPDATE
                        """,
                        (projection_name,),
                    ).fetchall()
                else:
                    assert generation_id is not None
                    receipt_rows = conn.execute(
                        """
                        SELECT deletion_request_id, generation_id
                        FROM orbi_memory.memory_deletion_target_states
                        WHERE projection_name = %s
                          AND generation_id = %s
                          AND status NOT IN ('VERIFIED_ABSENT', 'DECOMMISSIONED_VERIFIED')
                        ORDER BY deletion_request_id ASC
                        FOR UPDATE
                        """,
                        (projection_name, generation_id),
                    ).fetchall()

                # L7: Lock relevant GRAPH_PROJECTION outbox rows ASC.
                # Single-generation break-glass NEVER touches generation_id IS NULL rows (G.2)!
                if entire_projection:
                    outbox_rows = conn.execute(
                        """
                        SELECT event_id,
                               status,
                               generation_id,
                               (status = 'PROCESSING' AND locked_until IS NOT NULL AND locked_until > clock_timestamp()) AS is_active_lease
                        FROM orbi_memory.memory_sync_outbox
                        WHERE target_consumer = 'GRAPH_PROJECTION'
                          AND target_projection_name = %s
                          AND (
                              status IN ('PENDING', 'PROCESSING')
                              OR (generation_id IS NULL AND status IN ('PENDING', 'PROCESSING', 'DEAD_LETTERED', 'CANCELLED'))
                          )
                        ORDER BY event_id ASC
                        FOR UPDATE
                        """,
                        (projection_name,),
                    ).fetchall()
                else:
                    assert generation_id is not None
                    outbox_rows = conn.execute(
                        """
                        SELECT event_id,
                               status,
                               generation_id,
                               (status = 'PROCESSING' AND locked_until IS NOT NULL AND locked_until > clock_timestamp()) AS is_active_lease
                        FROM orbi_memory.memory_sync_outbox
                        WHERE target_consumer = 'GRAPH_PROJECTION'
                          AND target_projection_name = %s
                          AND generation_id = %s
                          AND status IN ('PENDING', 'PROCESSING')
                        ORDER BY event_id ASC
                        FOR UPDATE
                        """,
                        (projection_name, generation_id),
                    ).fetchall()

                quiescing_active_ids = [
                    r["event_id"] for r in outbox_rows if bool(r["is_active_lease"])
                ]
                if quiescing_active_ids:
                    # Signal cancellation on active leases and commit ONLY the cancellation signal
                    # WITHOUT consuming the operator capability, so caller retries once leases quiesce!
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_sync_outbox
                        SET cancel_requested = TRUE,
                            cancel_requested_at = COALESCE(cancel_requested_at, clock_timestamp()),
                            updated_at = clock_timestamp()
                        WHERE event_id = ANY(%s)
                        """,
                        (quiescing_active_ids,),
                    )
                else:
                    # Zero active leases -> consume capability under dual clock_timestamp() checks!
                    denial_reason_code = "CAPABILITY_REPLAY_OR_EXPIRED"
                    db_now_2 = self._consume_global_capability_with_dual_clock_check(
                        conn, capability=capability
                    )
                    denial_reason_code = None

                    # Cancel PENDING / expired PROCESSING (and for ENTIRE_PROJECTION_DESTROYED,
                    # DEAD_LETTERED NULL-gen rows!) at cancel_ts = db_now_2 BEFORE computing audit_ts.
                    cancellable_ids = [
                        r["event_id"]
                        for r in outbox_rows
                        if str(r["status"]) in ("PENDING", "PROCESSING")
                        or (
                            entire_projection
                            and r["generation_id"] is None
                            and str(r["status"]) == "DEAD_LETTERED"
                        )
                    ]
                    cancelled_count = 0
                    if cancellable_ids:
                        cancelled_count = conn.execute(
                            """
                            UPDATE orbi_memory.memory_sync_outbox
                            SET status = 'CANCELLED',
                                cancel_requested = TRUE,
                                cancel_requested_at = COALESCE(cancel_requested_at, %s),
                                claimed_by_worker_id = NULL,
                                lease_token = NULL,
                                locked_until = NULL,
                                processed_at = COALESCE(processed_at, %s),
                                updated_at = %s
                            WHERE event_id = ANY(%s)
                            """,
                            (db_now_2, db_now_2, db_now_2, cancellable_ids),
                        ).rowcount

                    cleared_null_gen_ids: tuple[UUID, ...] = ()
                    destroyed_through_gen: int | None = None
                    if entire_projection:
                        cleared_null_gen_ids = tuple(
                            sorted(
                                {r["event_id"] for r in outbox_rows if r["generation_id"] is None},
                                key=str,
                            )
                        )
                        max_gen_row = conn.execute(
                            """
                            SELECT GREATEST(
                                COALESCE((SELECT active_generation_id FROM orbi_memory.memory_projection_targets WHERE projection_name = %s), 0),
                                COALESCE((SELECT MAX(generation_id) FROM orbi_memory.memory_projection_builds WHERE projection_name = %s), 0),
                                COALESCE((SELECT MAX(generation_id) FROM orbi_memory.memory_deletion_target_states WHERE projection_name = %s), 0),
                                COALESCE((
                                    SELECT MAX(generation_id)
                                    FROM orbi_memory.memory_sync_outbox
                                    WHERE target_consumer = 'GRAPH_PROJECTION'
                                      AND target_projection_name = %s
                                      AND generation_id IS NOT NULL
                                ), 0)
                            ) AS max_gen
                            """,
                            (projection_name, projection_name, projection_name, projection_name),
                        ).fetchone()
                        destroyed_through_gen = int(max_gen_row["max_gen"]) if max_gen_row else 0
                        audit_gen_rows = conn.execute(
                            """
                            SELECT details
                            FROM orbi_app.audit_events
                            WHERE event_type LIKE 'memory.projection.%%'
                              AND btrim(COALESCE(details ->> 'projection_name', ''), E' \\t\\n\\r\\f' || chr(11)) = %s
                            """,
                            (projection_name,),
                        ).fetchall()
                        for agrow in audit_gen_rows:
                            dmap = agrow["details"] if isinstance(agrow["details"], Mapping) else {}
                            for key in ("generation_id", "destroyed_through_generation_id"):
                                if key in dmap:
                                    parsed_g, err_g = _parse_audit_generation_id(
                                        dmap.get(key), allow_zero=True
                                    )
                                    if err_g is None and parsed_g is not None and parsed_g > destroyed_through_gen:
                                        destroyed_through_gen = parsed_g

                    audit_ts = self._compute_strict_post_evidence_audit_ts(
                        conn,
                        projection_name=projection_name,
                        generation_id=None if entire_projection else generation_id,
                        target_row=target_row,
                        extra_timestamps=(db_now_2,),
                    )

                    # Supersede any open verified-empty decommission ops atomically.
                    if superseded_op_ids:
                        conn.execute(
                            """
                            UPDATE orbi_memory.memory_projection_decommission_ops
                            SET status = 'SUPERSEDED_BY_BREAK_GLASS',
                                last_error = %s,
                                updated_at = %s
                            WHERE decommission_op_id = ANY(%s)
                            """,
                            (
                                sanitize_projection_diagnostic_text(
                                    f"Superseded by break-glass capability {capability.capability_id}"
                                ),
                                audit_ts,
                                list(superseded_op_ids),
                            ),
                        )

                    # Update target row if present and entire_projection or G == active_generation_id.
                    if target_row is not None and (
                        entire_projection or generation_id == int(target_row["active_generation_id"] or 0)
                    ):
                        conn.execute(
                            """
                            UPDATE orbi_memory.memory_projection_targets
                            SET status = 'DISABLED',
                                serving_generation_id = NULL,
                                decommissioned_at = %s,
                                decommission_proof = 'OPERATOR_ATTESTED_DESTROYED',
                                decommission_reason = %s,
                                updated_at = %s
                            WHERE projection_name = %s
                            """,
                            (audit_ts, reason, audit_ts, projection_name),
                        )

                    # Transition non-terminal receipts -> DECOMMISSIONED_VERIFIED (preserving VERIFIED_ABSENT!).
                    transitioned_count = 0
                    if receipt_rows:
                        if entire_projection:
                            req_ids = list({r["deletion_request_id"] for r in receipt_rows})
                            transitioned_count = conn.execute(
                                """
                                UPDATE orbi_memory.memory_deletion_target_states
                                SET status = 'DECOMMISSIONED_VERIFIED',
                                    last_error = NULL,
                                    updated_at = %s
                                WHERE projection_name = %s
                                  AND deletion_request_id = ANY(%s)
                                  AND status NOT IN ('VERIFIED_ABSENT', 'DECOMMISSIONED_VERIFIED')
                                """,
                                (audit_ts, projection_name, req_ids),
                            ).rowcount
                        else:
                            assert generation_id is not None
                            req_ids = [r["deletion_request_id"] for r in receipt_rows]
                            transitioned_count = conn.execute(
                                """
                                UPDATE orbi_memory.memory_deletion_target_states
                                SET status = 'DECOMMISSIONED_VERIFIED',
                                    last_error = NULL,
                                    updated_at = %s
                                WHERE projection_name = %s
                                  AND generation_id = %s
                                  AND deletion_request_id = ANY(%s)
                                  AND status NOT IN ('VERIFIED_ABSENT', 'DECOMMISSIONED_VERIFIED')
                                """,
                                (audit_ts, projection_name, generation_id, req_ids),
                            ).rowcount

                    # Immutable MOD-15 audit proof at exact post-evidence audit_ts!
                    if entire_projection:
                        audit_details: dict[str, Any] = {
                            "projection_name": projection_name,
                            "scope": "ENTIRE_PROJECTION_DESTROYED",
                            "decommission_proof": "OPERATOR_ATTESTED_DESTROYED",
                            "destroyed_through_generation_id": str(destroyed_through_gen or 0),
                            "cleared_null_gen_event_ids": [str(eid) for eid in cleared_null_gen_ids],
                            "reason": reason,
                            "capability_id": str(capability.capability_id),
                            "transitioned_receipt_count": int(transitioned_count),
                            "cancelled_outbox_count": int(cancelled_count),
                            "superseded_op_ids": [str(oid) for oid in superseded_op_ids],
                        }
                        if target_row is not None and target_row.get("created_at") is not None:
                            audit_details["target_created_at"] = target_row["created_at"].isoformat()
                        event_type = "memory.projection.decommissioned_entire_projection_break_glass"
                        scope_label = "ENTIRE_PROJECTION_DESTROYED"
                    else:
                        assert generation_id is not None
                        build_id_snap = self._lookup_unique_build_id(
                            conn, projection_name=projection_name, generation_id=generation_id
                        )
                        audit_details = {
                            "projection_name": projection_name,
                            "generation_id": str(generation_id),
                            "scope": "SINGLE_GENERATION",
                            "decommission_proof": "OPERATOR_ATTESTED_DESTROYED",
                            "reason": reason,
                            "capability_id": str(capability.capability_id),
                            "transitioned_receipt_count": int(transitioned_count),
                            "cancelled_outbox_count": int(cancelled_count),
                            "superseded_op_ids": [str(oid) for oid in superseded_op_ids],
                        }
                        if target_row is not None and target_row.get("created_at") is not None:
                            audit_details["target_created_at"] = target_row["created_at"].isoformat()
                        if build_id_snap is not None:
                            audit_details["build_id"] = str(build_id_snap)
                        event_type = "memory.projection.decommissioned_break_glass"
                        scope_label = "SINGLE_GENERATION"

                    audit_event_id = self._audit_service.record_event(
                        correlation_id=capability.correlation_id,
                        tenant_id=None,
                        event_type=event_type,
                        actor=capability.operator_principal,
                        outcome=AuditOutcome.SUCCESS,
                        details=audit_details,
                        conn=conn,
                        created_at=audit_ts,
                    )

                    return ProjectionDecommissionResult(
                        projection_name=projection_name,
                        generation_id=generation_id,
                        scope=scope_label,
                        decommission_proof="OPERATOR_ATTESTED_DESTROYED",
                        decommission_op_id=None,
                        capability_id=capability.capability_id,
                        audit_event_id=audit_event_id,
                        audit_created_at=audit_ts,
                        transitioned_receipt_count=int(transitioned_count),
                        cancelled_outbox_count=int(cancelled_count),
                        cleared_null_gen_event_ids=cleared_null_gen_ids,
                        superseded_op_ids=superseded_op_ids,
                        destroyed_through_generation_id=destroyed_through_gen,
                    )
        except MemoryAuthorizationError:
            self._audit_denial(
                correlation_id=capability.correlation_id,
                actor=capability.operator_principal,
                action=capability.allowed_action,
                projection_name=projection_name,
                generation_id=generation_id,
                reason_code=denial_reason_code or "AUTHORIZATION_DENIED",
                capability_id=capability.capability_id,
            )
            raise

        # Committed cancellation signal on active leases -> raise retryable error outside TX!
        raise MemoryProjectionDecommissionError(
            f"Break-glass decommission deferred while {len(quiescing_active_ids)} active "
            f"GRAPH_PROJECTION lease(s) quiesce (cancel_requested=TRUE set)",
            code="ACTIVE_LEASES_QUIESCING",
            retryable=True,
        )
