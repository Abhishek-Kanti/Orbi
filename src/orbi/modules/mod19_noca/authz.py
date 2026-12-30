"""MOD-19: Single-use HKDF-SHA256 authorization grants, existing MOD-09 OpenFGA mapping, and crash-honest audit lifecycle.

Implements v7.2 §8.1–§8.2 (B-4):
- Maps every NOCA action onto unmodified ``MOD-09`` ``model.fga`` relations
  (``tenant#admin``, ``tenant#member``, ``instance#operator``, ``instance#member_user``)
  combined with live PostgreSQL user/membership/ownership validation.
- Derives action- and key-id-isolated 32-byte HMAC-SHA256 keys via RFC 5869 HKDF-SHA256
  with zero external crypto dependencies and seamless dual-key rotation.
- Enforces the crash-honest 5-event grant audit lifecycle:
  1. ``noca.authz.grant_authorized`` (committed synchronously BEFORE signing)
  2. ``noca.authz.grant_signed`` (committed synchronously AFTER signing, BEFORE return)
  3. ``noca.authz.grant_signing_failed`` (best-effort on post-sign audit failure; signed grant discarded)
  4. ``noca.authz.grant_consumed`` (same-connection atomic audit inside domain TX)
  5. ``noca.authz.grant_rejected`` (independent connection/TX surviving domain rollback)
- Never logs or audits ``signature_hmac``, master/derived key material, or prompt plaintext.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import StrEnum
import hashlib
import hmac
import json
import logging
from typing import Any, Protocol
from uuid import UUID, uuid4

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz.service import CheckResult, format_ref
from orbi.modules.mod15_audit import AuditOutcome
from orbi.modules.mod19_noca.errors import NocaGrantValidationError

logger = logging.getLogger(__name__)

MAX_GRANT_TTL_SECONDS = 300
MIN_GRANT_TTL_SECONDS = 5
MAX_GRANT_FUTURE_SKEW_SECONDS = 5.0
MIN_MASTER_SECRET_LENGTH = 16


class NocaGrantAction(StrEnum):
    """Grant actions matching ``ck_noca_consumed_grants_action`` (Migrations 0023 & 0024)."""

    TARGET_REGISTER = "noca.target.register"
    SANDBOX_REGISTER = "noca.sandbox.register"
    EXECUTION_REQUEST = "noca.execution.request"
    EXECUTION_PAUSE = "noca.execution.pause"
    EXECUTION_STOP = "noca.execution.stop"
    EXECUTION_SCRUB_QUERY = "noca.execution.scrub_query"
    EXECUTION_RECONCILE_OBSERVE = "noca.execution.reconcile_observe"
    EXECUTION_RECONCILE_RESUME = "noca.execution.reconcile_resume"
    EXECUTION_READ_LIVE = "noca.execution.read_live"
    HIL_RESPOND = "noca.hil.respond"
    EXECUTION_FORCE_CLOSE_DESTROYED = "noca.execution.force_close_destroyed"


ADMIN_GRANT_ACTIONS: frozenset[NocaGrantAction] = frozenset(
    {
        NocaGrantAction.TARGET_REGISTER,
        NocaGrantAction.SANDBOX_REGISTER,
        NocaGrantAction.EXECUTION_FORCE_CLOSE_DESTROYED,
    }
)

OWNER_MEMBER_GRANT_ACTIONS: frozenset[NocaGrantAction] = frozenset(
    {
        NocaGrantAction.EXECUTION_REQUEST,
        NocaGrantAction.EXECUTION_PAUSE,
        NocaGrantAction.EXECUTION_READ_LIVE,
        NocaGrantAction.HIL_RESPOND,
        NocaGrantAction.EXECUTION_SCRUB_QUERY,
    }
)

OPERATOR_OR_OWNER_GRANT_ACTIONS: frozenset[NocaGrantAction] = frozenset(
    {
        NocaGrantAction.EXECUTION_STOP,
        NocaGrantAction.EXECUTION_RECONCILE_OBSERVE,
        NocaGrantAction.EXECUTION_RECONCILE_RESUME,
    }
)


@dataclass(frozen=True, slots=True)
class NocaCallerContext:
    """Caller identity context passed to MOD-19 services.

    ``_issued_by_factory`` is strictly ergonomics; every service call MUST revalidate
    live PostgreSQL membership/ownership and fail-closed OpenFGA checks (v7.2 §8.2).
    """

    tenant_id: UUID
    user_id: UUID
    instance_id: str | UUID = "default"
    correlation_id: UUID = field(default_factory=uuid4)
    _issued_by_factory: bool = False

    @property
    def actor_ref(self) -> str:
        return f"user:{self.user_id}"


@dataclass(frozen=True, slots=True)
class NocaPrincipalMembership:
    """Live PostgreSQL principal status and tenant membership snapshot."""

    user_id: UUID
    tenant_id: UUID
    user_active: bool
    membership_role: str | None  # e.g. 'OWNER', 'MEMBER', or None if not a member

    @property
    def is_member(self) -> bool:
        return self.user_active and bool(self.membership_role)

    @property
    def is_tenant_owner(self) -> bool:
        return self.user_active and self.membership_role == "OWNER"


@dataclass(frozen=True, slots=True)
class NocaAuthorizationGrant:
    """Signed single-use authorization grant bound to exact action, resource, and request fingerprint.

    ``signature_hmac`` is excluded from ``repr`` and ``to_audit_metadata()`` so secret
    authenticator material is never leaked into operational logs or MOD-15 audit events.
    """

    grant_id: UUID
    tenant_id: UUID
    user_id: UUID
    action: NocaGrantAction
    resource_id: UUID
    request_fingerprint: str
    idempotency_key: str | None
    key_id: str
    issued_at: datetime
    expires_at: datetime
    signature_hmac: str = field(repr=False)

    def to_audit_metadata(self) -> dict[str, Any]:
        """Return safe non-secret grant metadata suitable for MOD-15 audit payloads."""
        return {
            "grant_id": str(self.grant_id),
            "tenant_id": str(self.tenant_id),
            "user_id": str(self.user_id),
            "action": self.action.value,
            "resource_id": str(self.resource_id),
            "request_fingerprint": self.request_fingerprint,
            "idempotency_key": self.idempotency_key,
            "key_id": self.key_id,
            "issued_at": self.issued_at.isoformat(),
            "expires_at": self.expires_at.isoformat(),
        }


class NocaIdentityLookupPort(Protocol):
    """Live PostgreSQL lookup for active user status and tenant membership role."""

    def get_membership(self, *, tenant_id: UUID, user_id: UUID) -> NocaPrincipalMembership: ...


class OpenFGACheckPort(Protocol):
    """Minimal protocol satisfied by unmodified MOD-09 ``AuthorizationService``."""

    def check(
        self,
        *,
        user: str,
        relation: str,
        obj: str,
        correlation_id: UUID | None = None,
    ) -> CheckResult: ...


class AuditRecorderPort(Protocol):
    """Minimal protocol satisfied by unmodified MOD-15 ``AuditService``."""

    def record_event(
        self,
        *,
        correlation_id: UUID,
        event_type: str,
        actor: str,
        outcome: AuditOutcome | str = AuditOutcome.INFO,
        tenant_id: UUID | None = None,
        task_id: UUID | None = None,
        interaction_id: UUID | None = None,
        details: Mapping[str, Any] | None = None,
        conn: Any | None = None,
        created_at: datetime | None = None,
    ) -> UUID: ...


class PostgresNocaIdentityLookup:
    """Live PostgreSQL principal and tenant-membership lookup using clean read-only TX hygiene."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def get_membership(self, *, tenant_id: UUID, user_id: UUID) -> NocaPrincipalMembership:
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    """
                    SELECT
                        u.status AS user_status,
                        tm.role AS membership_role
                    FROM orbi_app.users AS u
                    LEFT JOIN orbi_app.tenant_memberships AS tm
                        ON tm.user_id = u.user_id
                       AND tm.tenant_id = %(tenant_id)s
                    WHERE u.user_id = %(user_id)s
                    """,
                    {"tenant_id": tenant_id, "user_id": user_id},
                ).fetchone()
        if row is None:
            return NocaPrincipalMembership(
                user_id=user_id,
                tenant_id=tenant_id,
                user_active=False,
                membership_role=None,
            )
        user_status = str(row["user_status"] or "").upper()
        role = str(row["membership_role"]).upper() if row["membership_role"] is not None else None
        return NocaPrincipalMembership(
            user_id=user_id,
            tenant_id=tenant_id,
            user_active=(user_status == "ACTIVE"),
            membership_role=role,
        )


def compute_noca_request_fingerprint(
    action: NocaGrantAction | str,
    payload: Mapping[str, Any],
) -> str:
    """Compute a deterministic domain-separated SHA-256 fingerprint for a NOCA request."""
    action_str = action.value if isinstance(action, NocaGrantAction) else str(action).strip()
    if not action_str:
        raise ValueError("action must not be blank")
    canonical = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        default=str,
    )
    material = f"orbi.noca.p2.req.v1\n{action_str}\n{canonical}".encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def derive_grant_signing_key(
    master_secret: str,
    *,
    key_id: str,
    action: NocaGrantAction | str,
) -> bytes:
    """Derive a 32-byte action- and key-id-bound HMAC key via RFC 5869 HKDF-SHA256."""
    secret_clean = master_secret.strip()
    if len(secret_clean) < MIN_MASTER_SECRET_LENGTH:
        raise ValueError(
            f"master_secret must be at least {MIN_MASTER_SECRET_LENGTH} non-whitespace characters"
        )
    kid_clean = key_id.strip()
    if not kid_clean:
        raise ValueError("key_id must not be blank")
    action_str = action.value if isinstance(action, NocaGrantAction) else str(action).strip()
    if not action_str:
        raise ValueError("action must not be blank")

    # RFC 5869 HKDF-Extract(salt, IKM) -> PRK
    salt = f"orbi.noca.grant.hkdf.v1:{kid_clean}".encode("utf-8")
    prk = hmac.new(salt, secret_clean.encode("utf-8"), hashlib.sha256).digest()
    # RFC 5869 HKDF-Expand(PRK, info, L=32) -> T(1)
    info = f"orbi.noca.grant.hmac.v1:{action_str}".encode("utf-8")
    return hmac.new(prk, info + b"\x01", hashlib.sha256).digest()


def _canonical_grant_signing_bytes(
    *,
    grant_id: UUID,
    tenant_id: UUID,
    user_id: UUID,
    action: NocaGrantAction,
    resource_id: UUID,
    request_fingerprint: str,
    idempotency_key: str | None,
    key_id: str,
    issued_at: datetime,
    expires_at: datetime,
) -> bytes:
    issued_utc = issued_at.astimezone(timezone.utc).isoformat()
    expires_utc = expires_at.astimezone(timezone.utc).isoformat()
    fields = (
        "orbi.noca.grant.sig.v1",
        str(grant_id),
        str(tenant_id),
        str(user_id),
        action.value,
        str(resource_id),
        request_fingerprint,
        idempotency_key or "",
        key_id,
        issued_utc,
        expires_utc,
    )
    return "\n".join(fields).encode("utf-8")


class NocaGrantKeyring:
    """HKDF-SHA256 signing and dual-key-rotation verifier for MOD-19 authorization grants."""

    def __init__(
        self,
        *,
        active_key_id: str,
        active_master_secret: str,
        previous_key_id: str | None = None,
        previous_master_secret: str | None = None,
        default_ttl_seconds: int = 60,
    ) -> None:
        active_kid = active_key_id.strip()
        active_sec = active_master_secret.strip()
        if not active_kid:
            raise ValueError("active_key_id must not be blank")
        if len(active_sec) < MIN_MASTER_SECRET_LENGTH:
            raise ValueError(
                f"active_master_secret must be at least {MIN_MASTER_SECRET_LENGTH} non-whitespace characters"
            )
        if not (MIN_GRANT_TTL_SECONDS <= default_ttl_seconds <= MAX_GRANT_TTL_SECONDS):
            raise ValueError(
                f"default_ttl_seconds must be within [{MIN_GRANT_TTL_SECONDS}, {MAX_GRANT_TTL_SECONDS}]"
            )

        prev_kid = previous_key_id.strip() if previous_key_id is not None else ""
        prev_sec = previous_master_secret.strip() if previous_master_secret is not None else ""
        if bool(prev_kid) != bool(prev_sec):
            raise ValueError("previous_key_id and previous_master_secret must both be set together")
        if prev_kid:
            if prev_kid == active_kid:
                raise ValueError("previous_key_id must differ from active_key_id")
            if len(prev_sec) < MIN_MASTER_SECRET_LENGTH:
                raise ValueError(
                    f"previous_master_secret must be at least {MIN_MASTER_SECRET_LENGTH} non-whitespace characters"
                )

        self._active_key_id = active_kid
        self._keys: dict[str, str] = {active_kid: active_sec}
        if prev_kid:
            self._keys[prev_kid] = prev_sec
        self._default_ttl_seconds = default_ttl_seconds

    @classmethod
    def from_settings(cls, settings: OrbiSettings) -> NocaGrantKeyring:
        if settings.noca_grant_hmac_master_secret is None:
            raise NocaGrantValidationError(
                "noca_grant_hmac_master_secret is required to sign or verify MOD-19 grants",
                code="grant_keyring_unconfigured",
            )
        return cls(
            active_key_id=settings.noca_grant_active_key_id,
            active_master_secret=settings.noca_grant_hmac_master_secret.get_secret_value(),
            previous_key_id=settings.noca_grant_previous_key_id,
            previous_master_secret=(
                settings.noca_grant_previous_hmac_master_secret.get_secret_value()
                if settings.noca_grant_previous_hmac_master_secret is not None
                else None
            ),
            default_ttl_seconds=settings.noca_grant_ttl_seconds,
        )

    @property
    def active_key_id(self) -> str:
        return self._active_key_id

    @property
    def known_key_ids(self) -> frozenset[str]:
        return frozenset(self._keys.keys())

    @property
    def default_ttl_seconds(self) -> int:
        return self._default_ttl_seconds

    def sign_grant(
        self,
        *,
        grant_id: UUID,
        tenant_id: UUID,
        user_id: UUID,
        action: NocaGrantAction,
        resource_id: UUID,
        request_fingerprint: str,
        idempotency_key: str | None = None,
        issued_at: datetime | None = None,
        ttl_seconds: int | None = None,
    ) -> NocaAuthorizationGrant:
        if not request_fingerprint or not request_fingerprint.strip():
            raise ValueError("request_fingerprint must not be blank")
        if idempotency_key is not None and not idempotency_key.strip():
            raise ValueError("idempotency_key must be None or non-blank")

        ttl = self._default_ttl_seconds if ttl_seconds is None else ttl_seconds
        if isinstance(ttl, bool) or not isinstance(ttl, int) or not (1 <= ttl <= MAX_GRANT_TTL_SECONDS):
            raise ValueError(f"ttl_seconds must be an integer within [1, {MAX_GRANT_TTL_SECONDS}]")

        now = issued_at.astimezone(timezone.utc) if issued_at is not None else datetime.now(timezone.utc)
        expires = now + timedelta(seconds=ttl)
        key_id = self._active_key_id
        derived = derive_grant_signing_key(self._keys[key_id], key_id=key_id, action=action)
        msg = _canonical_grant_signing_bytes(
            grant_id=grant_id,
            tenant_id=tenant_id,
            user_id=user_id,
            action=action,
            resource_id=resource_id,
            request_fingerprint=request_fingerprint,
            idempotency_key=idempotency_key,
            key_id=key_id,
            issued_at=now,
            expires_at=expires,
        )
        sig = hmac.new(derived, msg, hashlib.sha256).hexdigest()
        return NocaAuthorizationGrant(
            grant_id=grant_id,
            tenant_id=tenant_id,
            user_id=user_id,
            action=action,
            resource_id=resource_id,
            request_fingerprint=request_fingerprint,
            idempotency_key=idempotency_key,
            key_id=key_id,
            issued_at=now,
            expires_at=expires,
            signature_hmac=sig,
        )

    def verify_grant(
        self,
        grant: NocaAuthorizationGrant,
        *,
        expected_tenant_id: UUID,
        expected_user_id: UUID,
        expected_action: NocaGrantAction,
        expected_resource_id: UUID,
        expected_request_fingerprint: str,
        expected_idempotency_key: str | None = None,
        now: datetime | None = None,
    ) -> None:
        """Fail-closed cryptographic, binding, and time-window verification of a grant."""
        current_utc = (
            now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc)
        )
        if grant.issued_at.tzinfo is None or grant.expires_at.tzinfo is None:
            raise NocaGrantValidationError("Grant timestamps must be timezone-aware UTC")

        window_seconds = (grant.expires_at - grant.issued_at).total_seconds()
        if window_seconds <= 0.0 or window_seconds > MAX_GRANT_TTL_SECONDS:
            raise NocaGrantValidationError(
                f"Grant validity window out of bounds (must be in (0, {MAX_GRANT_TTL_SECONDS}]s)",
                code="grant_invalid_window",
            )
        if (grant.issued_at.astimezone(timezone.utc) - current_utc).total_seconds() > MAX_GRANT_FUTURE_SKEW_SECONDS:
            raise NocaGrantValidationError(
                "Grant issued_at exceeds permitted future clock skew",
                code="grant_future_issued",
            )
        if current_utc >= grant.expires_at.astimezone(timezone.utc):
            raise NocaGrantValidationError(
                "Grant has expired",
                code="grant_expired",
            )

        if grant.tenant_id != expected_tenant_id:
            raise NocaGrantValidationError("Grant tenant_id mismatch", code="grant_scope_mismatch")
        if grant.user_id != expected_user_id:
            raise NocaGrantValidationError("Grant user_id mismatch", code="grant_scope_mismatch")
        if grant.action != expected_action:
            raise NocaGrantValidationError("Grant action mismatch", code="grant_scope_mismatch")
        if grant.resource_id != expected_resource_id:
            raise NocaGrantValidationError("Grant resource_id mismatch", code="grant_scope_mismatch")
        if not hmac.compare_digest(grant.request_fingerprint, expected_request_fingerprint):
            raise NocaGrantValidationError(
                "Grant request_fingerprint mismatch",
                code="grant_fingerprint_mismatch",
            )
        if grant.idempotency_key != expected_idempotency_key:
            raise NocaGrantValidationError(
                "Grant idempotency_key mismatch",
                code="grant_idempotency_mismatch",
            )

        master = self._keys.get(grant.key_id)
        if master is None:
            raise NocaGrantValidationError(
                f"Unknown grant signing key_id={grant.key_id!r}",
                code="grant_unknown_key_id",
            )

        derived = derive_grant_signing_key(master, key_id=grant.key_id, action=grant.action)
        msg = _canonical_grant_signing_bytes(
            grant_id=grant.grant_id,
            tenant_id=grant.tenant_id,
            user_id=grant.user_id,
            action=grant.action,
            resource_id=grant.resource_id,
            request_fingerprint=grant.request_fingerprint,
            idempotency_key=grant.idempotency_key,
            key_id=grant.key_id,
            issued_at=grant.issued_at,
            expires_at=grant.expires_at,
        )
        expected_sig = hmac.new(derived, msg, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(grant.signature_hmac, expected_sig):
            raise NocaGrantValidationError(
                "Grant HMAC signature verification failed",
                code="grant_signature_invalid",
            )


class NocaAuthorizer:
    """Enforces live PG + unmodified MOD-09 OpenFGA checks and crash-honest 5-event grant issuance."""

    def __init__(
        self,
        *,
        identity_lookup: NocaIdentityLookupPort,
        authz_service: OpenFGACheckPort,
        keyring: NocaGrantKeyring | None = None,
        audit_service: AuditRecorderPort | None = None,
    ) -> None:
        self._identity_lookup = identity_lookup
        self._authz_service = authz_service
        self._keyring = keyring
        self._audit_service = audit_service

    def _require_keyring(self) -> NocaGrantKeyring:
        if self._keyring is None:
            raise NocaGrantValidationError(
                "noca_grant_hmac_master_secret is required to issue or verify MOD-19 grants",
                code="grant_keyring_unconfigured",
            )
        return self._keyring

    def _fga_check(
        self,
        *,
        ctx: NocaCallerContext,
        relation: str,
        entity_type: str,
        entity_id: str | UUID,
    ) -> bool:
        """Fail-closed wrapper around unmodified MOD-09 ``AuthorizationService.check``."""
        try:
            user_ref = format_ref("user", ctx.user_id)
            obj_ref = format_ref(entity_type, entity_id)
            result = self._authz_service.check(
                user=user_ref,
                relation=relation,
                obj=obj_ref,
                correlation_id=ctx.correlation_id,
            )
            return bool(result.allowed and not result.failed_closed)
        except Exception as exc:
            logger.warning(
                "noca.authz.openfga_failed_closed",
                extra={
                    "relation": relation,
                    "entity_type": entity_type,
                    "error_type": type(exc).__name__,
                },
            )
            return False

    def _emit_independent_audit(
        self,
        *,
        ctx: NocaCallerContext,
        event_type: str,
        outcome: AuditOutcome,
        details: Mapping[str, Any],
    ) -> None:
        if self._audit_service is None:
            return
        self._audit_service.record_event(
            correlation_id=ctx.correlation_id,
            event_type=event_type,
            actor=ctx.actor_ref,
            outcome=outcome,
            tenant_id=ctx.tenant_id,
            details=dict(details),
            conn=None,
        )

    def _emit_rejection_audit_best_effort(
        self,
        *,
        ctx: NocaCallerContext,
        action: str,
        resource_id: UUID | None,
        reason_code: str,
        grant: NocaAuthorizationGrant | None = None,
    ) -> None:
        details: dict[str, Any] = {
            "action": action,
            "resource_id": str(resource_id) if resource_id is not None else None,
            "reason_code": reason_code,
        }
        if grant is not None:
            details["grant"] = grant.to_audit_metadata()
        try:
            self._emit_independent_audit(
                ctx=ctx,
                event_type="noca.authz.grant_rejected",
                outcome=AuditOutcome.DENIED,
                details=details,
            )
        except Exception:
            logger.exception("noca.authz.grant_rejected_audit_failed")

    def authorize_plane1_read(
        self,
        ctx: NocaCallerContext,
        *,
        resource_tenant_id: UUID | None = None,
        resource_owner_user_id: UUID | None = None,
    ) -> NocaPrincipalMembership:
        """Authorize a Plane 1 read-only query (zero grants issued or consumed, v7.2 §8.1)."""
        membership = self._identity_lookup.get_membership(
            tenant_id=ctx.tenant_id,
            user_id=ctx.user_id,
        )
        if not membership.is_member:
            raise NocaGrantValidationError(
                "Caller is not an active member of the requested tenant",
                code="authz_pg_membership_denied",
            )
        if resource_tenant_id is not None and resource_tenant_id != ctx.tenant_id:
            raise NocaGrantValidationError(
                "Cross-tenant NOCA resource access denied",
                code="authz_cross_tenant_denied",
            )
        if (
            resource_owner_user_id is not None
            and resource_owner_user_id != ctx.user_id
            and not membership.is_tenant_owner
        ):
            raise NocaGrantValidationError(
                "Caller lacks ownership or tenant OWNER role for NOCA read",
                code="authz_pg_owner_denied",
            )
        if not self._fga_check(
            ctx=ctx,
            relation="member",
            entity_type="tenant",
            entity_id=ctx.tenant_id,
        ):
            raise NocaGrantValidationError(
                "OpenFGA denied tenant#member for Plane 1 NOCA read",
                code="authz_openfga_denied",
            )
        return membership

    def authorize_action(
        self,
        ctx: NocaCallerContext,
        *,
        action: NocaGrantAction,
        resource_owner_user_id: UUID | None = None,
        resource_tenant_id: UUID | None = None,
    ) -> NocaPrincipalMembership:
        """Enforce live PostgreSQL + unmodified MOD-09 OpenFGA checks per v7.2 §8.1."""
        membership = self._identity_lookup.get_membership(
            tenant_id=ctx.tenant_id,
            user_id=ctx.user_id,
        )
        if not membership.is_member:
            raise NocaGrantValidationError(
                f"Caller is not an active member of tenant for {action.value}",
                code="authz_pg_membership_denied",
            )
        if resource_tenant_id is not None and resource_tenant_id != ctx.tenant_id:
            raise NocaGrantValidationError(
                f"Cross-tenant NOCA action {action.value} denied",
                code="authz_cross_tenant_denied",
            )

        if action in ADMIN_GRANT_ACTIONS:
            if not membership.is_tenant_owner:
                raise NocaGrantValidationError(
                    f"Action {action.value} requires PostgreSQL tenant OWNER role",
                    code="authz_pg_owner_role_required",
                )
            has_admin = self._fga_check(
                ctx=ctx,
                relation="admin",
                entity_type="tenant",
                entity_id=ctx.tenant_id,
            )
            has_operator = self._fga_check(
                ctx=ctx,
                relation="operator",
                entity_type="instance",
                entity_id=ctx.instance_id,
            )
            if not (has_admin and has_operator):
                raise NocaGrantValidationError(
                    f"OpenFGA denied tenant#admin + instance#operator for {action.value}",
                    code="authz_openfga_denied",
                )
            return membership

        if action in OWNER_MEMBER_GRANT_ACTIONS:
            if (
                resource_owner_user_id is not None
                and resource_owner_user_id != ctx.user_id
                and not membership.is_tenant_owner
            ):
                raise NocaGrantValidationError(
                    f"Action {action.value} requires resource owner or tenant OWNER",
                    code="authz_pg_owner_denied",
                )
            has_member = self._fga_check(
                ctx=ctx,
                relation="member",
                entity_type="tenant",
                entity_id=ctx.tenant_id,
            )
            has_instance_member = self._fga_check(
                ctx=ctx,
                relation="member_user",
                entity_type="instance",
                entity_id=ctx.instance_id,
            )
            if not (has_member and has_instance_member):
                raise NocaGrantValidationError(
                    f"OpenFGA denied tenant#member + instance#member_user for {action.value}",
                    code="authz_openfga_denied",
                )
            return membership

        if action in OPERATOR_OR_OWNER_GRANT_ACTIONS:
            is_owner = resource_owner_user_id is not None and resource_owner_user_id == ctx.user_id
            if not (is_owner or membership.is_tenant_owner):
                raise NocaGrantValidationError(
                    f"Action {action.value} requires resource owner or tenant OWNER",
                    code="authz_pg_owner_or_admin_required",
                )
            has_member = self._fga_check(
                ctx=ctx,
                relation="member",
                entity_type="tenant",
                entity_id=ctx.tenant_id,
            )
            if not has_member:
                raise NocaGrantValidationError(
                    f"OpenFGA denied tenant#member for {action.value}",
                    code="authz_openfga_denied",
                )
            if not is_owner:
                has_admin = self._fga_check(
                    ctx=ctx,
                    relation="admin",
                    entity_type="tenant",
                    entity_id=ctx.tenant_id,
                )
                has_operator = self._fga_check(
                    ctx=ctx,
                    relation="operator",
                    entity_type="instance",
                    entity_id=ctx.instance_id,
                )
                if not (has_admin or has_operator):
                    raise NocaGrantValidationError(
                        f"OpenFGA denied non-owner operator check for {action.value}",
                        code="authz_openfga_denied",
                    )
            return membership

        raise NocaGrantValidationError(
            f"Unsupported NOCA grant action: {action!r}",
            code="authz_unsupported_action",
        )

    def issue_grant(
        self,
        ctx: NocaCallerContext,
        *,
        action: NocaGrantAction,
        resource_id: UUID,
        request_fingerprint: str,
        idempotency_key: str | None = None,
        resource_owner_user_id: UUID | None = None,
        resource_tenant_id: UUID | None = None,
        ttl_seconds: int | None = None,
        grant_id: UUID | None = None,
    ) -> NocaAuthorizationGrant:
        """Issue a single-use signed grant following the crash-honest 5-event audit lifecycle (v7.2 §8.2).

        1. Revalidate live PG + OpenFGA; on denial emit independent ``noca.authz.grant_rejected``.
        2. Synchronously persist ``noca.authz.grant_authorized`` BEFORE signing; failure aborts pre-sign.
        3. Sign grant in memory with active HKDF-SHA256 derived key.
        4. Synchronously persist ``noca.authz.grant_signed`` BEFORE returning; on failure discard
           signed grant in memory, emit best-effort ``noca.authz.grant_signing_failed``, and raise.
        """
        try:
            keyring = self._require_keyring()
            self.authorize_action(
                ctx,
                action=action,
                resource_owner_user_id=resource_owner_user_id,
                resource_tenant_id=resource_tenant_id,
            )
        except NocaGrantValidationError as exc:
            self._emit_rejection_audit_best_effort(
                ctx=ctx,
                action=action.value,
                resource_id=resource_id,
                reason_code=exc.code,
            )
            raise

        gid = grant_id or uuid4()

        # Event 1: noca.authz.grant_authorized (MUST commit before signing!)
        self._emit_independent_audit(
            ctx=ctx,
            event_type="noca.authz.grant_authorized",
            outcome=AuditOutcome.INFO,
            details={
                "grant_id": str(gid),
                "action": action.value,
                "resource_id": str(resource_id),
                "request_fingerprint": request_fingerprint,
                "idempotency_key": idempotency_key,
                "key_id": keyring.active_key_id,
            },
        )

        # Sign in memory (never returned until Event 2 succeeds)
        signed = keyring.sign_grant(
            grant_id=gid,
            tenant_id=ctx.tenant_id,
            user_id=ctx.user_id,
            action=action,
            resource_id=resource_id,
            request_fingerprint=request_fingerprint,
            idempotency_key=idempotency_key,
            ttl_seconds=ttl_seconds,
        )

        # Event 2: noca.authz.grant_signed (MUST commit before returning!)
        try:
            self._emit_independent_audit(
                ctx=ctx,
                event_type="noca.authz.grant_signed",
                outcome=AuditOutcome.SUCCESS,
                details={
                    **signed.to_audit_metadata(),
                    "delivery_confirmed": False,
                },
            )
        except Exception:
            # Discard signed grant in memory and emit best-effort Event 3
            signed_meta = signed.to_audit_metadata()
            del signed
            try:
                self._emit_independent_audit(
                    ctx=ctx,
                    event_type="noca.authz.grant_signing_failed",
                    outcome=AuditOutcome.FAILURE,
                    details={
                        **signed_meta,
                        "reason": "grant_signed_audit_commit_failed",
                    },
                )
            except Exception:
                logger.exception("noca.authz.grant_signing_failed_audit_error")
            raise

        return signed

    def verify_grant_for_consumption(
        self,
        ctx: NocaCallerContext,
        grant: NocaAuthorizationGrant,
        *,
        expected_action: NocaGrantAction,
        expected_resource_id: UUID,
        expected_request_fingerprint: str,
        expected_idempotency_key: str | None = None,
        resource_owner_user_id: UUID | None = None,
        resource_tenant_id: UUID | None = None,
        now: datetime | None = None,
    ) -> NocaPrincipalMembership:
        """Revalidate live PG + OpenFGA AND cryptographically verify a grant prior to DB consumption.

        Emits independent-connection ``noca.authz.grant_rejected`` on any failure.
        """
        try:
            keyring = self._require_keyring()
            membership = self.authorize_action(
                ctx,
                action=expected_action,
                resource_owner_user_id=resource_owner_user_id,
                resource_tenant_id=resource_tenant_id,
            )
            keyring.verify_grant(
                grant,
                expected_tenant_id=ctx.tenant_id,
                expected_user_id=ctx.user_id,
                expected_action=expected_action,
                expected_resource_id=expected_resource_id,
                expected_request_fingerprint=expected_request_fingerprint,
                expected_idempotency_key=expected_idempotency_key,
                now=now,
            )
            return membership
        except NocaGrantValidationError as exc:
            self._emit_rejection_audit_best_effort(
                ctx=ctx,
                action=expected_action.value,
                resource_id=expected_resource_id,
                reason_code=exc.code,
                grant=grant,
            )
            raise
