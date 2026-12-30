"""P3-0B: Canonical desktop identity, shared MOD-14/MOD-19 ownership, external CLI detection,
ADR-004 break-glass approval/evidence contracts, and orphaned-thread shutdown fencing.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from enum import StrEnum
import hashlib
import ipaddress
import logging
import re
import socket
import threading
from typing import Any, Protocol
from urllib.parse import urlparse
from uuid import UUID

from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.modules.mod19_noca.errors import (
    DesktopOwnershipConflictError,
    DesktopOwnershipFencedError,
    DesktopOwnershipUncertainError,
    NocaBreakGlassError,
    NocaEvidenceValidationError,
    NocaExternalCliConflictError,
    NocaProtocolError,
)
from orbi.modules.mod19_noca.models import NocaTaskState
from orbi.security.canonical import (
    compute_approval_hmac,
    normalize_utc_timestamp,
    normalize_uuid,
    sha256_canonical_json,
    verify_approval_hmac,
)

logger = logging.getLogger(__name__)

_HEX_SHA256_RE = re.compile(r"\A[0-9a-f]{64}\Z")
_LOCAL_HOST_ALIASES: frozenset[str] = frozenset(
    {
        "localhost",
        "localhost.localdomain",
        "127.0.0.1",
        "::1",
        "0:0:0:0:0:0:0:1",
        "0.0.0.0",
        "host.docker.internal",
        "host.openshell.internal",
        "gateway.docker.internal",
    }
)
_MAX_EVIDENCE_AGE_SECONDS = 300.0
_MAX_EVIDENCE_FUTURE_SKEW_SECONDS = 5.0


class DesktopOwnerBackend(StrEnum):
    """Authoritative backend owning exclusive control of a canonical desktop."""

    MOD14_COMPANION = "MOD14_COMPANION"
    MOD19_NOCA = "MOD19_NOCA"


class DesktopOwnershipStatus(StrEnum):
    """Durable state of a canonical desktop's shared ownership lock."""

    FREE = "FREE"
    ACTIVE = "ACTIVE"
    UNCERTAIN_HELD = "UNCERTAIN_HELD"


class NocaExternalCliMode(StrEnum):
    """Supported coexistence modes with standalone native NOCA CLI usage."""

    SEPARATE_TARGET_ISOLATED = "separate_target_isolated"
    SAME_DESKTOP_COOPERATIVE_DETECT = "same_desktop_cooperative_detect"


class RuntimeShutdownFence:
    """Thread-safe invalidation fence closing the P3-0A orphaned-thread safety gap.

    Python cannot forcibly terminate an OS thread stuck inside an uninterruptible call.
    When ``OrbiRuntimeContainer.stop()`` begins closing runtime resources, it invalidates
    this fence BEFORE calling ``DatabasePools.close()``. Any late-waking startup,
    privilege-monitor, or stop-recovery thread checks ``is_invalidated`` prior to accessing
    pools, audit services, transport, or desktop ownership—and exits safely without
    interfering with replacement workers.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._invalidated = threading.Event()
        self._epoch: int = 1
        self._reason: str | None = None

    @property
    def is_invalidated(self) -> bool:
        return self._invalidated.is_set()

    @property
    def epoch(self) -> int:
        with self._lock:
            return self._epoch

    @property
    def reason(self) -> str | None:
        with self._lock:
            return self._reason

    def invalidate(self, *, reason: str = "container_shutdown") -> int:
        with self._lock:
            self._reason = reason
            self._epoch += 1
            self._invalidated.set()
            return self._epoch

    def reset_for_restart(self) -> int:
        with self._lock:
            self._invalidated.clear()
            self._reason = None
            self._epoch += 1
            return self._epoch


def _default_local_machine_aliases() -> tuple[str, frozenset[str]]:
    """Return stable canonical local key (``localhost``) and all known local host aliases.

    Uses ``localhost`` by default so Python canonicalization matches Migration 0024's
    SQL backfill (``desktop:local:localhost``) deterministically across hostname/VPN changes,
    while collapsing local hostname/FQDN and loopback aliases to the same canonical key.
    """
    aliases = set(_LOCAL_HOST_ALIASES)
    for probe in (socket.gethostname, socket.getfqdn):
        try:
            raw = (probe() or "").strip().lower().rstrip(".")
            if raw:
                aliases.add(raw)
                short = raw.split(".", 1)[0]
                if short:
                    aliases.add(short)
        except Exception:
            pass
    return "localhost", frozenset(aliases)


def _extract_raw_host(host_or_endpoint: str) -> str:
    raw = (host_or_endpoint or "").strip()
    if not raw:
        raise ValueError("Desktop host_identity or endpoint must not be blank")
    # Preserve already-canonical IDs idempotently
    if raw.lower().startswith(("desktop:local:", "desktop:remote:")):
        return raw.lower()
    if "://" in raw:
        parsed = urlparse(raw)
        host = parsed.hostname
        if not host:
            raise ValueError(f"Could not extract host from endpoint {host_or_endpoint!r}")
        return host.strip().lower().rstrip(".")
    # Strip bracketed IPv6 with optional port: [::1]:8765 -> ::1
    if raw.startswith("["):
        end_idx = raw.find("]")
        if end_idx == -1:
            raise ValueError(f"Malformed bracketed host {host_or_endpoint!r}")
        return raw[1:end_idx].strip().lower().rstrip(".")
    # Strip single host:port (avoid mangling bare IPv6 like ::1)
    if raw.count(":") == 1:
        host_part, port_part = raw.rsplit(":", 1)
        if port_part.isdigit():
            raw = host_part
    return raw.strip().lower().rstrip(".")


def canonicalize_desktop_target_identity(
    host_or_endpoint: str,
    *,
    local_host_aliases: Collection[str] | None = None,
    local_machine_key: str | None = None,
) -> str:
    """Resolve any desktop host/URL/loopback alias to ONE deterministic ``canonical_desktop_id``.

    All local Windows/WSL/Docker loopback aliases (``127.0.0.1``, ``localhost``, ``::1``,
    ``0.0.0.0``, ``host.docker.internal``, ``host.openshell.internal``, local hostname/FQDN,
    and URLs such as ``http://127.0.0.1:8765`` or ``https://localhost:8000``) collapse to
    ``desktop:local:<machine_key>``.

    Genuinely distinct remote/VM targets resolve to ``desktop:remote:<normalized_host_or_ip>``.
    """
    extracted = _extract_raw_host(host_or_endpoint)
    if extracted.startswith(("desktop:local:", "desktop:remote:")):
        return extracted

    default_key, default_aliases = _default_local_machine_aliases()
    effective_key = (
        re.sub(r"[^a-z0-9._-]+", "-", local_machine_key.strip().lower()).strip("-")
        if local_machine_key and local_machine_key.strip()
        else default_key
    )
    aliases = set(default_aliases)
    if local_host_aliases:
        for item in local_host_aliases:
            cleaned = (item or "").strip().lower().rstrip(".")
            if cleaned:
                aliases.add(cleaned)

    # Canonicalize IP literals (e.g., 127.0.0.1, 127.0.1.1, ::ffff:127.0.0.1, ::1)
    try:
        ip_obj = ipaddress.ip_address(extracted)
        if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
            ip_obj = ip_obj.ipv4_mapped
        if ip_obj.is_loopback or ip_obj.is_unspecified:
            return f"desktop:local:{effective_key}"
        return f"desktop:remote:{ip_obj.compressed}"
    except ValueError:
        pass

    if extracted in aliases:
        return f"desktop:local:{effective_key}"

    normalized = re.sub(r"\s+", "", extracted).rstrip(".")
    if not normalized:
        raise ValueError(f"Invalid desktop host identity {host_or_endpoint!r}")
    return f"desktop:remote:{normalized}"


@dataclass(frozen=True, slots=True)
class DesktopOwnershipLease:
    """Authoritative durable shared desktop ownership record."""

    canonical_desktop_id: str
    generation_id: int
    status: DesktopOwnershipStatus
    owner_backend: DesktopOwnerBackend | None
    owner_worker_id: str | None
    owner_token: UUID | None
    owner_tenant_id: UUID | None
    owner_user_id: UUID | None
    owner_execution_id: UUID | None
    owner_sandbox_id: UUID | None
    owner_task_id: UUID | None
    lease_expires_at: datetime | None
    uncertain_reason: str | None
    last_evidence: dict[str, Any]
    acquired_at: datetime | None
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class DesktopReleaseEvidence:
    """Mandatory evidence proving execution & desktop activity ceased before ownership release."""

    execution_terminal: bool
    desktop_activity_ceased: bool
    evidence_source: str
    evidence_sha256: str
    verified_at: datetime
    details: dict[str, Any] = field(default_factory=dict)

    def validate(
        self,
        *,
        now: datetime | None = None,
        max_age_seconds: float = _MAX_EVIDENCE_AGE_SECONDS,
    ) -> None:
        if not self.execution_terminal:
            raise NocaEvidenceValidationError(
                "Cannot release desktop ownership: execution_terminal must be True"
            )
        if not self.desktop_activity_ceased:
            raise NocaEvidenceValidationError(
                "Cannot release desktop ownership: desktop_activity_ceased must be True"
            )
        if not self.evidence_source or not self.evidence_source.strip():
            raise NocaEvidenceValidationError("Desktop release evidence_source must not be blank")
        if not _HEX_SHA256_RE.match((self.evidence_sha256 or "").strip().lower()):
            raise NocaEvidenceValidationError(
                "Desktop release evidence_sha256 must be a valid 64-character lowercase hex SHA-256"
            )
        if self.verified_at.tzinfo is None:
            raise NocaEvidenceValidationError("Desktop release verified_at must be timezone-aware UTC")
        current = now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc)
        verified_utc = self.verified_at.astimezone(timezone.utc)
        age = (current - verified_utc).total_seconds()
        if age < -_MAX_EVIDENCE_FUTURE_SKEW_SECONDS:
            raise NocaEvidenceValidationError("Desktop release evidence timestamp is in the future")
        if age > max_age_seconds:
            raise NocaEvidenceValidationError(
                f"Desktop release evidence is stale ({age:.1f}s > {max_age_seconds:.1f}s)"
            )

    def to_json_dict(self) -> dict[str, Any]:
        return {
            "execution_terminal": self.execution_terminal,
            "desktop_activity_ceased": self.desktop_activity_ceased,
            "evidence_source": self.evidence_source.strip(),
            "evidence_sha256": self.evidence_sha256.strip().lower(),
            "verified_at": self.verified_at.astimezone(timezone.utc).isoformat(),
            "details": dict(self.details),
        }


def build_desktop_release_evidence(
    *,
    evidence_source: str,
    payload: Mapping[str, Any],
    execution_terminal: bool = True,
    desktop_activity_ceased: bool = True,
    verified_at: datetime | None = None,
) -> DesktopReleaseEvidence:
    """Helper computing a deterministic SHA-256 digest over structured desktop release evidence."""
    digest = sha256_canonical_json(dict(payload), allow_floats=True)
    return DesktopReleaseEvidence(
        execution_terminal=execution_terminal,
        desktop_activity_ceased=desktop_activity_ceased,
        evidence_source=evidence_source,
        evidence_sha256=digest,
        verified_at=(verified_at or datetime.now(timezone.utc)).astimezone(timezone.utc),
        details=dict(payload),
    )


class DesktopOwnershipPort(Protocol):
    """Shared durable desktop ownership contract enforced by both MOD-14 and MOD-19."""

    def get_ownership(self, canonical_desktop_id: str) -> DesktopOwnershipLease | None: ...

    def acquire_desktop_ownership(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        lease_ttl_seconds: float = 60.0,
        owner_tenant_id: UUID | None = None,
        owner_user_id: UUID | None = None,
        owner_execution_id: UUID | None = None,
        owner_sandbox_id: UUID | None = None,
        owner_task_id: UUID | None = None,
    ) -> DesktopOwnershipLease: ...

    def verify_desktop_ownership_fenced(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
    ) -> DesktopOwnershipLease: ...

    def renew_desktop_ownership_lease(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
        lease_ttl_seconds: float = 60.0,
    ) -> DesktopOwnershipLease | None: ...

    def mark_desktop_ownership_uncertain(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
        reason: str,
        evidence: Mapping[str, Any] | None = None,
    ) -> DesktopOwnershipLease: ...

    def release_desktop_ownership_with_evidence(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
        evidence: DesktopReleaseEvidence,
    ) -> DesktopOwnershipLease: ...


def _row_to_ownership(row: Mapping[str, Any]) -> DesktopOwnershipLease:
    return DesktopOwnershipLease(
        canonical_desktop_id=str(row["canonical_desktop_id"]),
        generation_id=int(row["generation_id"]),
        status=DesktopOwnershipStatus(row["status"]),
        owner_backend=DesktopOwnerBackend(row["owner_backend"]) if row["owner_backend"] else None,
        owner_worker_id=row["owner_worker_id"],
        owner_token=row["owner_token"],
        owner_tenant_id=row["owner_tenant_id"],
        owner_user_id=row["owner_user_id"],
        owner_execution_id=row["owner_execution_id"],
        owner_sandbox_id=row["owner_sandbox_id"],
        owner_task_id=row["owner_task_id"],
        lease_expires_at=row["lease_expires_at"],
        uncertain_reason=row["uncertain_reason"],
        last_evidence=dict(row["last_evidence"] or {}),
        acquired_at=row["acquired_at"],
        updated_at=row["updated_at"],
    )


class PostgresDesktopOwnershipStore:
    """Durable PostgreSQL shared desktop ownership coordinator (MOD-14 <-> MOD-19).

    Hard invariants:
    - Exclusive ownership keyed globally by ``canonical_desktop_id`` across tenants,
      workers, sandboxes, and backends.
    - NEVER releases ownership based on lease expiry, process disappearance, or elapsed time.
    - Every write uses explicit Psycopg v3 ``with conn.transaction():`` blocks.
    """

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def get_ownership(self, canonical_desktop_id: str) -> DesktopOwnershipLease | None:
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    "SELECT * FROM orbi_app.desktop_control_leases WHERE canonical_desktop_id = %(cid)s",
                    {"cid": canon},
                ).fetchone()
        return _row_to_ownership(row) if row is not None else None

    def acquire_desktop_ownership(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        lease_ttl_seconds: float = 60.0,
        owner_tenant_id: UUID | None = None,
        owner_user_id: UUID | None = None,
        owner_execution_id: UUID | None = None,
        owner_sandbox_id: UUID | None = None,
        owner_task_id: UUID | None = None,
    ) -> DesktopOwnershipLease:
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        if not owner_worker_id or not owner_worker_id.strip():
            raise ValueError("owner_worker_id must not be blank")
        ttl = max(5.0, float(lease_ttl_seconds))

        with self._pools.app_connection() as conn:
            with conn.transaction():
                conn.execute(
                    """
                    INSERT INTO orbi_app.desktop_control_leases (
                        canonical_desktop_id, generation_id, status
                    ) VALUES (%(cid)s, 1, 'FREE')
                    ON CONFLICT (canonical_desktop_id) DO NOTHING
                    """,
                    {"cid": canon},
                )
                locked = conn.execute(
                    """
                    SELECT *
                    FROM orbi_app.desktop_control_leases
                    WHERE canonical_desktop_id = %(cid)s
                    FOR UPDATE
                    """,
                    {"cid": canon},
                ).fetchone()
                assert locked is not None
                cur_status = DesktopOwnershipStatus(locked["status"])
                if cur_status == DesktopOwnershipStatus.UNCERTAIN_HELD:
                    raise DesktopOwnershipUncertainError(
                        f"Desktop {canon} is held in UNCERTAIN_HELD by {locked['owner_backend']} "
                        f"(reason={locked['uncertain_reason']!r}); evidence-backed release required"
                    )
                if cur_status == DesktopOwnershipStatus.ACTIVE:
                    # NEVER take over merely because lease_expires_at has elapsed!
                    raise DesktopOwnershipConflictError(
                        f"Desktop {canon} is actively owned by {locked['owner_backend']} "
                        f"(worker={locked['owner_worker_id']}, generation={locked['generation_id']})"
                    )

                updated = conn.execute(
                    """
                    UPDATE orbi_app.desktop_control_leases
                    SET status = 'ACTIVE',
                        generation_id = generation_id + 1,
                        owner_backend = %(owner_backend)s,
                        owner_worker_id = %(owner_worker_id)s,
                        owner_token = %(owner_token)s,
                        owner_tenant_id = %(owner_tenant_id)s,
                        owner_user_id = %(owner_user_id)s,
                        owner_execution_id = %(owner_execution_id)s,
                        owner_sandbox_id = %(owner_sandbox_id)s,
                        owner_task_id = %(owner_task_id)s,
                        lease_expires_at = pg_catalog.clock_timestamp()
                            + (%(lease_ttl_seconds)s::double precision * interval '1 second'),
                        uncertain_reason = NULL,
                        acquired_at = pg_catalog.clock_timestamp(),
                        updated_at = pg_catalog.clock_timestamp()
                    WHERE canonical_desktop_id = %(cid)s
                      AND status = 'FREE'
                    RETURNING *
                    """,
                    {
                        "cid": canon,
                        "owner_backend": owner_backend.value,
                        "owner_worker_id": owner_worker_id.strip(),
                        "owner_token": owner_token,
                        "owner_tenant_id": owner_tenant_id,
                        "owner_user_id": owner_user_id,
                        "owner_execution_id": owner_execution_id,
                        "owner_sandbox_id": owner_sandbox_id,
                        "owner_task_id": owner_task_id,
                        "lease_ttl_seconds": ttl,
                    },
                ).fetchone()
                if updated is None:
                    raise DesktopOwnershipConflictError(f"Failed to acquire desktop ownership for {canon}")
        return _row_to_ownership(updated)

    def verify_desktop_ownership_fenced(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
    ) -> DesktopOwnershipLease:
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    """
                    SELECT *
                    FROM orbi_app.desktop_control_leases
                    WHERE canonical_desktop_id = %(cid)s
                      AND status = 'ACTIVE'
                      AND owner_backend = %(owner_backend)s
                      AND owner_worker_id = %(owner_worker_id)s
                      AND owner_token = %(owner_token)s
                      AND generation_id = %(generation_id)s
                    """,
                    {
                        "cid": canon,
                        "owner_backend": owner_backend.value,
                        "owner_worker_id": owner_worker_id,
                        "owner_token": owner_token,
                        "generation_id": int(generation_id),
                    },
                ).fetchone()
        if row is None:
            raise DesktopOwnershipFencedError(
                f"Stale desktop ownership fenced out for {canon} "
                f"(backend={owner_backend.value}, worker={owner_worker_id}, gen={generation_id})"
            )
        return _row_to_ownership(row)

    def renew_desktop_ownership_lease(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
        lease_ttl_seconds: float = 60.0,
    ) -> DesktopOwnershipLease | None:
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        ttl = max(5.0, float(lease_ttl_seconds))
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    """
                    UPDATE orbi_app.desktop_control_leases
                    SET lease_expires_at = pg_catalog.clock_timestamp()
                            + (%(lease_ttl_seconds)s::double precision * interval '1 second'),
                        updated_at = pg_catalog.clock_timestamp()
                    WHERE canonical_desktop_id = %(cid)s
                      AND status = 'ACTIVE'
                      AND owner_backend = %(owner_backend)s
                      AND owner_worker_id = %(owner_worker_id)s
                      AND owner_token = %(owner_token)s
                      AND generation_id = %(generation_id)s
                    RETURNING *
                    """,
                    {
                        "cid": canon,
                        "owner_backend": owner_backend.value,
                        "owner_worker_id": owner_worker_id,
                        "owner_token": owner_token,
                        "generation_id": int(generation_id),
                        "lease_ttl_seconds": ttl,
                    },
                ).fetchone()
        return _row_to_ownership(row) if row is not None else None

    def mark_desktop_ownership_uncertain(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
        reason: str,
        evidence: Mapping[str, Any] | None = None,
    ) -> DesktopOwnershipLease:
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        clean_reason = (reason or "").strip() or "uncertain_desktop_outcome"
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    """
                    UPDATE orbi_app.desktop_control_leases
                    SET status = 'UNCERTAIN_HELD',
                        uncertain_reason = %(reason)s,
                        last_evidence = last_evidence || %(evidence)s::jsonb,
                        updated_at = pg_catalog.clock_timestamp()
                    WHERE canonical_desktop_id = %(cid)s
                      AND status IN ('ACTIVE', 'UNCERTAIN_HELD')
                      AND owner_backend = %(owner_backend)s
                      AND owner_worker_id = %(owner_worker_id)s
                      AND owner_token = %(owner_token)s
                      AND generation_id = %(generation_id)s
                    RETURNING *
                    """,
                    {
                        "cid": canon,
                        "reason": clean_reason,
                        "evidence": Jsonb(dict(evidence or {"uncertain_reason": clean_reason})),
                        "owner_backend": owner_backend.value,
                        "owner_worker_id": owner_worker_id,
                        "owner_token": owner_token,
                        "generation_id": int(generation_id),
                    },
                ).fetchone()
        if row is None:
            raise DesktopOwnershipFencedError(
                f"Cannot mark uncertain: stale owner for {canon} (gen={generation_id})"
            )
        return _row_to_ownership(row)

    def release_desktop_ownership_with_evidence(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
        evidence: DesktopReleaseEvidence,
    ) -> DesktopOwnershipLease:
        evidence.validate()
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        with self._pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(
                    """
                    UPDATE orbi_app.desktop_control_leases
                    SET status = 'FREE',
                        owner_backend = NULL,
                        owner_worker_id = NULL,
                        owner_token = NULL,
                        owner_tenant_id = NULL,
                        owner_user_id = NULL,
                        owner_execution_id = NULL,
                        owner_sandbox_id = NULL,
                        owner_task_id = NULL,
                        lease_expires_at = NULL,
                        uncertain_reason = NULL,
                        acquired_at = NULL,
                        last_evidence = %(evidence)s::jsonb,
                        updated_at = pg_catalog.clock_timestamp()
                    WHERE canonical_desktop_id = %(cid)s
                      AND status IN ('ACTIVE', 'UNCERTAIN_HELD')
                      AND owner_backend = %(owner_backend)s
                      AND owner_worker_id = %(owner_worker_id)s
                      AND owner_token = %(owner_token)s
                      AND generation_id = %(generation_id)s
                    RETURNING *
                    """,
                    {
                        "cid": canon,
                        "owner_backend": owner_backend.value,
                        "owner_worker_id": owner_worker_id,
                        "owner_token": owner_token,
                        "generation_id": int(generation_id),
                        "evidence": Jsonb(evidence.to_json_dict()),
                    },
                ).fetchone()
        if row is None:
            raise DesktopOwnershipFencedError(
                f"Cannot release desktop ownership for {canon}: stale owner or already released "
                f"(backend={owner_backend.value}, worker={owner_worker_id}, gen={generation_id})"
            )
        return _row_to_ownership(row)


class InMemoryDesktopOwnershipStore:
    """Thread-safe in-memory implementation of ``DesktopOwnershipPort`` for pure unit tests."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._leases: dict[str, DesktopOwnershipLease] = {}

    def get_ownership(self, canonical_desktop_id: str) -> DesktopOwnershipLease | None:
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        with self._lock:
            return self._leases.get(canon)

    def acquire_desktop_ownership(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        lease_ttl_seconds: float = 60.0,
        owner_tenant_id: UUID | None = None,
        owner_user_id: UUID | None = None,
        owner_execution_id: UUID | None = None,
        owner_sandbox_id: UUID | None = None,
        owner_task_id: UUID | None = None,
    ) -> DesktopOwnershipLease:
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        now = datetime.now(timezone.utc)
        ttl = max(5.0, float(lease_ttl_seconds))
        with self._lock:
            existing = self._leases.get(canon)
            if existing is not None:
                if existing.status == DesktopOwnershipStatus.UNCERTAIN_HELD:
                    raise DesktopOwnershipUncertainError(
                        f"Desktop {canon} is held in UNCERTAIN_HELD by {existing.owner_backend}"
                    )
                if existing.status == DesktopOwnershipStatus.ACTIVE:
                    raise DesktopOwnershipConflictError(
                        f"Desktop {canon} is actively owned by {existing.owner_backend}"
                    )
                next_gen = existing.generation_id + 1
            else:
                next_gen = 2
            lease = DesktopOwnershipLease(
                canonical_desktop_id=canon,
                generation_id=next_gen,
                status=DesktopOwnershipStatus.ACTIVE,
                owner_backend=owner_backend,
                owner_worker_id=owner_worker_id.strip(),
                owner_token=owner_token,
                owner_tenant_id=owner_tenant_id,
                owner_user_id=owner_user_id,
                owner_execution_id=owner_execution_id,
                owner_sandbox_id=owner_sandbox_id,
                owner_task_id=owner_task_id,
                lease_expires_at=now + timedelta(seconds=ttl),
                uncertain_reason=None,
                last_evidence={},
                acquired_at=now,
                updated_at=now,
            )
            self._leases[canon] = lease
            return lease

    def verify_desktop_ownership_fenced(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
    ) -> DesktopOwnershipLease:
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        with self._lock:
            cur = self._leases.get(canon)
            if (
                cur is None
                or cur.status != DesktopOwnershipStatus.ACTIVE
                or cur.owner_backend != owner_backend
                or cur.owner_worker_id != owner_worker_id
                or cur.owner_token != owner_token
                or cur.generation_id != generation_id
            ):
                raise DesktopOwnershipFencedError(f"Stale desktop ownership fenced out for {canon}")
            return cur

    def renew_desktop_ownership_lease(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
        lease_ttl_seconds: float = 60.0,
    ) -> DesktopOwnershipLease | None:
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        now = datetime.now(timezone.utc)
        with self._lock:
            cur = self._leases.get(canon)
            if (
                cur is None
                or cur.status != DesktopOwnershipStatus.ACTIVE
                or cur.owner_backend != owner_backend
                or cur.owner_worker_id != owner_worker_id
                or cur.owner_token != owner_token
                or cur.generation_id != generation_id
            ):
                return None
            updated = replace(
                cur,
                lease_expires_at=now + timedelta(seconds=max(5.0, float(lease_ttl_seconds))),
                updated_at=now,
            )
            self._leases[canon] = updated
            return updated

    def mark_desktop_ownership_uncertain(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
        reason: str,
        evidence: Mapping[str, Any] | None = None,
    ) -> DesktopOwnershipLease:
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        now = datetime.now(timezone.utc)
        with self._lock:
            cur = self._leases.get(canon)
            if (
                cur is None
                or cur.status not in (DesktopOwnershipStatus.ACTIVE, DesktopOwnershipStatus.UNCERTAIN_HELD)
                or cur.owner_backend != owner_backend
                or cur.owner_worker_id != owner_worker_id
                or cur.owner_token != owner_token
                or cur.generation_id != generation_id
            ):
                raise DesktopOwnershipFencedError(f"Cannot mark uncertain: stale owner for {canon}")
            merged = {**cur.last_evidence, **dict(evidence or {"uncertain_reason": reason})}
            updated = replace(
                cur,
                status=DesktopOwnershipStatus.UNCERTAIN_HELD,
                uncertain_reason=(reason or "").strip() or "uncertain_desktop_outcome",
                last_evidence=merged,
                updated_at=now,
            )
            self._leases[canon] = updated
            return updated

    def release_desktop_ownership_with_evidence(
        self,
        *,
        canonical_desktop_id: str,
        owner_backend: DesktopOwnerBackend,
        owner_worker_id: str,
        owner_token: UUID,
        generation_id: int,
        evidence: DesktopReleaseEvidence,
    ) -> DesktopOwnershipLease:
        evidence.validate()
        canon = canonicalize_desktop_target_identity(canonical_desktop_id)
        now = datetime.now(timezone.utc)
        with self._lock:
            cur = self._leases.get(canon)
            if (
                cur is None
                or cur.status not in (DesktopOwnershipStatus.ACTIVE, DesktopOwnershipStatus.UNCERTAIN_HELD)
                or cur.owner_backend != owner_backend
                or cur.owner_worker_id != owner_worker_id
                or cur.owner_token != owner_token
                or cur.generation_id != generation_id
            ):
                raise DesktopOwnershipFencedError(f"Cannot release desktop ownership for {canon}")
            freed = DesktopOwnershipLease(
                canonical_desktop_id=canon,
                generation_id=cur.generation_id,
                status=DesktopOwnershipStatus.FREE,
                owner_backend=None,
                owner_worker_id=None,
                owner_token=None,
                owner_tenant_id=None,
                owner_user_id=None,
                owner_execution_id=None,
                owner_sandbox_id=None,
                owner_task_id=None,
                lease_expires_at=None,
                uncertain_reason=None,
                last_evidence=evidence.to_json_dict(),
                acquired_at=None,
                updated_at=now,
            )
            self._leases[canon] = freed
            return freed


# ---------------------------------------------------------------------------
# Native NOCA CLI Compatibility & External Activity Detection
# ---------------------------------------------------------------------------

_ACTIVE_NOCA_STATES: frozenset[NocaTaskState] = frozenset(
    {
        NocaTaskState.STARTING,
        NocaTaskState.RUNNING,
        NocaTaskState.AWAITING_FEEDBACK,
        NocaTaskState.PAUSED,
        NocaTaskState.INTERRUPTED,
    }
)


@dataclass(frozen=True, slots=True)
class ExternalCliActivityReport:
    """Result of probing a NOCA sandbox for externally launched standalone CLI tasks."""

    sandbox_name: str
    mode: NocaExternalCliMode
    external_active_task_ids: tuple[str, ...]
    orbi_managed_active_task_ids: tuple[str, ...]
    list_complete: bool

    @property
    def has_external_activity(self) -> bool:
        return len(self.external_active_task_ids) > 0


def detect_external_cli_tasks(
    *,
    protocol: Any,
    sandbox_name: str,
    known_orbi_task_ids: Collection[str],
    mode: NocaExternalCliMode,
    timeout_seconds: float = 15.0,
    cancel_event: threading.Event | None = None,
) -> ExternalCliActivityReport:
    """Detect active standalone native NOCA CLI tasks without modifying or adopting them.

    Fail-closed: if ``noca task list`` fails, returns malformed JSON, or reports truncation/
    pagination, raises ``NocaExternalCliConflictError`` so Orbi never proceeds blindly.
    """
    known = {str(tid).strip() for tid in known_orbi_task_ids if str(tid).strip()}
    try:
        list_fn = getattr(protocol, "list_tasks_complete", protocol.list_tasks)
        items = list_fn(
            sandbox_name,
            timeout_seconds=timeout_seconds,
            cancel_event=cancel_event,
        )
    except (NocaProtocolError, NocaEvidenceValidationError) as exc:
        raise NocaExternalCliConflictError(
            f"External CLI activity probe failed closed (unverifiable task list for {sandbox_name}): {exc}",
            code="external_cli_probe_unverifiable",
        ) from exc
    except Exception as exc:
        raise NocaExternalCliConflictError(
            f"External CLI activity probe failed closed for {sandbox_name}: {type(exc).__name__}: {exc}",
            code="external_cli_probe_failed",
        ) from exc

    external_active: list[str] = []
    managed_active: list[str] = []
    for item in items:
        if item.state in _ACTIVE_NOCA_STATES:
            if item.task_id in known:
                managed_active.append(item.task_id)
            else:
                external_active.append(item.task_id)
    return ExternalCliActivityReport(
        sandbox_name=sandbox_name,
        mode=mode,
        external_active_task_ids=tuple(sorted(set(external_active))),
        orbi_managed_active_task_ids=tuple(sorted(set(managed_active))),
        list_complete=True,
    )


# ---------------------------------------------------------------------------
# Authorized Break-Glass: noca.execution.force_close_destroyed (ADR-015 + ADR-004)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ForceCloseDestroyedEvidence:
    """Independent evidence proving BOTH sandbox destruction AND desktop activity cessation."""

    sandbox_destroyed_verified: bool
    sandbox_probe_source: str
    sandbox_probe_sha256: str
    sandbox_verified_at: datetime
    contradictory_live_task_observed: bool
    desktop_activity_ceased_verified: bool
    desktop_probe_source: str
    desktop_probe_sha256: str
    desktop_verified_at: datetime
    sandbox_details: dict[str, Any] = field(default_factory=dict)
    desktop_details: dict[str, Any] = field(default_factory=dict)

    def validate(
        self,
        *,
        now: datetime | None = None,
        max_age_seconds: float = _MAX_EVIDENCE_AGE_SECONDS,
    ) -> None:
        if not self.sandbox_destroyed_verified:
            raise NocaBreakGlassError(
                "Break-glass rejected: sandbox_destroyed_verified must be True",
                code="missing_sandbox_destruction_evidence",
            )
        if self.contradictory_live_task_observed:
            raise NocaBreakGlassError(
                "Break-glass rejected: contradictory live task activity observed",
                code="contradictory_evidence",
            )
        if not self.desktop_activity_ceased_verified:
            raise NocaBreakGlassError(
                "Break-glass rejected: desktop_activity_ceased_verified must be True",
                code="missing_desktop_halt_evidence",
            )
        if self.sandbox_probe_sha256.strip().lower() == self.desktop_probe_sha256.strip().lower():
            raise NocaBreakGlassError(
                "Break-glass rejected: sandbox destruction and desktop halt require independent evidence digests",
                code="non_independent_evidence",
            )
        for label, src, digest, ts in (
            ("sandbox", self.sandbox_probe_source, self.sandbox_probe_sha256, self.sandbox_verified_at),
            ("desktop", self.desktop_probe_source, self.desktop_probe_sha256, self.desktop_verified_at),
        ):
            if not src or not src.strip():
                raise NocaBreakGlassError(
                    f"Break-glass rejected: {label}_probe_source must not be blank",
                    code="unverifiable_evidence",
                )
            if not _HEX_SHA256_RE.match((digest or "").strip().lower()):
                raise NocaBreakGlassError(
                    f"Break-glass rejected: {label}_probe_sha256 must be a 64-hex SHA-256 digest",
                    code="unverifiable_evidence",
                )
            if ts.tzinfo is None:
                raise NocaBreakGlassError(
                    f"Break-glass rejected: {label}_verified_at must be timezone-aware UTC",
                    code="unverifiable_evidence",
                )
            current = now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc)
            age = (current - ts.astimezone(timezone.utc)).total_seconds()
            if age < -_MAX_EVIDENCE_FUTURE_SKEW_SECONDS:
                raise NocaBreakGlassError(
                    f"Break-glass rejected: {label} evidence timestamp exceeds future skew bound",
                    code="stale_or_future_evidence",
                )
            if age > max_age_seconds:
                raise NocaBreakGlassError(
                    f"Break-glass rejected: {label} evidence is stale ({age:.1f}s > {max_age_seconds:.1f}s)",
                    code="stale_or_future_evidence",
                )

    def to_sandbox_json(self) -> dict[str, Any]:
        return {
            "sandbox_destroyed_verified": self.sandbox_destroyed_verified,
            "sandbox_probe_source": self.sandbox_probe_source.strip(),
            "sandbox_probe_sha256": self.sandbox_probe_sha256.strip().lower(),
            "sandbox_verified_at": self.sandbox_verified_at.astimezone(timezone.utc).isoformat(),
            "contradictory_live_task_observed": self.contradictory_live_task_observed,
            "details": dict(self.sandbox_details),
        }

    def to_desktop_json(self) -> dict[str, Any]:
        return {
            "desktop_activity_ceased_verified": self.desktop_activity_ceased_verified,
            "desktop_probe_source": self.desktop_probe_source.strip(),
            "desktop_probe_sha256": self.desktop_probe_sha256.strip().lower(),
            "desktop_verified_at": self.desktop_verified_at.astimezone(timezone.utc).isoformat(),
            "details": dict(self.desktop_details),
        }


@dataclass(frozen=True, slots=True)
class BreakGlassApprovalProof:
    """Explicit human ADR-004 cryptographic approval bound to exact break-glass target & evidence."""

    approval_id: UUID
    approver_user_id: UUID
    tenant_id: UUID
    execution_id: UUID
    sandbox_id: UUID
    desktop_target_id: UUID
    canonical_desktop_id: str
    sandbox_destroy_evidence_sha256: str
    desktop_halt_evidence_sha256: str
    reason: str
    expires_at: datetime
    binding_digest: str
    signature_hmac: str = field(repr=False)


def compute_break_glass_approval_binding_digest(
    *,
    approval_id: UUID,
    approver_user_id: UUID,
    tenant_id: UUID,
    execution_id: UUID,
    sandbox_id: UUID,
    desktop_target_id: UUID,
    canonical_desktop_id: str,
    sandbox_destroy_evidence_sha256: str,
    desktop_halt_evidence_sha256: str,
    reason: str,
    expires_at: datetime,
) -> str:
    """Compute canonical ADR-004 SHA-256 binding digest for ``noca.execution.force_close_destroyed``."""
    envelope = {
        "schema": "orbi.adr004.noca_force_close_destroyed.v1",
        "action": "noca.execution.force_close_destroyed",
        "approval_id": normalize_uuid(approval_id),
        "approver_user_id": normalize_uuid(approver_user_id),
        "tenant_id": normalize_uuid(tenant_id),
        "execution_id": normalize_uuid(execution_id),
        "sandbox_id": normalize_uuid(sandbox_id),
        "desktop_target_id": normalize_uuid(desktop_target_id),
        "canonical_desktop_id": canonicalize_desktop_target_identity(canonical_desktop_id),
        "sandbox_destroy_evidence_sha256": sandbox_destroy_evidence_sha256.strip().lower(),
        "desktop_halt_evidence_sha256": desktop_halt_evidence_sha256.strip().lower(),
        "reason": reason.strip(),
        "expires_at": normalize_utc_timestamp(expires_at),
    }
    return sha256_canonical_json(envelope, allow_floats=False)


def sign_break_glass_approval(
    *,
    approval_id: UUID,
    approver_user_id: UUID,
    tenant_id: UUID,
    execution_id: UUID,
    sandbox_id: UUID,
    desktop_target_id: UUID,
    canonical_desktop_id: str,
    evidence: ForceCloseDestroyedEvidence,
    reason: str,
    expires_at: datetime,
    approval_hmac_secret: str | bytes,
) -> BreakGlassApprovalProof:
    """Sign an explicit human ADR-004 cryptographic approval for break-glass force-close."""
    if not reason or not reason.strip():
        raise ValueError("Break-glass reason must not be blank")
    canon = canonicalize_desktop_target_identity(canonical_desktop_id)
    digest = compute_break_glass_approval_binding_digest(
        approval_id=approval_id,
        approver_user_id=approver_user_id,
        tenant_id=tenant_id,
        execution_id=execution_id,
        sandbox_id=sandbox_id,
        desktop_target_id=desktop_target_id,
        canonical_desktop_id=canon,
        sandbox_destroy_evidence_sha256=evidence.sandbox_probe_sha256,
        desktop_halt_evidence_sha256=evidence.desktop_probe_sha256,
        reason=reason,
        expires_at=expires_at,
    )
    sig = compute_approval_hmac(binding_digest=digest, secret=approval_hmac_secret)
    return BreakGlassApprovalProof(
        approval_id=approval_id,
        approver_user_id=approver_user_id,
        tenant_id=tenant_id,
        execution_id=execution_id,
        sandbox_id=sandbox_id,
        desktop_target_id=desktop_target_id,
        canonical_desktop_id=canon,
        sandbox_destroy_evidence_sha256=evidence.sandbox_probe_sha256.strip().lower(),
        desktop_halt_evidence_sha256=evidence.desktop_probe_sha256.strip().lower(),
        reason=reason.strip(),
        expires_at=expires_at.astimezone(timezone.utc),
        binding_digest=digest,
        signature_hmac=sig,
    )


def verify_break_glass_approval(
    proof: BreakGlassApprovalProof,
    *,
    expected_approver_user_id: UUID,
    expected_tenant_id: UUID,
    expected_execution_id: UUID,
    expected_sandbox_id: UUID,
    expected_desktop_target_id: UUID,
    expected_canonical_desktop_id: str,
    evidence: ForceCloseDestroyedEvidence,
    expected_reason: str,
    approval_hmac_secret: str | bytes,
    now: datetime | None = None,
) -> None:
    """Fail-closed verification of an explicit human ADR-004 break-glass approval binding."""
    current = now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc)
    if proof.expires_at.tzinfo is None or current >= proof.expires_at.astimezone(timezone.utc):
        raise NocaBreakGlassError("Break-glass approval has expired", code="approval_expired")
    if proof.approver_user_id != expected_approver_user_id:
        raise NocaBreakGlassError("Break-glass approval user mismatch", code="approval_scope_mismatch")
    if proof.tenant_id != expected_tenant_id:
        raise NocaBreakGlassError("Break-glass approval tenant mismatch", code="approval_scope_mismatch")
    if (
        proof.execution_id != expected_execution_id
        or proof.sandbox_id != expected_sandbox_id
        or proof.desktop_target_id != expected_desktop_target_id
    ):
        raise NocaBreakGlassError(
            "Break-glass approval target identity mismatch",
            code="approval_identity_mismatch",
        )
    canon = canonicalize_desktop_target_identity(expected_canonical_desktop_id)
    if canonicalize_desktop_target_identity(proof.canonical_desktop_id) != canon:
        raise NocaBreakGlassError(
            "Break-glass approval canonical desktop mismatch",
            code="approval_identity_mismatch",
        )
    expected_digest = compute_break_glass_approval_binding_digest(
        approval_id=proof.approval_id,
        approver_user_id=expected_approver_user_id,
        tenant_id=expected_tenant_id,
        execution_id=expected_execution_id,
        sandbox_id=expected_sandbox_id,
        desktop_target_id=expected_desktop_target_id,
        canonical_desktop_id=canon,
        sandbox_destroy_evidence_sha256=evidence.sandbox_probe_sha256,
        desktop_halt_evidence_sha256=evidence.desktop_probe_sha256,
        reason=expected_reason,
        expires_at=proof.expires_at,
    )
    if proof.binding_digest != expected_digest:
        raise NocaBreakGlassError(
            "Break-glass approval binding digest mismatch (evidence or reason altered)",
            code="approval_binding_mismatch",
        )
    if not verify_approval_hmac(
        binding_digest=expected_digest,
        signature_hmac=proof.signature_hmac,
        secret=approval_hmac_secret,
    ):
        raise NocaBreakGlassError(
            "Break-glass approval cryptographic HMAC verification failed",
            code="approval_signature_invalid",
        )
