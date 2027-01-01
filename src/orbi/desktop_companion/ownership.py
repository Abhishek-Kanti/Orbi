"""Standalone SQLite WAL desktop ownership lock, redacted audit log, and shutdown fence.

Zero Orbi/PostgreSQL/Membri dependencies — mirrors MOD-19's `DesktopOwnershipStatus`
(`FREE`, `ACTIVE`, `UNCERTAIN_HELD`), canonical desktop target identity, and
`RuntimeShutdownFence` contracts so Orbi can adapt cleanly in P3-0I without a second
authoritative state machine.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import sqlite3
import threading
from typing import Any, Protocol
from uuid import uuid4

from .errors import (
    CompanionOwnershipConflictError,
    CompanionOwnershipFencedError,
    CompanionShutdownError,
)
from .models import (
    CompanionAuditEntry,
    DesktopLease,
    DeviceRecord,
    ExecutionLevel,
    OwnershipStatus,
)

_SENSITIVE_KEY_RE = re.compile(
    r"(?i)(authorization|bearer|token|secret|password|api[_-]?key|cookie|credential|private[_-]?key)"
)
_BEARER_VALUE_RE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}")
_SK_KEY_RE = re.compile(r"\bsk-(?:or-)?[A-Za-z0-9_-]{12,}\b")
_MAX_AUDIT_JSON_CHARS = 4000


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def canonicalize_desktop_target(vm_name: str, host: str, desktop_session_id: int = 1) -> str:
    """Produce a deterministic canonical target key preventing multi-alias split-brain."""
    norm_host = host.strip().lower()
    norm_vm = vm_name.strip().lower()
    if not norm_host or not norm_vm:
        raise ValueError("vm_name and host must be non-empty")
    return f"desktop:{norm_host}:session-{int(desktop_session_id)}:{norm_vm}"


def redact_audit_value(value: Any) -> Any:
    """Recursively redact secrets, tokens, cookies, and API keys before audit storage."""
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k, v in value.items():
            if _SENSITIVE_KEY_RE.search(str(k)):
                out[str(k)] = "[REDACTED]"
            else:
                out[str(k)] = redact_audit_value(v)
        return out
    if isinstance(value, list):
        return [redact_audit_value(item) for item in value]
    if isinstance(value, str):
        masked = _BEARER_VALUE_RE.sub("Bearer [REDACTED]", value)
        masked = _SK_KEY_RE.sub("[REDACTED_KEY]", masked)
        return masked
    return value


def serialize_redacted(value: Any) -> str | None:
    if value is None:
        return None
    text = json.dumps(redact_audit_value(value), ensure_ascii=False, sort_keys=True)
    return text if len(text) <= _MAX_AUDIT_JSON_CHARS else text[:_MAX_AUDIT_JSON_CHARS] + "..."


class CompanionShutdownFence:
    """Thread-safe invalidation fence mirroring MOD-19 `RuntimeShutdownFence`."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._invalidated = threading.Event()
        self._epoch = 1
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

    def invalidate(self, *, reason: str = "companion_shutdown") -> int:
        with self._lock:
            self._reason = reason
            self._epoch += 1
            self._invalidated.set()
            return self._epoch

    def check_open(self) -> None:
        if self._invalidated.is_set():
            raise CompanionShutdownError(
                "companion_shutdown",
                f"Desktop Companion shutdown fence invalidated ({self._reason or 'shutdown'})",
            )


class CompanionOwnershipPort(Protocol):
    """Single-authority desktop ownership protocol shared across L1, L2, and L3.

    Standalone deployments bind this to `CompanionStateStore` (SQLite WAL).
    Integrated Orbi deployments MUST bind a single shared provider (delegating to
    Companion OR backed by MOD-19 PostgreSQL `DesktopOwnershipPort`), never both.
    """

    def get_ownership_status(self, canonical_target: str) -> OwnershipStatus: ...

    def acquire_lease(
        self,
        canonical_target: str,
        *,
        owner_id: str,
        execution_level: ExecutionLevel,
        lease_ttl_s: float = 30.0,
    ) -> DesktopLease: ...

    def assert_lease_valid(self, lease: DesktopLease) -> None: ...

    def release_lease(self, lease: DesktopLease) -> None: ...

    def mark_uncertain_held(self, lease: DesktopLease, *, reason: str) -> None: ...


class CompanionStateStore:
    """Single-writer durable SQLite WAL store for devices, desktop ownership, and audit logs."""

    def __init__(self, db_path: Path, *, busy_timeout_s: float = 2.0) -> None:
        self.path = Path(db_path).resolve()
        self._busy_timeout_s = busy_timeout_s
        self._init_schema()

    @contextmanager
    def _tx(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            str(self.path),
            timeout=self._busy_timeout_s,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._tx() as db:
            ver = db.execute("PRAGMA user_version").fetchone()[0]
            if ver == 0:
                db.execute(
                    """
                    CREATE TABLE devices (
                        device_id TEXT PRIMARY KEY,
                        canonical_target TEXT NOT NULL UNIQUE,
                        vm_name TEXT NOT NULL,
                        sandbox_name TEXT NOT NULL,
                        sandbox_interface TEXT NOT NULL DEFAULT 'regular',
                        desktop_session_id INTEGER NOT NULL DEFAULT 1,
                        registered_at TEXT NOT NULL
                    )
                    """
                )
                db.execute(
                    """
                    CREATE TABLE desktop_ownership (
                        canonical_target TEXT PRIMARY KEY,
                        status TEXT NOT NULL CHECK (status IN ('FREE', 'ACTIVE', 'UNCERTAIN_HELD')),
                        owner_id TEXT,
                        lease_token TEXT,
                        execution_level TEXT,
                        acquired_at TEXT,
                        expires_at TEXT,
                        uncertain_reason TEXT,
                        updated_at TEXT NOT NULL
                    )
                    """
                )
                db.execute(
                    """
                    CREATE TABLE audit_requests (
                        seq INTEGER PRIMARY KEY AUTOINCREMENT,
                        recorded_at TEXT NOT NULL,
                        device_id TEXT NOT NULL,
                        execution_level TEXT NOT NULL,
                        transport TEXT NOT NULL,
                        route_name TEXT NOT NULL,
                        service TEXT NOT NULL,
                        method TEXT NOT NULL,
                        path TEXT NOT NULL,
                        mutating INTEGER NOT NULL CHECK (mutating IN (0, 1)),
                        params_json TEXT,
                        body_json TEXT,
                        status_code INTEGER,
                        ctrl_ms REAL,
                        wall_ms REAL,
                        raw_bytes INTEGER,
                        error_code TEXT,
                        uncertain INTEGER NOT NULL DEFAULT 0 CHECK (uncertain IN (0, 1))
                    )
                    """
                )
                db.execute("CREATE INDEX idx_audit_device_seq ON audit_requests(device_id, seq)")
                db.execute("PRAGMA user_version=1")
            elif ver != 1:
                raise RuntimeError(f"Unsupported companion.sqlite3 schema version: {ver}")

    def register_device(self, record: DeviceRecord) -> DeviceRecord:
        now = utc_now()
        reg_ts = (record.registered_at or now).isoformat()
        with self._tx() as db:
            db.execute(
                """
                INSERT INTO devices(device_id, canonical_target, vm_name, sandbox_name, sandbox_interface, desktop_session_id, registered_at)
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(device_id) DO UPDATE SET
                    canonical_target=excluded.canonical_target,
                    vm_name=excluded.vm_name,
                    sandbox_name=excluded.sandbox_name,
                    sandbox_interface=excluded.sandbox_interface,
                    desktop_session_id=excluded.desktop_session_id
                """,
                (
                    record.device_id,
                    record.canonical_target,
                    record.vm_name,
                    record.sandbox_name,
                    record.sandbox_interface,
                    record.desktop_session_id,
                    reg_ts,
                ),
            )
            db.execute(
                """
                INSERT INTO desktop_ownership(canonical_target, status, updated_at)
                VALUES(?, 'FREE', ?)
                ON CONFLICT(canonical_target) DO NOTHING
                """,
                (record.canonical_target, now.isoformat()),
            )
        return DeviceRecord(
            device_id=record.device_id,
            canonical_target=record.canonical_target,
            vm_name=record.vm_name,
            sandbox_name=record.sandbox_name,
            sandbox_interface=record.sandbox_interface,
            desktop_session_id=record.desktop_session_id,
            registered_at=datetime.fromisoformat(reg_ts),
        )

    def get_device(self, device_id: str) -> DeviceRecord | None:
        with self._tx() as db:
            row = db.execute("SELECT * FROM devices WHERE device_id=?", (device_id,)).fetchone()
            if row is None:
                return None
            return DeviceRecord(
                device_id=row["device_id"],
                canonical_target=row["canonical_target"],
                vm_name=row["vm_name"],
                sandbox_name=row["sandbox_name"],
                sandbox_interface=row["sandbox_interface"],
                desktop_session_id=int(row["desktop_session_id"]),
                registered_at=datetime.fromisoformat(row["registered_at"]),
            )

    def get_ownership_status(self, canonical_target: str) -> OwnershipStatus:
        now = utc_now()
        with self._tx() as db:
            row = db.execute(
                "SELECT status, expires_at FROM desktop_ownership WHERE canonical_target=?",
                (canonical_target,),
            ).fetchone()
            if row is None:
                return OwnershipStatus.FREE
            status = OwnershipStatus(row["status"])
            if status == OwnershipStatus.ACTIVE and row["expires_at"]:
                if datetime.fromisoformat(row["expires_at"]) <= now:
                    return OwnershipStatus.FREE
            return status

    def acquire_lease(
        self,
        canonical_target: str,
        *,
        owner_id: str,
        execution_level: ExecutionLevel,
        lease_ttl_s: float = 30.0,
    ) -> DesktopLease:
        if lease_ttl_s <= 0:
            raise ValueError("lease_ttl_s must be positive")
        now = utc_now()
        expires = now + timedelta(seconds=lease_ttl_s)
        token = uuid4().hex
        with self._tx() as db:
            row = db.execute(
                "SELECT * FROM desktop_ownership WHERE canonical_target=?",
                (canonical_target,),
            ).fetchone()
            if row is not None:
                status = OwnershipStatus(row["status"])
                if status == OwnershipStatus.UNCERTAIN_HELD:
                    raise CompanionOwnershipConflictError(
                        "desktop_uncertain_held",
                        f"Desktop {canonical_target} is UNCERTAIN_HELD ({row['uncertain_reason']}); operator reconciliation required",
                    )
                if status == OwnershipStatus.ACTIVE and row["expires_at"]:
                    if datetime.fromisoformat(row["expires_at"]) > now:
                        raise CompanionOwnershipConflictError(
                            "desktop_busy",
                            f"Desktop {canonical_target} is actively owned by {row['owner_id']} until {row['expires_at']}",
                        )
            db.execute(
                """
                INSERT INTO desktop_ownership(
                    canonical_target, status, owner_id, lease_token, execution_level,
                    acquired_at, expires_at, uncertain_reason, updated_at
                )
                VALUES(?, 'ACTIVE', ?, ?, ?, ?, ?, NULL, ?)
                ON CONFLICT(canonical_target) DO UPDATE SET
                    status='ACTIVE',
                    owner_id=excluded.owner_id,
                    lease_token=excluded.lease_token,
                    execution_level=excluded.execution_level,
                    acquired_at=excluded.acquired_at,
                    expires_at=excluded.expires_at,
                    uncertain_reason=NULL,
                    updated_at=excluded.updated_at
                """,
                (
                    canonical_target,
                    owner_id,
                    token,
                    execution_level.value,
                    now.isoformat(),
                    expires.isoformat(),
                    now.isoformat(),
                ),
            )
        return DesktopLease(
            canonical_target=canonical_target,
            owner_id=owner_id,
            lease_token=token,
            execution_level=execution_level,
            acquired_at=now,
            expires_at=expires,
        )

    def assert_lease_valid(self, lease: DesktopLease) -> None:
        now = utc_now()
        with self._tx() as db:
            row = db.execute(
                "SELECT status, lease_token, expires_at FROM desktop_ownership WHERE canonical_target=?",
                (lease.canonical_target,),
            ).fetchone()
            if (
                row is None
                or row["status"] != OwnershipStatus.ACTIVE.value
                or row["lease_token"] != lease.lease_token
                or (row["expires_at"] and datetime.fromisoformat(row["expires_at"]) <= now)
            ):
                raise CompanionOwnershipFencedError(
                    "lease_fenced",
                    f"Active lease token for {lease.canonical_target} is expired or superseded",
                )

    def release_lease(self, lease: DesktopLease) -> None:
        now = utc_now()
        with self._tx() as db:
            cur = db.execute(
                """
                UPDATE desktop_ownership
                SET status='FREE', owner_id=NULL, lease_token=NULL, execution_level=NULL,
                    acquired_at=NULL, expires_at=NULL, updated_at=?
                WHERE canonical_target=? AND status='ACTIVE' AND lease_token=?
                """,
                (now.isoformat(), lease.canonical_target, lease.lease_token),
            )
            if cur.rowcount != 1:
                raise CompanionOwnershipFencedError(
                    "lease_fenced",
                    f"Lease token for {lease.canonical_target} was expired, released, or superseded",
                )

    def mark_uncertain_held(self, lease: DesktopLease, *, reason: str) -> None:
        now = utc_now()
        with self._tx() as db:
            cur = db.execute(
                """
                UPDATE desktop_ownership
                SET status='UNCERTAIN_HELD', uncertain_reason=?, expires_at=NULL, updated_at=?
                WHERE canonical_target=? AND lease_token=?
                """,
                (reason, now.isoformat(), lease.canonical_target, lease.lease_token),
            )
            if cur.rowcount != 1:
                raise CompanionOwnershipFencedError(
                    "lease_fenced",
                    f"Cannot mark UNCERTAIN_HELD: lease token for {lease.canonical_target} is no longer active",
                )

    def record_audit_request(
        self,
        *,
        device_id: str,
        execution_level: ExecutionLevel,
        transport: str,
        route_name: str,
        service: str,
        method: str,
        path: str,
        mutating: bool,
        params: Any = None,
        body: Any = None,
        status_code: int | None = None,
        ctrl_ms: float | None = None,
        wall_ms: float | None = None,
        raw_bytes: int | None = None,
        error_code: str | None = None,
        uncertain: bool = False,
    ) -> int:
        now = utc_now().isoformat()
        with self._tx() as db:
            return int(
                db.execute(
                    """
                    INSERT INTO audit_requests(
                        recorded_at, device_id, execution_level, transport, route_name,
                        service, method, path, mutating, params_json, body_json,
                        status_code, ctrl_ms, wall_ms, raw_bytes, error_code, uncertain
                    )
                    VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        now,
                        device_id,
                        execution_level.value,
                        transport,
                        route_name,
                        service,
                        method,
                        path,
                        1 if mutating else 0,
                        serialize_redacted(params),
                        serialize_redacted(body),
                        status_code,
                        ctrl_ms,
                        wall_ms,
                        raw_bytes,
                        error_code,
                        1 if uncertain else 0,
                    ),
                ).lastrowid
            )

    def list_audit_entries(self, device_id: str | None = None, *, limit: int = 50) -> list[CompanionAuditEntry]:
        with self._tx() as db:
            if device_id is not None:
                rows = db.execute(
                    "SELECT * FROM audit_requests WHERE device_id=? ORDER BY seq DESC LIMIT ?",
                    (device_id, limit),
                ).fetchall()
            else:
                rows = db.execute(
                    "SELECT * FROM audit_requests ORDER BY seq DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [
            CompanionAuditEntry(
                seq=int(r["seq"]),
                recorded_at=r["recorded_at"],
                device_id=r["device_id"],
                execution_level=r["execution_level"],
                transport=r["transport"],
                route_name=r["route_name"],
                service=r["service"],
                method=r["method"],
                path=r["path"],
                mutating=bool(r["mutating"]),
                status_code=r["status_code"],
                ctrl_ms=r["ctrl_ms"],
                wall_ms=r["wall_ms"],
                raw_bytes=r["raw_bytes"],
                error_code=r["error_code"],
                uncertain=bool(r["uncertain"]),
            )
            for r in reversed(rows)
        ]
