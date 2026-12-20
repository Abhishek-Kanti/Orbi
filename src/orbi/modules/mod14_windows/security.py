"""MOD-14: Security policy, HMAC request authentication, allowlists, denylists, and kill-switch."""

from __future__ import annotations

import hashlib
import hmac
import os
import secrets
import threading
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from uuid import UUID

_LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "::1", "localhost"})

# Shells, script hosts, credential brokers, and elevated admin tools that must NEVER be automated.
HARD_DENIED_PROCESSES: frozenset[str] = frozenset(
    {
        "cmd.exe",
        "powershell.exe",
        "pwsh.exe",
        "windowsterminal.exe",
        "wscript.exe",
        "cscript.exe",
        "mshta.exe",
        "rundll32.exe",
        "regedit.exe",
        "mmc.exe",
        "consent.exe",
        "credentialuibroker.exe",
        "logonui.exe",
        "mstsc.exe",
        "taskmgr.exe",
        "bash.exe",
        "wsl.exe",
        "1password.exe",
        "keepass.exe",
        "keepassxc.exe",
        "bitwarden.exe",
        "lastpass.exe",
        "dashlane.exe",
        "nordpass.exe",
    }
)

DEFAULT_SENSITIVE_TITLE_PATTERNS: tuple[str, ...] = (
    "1password",
    "keepass",
    "bitwarden",
    "lastpass",
    "dashlane",
    "password",
    "passkey",
    "credential",
    "windows security",
    "user account control",
    "sign in",
    "log in",
    "two-factor",
    "2fa",
    "mfa",
    "authenticator",
    "private key",
    "recovery phrase",
    "seed phrase",
    "secret key",
    "payment",
    "checkout",
    "credit card",
    "banking",
)

# Safe default allowlisted Windows apps when the user has not customized the app allowlist.
DEFAULT_ALLOWED_APPS: dict[str, str] = {
    "notepad.exe": r"C:\Windows\System32\notepad.exe",
    "calc.exe": r"C:\Windows\System32\calc.exe",
}

HEADER_TIMESTAMP = "X-Orbi-Companion-Timestamp"
HEADER_NONCE = "X-Orbi-Companion-Nonce"
HEADER_TENANT = "X-Orbi-Companion-Tenant"
HEADER_USER = "X-Orbi-Companion-User"
HEADER_SIGNATURE = "X-Orbi-Companion-Signature"

MIN_COMPANION_SECRET_LEN = 16
MAX_AUTH_SKEW_SECONDS = 60.0
MAX_COMPANION_REQUEST_BYTES = 65_536


class CompanionSecurityError(PermissionError):
    """Raised when a MOD-14 request fails auth, allowlist, denylist, or ownership checks."""

    def __init__(self, message: str, *, error_code: str = "DESKTOP_SECURITY_DENIED", status_code: int = 403) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.status_code = status_code


class CompanionKillSwitchError(CompanionSecurityError):
    """Raised when the local kill-switch is active and blocks all desktop actions."""

    def __init__(self, message: str = "Windows Companion kill-switch is active") -> None:
        super().__init__(message, error_code="COMPANION_KILL_SWITCH_ACTIVE", status_code=423)


class CompanionOperationError(RuntimeError):
    """Structured non-security operational error from MOD-14 native/UIA operations."""

    def __init__(
        self,
        message: str,
        *,
        error_code: str = "DESKTOP_OPERATION_FAILED",
        status_code: int = 400,
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.status_code = status_code
        self.retryable = retryable


def validate_loopback_bind_host(host: str) -> str:
    """Ensure the companion binds strictly to a loopback interface."""
    cleaned = str(host or "").strip().lower()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    if cleaned not in _LOOPBACK_HOSTS:
        raise CompanionSecurityError(
            f"Refusing non-loopback companion bind host {host!r}; only 127.0.0.1, ::1, or localhost are allowed",
            error_code="COMPANION_NON_LOOPBACK_FORBIDDEN",
            status_code=403,
        )
    return cleaned


def validate_loopback_base_url(base_url: str) -> str:
    """Validate that a companion client URL targets localhost only over http/https."""
    cleaned = str(base_url or "").strip().rstrip("/")
    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    if scheme not in ("http", "https"):
        raise CompanionSecurityError(
            f"Invalid companion URL scheme {scheme!r}; only http/https allowed",
            error_code="COMPANION_INVALID_URL",
            status_code=400,
        )
    if parsed.username is not None or parsed.password is not None:
        raise CompanionSecurityError(
            "Embedded credentials in companion URL are forbidden",
            error_code="COMPANION_INVALID_URL",
            status_code=400,
        )
    host = (parsed.hostname or "").strip().lower()
    validate_loopback_bind_host(host)
    if parsed.port is None or not (1 <= parsed.port <= 65535):
        raise CompanionSecurityError(
            "Companion URL must specify an explicit valid port",
            error_code="COMPANION_INVALID_URL",
            status_code=400,
        )
    return cleaned


def validate_companion_secret(secret: str | bytes) -> bytes:
    """Ensure the shared HMAC authentication secret meets minimum entropy/length."""
    raw = secret.decode("utf-8") if isinstance(secret, bytes) else str(secret or "")
    cleaned = raw.strip()
    if len(cleaned) < MIN_COMPANION_SECRET_LEN:
        raise CompanionSecurityError(
            f"Companion shared secret must be at least {MIN_COMPANION_SECRET_LEN} non-whitespace characters",
            error_code="COMPANION_SECRET_WEAK",
            status_code=500,
        )
    return cleaned.encode("utf-8")


def _canonical_signing_message(
    *,
    method: str,
    path: str,
    timestamp: str,
    nonce: str,
    tenant_id: str,
    user_id: str,
    body: bytes,
) -> bytes:
    body_hash = hashlib.sha256(body).hexdigest()
    payload = "\n".join(
        [
            method.upper().strip(),
            path.strip(),
            timestamp.strip(),
            nonce.strip(),
            tenant_id.strip(),
            user_id.strip(),
            body_hash,
        ]
    )
    return payload.encode("utf-8")


def sign_companion_request(
    *,
    secret: str | bytes,
    method: str,
    path: str,
    tenant_id: UUID | str,
    user_id: UUID | str,
    body: bytes = b"",
    timestamp: int | None = None,
    nonce: str | None = None,
) -> dict[str, str]:
    """Produce HMAC-SHA256 authentication headers for a companion HTTP request."""
    key = validate_companion_secret(secret)
    ts_str = str(int(timestamp if timestamp is not None else time.time()))
    nonce_str = (nonce or secrets.token_hex(16)).strip()
    tid_str = str(UUID(str(tenant_id)))
    uid_str = str(UUID(str(user_id)))
    msg = _canonical_signing_message(
        method=method,
        path=path,
        timestamp=ts_str,
        nonce=nonce_str,
        tenant_id=tid_str,
        user_id=uid_str,
        body=body,
    )
    sig = hmac.new(key, msg, hashlib.sha256).hexdigest()
    return {
        HEADER_TIMESTAMP: ts_str,
        HEADER_NONCE: nonce_str,
        HEADER_TENANT: tid_str,
        HEADER_USER: uid_str,
        HEADER_SIGNATURE: sig,
    }


@dataclass(frozen=True)
class AuthenticatedCaller:
    """Verified tenant/user identity from a signed companion request."""

    tenant_id: UUID
    user_id: UUID
    nonce: str


class CompanionRequestAuthenticator:
    """Verifies HMAC-SHA256 signatures, clock skew, and single-use nonces."""

    def __init__(
        self,
        secret: str | bytes,
        *,
        max_skew_seconds: float = MAX_AUTH_SKEW_SECONDS,
        max_nonces: int = 10_000,
    ) -> None:
        self._key = validate_companion_secret(secret)
        self._max_skew = max(5.0, float(max_skew_seconds))
        self._max_nonces = max(100, int(max_nonces))
        self._lock = threading.Lock()
        self._seen_nonces: dict[str, float] = {}

    def verify(
        self,
        *,
        method: str,
        path: str,
        headers: Mapping[str, str],
        body: bytes,
        now: float | None = None,
    ) -> AuthenticatedCaller:
        """Verify headers and body digest; raises ``CompanionSecurityError`` (401) on any failure."""
        lower = {str(k).lower(): str(v) for k, v in headers.items()}
        ts_raw = lower.get(HEADER_TIMESTAMP.lower(), "").strip()
        nonce = lower.get(HEADER_NONCE.lower(), "").strip()
        tid_raw = lower.get(HEADER_TENANT.lower(), "").strip()
        uid_raw = lower.get(HEADER_USER.lower(), "").strip()
        sig = lower.get(HEADER_SIGNATURE.lower(), "").strip().lower()

        if not (ts_raw and nonce and tid_raw and uid_raw and sig):
            raise CompanionSecurityError(
                "Missing required companion authentication headers",
                error_code="COMPANION_AUTH_MISSING",
                status_code=401,
            )
        if len(nonce) < 8 or len(nonce) > 128:
            raise CompanionSecurityError(
                "Invalid companion authentication nonce",
                error_code="COMPANION_AUTH_INVALID",
                status_code=401,
            )

        try:
            ts_val = int(ts_raw)
        except ValueError:
            raise CompanionSecurityError(
                "Invalid companion authentication timestamp",
                error_code="COMPANION_AUTH_INVALID",
                status_code=401,
            ) from None

        current = time.time() if now is None else float(now)
        if abs(current - float(ts_val)) > self._max_skew:
            raise CompanionSecurityError(
                "Companion request timestamp outside allowed skew window",
                error_code="COMPANION_AUTH_EXPIRED",
                status_code=401,
            )

        try:
            tenant_id = UUID(tid_raw)
            user_id = UUID(uid_raw)
        except ValueError:
            raise CompanionSecurityError(
                "Invalid tenant_id or user_id header",
                error_code="COMPANION_AUTH_INVALID",
                status_code=401,
            ) from None

        expected_msg = _canonical_signing_message(
            method=method,
            path=path,
            timestamp=ts_raw,
            nonce=nonce,
            tenant_id=str(tenant_id),
            user_id=str(user_id),
            body=body,
        )
        expected_sig = hmac.new(self._key, expected_msg, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected_sig, sig):
            raise CompanionSecurityError(
                "Invalid companion request signature",
                error_code="COMPANION_AUTH_INVALID",
                status_code=401,
            )

        # Replay protection via bounded single-use nonce cache.
        with self._lock:
            cutoff = current - (self._max_skew * 2.0)
            if len(self._seen_nonces) >= self._max_nonces:
                self._seen_nonces = {
                    k: v for k, v in self._seen_nonces.items() if v >= cutoff
                }
                if len(self._seen_nonces) >= self._max_nonces:
                    # Evict oldest quarter if still saturated.
                    ordered = sorted(self._seen_nonces.items(), key=lambda kv: kv[1])
                    for old_k, _ in ordered[: max(1, len(ordered) // 4)]:
                        self._seen_nonces.pop(old_k, None)
            if nonce in self._seen_nonces and self._seen_nonces[nonce] >= cutoff:
                raise CompanionSecurityError(
                    "Replayed companion request nonce rejected",
                    error_code="COMPANION_AUTH_REPLAY",
                    status_code=401,
                )
            self._seen_nonces[nonce] = current

        return AuthenticatedCaller(tenant_id=tenant_id, user_id=user_id, nonce=nonce)


@dataclass
class KillSwitchState:
    """Thread-safe emergency kill-switch enforced before every desktop action."""

    active: bool = False
    reason: str | None = None
    activated_by: str | None = None
    activated_at: str | None = None
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False, compare=False)

    def engage(self, *, reason: str, activated_by: str) -> dict[str, Any]:
        with self._lock:
            if not self.active:
                self.active = True
                self.reason = (reason or "Emergency kill-switch engaged").strip()[:300]
                self.activated_by = activated_by
                self.activated_at = datetime.now(timezone.utc).isoformat()
            return {
                "active": self.active,
                "reason": self.reason,
                "activated_by": self.activated_by,
                "activated_at": self.activated_at,
            }

    def assert_not_engaged(self) -> None:
        with self._lock:
            if self.active:
                raise CompanionKillSwitchError(
                    f"Windows Companion kill-switch is active ({self.reason or 'halted'})"
                )

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "active": self.active,
                "reason": self.reason,
                "activated_by": self.activated_by,
                "activated_at": self.activated_at,
            }


def parse_allowed_apps(raw: str | Mapping[str, str] | Iterable[str] | None) -> dict[str, str]:
    """Parse allowlisted apps into ``{normalized_exe_name: resolved_or_alias_path}``."""
    if raw is None:
        return dict(DEFAULT_ALLOWED_APPS)
    result: dict[str, str] = {}
    if isinstance(raw, Mapping):
        items = list(raw.items())
    elif isinstance(raw, str):
        items = []
        for token in raw.split(","):
            part = token.strip()
            if not part:
                continue
            if "=" in part:
                k, v = part.split("=", 1)
                items.append((k.strip(), v.strip()))
            else:
                items.append((Path(part).name, part))
    else:
        items = [(Path(str(x).strip()).name, str(x).strip()) for x in raw if str(x).strip()]

    for name_raw, path_raw in items:
        exe_name = Path(name_raw).name.strip().lower()
        if not exe_name:
            continue
        if not exe_name.endswith(".exe"):
            exe_name = f"{exe_name}.exe"
        if exe_name in HARD_DENIED_PROCESSES:
            raise CompanionSecurityError(
                f"Process {exe_name!r} is hard-denied and cannot be allowlisted",
                error_code="DESKTOP_APP_HARD_DENIED",
                status_code=403,
            )
        target_path = path_raw.strip()
        if not target_path or target_path.lower() == exe_name:
            # Resolve known system default if only basename was provided.
            target_path = DEFAULT_ALLOWED_APPS.get(exe_name, exe_name)
        result[exe_name] = target_path
    return result


def parse_allowed_folders(raw: str | Iterable[str | Path] | None) -> tuple[Path, ...]:
    """Parse allowlisted local folder roots into canonical resolved ``Path`` objects."""
    if raw is None:
        return ()
    entries = (
        [x.strip() for x in raw.split(";") if x.strip()]
        if isinstance(raw, str)
        else [str(x).strip() for x in raw if str(x).strip()]
    )
    resolved: list[Path] = []
    seen: set[str] = set()
    for entry in entries:
        p = Path(entry).expanduser().resolve()
        key = os.path.normcase(str(p))
        if key not in seen:
            seen.add(key)
            resolved.append(p)
    return tuple(resolved)


class CompanionPolicy:
    """Fail-closed desktop application, folder, sensitive-window, and ownership policy."""

    def __init__(
        self,
        *,
        allowed_apps: str | Mapping[str, str] | Iterable[str] | None = None,
        allowed_folders: str | Iterable[str | Path] | None = None,
        sensitive_title_patterns: Iterable[str] = DEFAULT_SENSITIVE_TITLE_PATTERNS,
        allow_python_test_harness_scripts: bool = False,
    ) -> None:
        self._allowed_apps: dict[str, str] = parse_allowed_apps(allowed_apps)
        self._allowed_folders: tuple[Path, ...] = parse_allowed_folders(allowed_folders)
        self._sensitive_title_patterns: tuple[str, ...] = tuple(
            p.strip().lower() for p in sensitive_title_patterns if p and p.strip()
        )
        self._allow_python_test_harness_scripts = bool(allow_python_test_harness_scripts)

    @property
    def allowed_app_names(self) -> tuple[str, ...]:
        return tuple(sorted(self._allowed_apps.keys()))

    @property
    def allowed_folders(self) -> tuple[Path, ...]:
        return self._allowed_folders

    def is_path_in_allowed_folders(self, path: str | Path) -> bool:
        """Return True iff ``path`` resolves strictly inside one of the allowlisted folders."""
        if not self._allowed_folders:
            return False
        try:
            candidate = Path(path).expanduser().resolve()
        except Exception:
            return False
        cand_norm = os.path.normcase(str(candidate))
        for root in self._allowed_folders:
            root_norm = os.path.normcase(str(root))
            if cand_norm == root_norm or cand_norm.startswith(root_norm.rstrip("\\/") + os.sep):
                return True
        return False

    def validate_folder_path(self, raw_path: str) -> Path:
        """Validate that a file or folder argument lies inside an allowlisted folder."""
        cleaned = str(raw_path or "").strip()
        if not cleaned or any(ch in cleaned for ch in ("\x00", "\r", "\n")):
            raise CompanionSecurityError(
                "Invalid file path argument",
                error_code="DESKTOP_PATH_INVALID",
                status_code=400,
            )
        if not self._allowed_folders:
            raise CompanionSecurityError(
                "No allowed folders are configured; file path arguments are blocked fail-closed",
                error_code="DESKTOP_FOLDER_NOT_ALLOWED",
                status_code=403,
            )
        candidate = Path(cleaned).expanduser().resolve()
        if not self.is_path_in_allowed_folders(candidate):
            raise CompanionSecurityError(
                f"Path {str(candidate)!r} is outside the configured allowed folders",
                error_code="DESKTOP_FOLDER_NOT_ALLOWED",
                status_code=403,
            )
        return candidate

    def is_sensitive_window(self, *, process_name: str, title: str) -> tuple[bool, str | None]:
        """Return ``(True, reason)`` if the window matches the sensitive-window denylist."""
        proc = Path(process_name or "").name.strip().lower()
        if proc in HARD_DENIED_PROCESSES:
            return True, f"Process {proc!r} is on the sensitive/hard-denied denylist"
        lower_title = (title or "").strip().lower()
        for pat in self._sensitive_title_patterns:
            if pat in lower_title:
                return True, f"Window title matches sensitive denylist pattern {pat!r}"
        return False, None

    def is_process_allowed(self, *, process_name: str, executable_path: str | None = None) -> bool:
        """Return True iff the process is explicitly allowlisted and NOT hard-denied."""
        proc = Path(process_name or "").name.strip().lower()
        if not proc or proc in HARD_DENIED_PROCESSES:
            return False
        if proc not in self._allowed_apps:
            return False
        configured = self._allowed_apps[proc]
        if executable_path:
            try:
                actual = Path(executable_path).resolve()
                expected = Path(configured).resolve() if Path(configured).is_absolute() else None
                if expected is not None and os.path.normcase(str(actual)) == os.path.normcase(str(expected)):
                    return True
                # Allow modern Windows Store / SystemApps packaged versions of allowlisted OS apps
                # (e.g., Windows 11 Notepad.exe under C:\Program Files\WindowsApps\Microsoft.WindowsNotepad_...)
                # or executables inside allowlisted folders.
                actual_norm = os.path.normcase(str(actual))
                if proc in DEFAULT_ALLOWED_APPS and (
                    actual_norm.startswith(os.path.normcase(r"C:\Windows") + os.sep)
                    or actual_norm.startswith(os.path.normcase(r"C:\Program Files\WindowsApps") + os.sep)
                ):
                    return True
                if self.is_path_in_allowed_folders(actual):
                    return True
                # For explicitly configured absolute path, require exact match unless in allowed folder.
                if expected is not None:
                    return False
            except Exception:
                return False
        return True

    def assert_window_authorized(
        self,
        *,
        process_name: str,
        title: str,
        executable_path: str | None = None,
    ) -> None:
        """Fail closed if a window is sensitive-denied or not in the application allowlist."""
        is_sens, reason = self.is_sensitive_window(process_name=process_name, title=title)
        if is_sens:
            raise CompanionSecurityError(
                f"Access denied to sensitive window: {reason}",
                error_code="DESKTOP_SENSITIVE_WINDOW_DENIED",
                status_code=403,
            )
        if not self.is_process_allowed(process_name=process_name, executable_path=executable_path):
            raise CompanionSecurityError(
                f"Application {process_name!r} is not in the companion application allowlist",
                error_code="DESKTOP_APP_NOT_ALLOWED",
                status_code=403,
            )

    def resolve_launch_command(
        self,
        *,
        app_name: str,
        file_path: str | None = None,
        extra_args: Iterable[str] = (),
    ) -> tuple[str, list[str], Path | None]:
        """Validate and resolve a safe ``subprocess.Popen(..., shell=False)`` argv for an allowlisted app."""
        cleaned = str(app_name or "").strip()
        if not cleaned or any(ch in cleaned for ch in ("\x00", "\r", "\n", "|", "&", ";", "`")):
            raise CompanionSecurityError(
                "Invalid application name",
                error_code="DESKTOP_APP_NOT_ALLOWED",
                status_code=403,
            )
        exe_key = Path(cleaned).name.lower()
        if not exe_key.endswith(".exe"):
            exe_key = f"{exe_key}.exe"
        if exe_key in HARD_DENIED_PROCESSES:
            raise CompanionSecurityError(
                f"Application {exe_key!r} is hard-denied",
                error_code="DESKTOP_APP_HARD_DENIED",
                status_code=403,
            )
        if exe_key not in self._allowed_apps:
            raise CompanionSecurityError(
                f"Application {app_name!r} is not in the companion application allowlist",
                error_code="DESKTOP_APP_NOT_ALLOWED",
                status_code=403,
            )

        configured_target = self._allowed_apps[exe_key]
        exe_path = Path(configured_target)
        if not exe_path.is_absolute():
            raise CompanionSecurityError(
                f"Allowlisted application {exe_key!r} must map to an absolute executable path",
                error_code="DESKTOP_APP_NOT_ALLOWED",
                status_code=403,
            )
        resolved_exe = exe_path.resolve()
        if not resolved_exe.exists() or not resolved_exe.is_file():
            raise CompanionOperationError(
                f"Allowlisted executable {str(resolved_exe)!r} was not found on disk",
                error_code="DESKTOP_APP_EXECUTABLE_MISSING",
                status_code=404,
            )

        # Non-default apps must reside inside an allowlisted folder unless explicitly trusted by config.
        if exe_key not in DEFAULT_ALLOWED_APPS and self._allowed_folders:
            if not self.is_path_in_allowed_folders(resolved_exe) and not self._allow_python_test_harness_scripts:
                raise CompanionSecurityError(
                    f"Executable {str(resolved_exe)!r} is outside configured allowed folders",
                    error_code="DESKTOP_FOLDER_NOT_ALLOWED",
                    status_code=403,
                )

        argv = [str(resolved_exe)]
        validated_file: Path | None = None
        if file_path is not None and str(file_path).strip():
            validated_file = self.validate_folder_path(file_path)
            argv.append(str(validated_file))

        # Only permit validated path args in extra_args (never arbitrary shell/command flags).
        for raw_arg in extra_args:
            arg = str(raw_arg or "").strip()
            if not arg:
                continue
            if not self._allow_python_test_harness_scripts:
                raise CompanionSecurityError(
                    "Arbitrary command-line arguments are forbidden; use file_path inside an allowlisted folder",
                    error_code="DESKTOP_ARGS_FORBIDDEN",
                    status_code=403,
                )
            if arg.startswith("-"):
                raise CompanionSecurityError(
                    f"Command-line flag {arg!r} is forbidden",
                    error_code="DESKTOP_ARGS_FORBIDDEN",
                    status_code=403,
                )
            argv.append(str(self.validate_folder_path(arg)))

        return exe_key, argv, validated_file
