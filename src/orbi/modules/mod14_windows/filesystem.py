"""MOD-14: Governed Windows filesystem inspection, bounded search, reading, safe mutations, and Recycle Bin ops.

Strictly enforces:
- Approved roots only (default: user's Downloads, Documents, Desktop).
- Path traversal rejection (no ``..`` escape, no UNC/device paths, no ADS/drive-prefixed relative paths).
- Symlink / Windows junction (reparse point) escape rejection on every path component and directory walk.
- Bounded scan, recursion depth, timeout, byte, and character ceilings.
- Explicit encoding detection and binary/unsupported file rejection (never executes files).
- Preview-first destructive operations with cryptographic target-fingerprint revalidation immediately
  before execution (defeats TOCTOU changes between preview and approval).
- Recycle Bin deletion by default via native Windows ``SHFileOperationW(FO_DELETE, FOF_ALLOWUNDO)``
  and verified conflict-safe restoration from ``$Recycle.Bin``.
- Kill-switch enforcement before every operation.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import stat
import struct
import threading
import time
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from orbi.modules.mod14_windows.security import (
    CompanionOperationError,
    CompanionSecurityError,
    KillSwitchState,
)

_FILE_ATTRIBUTE_READONLY = 0x0001
_FILE_ATTRIBUTE_HIDDEN = 0x0002
_FILE_ATTRIBUTE_REPARSE_POINT = 0x0400

_MAX_LIST_LIMIT = 100
_DEFAULT_LIST_LIMIT = 25
_MAX_SCAN_ENTRIES = 5000

_DEFAULT_SEARCH_DEPTH = 4
_MAX_SEARCH_DEPTH = 8
_DEFAULT_SEARCH_LIMIT = 50
_MAX_SEARCH_LIMIT = 100
_DEFAULT_SEARCH_TIMEOUT_SECONDS = 5.0
_MAX_SEARCH_TIMEOUT_SECONDS = 10.0

_DEFAULT_READ_PREVIEW_BYTES = 16_384
_MAX_READ_PREVIEW_BYTES = 32_768
_MAX_READ_PREVIEW_CHARS = 24_000
_DEFAULT_CHUNK_BYTES = 16_384
_MAX_CHUNK_BYTES = 65_536
_MAX_CHUNK_CHARS = 32_000
_DEFAULT_CHUNK_LINES = 120
_MAX_CHUNK_LINES = 400
_FULL_HASH_MAX_BYTES = 4 * 1024 * 1024  # 4 MiB full hash; larger files use edge hash + stat identity
_PREVIEW_DIR_MAX_DEPTH = 16

APPROVED_ROOT_NAMES: tuple[str, ...] = ("downloads", "documents", "desktop")

_VALID_SORT_MODES: frozenset[str] = frozenset(
    {"modified_desc", "modified_asc", "name_asc", "name_desc", "size_desc"}
)
_VALID_ENTRY_TYPES: frozenset[str] = frozenset({"all", "file", "directory"})

_PROTECTED_ENTRY_NAMES: frozenset[str] = frozenset(
    {
        "desktop.ini",
        "ntuser.dat",
        "ntuser.ini",
        "thumbs.db",
        "$recycle.bin",
        "pagefile.sys",
        "hiberfil.sys",
        "swapfile.sys",
        "bootmgr",
    }
)

_WINDOWS_RESERVED_DEVICE_NAMES: frozenset[str] = frozenset(
    {
        "con",
        "prn",
        "aux",
        "nul",
        *(f"com{i}" for i in range(1, 10)),
        *(f"lpt{i}" for i in range(1, 10)),
    }
)

_INVALID_WIN_FILENAME_CHARS: frozenset[str] = frozenset('<>:"/\\|?*')

_TEXT_EXTENSIONS: frozenset[str] = frozenset(
    {
        ".txt",
        ".md",
        ".markdown",
        ".rst",
        ".json",
        ".jsonl",
        ".ndjson",
        ".csv",
        ".tsv",
        ".py",
        ".pyi",
        ".js",
        ".mjs",
        ".cjs",
        ".jsx",
        ".ts",
        ".tsx",
        ".yaml",
        ".yml",
        ".toml",
        ".ini",
        ".cfg",
        ".conf",
        ".properties",
        ".xml",
        ".svg",
        ".html",
        ".htm",
        ".css",
        ".scss",
        ".less",
        ".sql",
        ".log",
        ".sh",
        ".bash",
        ".zsh",
        ".ps1",
        ".psm1",
        ".bat",
        ".cmd",
        ".c",
        ".h",
        ".cpp",
        ".cc",
        ".hpp",
        ".cs",
        ".go",
        ".rs",
        ".java",
        ".kt",
        ".rb",
        ".php",
        ".r",
        ".lua",
        ".swift",
        ".dart",
        ".graphql",
        ".tf",
        ".env",
        ".gitignore",
        ".gitattributes",
        ".editorconfig",
        ".dockerfile",
    }
)

_TEXT_EXACT_FILENAMES: frozenset[str] = frozenset(
    {
        "readme",
        "license",
        "notice",
        "changelog",
        "makefile",
        "dockerfile",
        "procfile",
        ".gitignore",
        ".editorconfig",
    }
)

_BINARY_EXTENSIONS: frozenset[str] = frozenset(
    {
        ".exe",
        ".dll",
        ".so",
        ".dylib",
        ".sys",
        ".msi",
        ".cab",
        ".bin",
        ".dat",
        ".pyc",
        ".pyo",
        ".pyd",
        ".class",
        ".o",
        ".obj",
        ".lib",
        ".a",
        ".png",
        ".jpg",
        ".jpeg",
        ".gif",
        ".webp",
        ".bmp",
        ".ico",
        ".tif",
        ".tiff",
        ".heic",
        ".pdf",
        ".zip",
        ".7z",
        ".rar",
        ".tar",
        ".gz",
        ".bz2",
        ".xz",
        ".zst",
        ".mp3",
        ".wav",
        ".flac",
        ".ogg",
        ".aac",
        ".mp4",
        ".mkv",
        ".avi",
        ".mov",
        ".webm",
        ".docx",
        ".xlsx",
        ".pptx",
        ".doc",
        ".xls",
        ".ppt",
        ".odt",
        ".ods",
        ".sqlite",
        ".sqlite3",
        ".db",
        ".mdb",
        ".iso",
        ".img",
        ".vhd",
        ".vhdx",
        ".ttf",
        ".otf",
        ".woff",
        ".woff2",
        ".lnk",
    }
)


@dataclass(frozen=True)
class _RecycleBinEntry:
    record_id: str
    tenant_id: UUID | None
    user_id: UUID | None
    drive: str
    sid: str
    info_filename: str
    data_filename: str
    original_full_path: str
    root_key: str
    relative_path: str
    name: str
    entry_type: str
    size_bytes: int
    deleted_at_utc: str
    deleted_filetime: int


def default_approved_fs_roots(home_dir: Path | None = None) -> dict[str, Path]:
    """Return canonical resolved paths for the approved user directories."""
    base = (home_dir or Path.home()).expanduser().resolve()
    return {
        "downloads": (base / "Downloads").resolve(),
        "documents": (base / "Documents").resolve(),
        "desktop": (base / "Desktop").resolve(),
    }


def _is_within_root(candidate: Path, root: Path) -> bool:
    cand_norm = os.path.normcase(str(candidate))
    root_norm = os.path.normcase(str(root)).rstrip("\\/")
    return cand_norm == root_norm or cand_norm.startswith(root_norm + os.sep)


def _is_reparse_or_symlink(path: Path) -> bool:
    """Return True if ``path`` is a POSIX symlink or Windows junction/reparse point."""
    try:
        st = os.lstat(path)
    except OSError:
        return False
    if stat.S_ISLNK(st.st_mode):
        return True
    file_attrs = getattr(st, "st_file_attributes", 0)
    return bool(file_attrs & _FILE_ATTRIBUTE_REPARSE_POINT)


def _iso_utc(timestamp: float) -> str:
    return datetime.fromtimestamp(float(timestamp), tz=timezone.utc).isoformat()


def _parse_iso_timestamp(raw: str | None, *, field_name: str) -> float | None:
    if raw is None or not str(raw).strip():
        return None
    cleaned = str(raw).strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(cleaned)
    except ValueError as exc:
        raise CompanionOperationError(
            f"Invalid ISO-8601 timestamp for {field_name}: {raw!r}",
            error_code="FS_INVALID_ARGUMENT",
            status_code=400,
        ) from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _normalize_root_name(raw: str | None) -> str:
    cleaned = str(raw or "").strip().lower()
    if cleaned in ("downloads", "download"):
        return "downloads"
    if cleaned in ("documents", "document", "my documents"):
        return "documents"
    if cleaned in ("desktop",):
        return "desktop"
    return cleaned


def _format_human_size(size_bytes: int) -> str:
    size = max(0, int(size_bytes))
    if size < 1024:
        return f"{size} B"
    for unit in ("KB", "MB", "GB", "TB"):
        size_f = size / 1024.0
        if size_f < 1024.0 or unit == "TB":
            return f"{size_f:.1f} {unit}"
        size = int(size_f)
    return f"{size_bytes} B"


def _validate_single_filename(name: str) -> str:
    """Validate a single Windows filename (for ``fs.rename``) against traversal and invalid/reserved names."""
    cleaned = str(name or "")
    if not cleaned or not cleaned.strip():
        raise CompanionOperationError(
            "new_name must not be empty",
            error_code="FS_INVALID_FILENAME",
            status_code=400,
        )
    if cleaned in (".", ".."):
        raise CompanionOperationError(
            f"Filename {cleaned!r} is forbidden",
            error_code="FS_INVALID_FILENAME",
            status_code=400,
        )
    if len(cleaned) > 255:
        raise CompanionOperationError(
            "Filename exceeds Windows 255-character limit",
            error_code="FS_INVALID_FILENAME",
            status_code=400,
        )
    if any(ord(ch) < 32 or ch in _INVALID_WIN_FILENAME_CHARS for ch in cleaned):
        raise CompanionOperationError(
            f"Filename {cleaned!r} contains invalid Windows characters or path separators",
            error_code="FS_INVALID_FILENAME",
            status_code=400,
        )
    if cleaned.endswith(".") or cleaned.endswith(" "):
        raise CompanionOperationError(
            f"Filename {cleaned!r} cannot end with a dot or space on Windows",
            error_code="FS_INVALID_FILENAME",
            status_code=400,
        )
    stem = cleaned.split(".", 1)[0].strip().lower()
    if stem in _WINDOWS_RESERVED_DEVICE_NAMES:
        raise CompanionOperationError(
            f"Filename {cleaned!r} uses a Windows reserved device name",
            error_code="FS_INVALID_FILENAME",
            status_code=400,
        )
    if cleaned.lower() in _PROTECTED_ENTRY_NAMES:
        raise CompanionSecurityError(
            f"Filename {cleaned!r} is a protected Windows system name",
            error_code="FS_PROTECTED_PATH_DENIED",
            status_code=403,
        )
    return cleaned


def _current_user_sid() -> str:
    import win32api
    import win32security

    tok = win32security.OpenProcessToken(
        win32api.GetCurrentProcess(), win32security.TOKEN_QUERY
    )
    try:
        sid_obj = win32security.GetTokenInformation(tok, win32security.TokenUser)[0]
        return str(win32security.ConvertSidToStringSid(sid_obj))
    finally:
        win32api.CloseHandle(tok)


def _recycle_bin_dir_for_drive(drive: str, sid: str) -> Path:
    clean_drive = str(drive).rstrip("\\/")
    return Path(f"{clean_drive}\\{'$'}Recycle.Bin") / sid


def _parse_recycle_info_file(info_path: Path) -> tuple[int, int, str] | None:
    """Parse a Windows Vista/10/11 ``$I*`` metadata file -> ``(size_bytes, deleted_filetime, original_path)``."""
    try:
        raw = info_path.read_bytes()
    except OSError:
        return None
    if len(raw) < 28:
        return None
    version, size_bytes, deleted_ft = struct.unpack_from("<QQQ", raw, 0)
    if version == 2:
        if len(raw) < 28:
            return None
        path_chars = struct.unpack_from("<I", raw, 24)[0]
        path_bytes = raw[28 : 28 + path_chars * 2]
        orig_path = path_bytes.decode("utf-16-le", errors="ignore").rstrip("\x00")
    elif version == 1:
        orig_path = raw[24:].decode("utf-16-le", errors="ignore").split("\x00", 1)[0]
    else:
        return None
    if not orig_path:
        return None
    return int(size_bytes), int(deleted_ft), orig_path


def _filetime_to_iso_utc(ft_int: int) -> str:
    epoch_ticks = 116444736000000000
    if ft_int <= epoch_ticks:
        return datetime.now(timezone.utc).isoformat()
    secs = (ft_int - epoch_ticks) / 10_000_000.0
    try:
        return datetime.fromtimestamp(secs, tz=timezone.utc).isoformat()
    except (OSError, OverflowError, ValueError):
        return datetime.now(timezone.utc).isoformat()


def _detect_text_or_binary(path: Path, sample: bytes) -> tuple[bool, str | None, bool]:
    """Inspect extension and sample bytes -> ``(is_text, encoding_used, fallback_used)``."""
    ext = path.suffix.lower()
    if ext in _BINARY_EXTENSIONS:
        return False, None, False
    if not sample:
        return True, "utf-8", False

    # Check explicit Unicode BOMs first.
    if sample.startswith(b"\xef\xbb\xbf"):
        return True, "utf-8-sig", False
    if sample.startswith((b"\xff\xfe\x00\x00", b"\x00\x00\xfe\xff")):
        return True, "utf-32", False
    if sample.startswith((b"\xff\xfe", b"\xfe\xff")):
        return True, "utf-16", False

    # NUL byte without UTF-16/UTF-32 BOM is a strong binary indicator.
    if b"\x00" in sample:
        return False, None, False

    # Try strict UTF-8 first.
    try:
        decoded = sample.decode("utf-8")
        if _has_excessive_control_chars(decoded):
            return False, None, False
        return True, "utf-8", False
    except UnicodeDecodeError:
        pass

    # Try charset_normalizer if installed.
    try:
        from charset_normalizer import from_bytes

        best = from_bytes(sample).best()
        if best is not None and best.encoding:
            enc = str(best.encoding)
            decoded = sample.decode(enc, errors="strict")
            if not _has_excessive_control_chars(decoded):
                return True, enc, True
    except Exception:
        pass

    # Controlled fallback for legacy Windows ANSI / cp1252 text files ONLY if clearly known text ext or printable.
    is_known_text = ext in _TEXT_EXTENSIONS or path.name.lower() in _TEXT_EXACT_FILENAMES
    try:
        decoded_cp = sample.decode("cp1252")
        if not _has_excessive_control_chars(decoded_cp) and (is_known_text or _printable_ratio(decoded_cp) >= 0.90):
            return True, "cp1252", True
    except UnicodeDecodeError:
        pass

    return False, None, False


def _has_excessive_control_chars(text: str) -> bool:
    if not text:
        return False
    bad = sum(1 for ch in text if ord(ch) < 32 and ch not in ("\n", "\r", "\t", "\f", "\b"))
    return (bad / len(text)) > 0.05


def _printable_ratio(text: str) -> float:
    if not text:
        return 1.0
    ok = sum(1 for ch in text if ch.isprintable() or ch in ("\n", "\r", "\t"))
    return ok / len(text)


def _compute_file_content_digest(path: Path, size_bytes: int) -> tuple[str, bool]:
    """Return ``(sha256_hex, is_full_file_hash)`` without loading large files into RAM."""
    h = hashlib.sha256()
    if size_bytes <= _FULL_HASH_MAX_BYTES:
        with path.open("rb") as fh:
            while True:
                chunk = fh.read(65_536)
                if not chunk:
                    break
                h.update(chunk)
        return h.hexdigest(), True

    # Bounded edge hash for >4 MiB files (still combined with exact size + mtime_ns + ctime_ns).
    with path.open("rb") as fh:
        h.update(fh.read(65_536))
        if size_bytes > 65_536:
            fh.seek(max(0, size_bytes - 65_536))
            h.update(fh.read(65_536))
    return h.hexdigest(), False


class GovernedFilesystemInspector:
    """Governed Windows filesystem controller strictly scoped to approved user directories."""

    def __init__(
        self,
        *,
        kill_switch: KillSwitchState,
        approved_roots: Mapping[str, Path | str] | None = None,
        max_scan_entries: int = _MAX_SCAN_ENTRIES,
    ) -> None:
        self._kill_switch = kill_switch
        raw_roots = (
            approved_roots
            if approved_roots is not None
            else default_approved_fs_roots()
        )
        self._roots: dict[str, Path] = {
            _normalize_root_name(name): Path(p).expanduser().resolve()
            for name, p in raw_roots.items()
            if _normalize_root_name(name)
        }
        self._max_scan_entries = max(50, int(max_scan_entries))
        self._recycle_lock = threading.Lock()
        self._recycle_records: dict[str, _RecycleBinEntry] = {}

    @property
    def approved_root_names(self) -> tuple[str, ...]:
        return tuple(sorted(self._roots.keys()))

    def _validate_target_path(
        self,
        *,
        root: str,
        relative_path: str | None = None,
        allow_missing_leaf: bool = False,
    ) -> tuple[str, Path, Path]:
        """Resolve ``(root, relative_path)`` safely inside the approved root without symlink escapes."""
        root_key = _normalize_root_name(root)
        if root_key not in self._roots:
            raise CompanionSecurityError(
                f"Directory root {root!r} is not allowed; approved roots: {', '.join(self.approved_root_names)}",
                error_code="FS_ROOT_NOT_ALLOWED",
                status_code=403,
            )
        root_path = self._roots[root_key]
        if not root_path.exists() or not root_path.is_dir():
            raise CompanionOperationError(
                f"Approved directory {root_key!r} does not exist or is not a directory",
                error_code="FS_DIRECTORY_NOT_FOUND",
                status_code=404,
            )

        rel_raw = str(relative_path or "").strip()
        if not rel_raw or rel_raw in (".", "./", ".\\"):
            return root_key, root_path, root_path

        if any(ch in rel_raw for ch in ("\x00", "\r", "\n")):
            raise CompanionSecurityError(
                "Invalid filesystem path characters",
                error_code="FS_PATH_INVALID",
                status_code=400,
            )
        if rel_raw.startswith(("\\\\", "//", "\\\\?\\", "\\\\.\\")):
            raise CompanionSecurityError(
                "UNC and device paths are forbidden",
                error_code="FS_PATH_NOT_ALLOWED",
                status_code=403,
            )

        candidate_raw = Path(rel_raw)
        if candidate_raw.is_absolute():
            # Reject absolute paths outside the chosen approved root.
            try:
                resolved_abs = Path(os.path.realpath(candidate_raw))
            except OSError as exc:
                raise CompanionSecurityError(
                    "Invalid absolute path",
                    error_code="FS_PATH_NOT_ALLOWED",
                    status_code=403,
                ) from exc
            if not _is_within_root(resolved_abs, root_path):
                raise CompanionSecurityError(
                    f"Absolute path is outside approved root {root_key!r}",
                    error_code="FS_PATH_TRAVERSAL_DENIED",
                    status_code=403,
                )
            rel_parts = resolved_abs.relative_to(root_path).parts
        else:
            # Reject explicit drive prefix, ADS colons, or parent traversal parts.
            if ":" in rel_raw:
                raise CompanionSecurityError(
                    "Drive-prefixed or alternate-data-stream paths are forbidden",
                    error_code="FS_PATH_NOT_ALLOWED",
                    status_code=403,
                )
            rel_parts = candidate_raw.parts
            if any(part == ".." for part in rel_parts):
                raise CompanionSecurityError(
                    "Path traversal ('..') outside approved root is forbidden",
                    error_code="FS_PATH_TRAVERSAL_DENIED",
                    status_code=403,
                )

        # Walk every component from root_path down, blocking symlinks/junctions escaping root_path.
        current = root_path
        for idx, part in enumerate(rel_parts):
            if part in ("", "."):
                continue
            if ":" in part:
                raise CompanionSecurityError(
                    "Alternate data stream path syntax is forbidden",
                    error_code="FS_PATH_NOT_ALLOWED",
                    status_code=403,
                )
            current = current / part
            if _is_reparse_or_symlink(current):
                real_step = Path(os.path.realpath(current))
                if not _is_within_root(real_step, root_path):
                    raise CompanionSecurityError(
                        f"Symlink or junction {part!r} points outside approved root {root_key!r}",
                        error_code="FS_UNSAFE_SYMLINK_BLOCKED",
                        status_code=403,
                    )
                # For mutations targeting a leaf that is itself a symlink, reject mutating through symlinks
                # if it does not stay inside root.
                if idx == len(rel_parts) - 1 and allow_missing_leaf:
                    continue

        real_target = Path(os.path.realpath(current))
        if not _is_within_root(real_target, root_path):
            raise CompanionSecurityError(
                f"Resolved path escapes approved root {root_key!r}",
                error_code="FS_PATH_TRAVERSAL_DENIED",
                status_code=403,
            )
        # Preserve non-followed leaf path when leaf is an internal symlink or non-existent target
        # while guaranteeing its parent resolves strictly inside root_path.
        parent_real = Path(os.path.realpath(current.parent))
        if not _is_within_root(parent_real, root_path):
            raise CompanionSecurityError(
                f"Resolved parent path escapes approved root {root_key!r}",
                error_code="FS_PATH_TRAVERSAL_DENIED",
                status_code=403,
            )
        final_target = (parent_real / current.name) if allow_missing_leaf else real_target
        if not _is_within_root(final_target, root_path):
            raise CompanionSecurityError(
                f"Target path escapes approved root {root_key!r}",
                error_code="FS_PATH_TRAVERSAL_DENIED",
                status_code=403,
            )
        return root_key, root_path, final_target

    def _assert_not_symlink_target(self, target: Path, root_key: str) -> None:
        if _is_reparse_or_symlink(target):
            raise CompanionSecurityError(
                f"Refusing to mutate or delete symlink/junction {target.name!r} inside {root_key!r}",
                error_code="FS_UNSAFE_SYMLINK_BLOCKED",
                status_code=403,
            )

    def _assert_not_protected_entry(self, target: Path, root_path: Path, root_key: str) -> None:
        if os.path.normcase(str(target)) == os.path.normcase(str(root_path)):
            raise CompanionSecurityError(
                f"Refusing to mutate or delete the approved root directory {root_key!r} itself",
                error_code="FS_PROTECTED_PATH_DENIED",
                status_code=403,
            )
        if target.name.lower() in _PROTECTED_ENTRY_NAMES:
            raise CompanionSecurityError(
                f"Refusing to mutate or delete protected Windows entry {target.name!r}",
                error_code="FS_PROTECTED_PATH_DENIED",
                status_code=403,
            )

    def _entry_metadata(
        self,
        *,
        entry_path: Path,
        root_key: str,
        root_path: Path,
        st: os.stat_result,
        include_fingerprint: bool = False,
    ) -> dict[str, Any]:
        is_dir = stat.S_ISDIR(st.st_mode)
        is_link = stat.S_ISLNK(st.st_mode) or bool(
            getattr(st, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT
        )
        file_attrs = getattr(st, "st_file_attributes", 0)
        rel_str = str(entry_path.relative_to(root_path)).replace("\\", "/")
        ext = "" if is_dir else entry_path.suffix.lower()
        if is_link:
            file_kind = "symlink"
        elif is_dir:
            file_kind = "directory"
        elif ext in _BINARY_EXTENSIONS:
            file_kind = "binary"
        elif ext in _TEXT_EXTENSIONS or entry_path.name.lower() in _TEXT_EXACT_FILENAMES:
            file_kind = "text"
        else:
            file_kind = "unknown"

        rec: dict[str, Any] = {
            "name": entry_path.name,
            "relative_path": rel_str,
            "root": root_key,
            "entry_type": "directory" if is_dir else "file",
            "file_kind": file_kind,
            "size_bytes": 0 if is_dir else int(st.st_size),
            "modified_at": _iso_utc(st.st_mtime),
            "modified_epoch": round(float(st.st_mtime), 6),
            "created_at": _iso_utc(st.st_ctime),
            "extension": ext,
            "is_readonly": bool(file_attrs & _FILE_ATTRIBUTE_READONLY),
            "is_hidden": bool(file_attrs & _FILE_ATTRIBUTE_HIDDEN),
            "is_symlink": is_link,
        }
        if include_fingerprint:
            fp_info = self._compute_target_identity(
                target=entry_path,
                root_key=root_key,
                root_path=root_path,
                st=st,
                reject_unsafe_symlinks=False,
            )
            rec["target_fingerprint"] = fp_info["target_fingerprint"]
        return rec

    def _compute_target_identity(
        self,
        *,
        target: Path,
        root_key: str,
        root_path: Path,
        st: os.stat_result | None = None,
        reject_unsafe_symlinks: bool = True,
    ) -> dict[str, Any]:
        """Compute a deterministic target fingerprint and (for directories) bounded item/size summary."""
        try:
            st_live = st if st is not None else os.lstat(target)
        except PermissionError as exc:
            raise CompanionSecurityError(
                f"Permission denied accessing {target.name!r}",
                error_code="FS_ACCESS_DENIED",
                status_code=403,
            ) from exc
        except FileNotFoundError as exc:
            raise CompanionOperationError(
                f"Entry {target.name!r} not found inside {root_key!r}",
                error_code="FS_ENTRY_NOT_FOUND",
                status_code=404,
            ) from exc

        rel_str = str(target.relative_to(root_path)).replace("\\", "/")
        is_dir = stat.S_ISDIR(st_live.st_mode)
        mtime_ns = str(int(getattr(st_live, "st_mtime_ns", int(st_live.st_mtime * 1e9))))
        ctime_ns = str(int(getattr(st_live, "st_ctime_ns", int(st_live.st_ctime * 1e9))))
        ino_str = str(int(getattr(st_live, "st_ino", 0)))

        if not is_dir:
            size_b = int(st_live.st_size)
            try:
                content_digest, is_full_hash = _compute_file_content_digest(target, size_b)
            except PermissionError as exc:
                raise CompanionSecurityError(
                    f"Permission denied reading {rel_str!r}",
                    error_code="FS_ACCESS_DENIED",
                    status_code=403,
                ) from exc
            except OSError as exc:
                raise CompanionOperationError(
                    f"Failed reading {rel_str!r} for identity verification: {exc}",
                    error_code="FS_READ_FAILED",
                    status_code=500,
                ) from exc

            payload = {
                "entry_type": "file",
                "root": root_key,
                "relative_path": rel_str.lower(),
                "size_bytes": size_b,
                "mtime_ns": mtime_ns,
                "ctime_ns": ctime_ns,
                "ino": ino_str,
                "content_digest": content_digest,
                "is_full_hash": is_full_hash,
            }
            fp = hashlib.sha256(
                json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
            ).hexdigest()
            return {
                "entry_type": "file",
                "size_bytes": size_b,
                "modified_at": _iso_utc(st_live.st_mtime),
                "content_sha256": content_digest if is_full_hash else None,
                "content_digest": content_digest,
                "is_full_hash": is_full_hash,
                "target_fingerprint": fp,
                "estimated_item_count": 1,
                "estimated_file_count": 1,
                "estimated_dir_count": 0,
                "estimated_total_bytes": size_b,
                "scan_truncated": False,
                "inaccessible_count": 0,
                "unsafe_symlinks_found": 0,
            }

        # Directory: bounded breadth-first structural walk without following symlinks/junctions.
        item_count = 0
        file_count = 0
        dir_count = 0
        total_bytes = 0
        inaccessible_count = 0
        unsafe_symlinks = 0
        scan_truncated = False
        struct_entries: list[str] = []

        queue: deque[tuple[Path, int]] = deque([(target, 0)])
        while queue:
            cur_dir, depth = queue.popleft()
            if depth > _PREVIEW_DIR_MAX_DEPTH:
                scan_truncated = True
                continue
            try:
                with os.scandir(cur_dir) as it:
                    children = sorted(it, key=lambda e: e.name.lower())
            except OSError:
                inaccessible_count += 1
                continue

            for child in children:
                if item_count >= self._max_scan_entries:
                    scan_truncated = True
                    break
                child_p = Path(child.path)
                if _is_reparse_or_symlink(child_p):
                    real_cp = Path(os.path.realpath(child_p))
                    if not _is_within_root(real_cp, root_path):
                        unsafe_symlinks += 1
                        if reject_unsafe_symlinks:
                            raise CompanionSecurityError(
                                (
                                    f"Directory {rel_str!r} contains symlink/junction {child.name!r} "
                                    f"pointing outside approved root {root_key!r}"
                                ),
                                error_code="FS_UNSAFE_SYMLINK_BLOCKED",
                                status_code=403,
                            )
                        continue
                try:
                    cst = child.stat(follow_symlinks=False)
                except OSError:
                    inaccessible_count += 1
                    continue

                item_count += 1
                c_rel = str(child_p.relative_to(target)).replace("\\", "/")
                c_mtime = int(getattr(cst, "st_mtime_ns", int(cst.st_mtime * 1e9)))
                if stat.S_ISDIR(cst.st_mode):
                    dir_count += 1
                    struct_entries.append(f"D|{c_rel.lower()}|{c_mtime}")
                    if not _is_reparse_or_symlink(child_p):
                        queue.append((child_p, depth + 1))
                else:
                    file_count += 1
                    total_bytes += int(cst.st_size)
                    struct_entries.append(f"F|{c_rel.lower()}|{int(cst.st_size)}|{c_mtime}")
            if scan_truncated:
                break

        struct_hash = hashlib.sha256("\n".join(struct_entries).encode("utf-8")).hexdigest()
        payload = {
            "entry_type": "directory",
            "root": root_key,
            "relative_path": rel_str.lower(),
            "mtime_ns": mtime_ns,
            "ctime_ns": ctime_ns,
            "item_count": item_count,
            "total_bytes": total_bytes,
            "struct_hash": struct_hash,
            "scan_truncated": scan_truncated,
        }
        fp = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        return {
            "entry_type": "directory",
            "size_bytes": total_bytes,
            "modified_at": _iso_utc(st_live.st_mtime),
            "content_sha256": None,
            "content_digest": struct_hash,
            "is_full_hash": not scan_truncated,
            "target_fingerprint": fp,
            "estimated_item_count": item_count,
            "estimated_file_count": file_count,
            "estimated_dir_count": dir_count,
            "estimated_total_bytes": total_bytes,
            "scan_truncated": scan_truncated,
            "inaccessible_count": inaccessible_count,
            "unsafe_symlinks_found": unsafe_symlinks,
        }

    # ------------------------------------------------------------------
    # 1. Inspection & Bounded Search
    # ------------------------------------------------------------------

    def list_directory(
        self,
        *,
        root: str = "downloads",
        relative_path: str | None = None,
        sort_by: str = "modified_desc",
        entry_type: str = "all",
        extension: str | None = None,
        name_contains: str | None = None,
        offset: int = 0,
        limit: int = _DEFAULT_LIST_LIMIT,
    ) -> dict[str, Any]:
        """List bounded, paginated file/directory metadata entries inside an approved user directory."""
        self._kill_switch.assert_not_engaged()
        sort_mode = str(sort_by or "modified_desc").strip().lower()
        if sort_mode not in _VALID_SORT_MODES:
            raise CompanionOperationError(
                f"Unsupported sort_by {sort_by!r}; expected one of {sorted(_VALID_SORT_MODES)}",
                error_code="FS_INVALID_ARGUMENT",
                status_code=400,
            )
        type_filter = str(entry_type or "all").strip().lower()
        if type_filter not in _VALID_ENTRY_TYPES:
            raise CompanionOperationError(
                f"Unsupported entry_type {entry_type!r}; expected one of {sorted(_VALID_ENTRY_TYPES)}",
                error_code="FS_INVALID_ARGUMENT",
                status_code=400,
            )
        bounded_limit = max(1, min(int(limit), _MAX_LIST_LIMIT))
        bounded_offset = max(0, int(offset))
        ext_filter = (extension or "").strip().lower()
        if ext_filter and not ext_filter.startswith("."):
            ext_filter = f".{ext_filter}"
        name_filter = (name_contains or "").strip().lower() or None

        root_key, root_path, target_dir = self._validate_target_path(
            root=root,
            relative_path=relative_path,
        )
        if not target_dir.exists():
            raise CompanionOperationError(
                f"Directory not found inside {root_key!r}",
                error_code="FS_DIRECTORY_NOT_FOUND",
                status_code=404,
            )
        if not target_dir.is_dir():
            raise CompanionOperationError(
                f"Target path inside {root_key!r} is not a directory",
                error_code="FS_NOT_A_DIRECTORY",
                status_code=400,
            )

        collected: list[dict[str, Any]] = []
        scanned = 0
        inaccessible_count = 0
        skipped_unsafe_symlinks = 0
        scan_truncated = False

        try:
            with os.scandir(target_dir) as it:
                for entry in it:
                    if scanned >= self._max_scan_entries:
                        scan_truncated = True
                        break
                    scanned += 1
                    entry_p = Path(entry.path)
                    if _is_reparse_or_symlink(entry_p):
                        real_ep = Path(os.path.realpath(entry_p))
                        if not _is_within_root(real_ep, root_path):
                            skipped_unsafe_symlinks += 1
                            continue
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        inaccessible_count += 1
                        continue
                    is_dir = stat.S_ISDIR(st.st_mode)
                    if type_filter == "file" and is_dir:
                        continue
                    if type_filter == "directory" and not is_dir:
                        continue
                    if ext_filter and (is_dir or entry_p.suffix.lower() != ext_filter):
                        continue
                    if name_filter and name_filter not in entry.name.lower():
                        continue
                    collected.append(
                        self._entry_metadata(
                            entry_path=entry_p,
                            root_key=root_key,
                            root_path=root_path,
                            st=st,
                        )
                    )
        except PermissionError as exc:
            raise CompanionSecurityError(
                f"Permission denied reading directory inside {root_key!r}",
                error_code="FS_ACCESS_DENIED",
                status_code=403,
            ) from exc
        except OSError as exc:
            raise CompanionOperationError(
                f"Failed to list directory inside {root_key!r}: {exc}",
                error_code="FS_LIST_FAILED",
                status_code=500,
            ) from exc

        if sort_mode == "modified_desc":
            collected.sort(key=lambda e: (-float(e["modified_epoch"]), str(e["name"]).lower()))
        elif sort_mode == "modified_asc":
            collected.sort(key=lambda e: (float(e["modified_epoch"]), str(e["name"]).lower()))
        elif sort_mode == "name_asc":
            collected.sort(key=lambda e: str(e["name"]).lower())
        elif sort_mode == "name_desc":
            collected.sort(key=lambda e: str(e["name"]).lower(), reverse=True)
        elif sort_mode == "size_desc":
            collected.sort(key=lambda e: (-int(e["size_bytes"]), str(e["name"]).lower()))

        total_matched = len(collected)
        entries_out = collected[bounded_offset : bounded_offset + bounded_limit]
        has_more = (bounded_offset + len(entries_out)) < total_matched
        rel_dir = (
            ""
            if target_dir == root_path
            else str(target_dir.relative_to(root_path)).replace("\\", "/")
        )
        return {
            "tier": "FS",
            "root": root_key,
            "relative_path": rel_dir,
            "sort_by": sort_mode,
            "entries": entries_out,
            "count": len(entries_out),
            "total_matched": total_matched,
            "offset": bounded_offset,
            "limit": bounded_limit,
            "has_more": has_more,
            "next_offset": (bounded_offset + len(entries_out)) if has_more else None,
            "scanned_count": scanned,
            "truncated": scan_truncated or has_more,
            "partial_results": bool(scan_truncated or inaccessible_count > 0),
            "inaccessible_count": inaccessible_count,
            "skipped_unsafe_symlinks": skipped_unsafe_symlinks,
            "approved_roots": list(self.approved_root_names),
        }

    def search(
        self,
        *,
        root: str = "downloads",
        relative_path: str | None = None,
        name_contains: str | None = None,
        exact_name: str | None = None,
        extension: str | None = None,
        entry_type: str = "all",
        modified_after: str | None = None,
        modified_before: str | None = None,
        max_depth: int = _DEFAULT_SEARCH_DEPTH,
        limit: int = _DEFAULT_SEARCH_LIMIT,
        timeout_seconds: float = _DEFAULT_SEARCH_TIMEOUT_SECONDS,
    ) -> dict[str, Any]:
        """Bounded recursive search inside an approved root with depth, count, and timeout ceilings."""
        self._kill_switch.assert_not_engaged()
        type_filter = str(entry_type or "all").strip().lower()
        if type_filter not in _VALID_ENTRY_TYPES:
            raise CompanionOperationError(
                f"Unsupported entry_type {entry_type!r}; expected one of {sorted(_VALID_ENTRY_TYPES)}",
                error_code="FS_INVALID_ARGUMENT",
                status_code=400,
            )

        bounded_depth = max(0, min(int(max_depth), _MAX_SEARCH_DEPTH))
        bounded_limit = max(1, min(int(limit), _MAX_SEARCH_LIMIT))
        bounded_timeout = max(0.2, min(float(timeout_seconds), _MAX_SEARCH_TIMEOUT_SECONDS))

        name_sub = (name_contains or "").strip().lower() or None
        name_exact = (exact_name or "").strip().lower() or None
        ext_filter = (extension or "").strip().lower()
        if ext_filter and not ext_filter.startswith("."):
            ext_filter = f".{ext_filter}"
        after_ts = _parse_iso_timestamp(modified_after, field_name="modified_after")
        before_ts = _parse_iso_timestamp(modified_before, field_name="modified_before")
        if after_ts is not None and before_ts is not None and after_ts > before_ts:
            raise CompanionOperationError(
                "modified_after must be earlier than or equal to modified_before",
                error_code="FS_INVALID_ARGUMENT",
                status_code=400,
            )

        root_key, root_path, start_dir = self._validate_target_path(
            root=root,
            relative_path=relative_path,
        )
        if not start_dir.exists():
            raise CompanionOperationError(
                f"Search start directory not found inside {root_key!r}",
                error_code="FS_DIRECTORY_NOT_FOUND",
                status_code=404,
            )
        if not start_dir.is_dir():
            raise CompanionOperationError(
                f"Search start path inside {root_key!r} is not a directory",
                error_code="FS_NOT_A_DIRECTORY",
                status_code=400,
            )

        started = time.monotonic()
        deadline = started + bounded_timeout
        queue: deque[tuple[Path, int]] = deque([(start_dir, 0)])
        matches: list[dict[str, Any]] = []
        scanned_entries = 0
        scanned_dirs = 0
        inaccessible_dirs = 0
        inaccessible_count = 0
        skipped_unsafe_symlinks = 0
        timed_out = False
        scan_capped = False

        while queue:
            self._kill_switch.assert_not_engaged()
            if time.monotonic() >= deadline:
                timed_out = True
                break
            cur_dir, depth = queue.popleft()
            scanned_dirs += 1
            try:
                with os.scandir(cur_dir) as it:
                    children = list(it)
            except OSError:
                inaccessible_dirs += 1
                continue

            for entry in children:
                if time.monotonic() >= deadline:
                    timed_out = True
                    break
                if scanned_entries >= self._max_scan_entries:
                    scan_capped = True
                    break
                scanned_entries += 1
                entry_p = Path(entry.path)
                is_link = _is_reparse_or_symlink(entry_p)
                if is_link:
                    real_ep = Path(os.path.realpath(entry_p))
                    if not _is_within_root(real_ep, root_path):
                        skipped_unsafe_symlinks += 1
                        continue
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    inaccessible_count += 1
                    continue

                is_dir = stat.S_ISDIR(st.st_mode)
                # Never recurse into symlinks/junctions to prevent cycles or escapes.
                if is_dir and not is_link and depth < bounded_depth:
                    queue.append((entry_p, depth + 1))

                if type_filter == "file" and is_dir:
                    continue
                if type_filter == "directory" and not is_dir:
                    continue
                low_name = entry.name.lower()
                if name_exact and low_name != name_exact:
                    continue
                if name_sub and name_sub not in low_name:
                    continue
                if ext_filter and (is_dir or entry_p.suffix.lower() != ext_filter):
                    continue
                if after_ts is not None and float(st.st_mtime) < after_ts:
                    continue
                if before_ts is not None and float(st.st_mtime) > before_ts:
                    continue

                matches.append(
                    self._entry_metadata(
                        entry_path=entry_p,
                        root_key=root_key,
                        root_path=root_path,
                        st=st,
                    )
                )
            if timed_out or scan_capped:
                break

        matches.sort(
            key=lambda e: (-float(e["modified_epoch"]), str(e["relative_path"]).lower())
        )
        total_matched = len(matches)
        out_entries = matches[:bounded_limit]
        rel_dir = (
            ""
            if start_dir == root_path
            else str(start_dir.relative_to(root_path)).replace("\\", "/")
        )
        truncated = bool(timed_out or scan_capped or total_matched > bounded_limit)
        return {
            "tier": "FS",
            "root": root_key,
            "relative_path": rel_dir,
            "entries": out_entries,
            "count": len(out_entries),
            "total_matched": total_matched,
            "max_depth": bounded_depth,
            "scanned_entries": scanned_entries,
            "scanned_dirs": scanned_dirs,
            "timed_out": timed_out,
            "truncated": truncated,
            "partial_results": bool(timed_out or scan_capped or inaccessible_dirs > 0 or inaccessible_count > 0),
            "inaccessible_dirs": inaccessible_dirs,
            "inaccessible_count": inaccessible_count,
            "skipped_unsafe_symlinks": skipped_unsafe_symlinks,
            "elapsed_ms": round((time.monotonic() - started) * 1000.0, 1),
        }

    def get_file_metadata(
        self,
        *,
        root: str,
        relative_path: str,
    ) -> dict[str, Any]:
        """Return compact metadata (no contents) and target fingerprint for an entry inside an approved root."""
        self._kill_switch.assert_not_engaged()
        if not str(relative_path or "").strip():
            raise CompanionOperationError(
                "relative_path is required for fs.get_file_metadata",
                error_code="FS_INVALID_ARGUMENT",
                status_code=400,
            )
        root_key, root_path, target = self._validate_target_path(
            root=root,
            relative_path=relative_path,
        )
        if not target.exists():
            raise CompanionOperationError(
                f"Entry {relative_path!r} not found inside {root_key!r}",
                error_code="FS_ENTRY_NOT_FOUND",
                status_code=404,
            )
        try:
            st = os.lstat(target)
        except PermissionError as exc:
            raise CompanionSecurityError(
                f"Permission denied reading metadata for {relative_path!r}",
                error_code="FS_ACCESS_DENIED",
                status_code=403,
            ) from exc
        except OSError as exc:
            raise CompanionOperationError(
                f"Failed to read metadata for {relative_path!r}: {exc}",
                error_code="FS_STAT_FAILED",
                status_code=500,
            ) from exc

        return {
            "tier": "FS",
            "root": root_key,
            "entry": self._entry_metadata(
                entry_path=target,
                root_key=root_key,
                root_path=root_path,
                st=st,
                include_fingerprint=True,
            ),
        }

    def get_latest_file(
        self,
        *,
        root: str = "downloads",
        relative_path: str | None = None,
        extension: str | None = None,
        include_directories: bool = False,
        limit: int = 1,
    ) -> dict[str, Any]:
        """Return the most recently modified file(s) inside an approved user directory."""
        bounded_limit = max(1, min(int(limit), 20))
        listed = self.list_directory(
            root=root,
            relative_path=relative_path,
            sort_by="modified_desc",
            entry_type="all" if include_directories else "file",
            extension=extension,
            limit=bounded_limit,
        )
        entries = listed["entries"]
        latest = entries[0] if entries else None
        return {
            "tier": "FS",
            "root": listed["root"],
            "relative_path": listed["relative_path"],
            "found": latest is not None,
            "latest": latest,
            "entries": entries,
            "count": len(entries),
            "total_matched": listed["total_matched"],
            "inaccessible_count": listed["inaccessible_count"],
            "skipped_unsafe_symlinks": listed["skipped_unsafe_symlinks"],
            "truncated": listed["truncated"],
            "approved_roots": listed["approved_roots"],
        }

    # ------------------------------------------------------------------
    # 2. Safe Text File Reading & Bounded Chunk Retrieval
    # ------------------------------------------------------------------

    def _prepare_readable_text_file(
        self,
        *,
        root: str,
        relative_path: str,
    ) -> tuple[str, Path, Path, os.stat_result, dict[str, Any], str, bool]:
        if not str(relative_path or "").strip():
            raise CompanionOperationError(
                "relative_path is required",
                error_code="FS_INVALID_ARGUMENT",
                status_code=400,
            )
        root_key, root_path, target = self._validate_target_path(
            root=root,
            relative_path=relative_path,
        )
        if not target.exists():
            raise CompanionOperationError(
                f"File {relative_path!r} not found inside {root_key!r}",
                error_code="FS_ENTRY_NOT_FOUND",
                status_code=404,
            )
        try:
            st = os.lstat(target)
        except PermissionError as exc:
            raise CompanionSecurityError(
                f"Permission denied accessing {relative_path!r}",
                error_code="FS_ACCESS_DENIED",
                status_code=403,
            ) from exc
        if stat.S_ISDIR(st.st_mode):
            raise CompanionOperationError(
                f"Target {relative_path!r} is a directory; use fs.list_directory instead",
                error_code="FS_IS_A_DIRECTORY",
                status_code=400,
            )
        if _is_reparse_or_symlink(target):
            real_t = Path(os.path.realpath(target))
            if not _is_within_root(real_t, root_path):
                raise CompanionSecurityError(
                    f"Symlink {relative_path!r} points outside approved root {root_key!r}",
                    error_code="FS_UNSAFE_SYMLINK_BLOCKED",
                    status_code=403,
                )

        if target.suffix.lower() in _BINARY_EXTENSIONS:
            raise CompanionOperationError(
                f"File {target.name!r} ({target.suffix.lower()}) is a binary or unsupported non-text format",
                error_code="FS_BINARY_FILE_UNSUPPORTED",
                status_code=415,
            )

        try:
            with target.open("rb") as fh:
                sample = fh.read(8192)
        except PermissionError as exc:
            raise CompanionSecurityError(
                f"Permission denied reading {relative_path!r}",
                error_code="FS_ACCESS_DENIED",
                status_code=403,
            ) from exc
        except OSError as exc:
            raise CompanionOperationError(
                f"Failed to read {relative_path!r}: {exc}",
                error_code="FS_READ_FAILED",
                status_code=500,
            ) from exc

        is_text, encoding_used, fallback_used = _detect_text_or_binary(target, sample)
        if not is_text or encoding_used is None:
            raise CompanionOperationError(
                f"File {target.name!r} appears to be binary or uses an unsupported text encoding",
                error_code="FS_BINARY_FILE_UNSUPPORTED",
                status_code=415,
            )

        ident = self._compute_target_identity(
            target=target,
            root_key=root_key,
            root_path=root_path,
            st=st,
        )
        return root_key, root_path, target, st, ident, encoding_used, fallback_used

    def read_file(
        self,
        *,
        root: str,
        relative_path: str,
        max_bytes: int = _DEFAULT_READ_PREVIEW_BYTES,
        max_chars: int = _MAX_READ_PREVIEW_CHARS,
    ) -> dict[str, Any]:
        """Read a bounded text file (or compact preview + file_ref for large files)."""
        self._kill_switch.assert_not_engaged()
        bounded_bytes = max(256, min(int(max_bytes), _MAX_READ_PREVIEW_BYTES))
        bounded_chars = max(256, min(int(max_chars), _MAX_READ_PREVIEW_CHARS))

        root_key, root_path, target, st, ident, encoding_used, fallback_used = (
            self._prepare_readable_text_file(root=root, relative_path=relative_path)
        )
        total_size = int(st.st_size)

        try:
            with target.open("rb") as fh:
                raw_chunk = fh.read(bounded_bytes)
        except PermissionError as exc:
            raise CompanionSecurityError(
                f"Permission denied reading {relative_path!r}",
                error_code="FS_ACCESS_DENIED",
                status_code=403,
            ) from exc
        except OSError as exc:
            raise CompanionOperationError(
                f"Failed to read {relative_path!r}: {exc}",
                error_code="FS_READ_FAILED",
                status_code=500,
            ) from exc

        # If we stopped mid-UTF-8 multibyte sequence at bounded_bytes, trim up to 3 trailing continuation bytes.
        bytes_consumed = len(raw_chunk)
        if total_size > bounded_bytes and encoding_used in ("utf-8", "utf-8-sig"):
            while bytes_consumed > 0:
                try:
                    raw_chunk[:bytes_consumed].decode(encoding_used)
                    break
                except UnicodeDecodeError:
                    bytes_consumed -= 1
                    if len(raw_chunk) - bytes_consumed > 4:
                        break
            raw_chunk = raw_chunk[:bytes_consumed]

        try:
            text = raw_chunk.decode(encoding_used, errors="replace")
        except LookupError as exc:
            raise CompanionOperationError(
                f"Unsupported text encoding {encoding_used!r}",
                error_code="FS_UNREADABLE_TEXT_ENCODING",
                status_code=415,
            ) from exc

        char_truncated = len(text) > bounded_chars
        if char_truncated:
            text = text[:bounded_chars]
            bytes_consumed = len(text.encode(encoding_used, errors="ignore"))

        truncated = bytes_consumed < total_size or char_truncated
        rel_str = str(target.relative_to(root_path)).replace("\\", "/")
        file_ref = {
            "root": root_key,
            "relative_path": rel_str,
            "name": target.name,
            "extension": target.suffix.lower(),
            "size_bytes": total_size,
            "modified_at": ident["modified_at"],
            "target_fingerprint": ident["target_fingerprint"],
            "content_sha256": ident["content_sha256"],
        }
        return {
            "tier": "FS",
            "file_ref": file_ref,
            "encoding_used": encoding_used,
            "encoding_fallback_used": fallback_used,
            "content": text,
            "offset_bytes": 0,
            "returned_bytes": bytes_consumed,
            "returned_chars": len(text),
            "total_bytes": total_size,
            "truncated": truncated,
            "is_preview": truncated,
            "next_offset_bytes": bytes_consumed if truncated else None,
        }

    def read_file_range(
        self,
        *,
        root: str,
        relative_path: str,
        offset_bytes: int | None = None,
        max_bytes: int = _DEFAULT_CHUNK_BYTES,
        start_line: int | None = None,
        max_lines: int = _DEFAULT_CHUNK_LINES,
        expected_target_fingerprint: str | None = None,
        expected_content_sha256: str | None = None,
    ) -> dict[str, Any]:
        """Read a bounded byte or line chunk from a text file with change detection."""
        self._kill_switch.assert_not_engaged()
        if offset_bytes is not None and start_line is not None:
            raise CompanionOperationError(
                "Specify either offset_bytes or start_line, not both",
                error_code="FS_INVALID_ARGUMENT",
                status_code=400,
            )

        root_key, root_path, target, st, ident, encoding_used, fallback_used = (
            self._prepare_readable_text_file(root=root, relative_path=relative_path)
        )

        # Detect file changes between initial preview and subsequent chunk read.
        if expected_target_fingerprint is not None:
            if str(ident["target_fingerprint"]) != str(expected_target_fingerprint).strip():
                raise CompanionOperationError(
                    (
                        f"File {relative_path!r} changed since preview "
                        f"(expected fingerprint {str(expected_target_fingerprint)[:12]}..., "
                        f"live {str(ident['target_fingerprint'])[:12]}...); re-read with fs.read_file"
                    ),
                    error_code="FS_FILE_CHANGED_SINCE_PREVIEW",
                    status_code=409,
                )
        if expected_content_sha256 is not None:
            if ident["content_sha256"] is None or str(ident["content_sha256"]) != str(expected_content_sha256).strip():
                raise CompanionOperationError(
                    f"File {relative_path!r} content hash changed since preview; re-read with fs.read_file",
                    error_code="FS_FILE_CHANGED_SINCE_PREVIEW",
                    status_code=409,
                )

        total_size = int(st.st_size)
        rel_str = str(target.relative_to(root_path)).replace("\\", "/")
        file_ref = {
            "root": root_key,
            "relative_path": rel_str,
            "name": target.name,
            "extension": target.suffix.lower(),
            "size_bytes": total_size,
            "modified_at": ident["modified_at"],
            "target_fingerprint": ident["target_fingerprint"],
            "content_sha256": ident["content_sha256"],
        }

        if start_line is not None:
            s_line = max(1, int(start_line))
            m_lines = max(1, min(int(max_lines), _MAX_CHUNK_LINES))
            collected_lines: list[str] = []
            total_chars = 0
            has_more_lines = False
            cur_line_no = 0
            try:
                with target.open("r", encoding=encoding_used, errors="replace") as fh:
                    for cur_line_no, line in enumerate(fh, start=1):
                        if cur_line_no < s_line:
                            continue
                        if len(collected_lines) >= m_lines or (total_chars + len(line)) > _MAX_CHUNK_CHARS:
                            has_more_lines = True
                            break
                        collected_lines.append(line)
                        total_chars += len(line)
            except OSError as exc:
                raise CompanionOperationError(
                    f"Failed reading lines from {relative_path!r}: {exc}",
                    error_code="FS_READ_FAILED",
                    status_code=500,
                ) from exc

            content = "".join(collected_lines)
            end_line = s_line + len(collected_lines) - 1 if collected_lines else s_line - 1
            return {
                "tier": "FS",
                "mode": "lines",
                "file_ref": file_ref,
                "encoding_used": encoding_used,
                "encoding_fallback_used": fallback_used,
                "start_line": s_line,
                "end_line": end_line,
                "returned_lines": len(collected_lines),
                "returned_chars": len(content),
                "content": content,
                "has_more": has_more_lines,
                "next_start_line": (end_line + 1) if has_more_lines else None,
            }

        # Byte-range mode (default).
        off = max(0, int(offset_bytes or 0))
        bounded_bytes = max(256, min(int(max_bytes), _MAX_CHUNK_BYTES))
        if off >= total_size:
            return {
                "tier": "FS",
                "mode": "bytes",
                "file_ref": file_ref,
                "encoding_used": encoding_used,
                "encoding_fallback_used": fallback_used,
                "offset_bytes": off,
                "returned_bytes": 0,
                "returned_chars": 0,
                "total_bytes": total_size,
                "content": "",
                "has_more": False,
                "next_offset_bytes": None,
            }

        try:
            with target.open("rb") as fh:
                fh.seek(off)
                raw_chunk = fh.read(bounded_bytes)
        except OSError as exc:
            raise CompanionOperationError(
                f"Failed reading byte range from {relative_path!r}: {exc}",
                error_code="FS_READ_FAILED",
                status_code=500,
            ) from exc

        bytes_consumed = len(raw_chunk)
        if (off + bytes_consumed) < total_size and encoding_used in ("utf-8", "utf-8-sig"):
            while bytes_consumed > 0:
                try:
                    raw_chunk[:bytes_consumed].decode("utf-8")
                    break
                except UnicodeDecodeError:
                    bytes_consumed -= 1
                    if len(raw_chunk) - bytes_consumed > 4:
                        break
            raw_chunk = raw_chunk[:bytes_consumed]

        decode_enc = "utf-8" if encoding_used == "utf-8-sig" and off > 0 else encoding_used
        text = raw_chunk.decode(decode_enc, errors="replace")
        if len(text) > _MAX_CHUNK_CHARS:
            text = text[:_MAX_CHUNK_CHARS]
            bytes_consumed = len(text.encode(decode_enc, errors="ignore"))

        next_off = off + bytes_consumed
        has_more = next_off < total_size
        return {
            "tier": "FS",
            "mode": "bytes",
            "file_ref": file_ref,
            "encoding_used": encoding_used,
            "encoding_fallback_used": fallback_used,
            "offset_bytes": off,
            "returned_bytes": bytes_consumed,
            "returned_chars": len(text),
            "total_bytes": total_size,
            "content": text,
            "has_more": has_more,
            "next_offset_bytes": next_off if has_more else None,
        }

    # ------------------------------------------------------------------
    # 3. Preview-First Planning for Destructive & Mutating Operations
    # ------------------------------------------------------------------

    def preview_operation(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        operation: str,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Generate a validated, zero-side-effect preview + target-bound arguments for ADR-004 approval."""
        self._kill_switch.assert_not_engaged()
        op = str(operation or "").strip().lower()
        args = dict(arguments)
        warnings: list[str] = []

        if op in ("delete_file", "fs.delete_file"):
            root_key, root_path, target = self._validate_target_path(
                root=str(args.get("root") or ""),
                relative_path=str(args.get("relative_path") or ""),
                allow_missing_leaf=True,
            )
            self._assert_not_protected_entry(target, root_path, root_key)
            self._assert_not_symlink_target(target, root_key)
            if not target.exists():
                raise CompanionOperationError(
                    f"File {args.get('relative_path')!r} not found inside {root_key!r}",
                    error_code="FS_ENTRY_NOT_FOUND",
                    status_code=404,
                )
            st = os.lstat(target)
            if stat.S_ISDIR(st.st_mode):
                raise CompanionOperationError(
                    f"Target {args.get('relative_path')!r} is a directory; use fs.delete_directory with recursive=True",
                    error_code="FS_IS_A_DIRECTORY",
                    status_code=400,
                )
            ident = self._compute_target_identity(
                target=target, root_key=root_key, root_path=root_path, st=st
            )
            rel_str = str(target.relative_to(root_path)).replace("\\", "/")
            warnings.append("File will be moved to the Windows Recycle Bin (recoverable, not permanently erased).")
            if ident["size_bytes"] >= 10 * 1024 * 1024:
                warnings.append(f"Large file ({_format_human_size(ident['size_bytes'])}).")
            bound = {
                "root": root_key,
                "relative_path": rel_str,
                "expected_target_fingerprint": ident["target_fingerprint"],
            }
            return {
                "tier": "FS",
                "preview": {
                    "operation": "delete_file",
                    "operation_label": "Delete File (Recycle Bin)",
                    "source_root": root_key,
                    "source_relative_path": rel_str,
                    "source_display_path": f"{root_key}:/{rel_str}",
                    "target_root": None,
                    "target_relative_path": None,
                    "target_display_path": None,
                    "name": target.name,
                    "entry_type": "file",
                    "size_bytes": ident["size_bytes"],
                    "size_human": _format_human_size(ident["size_bytes"]),
                    "modified_at": ident["modified_at"],
                    "estimated_item_count": 1,
                    "estimated_total_bytes": ident["size_bytes"],
                    "scan_truncated": False,
                    "target_fingerprint": ident["target_fingerprint"],
                    "content_sha256": ident["content_sha256"],
                    "warnings": warnings,
                },
                "bound_arguments": bound,
            }

        if op in ("delete_directory", "fs.delete_directory"):
            if not bool(args.get("recursive", False)):
                raise CompanionOperationError(
                    "Directory deletion requires explicit recursive=True",
                    error_code="FS_RECURSIVE_REQUIRED",
                    status_code=400,
                )
            root_key, root_path, target = self._validate_target_path(
                root=str(args.get("root") or ""),
                relative_path=str(args.get("relative_path") or ""),
                allow_missing_leaf=True,
            )
            self._assert_not_protected_entry(target, root_path, root_key)
            self._assert_not_symlink_target(target, root_key)
            if not target.exists():
                raise CompanionOperationError(
                    f"Directory {args.get('relative_path')!r} not found inside {root_key!r}",
                    error_code="FS_DIRECTORY_NOT_FOUND",
                    status_code=404,
                )
            st = os.lstat(target)
            if not stat.S_ISDIR(st.st_mode):
                raise CompanionOperationError(
                    f"Target {args.get('relative_path')!r} is not a directory; use fs.delete_file",
                    error_code="FS_NOT_A_DIRECTORY",
                    status_code=400,
                )
            ident = self._compute_target_identity(
                target=target,
                root_key=root_key,
                root_path=root_path,
                st=st,
                reject_unsafe_symlinks=True,
            )
            rel_str = str(target.relative_to(root_path)).replace("\\", "/")
            warnings.append(
                f"Recursively deletes folder and {ident['estimated_item_count']} contained item(s) "
                f"({_format_human_size(ident['estimated_total_bytes'])}) to the Windows Recycle Bin."
            )
            if ident["scan_truncated"]:
                warnings.append("Directory item count/size is a lower bound (bounded preview scan limit reached).")
            if ident["inaccessible_count"] > 0:
                warnings.append(f"{ident['inaccessible_count']} nested item(s) were inaccessible during preview.")
            bound = {
                "root": root_key,
                "relative_path": rel_str,
                "recursive": True,
                "expected_target_fingerprint": ident["target_fingerprint"],
            }
            return {
                "tier": "FS",
                "preview": {
                    "operation": "delete_directory",
                    "operation_label": "Delete Directory Recursively (Recycle Bin)",
                    "source_root": root_key,
                    "source_relative_path": rel_str,
                    "source_display_path": f"{root_key}:/{rel_str}",
                    "target_root": None,
                    "target_relative_path": None,
                    "target_display_path": None,
                    "name": target.name,
                    "entry_type": "directory",
                    "size_bytes": ident["estimated_total_bytes"],
                    "size_human": _format_human_size(ident["estimated_total_bytes"]),
                    "modified_at": ident["modified_at"],
                    "estimated_item_count": ident["estimated_item_count"],
                    "estimated_total_bytes": ident["estimated_total_bytes"],
                    "scan_truncated": ident["scan_truncated"],
                    "target_fingerprint": ident["target_fingerprint"],
                    "content_sha256": None,
                    "warnings": warnings,
                },
                "bound_arguments": bound,
            }

        if op in ("copy", "fs.copy", "move", "fs.move"):
            is_move = op in ("move", "fs.move")
            src_root_key, src_root_path, src_path = self._validate_target_path(
                root=str(args.get("source_root") or ""),
                relative_path=str(args.get("source_relative_path") or ""),
            )
            self._assert_not_protected_entry(src_path, src_root_path, src_root_key)
            if not src_path.exists():
                raise CompanionOperationError(
                    f"Source {args.get('source_relative_path')!r} not found inside {src_root_key!r}",
                    error_code="FS_ENTRY_NOT_FOUND",
                    status_code=404,
                )
            dst_root_key, dst_root_path, dst_path = self._validate_target_path(
                root=str(args.get("destination_root") or src_root_key),
                relative_path=str(args.get("destination_relative_path") or ""),
                allow_missing_leaf=True,
            )
            self._assert_not_protected_entry(dst_path, dst_root_path, dst_root_key)
            _validate_single_filename(dst_path.name)

            if os.path.normcase(str(src_path)) == os.path.normcase(str(dst_path)):
                raise CompanionOperationError(
                    "Source and destination refer to the same path",
                    error_code="FS_INVALID_DESTINATION",
                    status_code=400,
                )
            if src_path.is_dir() and _is_within_root(dst_path, src_path):
                raise CompanionOperationError(
                    "Cannot copy or move a directory into itself",
                    error_code="FS_INVALID_DESTINATION",
                    status_code=400,
                )

            overwrite = bool(args.get("overwrite", False))
            dst_exists = dst_path.exists() or _is_reparse_or_symlink(dst_path)
            if dst_exists and not overwrite:
                raise CompanionOperationError(
                    f"Destination {args.get('destination_relative_path')!r} already exists (set overwrite=True to replace)",
                    error_code="FS_DESTINATION_EXISTS",
                    status_code=409,
                )

            ident = self._compute_target_identity(
                target=src_path,
                root_key=src_root_key,
                root_path=src_root_path,
                reject_unsafe_symlinks=True,
            )
            src_rel = str(src_path.relative_to(src_root_path)).replace("\\", "/")
            dst_rel = str(dst_path.relative_to(dst_root_path)).replace("\\", "/")
            bound: dict[str, Any] = {
                "source_root": src_root_key,
                "source_relative_path": src_rel,
                "destination_root": dst_root_key,
                "destination_relative_path": dst_rel,
                "overwrite": overwrite,
                "expected_target_fingerprint": ident["target_fingerprint"],
            }
            if dst_exists:
                dst_ident = self._compute_target_identity(
                    target=dst_path,
                    root_key=dst_root_key,
                    root_path=dst_root_path,
                    reject_unsafe_symlinks=True,
                )
                bound["expected_destination_fingerprint"] = dst_ident["target_fingerprint"]
                warnings.append(
                    f"Existing destination {dst_root_key}:/{dst_rel} "
                    f"({_format_human_size(dst_ident['estimated_total_bytes'])}) will be OVERWRITTEN."
                )
            if is_move:
                warnings.append("Source will be relocated to the destination path.")
            return {
                "tier": "FS",
                "preview": {
                    "operation": "move" if is_move else "copy",
                    "operation_label": (
                        f"Move {'Directory' if ident['entry_type'] == 'directory' else 'File'}"
                        if is_move
                        else f"Copy {'Directory' if ident['entry_type'] == 'directory' else 'File'}"
                    ),
                    "source_root": src_root_key,
                    "source_relative_path": src_rel,
                    "source_display_path": f"{src_root_key}:/{src_rel}",
                    "target_root": dst_root_key,
                    "target_relative_path": dst_rel,
                    "target_display_path": f"{dst_root_key}:/{dst_rel}",
                    "name": src_path.name,
                    "entry_type": ident["entry_type"],
                    "size_bytes": ident["estimated_total_bytes"],
                    "size_human": _format_human_size(ident["estimated_total_bytes"]),
                    "modified_at": ident["modified_at"],
                    "estimated_item_count": ident["estimated_item_count"],
                    "estimated_total_bytes": ident["estimated_total_bytes"],
                    "scan_truncated": ident["scan_truncated"],
                    "target_fingerprint": ident["target_fingerprint"],
                    "content_sha256": ident["content_sha256"],
                    "warnings": warnings,
                },
                "bound_arguments": bound,
            }

        if op in ("rename", "fs.rename"):
            root_key, root_path, src_path = self._validate_target_path(
                root=str(args.get("root") or ""),
                relative_path=str(args.get("relative_path") or ""),
            )
            self._assert_not_protected_entry(src_path, root_path, root_key)
            if not src_path.exists():
                raise CompanionOperationError(
                    f"Entry {args.get('relative_path')!r} not found inside {root_key!r}",
                    error_code="FS_ENTRY_NOT_FOUND",
                    status_code=404,
                )
            clean_new_name = _validate_single_filename(str(args.get("new_name") or ""))
            dst_path = src_path.parent / clean_new_name
            if not _is_within_root(dst_path, root_path):
                raise CompanionSecurityError(
                    f"Renamed path escapes approved root {root_key!r}",
                    error_code="FS_PATH_TRAVERSAL_DENIED",
                    status_code=403,
                )
            if os.path.normcase(str(src_path)) == os.path.normcase(str(dst_path)) and src_path.name == clean_new_name:
                raise CompanionOperationError(
                    "New name is identical to the existing name",
                    error_code="FS_INVALID_DESTINATION",
                    status_code=400,
                )
            overwrite = bool(args.get("overwrite", False))
            case_only = os.path.normcase(str(src_path)) == os.path.normcase(str(dst_path))
            dst_exists = (not case_only) and (dst_path.exists() or _is_reparse_or_symlink(dst_path))
            if dst_exists and not overwrite:
                raise CompanionOperationError(
                    f"Destination name {clean_new_name!r} already exists in this directory",
                    error_code="FS_DESTINATION_EXISTS",
                    status_code=409,
                )

            ident = self._compute_target_identity(
                target=src_path,
                root_key=root_key,
                root_path=root_path,
                reject_unsafe_symlinks=True,
            )
            src_rel = str(src_path.relative_to(root_path)).replace("\\", "/")
            dst_rel = str(dst_path.relative_to(root_path)).replace("\\", "/")
            bound = {
                "root": root_key,
                "relative_path": src_rel,
                "new_name": clean_new_name,
                "overwrite": overwrite,
                "expected_target_fingerprint": ident["target_fingerprint"],
            }
            if dst_exists:
                dst_ident = self._compute_target_identity(
                    target=dst_path,
                    root_key=root_key,
                    root_path=root_path,
                    reject_unsafe_symlinks=True,
                )
                bound["expected_destination_fingerprint"] = dst_ident["target_fingerprint"]
                warnings.append(f"Existing entry {clean_new_name!r} will be OVERWRITTEN.")
            return {
                "tier": "FS",
                "preview": {
                    "operation": "rename",
                    "operation_label": f"Rename {'Directory' if ident['entry_type'] == 'directory' else 'File'}",
                    "source_root": root_key,
                    "source_relative_path": src_rel,
                    "source_display_path": f"{root_key}:/{src_rel}",
                    "target_root": root_key,
                    "target_relative_path": dst_rel,
                    "target_display_path": f"{root_key}:/{dst_rel}",
                    "name": src_path.name,
                    "entry_type": ident["entry_type"],
                    "size_bytes": ident["estimated_total_bytes"],
                    "size_human": _format_human_size(ident["estimated_total_bytes"]),
                    "modified_at": ident["modified_at"],
                    "estimated_item_count": ident["estimated_item_count"],
                    "estimated_total_bytes": ident["estimated_total_bytes"],
                    "scan_truncated": ident["scan_truncated"],
                    "target_fingerprint": ident["target_fingerprint"],
                    "content_sha256": ident["content_sha256"],
                    "warnings": warnings,
                },
                "bound_arguments": bound,
            }

        if op in ("restore_from_recycle_bin", "fs.restore_from_recycle_bin"):
            rec = self._resolve_recycle_bin_entry(
                tenant_id=tenant_id,
                user_id=user_id,
                recycle_record_id=args.get("recycle_record_id"),
                root=args.get("root"),
                relative_path=args.get("relative_path"),
            )
            dst_root_key, dst_root_path, dst_path = self._validate_target_path(
                root=rec.root_key,
                relative_path=rec.relative_path,
                allow_missing_leaf=True,
            )
            if dst_path.exists() or _is_reparse_or_symlink(dst_path):
                raise CompanionOperationError(
                    f"Cannot restore {rec.root_key}:/{rec.relative_path}: destination already exists (refusing to overwrite)",
                    error_code="FS_DESTINATION_EXISTS",
                    status_code=409,
                )
            rb_fp = hashlib.sha256(
                f"{rec.drive}|{rec.info_filename}|{rec.data_filename}|{rec.deleted_filetime}".encode("utf-8")
            ).hexdigest()
            bound = {
                "recycle_record_id": rec.record_id,
                "root": dst_root_key,
                "relative_path": rec.relative_path,
                "expected_target_fingerprint": rb_fp,
            }
            warnings.append("Restores previously recycled item back to its original path inside approved root.")
            return {
                "tier": "FS",
                "preview": {
                    "operation": "restore_from_recycle_bin",
                    "operation_label": f"Restore {'Directory' if rec.entry_type == 'directory' else 'File'} From Recycle Bin",
                    "source_root": "recycle_bin",
                    "source_relative_path": rec.info_filename,
                    "source_display_path": f"Recycle Bin ({rec.name})",
                    "target_root": dst_root_key,
                    "target_relative_path": rec.relative_path,
                    "target_display_path": f"{dst_root_key}:/{rec.relative_path}",
                    "name": rec.name,
                    "entry_type": rec.entry_type,
                    "size_bytes": rec.size_bytes,
                    "size_human": _format_human_size(rec.size_bytes),
                    "modified_at": rec.deleted_at_utc,
                    "estimated_item_count": 1,
                    "estimated_total_bytes": rec.size_bytes,
                    "scan_truncated": False,
                    "target_fingerprint": rb_fp,
                    "content_sha256": None,
                    "warnings": warnings,
                },
                "bound_arguments": bound,
            }

        raise CompanionOperationError(
            f"Unsupported preview operation {operation!r}",
            error_code="FS_INVALID_ARGUMENT",
            status_code=400,
        )

    def _assert_live_fingerprint_matches(
        self,
        *,
        target: Path,
        root_key: str,
        root_path: Path,
        expected_fingerprint: str | None,
        mandatory: bool,
        label: str = "target",
    ) -> dict[str, Any]:
        cleaned = str(expected_fingerprint or "").strip()
        if mandatory and not cleaned:
            raise CompanionSecurityError(
                f"expected_{label}_fingerprint from a fresh preview is required before executing this operation",
                error_code="FS_PREVIEW_REQUIRED",
                status_code=403,
            )
        ident = self._compute_target_identity(
            target=target,
            root_key=root_key,
            root_path=root_path,
            reject_unsafe_symlinks=True,
        )
        if cleaned and ident["target_fingerprint"] != cleaned:
            raise CompanionOperationError(
                (
                    f"Filesystem {label} {target.name!r} changed after preview "
                    f"(expected {cleaned[:12]}..., live {ident['target_fingerprint'][:12]}...); "
                    "old approval is invalidated — generate a new preview."
                ),
                error_code="FS_TARGET_CHANGED_SINCE_PREVIEW",
                status_code=409,
            )
        return ident

    # ------------------------------------------------------------------
    # 4. Safe Copy, Move, and Rename
    # ------------------------------------------------------------------

    def _safe_copy_tree_or_file(
        self,
        *,
        src_path: Path,
        dst_path: Path,
        dst_root_path: Path,
        overwrite: bool,
    ) -> None:
        """Stage copy into a sibling temp path and promote cleanly, removing partial artifacts on failure."""
        dst_parent = dst_path.parent
        dst_parent.mkdir(parents=True, exist_ok=True)
        if not _is_within_root(Path(os.path.realpath(dst_parent)), dst_root_path):
            raise CompanionSecurityError(
                "Destination parent escapes approved root",
                error_code="FS_PATH_TRAVERSAL_DENIED",
                status_code=403,
            )

        if src_path.is_file():
            tmp_file = dst_parent / f".orbi_copy_{uuid4().hex[:12]}.tmp"
            try:
                shutil.copy2(src_path, tmp_file)
                if overwrite:
                    if dst_path.is_dir():
                        raise CompanionOperationError(
                            "Cannot overwrite a directory with a file",
                            error_code="FS_TYPE_MISMATCH",
                            status_code=409,
                        )
                    os.replace(tmp_file, dst_path)
                else:
                    if dst_path.exists() or _is_reparse_or_symlink(dst_path):
                        raise CompanionOperationError(
                            f"Destination {dst_path.name!r} already exists",
                            error_code="FS_DESTINATION_EXISTS",
                            status_code=409,
                        )
                    os.rename(tmp_file, dst_path)
            except BaseException:
                try:
                    if tmp_file.exists():
                        tmp_file.unlink()
                except OSError:
                    pass
                raise
            return

        # Directory copy: never follow symlinks, stage in sibling temp dir, then promote.
        tmp_dir = dst_parent / f".orbi_copydir_{uuid4().hex[:12]}.tmp"
        backup_dir: Path | None = None
        try:
            shutil.copytree(src_path, tmp_dir, symlinks=False, copy_function=shutil.copy2)
            if dst_path.exists() or _is_reparse_or_symlink(dst_path):
                if not overwrite:
                    raise CompanionOperationError(
                        f"Destination {dst_path.name!r} already exists",
                        error_code="FS_DESTINATION_EXISTS",
                        status_code=409,
                    )
                if not dst_path.is_dir():
                    raise CompanionOperationError(
                        "Cannot overwrite a file with a directory",
                        error_code="FS_TYPE_MISMATCH",
                        status_code=409,
                    )
                backup_dir = dst_parent / f".orbi_backup_{uuid4().hex[:12]}.tmp"
                os.rename(dst_path, backup_dir)
                try:
                    os.rename(tmp_dir, dst_path)
                except BaseException:
                    # Roll back destination if promotion fails.
                    if backup_dir.exists() and not dst_path.exists():
                        os.rename(backup_dir, dst_path)
                    raise
                shutil.rmtree(backup_dir, ignore_errors=True)
                backup_dir = None
            else:
                os.rename(tmp_dir, dst_path)
        except BaseException:
            if tmp_dir.exists():
                shutil.rmtree(tmp_dir, ignore_errors=True)
            if backup_dir is not None and backup_dir.exists() and not dst_path.exists():
                try:
                    os.rename(backup_dir, dst_path)
                except OSError:
                    pass
            raise

    def copy_entry(
        self,
        *,
        source_root: str,
        source_relative_path: str,
        destination_root: str | None = None,
        destination_relative_path: str,
        overwrite: bool = False,
        expected_target_fingerprint: str | None = None,
        expected_destination_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        """Copy an authorized file or directory safely inside approved roots with verification."""
        self._kill_switch.assert_not_engaged()
        src_root_key, src_root_path, src_path = self._validate_target_path(
            root=source_root,
            relative_path=source_relative_path,
        )
        self._assert_not_protected_entry(src_path, src_root_path, src_root_key)
        if not src_path.exists():
            raise CompanionOperationError(
                f"Source {source_relative_path!r} not found inside {src_root_key!r}",
                error_code="FS_ENTRY_NOT_FOUND",
                status_code=404,
            )

        dst_root_key, dst_root_path, dst_path = self._validate_target_path(
            root=destination_root or src_root_key,
            relative_path=destination_relative_path,
            allow_missing_leaf=True,
        )
        self._assert_not_protected_entry(dst_path, dst_root_path, dst_root_key)
        _validate_single_filename(dst_path.name)

        if os.path.normcase(str(src_path)) == os.path.normcase(str(dst_path)):
            raise CompanionOperationError(
                "Source and destination refer to the same path",
                error_code="FS_INVALID_DESTINATION",
                status_code=400,
            )
        if src_path.is_dir() and _is_within_root(dst_path, src_path):
            raise CompanionOperationError(
                "Cannot copy a directory into itself",
                error_code="FS_INVALID_DESTINATION",
                status_code=400,
            )

        src_ident = self._assert_live_fingerprint_matches(
            target=src_path,
            root_key=src_root_key,
            root_path=src_root_path,
            expected_fingerprint=expected_target_fingerprint,
            mandatory=bool(overwrite),
            label="target",
        )

        dst_exists = dst_path.exists() or _is_reparse_or_symlink(dst_path)
        if dst_exists:
            if not overwrite:
                raise CompanionOperationError(
                    f"Destination {destination_relative_path!r} already exists (overwrite=False)",
                    error_code="FS_DESTINATION_EXISTS",
                    status_code=409,
                )
            self._assert_live_fingerprint_matches(
                target=dst_path,
                root_key=dst_root_key,
                root_path=dst_root_path,
                expected_fingerprint=expected_destination_fingerprint,
                mandatory=False,
                label="destination",
            )

        try:
            self._safe_copy_tree_or_file(
                src_path=src_path,
                dst_path=dst_path,
                dst_root_path=dst_root_path,
                overwrite=bool(overwrite),
            )
        except (CompanionOperationError, CompanionSecurityError):
            raise
        except PermissionError as exc:
            raise CompanionSecurityError(
                f"Permission denied copying {source_relative_path!r}",
                error_code="FS_ACCESS_DENIED",
                status_code=403,
            ) from exc
        except OSError as exc:
            raise CompanionOperationError(
                f"Filesystem copy failed: {exc}",
                error_code="FS_COPY_FAILED",
                status_code=500,
            ) from exc

        if not dst_path.exists():
            raise CompanionOperationError(
                "Copy completed but destination could not be verified on disk",
                error_code="FS_VERIFICATION_FAILED",
                status_code=500,
            )
        dst_st = os.lstat(dst_path)
        dst_meta = self._entry_metadata(
            entry_path=dst_path,
            root_key=dst_root_key,
            root_path=dst_root_path,
            st=dst_st,
            include_fingerprint=True,
        )
        return {
            "tier": "FS",
            "operation": "copy",
            "copied": True,
            "verified": True,
            "overwrote_existing": dst_exists,
            "source_root": src_root_key,
            "source_relative_path": str(src_path.relative_to(src_root_path)).replace("\\", "/"),
            "source_fingerprint": src_ident["target_fingerprint"],
            "destination": dst_meta,
        }

    def move_entry(
        self,
        *,
        source_root: str,
        source_relative_path: str,
        destination_root: str | None = None,
        destination_relative_path: str,
        overwrite: bool = False,
        expected_target_fingerprint: str | None = None,
        expected_destination_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        """Move an authorized file or directory inside approved roots (same-volume atomic or cross-volume safe)."""
        self._kill_switch.assert_not_engaged()
        src_root_key, src_root_path, src_path = self._validate_target_path(
            root=source_root,
            relative_path=source_relative_path,
        )
        self._assert_not_protected_entry(src_path, src_root_path, src_root_key)
        if not src_path.exists():
            raise CompanionOperationError(
                f"Source {source_relative_path!r} not found inside {src_root_key!r}",
                error_code="FS_ENTRY_NOT_FOUND",
                status_code=404,
            )

        dst_root_key, dst_root_path, dst_path = self._validate_target_path(
            root=destination_root or src_root_key,
            relative_path=destination_relative_path,
            allow_missing_leaf=True,
        )
        self._assert_not_protected_entry(dst_path, dst_root_path, dst_root_key)
        _validate_single_filename(dst_path.name)

        if os.path.normcase(str(src_path)) == os.path.normcase(str(dst_path)):
            raise CompanionOperationError(
                "Source and destination refer to the same path",
                error_code="FS_INVALID_DESTINATION",
                status_code=400,
            )
        if src_path.is_dir() and _is_within_root(dst_path, src_path):
            raise CompanionOperationError(
                "Cannot move a directory into itself",
                error_code="FS_INVALID_DESTINATION",
                status_code=400,
            )

        src_ident = self._assert_live_fingerprint_matches(
            target=src_path,
            root_key=src_root_key,
            root_path=src_root_path,
            expected_fingerprint=expected_target_fingerprint,
            mandatory=True,
            label="target",
        )

        dst_exists = dst_path.exists() or _is_reparse_or_symlink(dst_path)
        if dst_exists:
            if not overwrite:
                raise CompanionOperationError(
                    f"Destination {destination_relative_path!r} already exists (overwrite=False)",
                    error_code="FS_DESTINATION_EXISTS",
                    status_code=409,
                )
            self._assert_live_fingerprint_matches(
                target=dst_path,
                root_key=dst_root_key,
                root_path=dst_root_path,
                expected_fingerprint=expected_destination_fingerprint,
                mandatory=False,
                label="destination",
            )

        dst_path.parent.mkdir(parents=True, exist_ok=True)
        if not _is_within_root(Path(os.path.realpath(dst_path.parent)), dst_root_path):
            raise CompanionSecurityError(
                "Destination parent escapes approved root",
                error_code="FS_PATH_TRAVERSAL_DENIED",
                status_code=403,
            )

        src_rel = str(src_path.relative_to(src_root_path)).replace("\\", "/")
        cross_volume = False
        same_drive = os.path.normcase(src_path.drive) == os.path.normcase(dst_path.drive)
        try:
            if same_drive:
                if not dst_exists:
                    os.rename(src_path, dst_path)
                elif src_path.is_file() and dst_path.is_file():
                    os.replace(src_path, dst_path)
                elif src_path.is_dir() and dst_path.is_dir():
                    backup_dir = dst_path.parent / f".orbi_movebak_{uuid4().hex[:12]}.tmp"
                    os.rename(dst_path, backup_dir)
                    try:
                        os.rename(src_path, dst_path)
                    except BaseException:
                        if backup_dir.exists() and not dst_path.exists():
                            os.rename(backup_dir, dst_path)
                        raise
                    shutil.rmtree(backup_dir, ignore_errors=True)
                else:
                    raise CompanionOperationError(
                        "Cannot overwrite a file with a directory or vice versa",
                        error_code="FS_TYPE_MISMATCH",
                        status_code=409,
                    )
            else:
                cross_volume = True
                self._safe_copy_tree_or_file(
                    src_path=src_path,
                    dst_path=dst_path,
                    dst_root_path=dst_root_path,
                    overwrite=bool(overwrite),
                )
                # Verify destination before removing source!
                if not dst_path.exists():
                    raise CompanionOperationError(
                        "Cross-volume copy failed verification; source preserved",
                        error_code="FS_MOVE_FAILED",
                        status_code=500,
                    )
                if src_path.is_dir():
                    shutil.rmtree(src_path)
                else:
                    src_path.unlink()
        except (CompanionOperationError, CompanionSecurityError):
            raise
        except PermissionError as exc:
            raise CompanionSecurityError(
                f"Permission denied moving {source_relative_path!r}",
                error_code="FS_ACCESS_DENIED",
                status_code=403,
            ) from exc
        except OSError as exc:
            raise CompanionOperationError(
                f"Filesystem move failed: {exc}",
                error_code="FS_MOVE_FAILED",
                status_code=500,
            ) from exc

        if not dst_path.exists() or src_path.exists():
            raise CompanionOperationError(
                "Move post-state verification failed",
                error_code="FS_VERIFICATION_FAILED",
                status_code=500,
            )
        dst_st = os.lstat(dst_path)
        dst_meta = self._entry_metadata(
            entry_path=dst_path,
            root_key=dst_root_key,
            root_path=dst_root_path,
            st=dst_st,
            include_fingerprint=True,
        )
        return {
            "tier": "FS",
            "operation": "move",
            "moved": True,
            "verified": True,
            "cross_volume": cross_volume,
            "overwrote_existing": dst_exists,
            "source_root": src_root_key,
            "source_relative_path": src_rel,
            "source_fingerprint": src_ident["target_fingerprint"],
            "destination": dst_meta,
        }

    def rename_entry(
        self,
        *,
        root: str,
        relative_path: str,
        new_name: str,
        overwrite: bool = False,
        expected_target_fingerprint: str | None = None,
        expected_destination_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        """Safely rename a file or directory in-place inside an approved root."""
        self._kill_switch.assert_not_engaged()
        root_key, root_path, src_path = self._validate_target_path(
            root=root,
            relative_path=relative_path,
        )
        self._assert_not_protected_entry(src_path, root_path, root_key)
        if not src_path.exists():
            raise CompanionOperationError(
                f"Entry {relative_path!r} not found inside {root_key!r}",
                error_code="FS_ENTRY_NOT_FOUND",
                status_code=404,
            )

        clean_new_name = _validate_single_filename(new_name)
        dst_path = src_path.parent / clean_new_name
        if not _is_within_root(dst_path, root_path):
            raise CompanionSecurityError(
                f"Renamed path escapes approved root {root_key!r}",
                error_code="FS_PATH_TRAVERSAL_DENIED",
                status_code=403,
            )
        if src_path.name == clean_new_name:
            raise CompanionOperationError(
                "New name is identical to the existing name",
                error_code="FS_INVALID_DESTINATION",
                status_code=400,
            )

        src_ident = self._assert_live_fingerprint_matches(
            target=src_path,
            root_key=root_key,
            root_path=root_path,
            expected_fingerprint=expected_target_fingerprint,
            mandatory=True,
            label="target",
        )

        case_only = os.path.normcase(str(src_path)) == os.path.normcase(str(dst_path))
        dst_exists = (not case_only) and (dst_path.exists() or _is_reparse_or_symlink(dst_path))
        if dst_exists:
            if not overwrite:
                raise CompanionOperationError(
                    f"Entry named {clean_new_name!r} already exists in this directory",
                    error_code="FS_DESTINATION_EXISTS",
                    status_code=409,
                )
            self._assert_live_fingerprint_matches(
                target=dst_path,
                root_key=root_key,
                root_path=root_path,
                expected_fingerprint=expected_destination_fingerprint,
                mandatory=False,
                label="destination",
            )

        old_rel = str(src_path.relative_to(root_path)).replace("\\", "/")
        try:
            if case_only:
                tmp_case = src_path.parent / f".orbi_case_{uuid4().hex[:10]}.tmp"
                os.rename(src_path, tmp_case)
                os.rename(tmp_case, dst_path)
            elif not dst_exists:
                os.rename(src_path, dst_path)
            elif src_path.is_file() and dst_path.is_file():
                os.replace(src_path, dst_path)
            elif src_path.is_dir() and dst_path.is_dir():
                backup_dir = src_path.parent / f".orbi_renbak_{uuid4().hex[:10]}.tmp"
                os.rename(dst_path, backup_dir)
                try:
                    os.rename(src_path, dst_path)
                except BaseException:
                    if backup_dir.exists() and not dst_path.exists():
                        os.rename(backup_dir, dst_path)
                    raise
                shutil.rmtree(backup_dir, ignore_errors=True)
            else:
                raise CompanionOperationError(
                    "Cannot overwrite a file with a directory or vice versa",
                    error_code="FS_TYPE_MISMATCH",
                    status_code=409,
                )
        except (CompanionOperationError, CompanionSecurityError):
            raise
        except PermissionError as exc:
            raise CompanionSecurityError(
                f"Permission denied renaming {relative_path!r}",
                error_code="FS_ACCESS_DENIED",
                status_code=403,
            ) from exc
        except OSError as exc:
            raise CompanionOperationError(
                f"Filesystem rename failed: {exc}",
                error_code="FS_RENAME_FAILED",
                status_code=500,
            ) from exc

        if not dst_path.exists():
            raise CompanionOperationError(
                "Rename post-state verification failed",
                error_code="FS_VERIFICATION_FAILED",
                status_code=500,
            )
        dst_st = os.lstat(dst_path)
        dst_meta = self._entry_metadata(
            entry_path=dst_path,
            root_key=root_key,
            root_path=root_path,
            st=dst_st,
            include_fingerprint=True,
        )
        return {
            "tier": "FS",
            "operation": "rename",
            "renamed": True,
            "verified": True,
            "overwrote_existing": dst_exists,
            "root": root_key,
            "previous_relative_path": old_rel,
            "source_fingerprint": src_ident["target_fingerprint"],
            "destination": dst_meta,
        }

    # ------------------------------------------------------------------
    # 5. Windows Recycle Bin Deletion & Verified Restoration
    # ------------------------------------------------------------------

    def _send_to_windows_recycle_bin(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        target: Path,
        root_key: str,
        root_path: Path,
        entry_type: str,
        size_bytes: int,
    ) -> _RecycleBinEntry:
        from win32com.shell import shell, shellcon

        sid = _current_user_sid()
        drive = target.drive or Path.cwd().drive
        rb_dir = _recycle_bin_dir_for_drive(drive, sid)
        before_infos: set[str] = set()
        if rb_dir.exists():
            try:
                before_infos = {p.name for p in rb_dir.glob("$I*")}
            except OSError:
                before_infos = set()

        # SHFileOperation requires a clean non-extended Windows path string.
        target_str = str(target)
        if target_str.startswith("\\\\?\\"):
            target_str = target_str[4:]

        flags = (
            shellcon.FOF_ALLOWUNDO
            | shellcon.FOF_NOCONFIRMATION
            | shellcon.FOF_SILENT
            | shellcon.FOF_NOERRORUI
        )
        rc, aborted = shell.SHFileOperation((0, shellcon.FO_DELETE, target_str, None, flags, None, None))
        if rc != 0 or aborted:
            raise CompanionOperationError(
                f"Windows Recycle Bin deletion failed for {target.name!r} (rc={rc}, aborted={aborted})",
                error_code="FS_RECYCLE_BIN_DELETE_FAILED",
                status_code=500,
            )
        if target.exists():
            raise CompanionOperationError(
                f"Recycle Bin operation returned success but {target.name!r} still exists on disk",
                error_code="FS_VERIFICATION_FAILED",
                status_code=500,
            )

        # Locate the newly created $I* / $R* Recycle Bin pair for deterministic restore.
        # Windows Shell / Defender may briefly hold a sharing lock on $I* immediately after
        # SHFileOperation returns (especially for directories), so poll briefly up to 1.5s.
        target_norm = os.path.normcase(target_str.rstrip("\\/"))
        matched_info: str | None = None
        matched_ft = 0
        matched_size = size_bytes
        verify_deadline = time.monotonic() + 1.5
        while matched_info is None and time.monotonic() < verify_deadline:
            if rb_dir.exists():
                try:
                    all_infos = list(rb_dir.glob("$I*"))
                except OSError:
                    all_infos = []
                new_candidates = [p for p in all_infos if p.name not in before_infos]
                ordered_candidates = sorted(
                    new_candidates,
                    key=lambda p: p.stat().st_mtime if p.exists() else 0.0,
                    reverse=True,
                )
                # Also check most recent existing $I* entries in case of race/rename.
                fallback_candidates = sorted(
                    (p for p in all_infos if p.name in before_infos),
                    key=lambda p: p.stat().st_mtime if p.exists() else 0.0,
                    reverse=True,
                )[:30]
                for p in (*ordered_candidates, *fallback_candidates):
                    parsed = _parse_recycle_info_file(p)
                    if parsed is None:
                        continue
                    p_size, p_ft, orig_p = parsed
                    if os.path.normcase(orig_p.rstrip("\\/")) == target_norm:
                        matched_info = p.name
                        matched_ft = p_ft
                        matched_size = p_size or size_bytes
                        break
            if matched_info is None:
                time.sleep(0.05)

        if matched_info is None:
            raise CompanionOperationError(
                f"Item {target.name!r} was removed but its Windows Recycle Bin metadata could not be verified",
                error_code="FS_RECYCLE_BIN_UNVERIFIED",
                status_code=500,
            )

        data_filename = "$R" + matched_info[2:]
        rel_str = str(target.relative_to(root_path)).replace("\\", "/")
        rec = _RecycleBinEntry(
            record_id=f"rb-{uuid4().hex[:16]}",
            tenant_id=tenant_id,
            user_id=user_id,
            drive=drive,
            sid=sid,
            info_filename=matched_info,
            data_filename=data_filename,
            original_full_path=target_str,
            root_key=root_key,
            relative_path=rel_str,
            name=target.name,
            entry_type=entry_type,
            size_bytes=int(matched_size),
            deleted_at_utc=_filetime_to_iso_utc(matched_ft),
            deleted_filetime=int(matched_ft),
        )
        with self._recycle_lock:
            self._recycle_records[rec.record_id] = rec
        return rec

    def _resolve_recycle_bin_entry(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        recycle_record_id: str | None = None,
        root: str | None = None,
        relative_path: str | None = None,
    ) -> _RecycleBinEntry:
        cleaned_id = str(recycle_record_id or "").strip()
        if cleaned_id:
            with self._recycle_lock:
                rec = self._recycle_records.get(cleaned_id)
            if rec is None:
                raise CompanionOperationError(
                    f"Recycle Bin record {cleaned_id!r} not found",
                    error_code="FS_RECYCLE_ITEM_NOT_FOUND",
                    status_code=404,
                )
            if rec.tenant_id != tenant_id or rec.user_id != user_id:
                raise CompanionSecurityError(
                    "Access denied: Recycle Bin record belongs to another tenant or user",
                    error_code="FS_RECYCLE_RECORD_FORBIDDEN",
                    status_code=403,
                )
            rb_dir = _recycle_bin_dir_for_drive(rec.drive, rec.sid)
            if not (rb_dir / rec.info_filename).exists() or not (rb_dir / rec.data_filename).exists():
                raise CompanionOperationError(
                    f"Recycle Bin item {rec.name!r} is no longer present in Windows Recycle Bin",
                    error_code="FS_RECYCLE_ITEM_NOT_FOUND",
                    status_code=404,
                )
            return rec

        if not root or not relative_path:
            raise CompanionOperationError(
                "Either recycle_record_id or (root, relative_path) is required for fs.restore_from_recycle_bin",
                error_code="FS_INVALID_ARGUMENT",
                status_code=400,
            )

        root_key, root_path, target = self._validate_target_path(
            root=str(root),
            relative_path=str(relative_path),
            allow_missing_leaf=True,
        )
        target_norm = os.path.normcase(str(target))

        # Check tracked records first (enforcing ownership isolation!).
        with self._recycle_lock:
            tracked = [
                r
                for r in self._recycle_records.values()
                if os.path.normcase(r.original_full_path) == target_norm
            ]
        if tracked:
            tracked.sort(key=lambda r: r.deleted_filetime, reverse=True)
            latest = tracked[0]
            if latest.tenant_id != tenant_id or latest.user_id != user_id:
                raise CompanionSecurityError(
                    "Access denied: Recycle Bin item belongs to another tenant or user",
                    error_code="FS_RECYCLE_RECORD_FORBIDDEN",
                    status_code=403,
                )
            rb_dir = _recycle_bin_dir_for_drive(latest.drive, latest.sid)
            if (rb_dir / latest.info_filename).exists() and (rb_dir / latest.data_filename).exists():
                return latest

        # Fall back to scanning Windows $Recycle.Bin\<SID> strictly matching the validated approved-root path.
        sid = _current_user_sid()
        drive = target.drive or Path.cwd().drive
        rb_dir = _recycle_bin_dir_for_drive(drive, sid)
        if not rb_dir.exists():
            raise CompanionOperationError(
                f"No Recycle Bin entry found for {root_key}:/{relative_path}",
                error_code="FS_RECYCLE_ITEM_NOT_FOUND",
                status_code=404,
            )
        best: tuple[int, Path, int, str] | None = None
        for info_p in rb_dir.glob("$I*"):
            parsed = _parse_recycle_info_file(info_p)
            if parsed is None:
                continue
            p_size, p_ft, orig_p = parsed
            if os.path.normcase(orig_p) == target_norm:
                data_p = rb_dir / ("$R" + info_p.name[2:])
                if data_p.exists() and (best is None or p_ft > best[0]):
                    best = (p_ft, info_p, p_size, orig_p)
        if best is None:
            raise CompanionOperationError(
                f"No Recycle Bin entry found for {root_key}:/{relative_path}",
                error_code="FS_RECYCLE_ITEM_NOT_FOUND",
                status_code=404,
            )
        p_ft, info_p, p_size, orig_p = best
        data_name = "$R" + info_p.name[2:]
        data_p = rb_dir / data_name
        rel_str = str(target.relative_to(root_path)).replace("\\", "/")
        rec = _RecycleBinEntry(
            record_id=f"rb-{uuid4().hex[:16]}",
            tenant_id=tenant_id,
            user_id=user_id,
            drive=drive,
            sid=sid,
            info_filename=info_p.name,
            data_filename=data_name,
            original_full_path=orig_p,
            root_key=root_key,
            relative_path=rel_str,
            name=target.name,
            entry_type="directory" if data_p.is_dir() else "file",
            size_bytes=int(p_size),
            deleted_at_utc=_filetime_to_iso_utc(p_ft),
            deleted_filetime=int(p_ft),
        )
        with self._recycle_lock:
            self._recycle_records[rec.record_id] = rec
        return rec

    def delete_file(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        root: str,
        relative_path: str,
        expected_target_fingerprint: str,
    ) -> dict[str, Any]:
        """Move an authorized single file to the Windows Recycle Bin after live target revalidation."""
        self._kill_switch.assert_not_engaged()
        root_key, root_path, target = self._validate_target_path(
            root=root,
            relative_path=relative_path,
            allow_missing_leaf=True,
        )
        self._assert_not_protected_entry(target, root_path, root_key)
        self._assert_not_symlink_target(target, root_key)
        if not target.exists():
            raise CompanionOperationError(
                f"File {relative_path!r} not found inside {root_key!r}",
                error_code="FS_ENTRY_NOT_FOUND",
                status_code=404,
            )
        st = os.lstat(target)
        if stat.S_ISDIR(st.st_mode):
            raise CompanionOperationError(
                f"Target {relative_path!r} is a directory; use fs.delete_directory with recursive=True",
                error_code="FS_IS_A_DIRECTORY",
                status_code=400,
            )
        ident = self._assert_live_fingerprint_matches(
            target=target,
            root_key=root_key,
            root_path=root_path,
            expected_fingerprint=expected_target_fingerprint,
            mandatory=True,
            label="target",
        )
        rec = self._send_to_windows_recycle_bin(
            tenant_id=tenant_id,
            user_id=user_id,
            target=target,
            root_key=root_key,
            root_path=root_path,
            entry_type="file",
            size_bytes=int(ident["size_bytes"]),
        )
        return {
            "tier": "FS",
            "operation": "delete_file",
            "deleted": True,
            "verified": True,
            "recycled": True,
            "permanently_deleted": False,
            "root": root_key,
            "relative_path": rec.relative_path,
            "name": rec.name,
            "size_bytes": rec.size_bytes,
            "recycle_record_id": rec.record_id,
            "deleted_at": rec.deleted_at_utc,
            "verified_target_fingerprint": ident["target_fingerprint"],
        }

    def delete_directory(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        root: str,
        relative_path: str,
        recursive: bool = False,
        expected_target_fingerprint: str,
    ) -> dict[str, Any]:
        """Recursively move an authorized directory to the Windows Recycle Bin after live revalidation."""
        self._kill_switch.assert_not_engaged()
        if not bool(recursive):
            raise CompanionOperationError(
                "Directory deletion requires explicit recursive=True",
                error_code="FS_RECURSIVE_REQUIRED",
                status_code=400,
            )
        root_key, root_path, target = self._validate_target_path(
            root=root,
            relative_path=relative_path,
            allow_missing_leaf=True,
        )
        self._assert_not_protected_entry(target, root_path, root_key)
        self._assert_not_symlink_target(target, root_key)
        if not target.exists():
            raise CompanionOperationError(
                f"Directory {relative_path!r} not found inside {root_key!r}",
                error_code="FS_DIRECTORY_NOT_FOUND",
                status_code=404,
            )
        st = os.lstat(target)
        if not stat.S_ISDIR(st.st_mode):
            raise CompanionOperationError(
                f"Target {relative_path!r} is not a directory; use fs.delete_file",
                error_code="FS_NOT_A_DIRECTORY",
                status_code=400,
            )
        ident = self._assert_live_fingerprint_matches(
            target=target,
            root_key=root_key,
            root_path=root_path,
            expected_fingerprint=expected_target_fingerprint,
            mandatory=True,
            label="target",
        )
        rec = self._send_to_windows_recycle_bin(
            tenant_id=tenant_id,
            user_id=user_id,
            target=target,
            root_key=root_key,
            root_path=root_path,
            entry_type="directory",
            size_bytes=int(ident["estimated_total_bytes"]),
        )
        return {
            "tier": "FS",
            "operation": "delete_directory",
            "deleted": True,
            "verified": True,
            "recycled": True,
            "permanently_deleted": False,
            "recursive": True,
            "root": root_key,
            "relative_path": rec.relative_path,
            "name": rec.name,
            "deleted_item_count": int(ident["estimated_item_count"]),
            "deleted_total_bytes": int(ident["estimated_total_bytes"]),
            "recycle_record_id": rec.record_id,
            "deleted_at": rec.deleted_at_utc,
            "verified_target_fingerprint": ident["target_fingerprint"],
        }

    def restore_from_recycle_bin(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        recycle_record_id: str | None = None,
        root: str | None = None,
        relative_path: str | None = None,
        expected_target_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        """Restore a recycled file or directory back to its original authorized path without silent overwrite."""
        self._kill_switch.assert_not_engaged()
        rec = self._resolve_recycle_bin_entry(
            tenant_id=tenant_id,
            user_id=user_id,
            recycle_record_id=recycle_record_id,
            root=root,
            relative_path=relative_path,
        )
        rb_fp = hashlib.sha256(
            f"{rec.drive}|{rec.info_filename}|{rec.data_filename}|{rec.deleted_filetime}".encode("utf-8")
        ).hexdigest()
        if expected_target_fingerprint is not None and str(expected_target_fingerprint).strip():
            if rb_fp != str(expected_target_fingerprint).strip():
                raise CompanionOperationError(
                    "Recycle Bin item changed since preview; generate a fresh preview before restoring",
                    error_code="FS_TARGET_CHANGED_SINCE_PREVIEW",
                    status_code=409,
                )

        dst_root_key, dst_root_path, dst_path = self._validate_target_path(
            root=rec.root_key,
            relative_path=rec.relative_path,
            allow_missing_leaf=True,
        )
        self._assert_not_protected_entry(dst_path, dst_root_path, dst_root_key)
        if dst_path.exists() or _is_reparse_or_symlink(dst_path):
            raise CompanionOperationError(
                f"Cannot restore {dst_root_key}:/{rec.relative_path}: destination already exists (refusing to overwrite)",
                error_code="FS_DESTINATION_EXISTS",
                status_code=409,
            )

        rb_dir = _recycle_bin_dir_for_drive(rec.drive, rec.sid)
        data_p = rb_dir / rec.data_filename
        info_p = rb_dir / rec.info_filename
        if not data_p.exists() or not info_p.exists():
            raise CompanionOperationError(
                f"Recycle Bin item {rec.name!r} is no longer available for restoration",
                error_code="FS_RECYCLE_ITEM_NOT_FOUND",
                status_code=404,
            )

        dst_path.parent.mkdir(parents=True, exist_ok=True)
        if not _is_within_root(Path(os.path.realpath(dst_path.parent)), dst_root_path):
            raise CompanionSecurityError(
                "Restore parent directory escapes approved root",
                error_code="FS_PATH_TRAVERSAL_DENIED",
                status_code=403,
            )

        try:
            os.rename(data_p, dst_path)
            info_p.unlink(missing_ok=True)
        except PermissionError as exc:
            raise CompanionSecurityError(
                f"Permission denied restoring {rec.name!r} from Recycle Bin",
                error_code="FS_ACCESS_DENIED",
                status_code=403,
            ) from exc
        except OSError as exc:
            raise CompanionOperationError(
                f"Failed to restore {rec.name!r} from Recycle Bin: {exc}",
                error_code="FS_RESTORE_FAILED",
                status_code=500,
            ) from exc

        with self._recycle_lock:
            self._recycle_records.pop(rec.record_id, None)

        if not dst_path.exists():
            raise CompanionOperationError(
                "Restore completed but restored path could not be verified on disk",
                error_code="FS_VERIFICATION_FAILED",
                status_code=500,
            )
        st = os.lstat(dst_path)
        meta = self._entry_metadata(
            entry_path=dst_path,
            root_key=dst_root_key,
            root_path=dst_root_path,
            st=st,
            include_fingerprint=True,
        )
        return {
            "tier": "FS",
            "operation": "restore_from_recycle_bin",
            "restored": True,
            "verified": True,
            "recycle_record_id": rec.record_id,
            "restored_entry": meta,
        }
