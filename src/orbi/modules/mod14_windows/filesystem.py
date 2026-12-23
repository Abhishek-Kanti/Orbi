"""MOD-14: Governed read-only local filesystem metadata inspection for approved user roots.

Strictly enforces:
- Approved roots only (default: user's Downloads, Documents, Desktop).
- Path traversal rejection (no ``..`` escape, no UNC/device paths, no arbitrary system paths).
- Symlink / Windows junction (reparse point) escape rejection on every path component and entry.
- Bounded scan and result limits with compact metadata only (never file contents).
- Kill-switch enforcement before every operation.
"""

from __future__ import annotations

import os
import stat
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from orbi.modules.mod14_windows.security import (
    CompanionOperationError,
    CompanionSecurityError,
    KillSwitchState,
)

_FILE_ATTRIBUTE_REPARSE_POINT = 0x0400
_MAX_LIST_LIMIT = 100
_DEFAULT_LIST_LIMIT = 25
_MAX_SCAN_ENTRIES = 5000

APPROVED_ROOT_NAMES: tuple[str, ...] = ("downloads", "documents", "desktop")

_VALID_SORT_MODES: frozenset[str] = frozenset(
    {"modified_desc", "modified_asc", "name_asc", "name_desc", "size_desc"}
)
_VALID_ENTRY_TYPES: frozenset[str] = frozenset({"all", "file", "directory"})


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


def _normalize_root_name(raw: str | None) -> str:
    cleaned = str(raw or "").strip().lower()
    if cleaned in ("downloads", "download"):
        return "downloads"
    if cleaned in ("documents", "document", "my documents"):
        return "documents"
    if cleaned in ("desktop",):
        return "desktop"
    return cleaned


class GovernedFilesystemInspector:
    """Read-only metadata inspector strictly scoped to approved user directories."""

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

    @property
    def approved_root_names(self) -> tuple[str, ...]:
        return tuple(sorted(self._roots.keys()))

    def _validate_target_path(
        self,
        *,
        root: str,
        relative_path: str | None = None,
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
            # Reject explicit drive prefix or parent traversal parts.
            if ":" in rel_raw:
                raise CompanionSecurityError(
                    "Drive-prefixed relative paths are forbidden",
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
        for part in rel_parts:
            if part in ("", "."):
                continue
            current = current / part
            if _is_reparse_or_symlink(current):
                real_step = Path(os.path.realpath(current))
                if not _is_within_root(real_step, root_path):
                    raise CompanionSecurityError(
                        f"Symlink or junction {part!r} points outside approved root {root_key!r}",
                        error_code="FS_UNSAFE_SYMLINK_BLOCKED",
                        status_code=403,
                    )

        real_target = Path(os.path.realpath(current))
        if not _is_within_root(real_target, root_path):
            raise CompanionSecurityError(
                f"Resolved path escapes approved root {root_key!r}",
                error_code="FS_PATH_TRAVERSAL_DENIED",
                status_code=403,
            )
        return root_key, root_path, real_target

    def _entry_metadata(
        self,
        *,
        entry_path: Path,
        root_key: str,
        root_path: Path,
        st: os.stat_result,
    ) -> dict[str, Any]:
        is_dir = stat.S_ISDIR(st.st_mode)
        rel_str = str(entry_path.relative_to(root_path)).replace("\\", "/")
        return {
            "name": entry_path.name,
            "relative_path": rel_str,
            "root": root_key,
            "entry_type": "directory" if is_dir else "file",
            "size_bytes": 0 if is_dir else int(st.st_size),
            "modified_at": _iso_utc(st.st_mtime),
            "modified_epoch": round(float(st.st_mtime), 6),
            "created_at": _iso_utc(st.st_ctime),
            "extension": "" if is_dir else entry_path.suffix.lower(),
        }

    def list_directory(
        self,
        *,
        root: str = "downloads",
        relative_path: str | None = None,
        sort_by: str = "modified_desc",
        entry_type: str = "all",
        extension: str | None = None,
        name_contains: str | None = None,
        limit: int = _DEFAULT_LIST_LIMIT,
    ) -> dict[str, Any]:
        """List bounded file/directory metadata entries inside an approved user directory."""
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
        truncated = False

        try:
            with os.scandir(target_dir) as it:
                for entry in it:
                    if scanned >= self._max_scan_entries:
                        truncated = True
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
        entries_out = collected[:bounded_limit]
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
            "scanned_count": scanned,
            "truncated": truncated or total_matched > bounded_limit,
            "inaccessible_count": inaccessible_count,
            "skipped_unsafe_symlinks": skipped_unsafe_symlinks,
            "approved_roots": list(self.approved_root_names),
        }

    def get_file_metadata(
        self,
        *,
        root: str,
        relative_path: str,
    ) -> dict[str, Any]:
        """Return compact metadata (no contents) for a specific entry inside an approved root."""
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
