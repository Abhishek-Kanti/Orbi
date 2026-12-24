"""DC-2: Windows Companion Safe Filesystem Operations — Unit, Real Windows E2E & PG/OpenFGA Tests."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram import IngressOutcome
from orbi.modules.mod03_tasks import ApprovalDecision, TaskStatus
from orbi.modules.mod04_runtime import (
    ModelAdapterPort,
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelRole,
    ModelToolCall,
    TokenUsage,
)
from orbi.modules.mod08_gateway import (
    ApprovalInvalidatedError,
    AuthorizationDeniedError,
    ToolCallIntent,
)
from orbi.modules.mod14_windows import (
    ALL_FS_TOOL_IDS,
    FS_COPY_ID,
    FS_DELETE_DIRECTORY_ID,
    FS_DELETE_FILE_ID,
    FS_GET_FILE_METADATA_ID,
    FS_GET_LATEST_FILE_ID,
    FS_LIST_DIRECTORY_ID,
    FS_MOVE_ID,
    FS_READ_FILE_ID,
    FS_READ_FILE_RANGE_ID,
    FS_RENAME_ID,
    FS_RESTORE_FROM_RECYCLE_BIN_ID,
    FS_SEARCH_ID,
    CompanionKillSwitchError,
    CompanionOperationError,
    CompanionSecurityError,
    CompanionUnavailableError,
    CompanionUncertainOutcomeError,
    GovernedFilesystemInspector,
    KillSwitchState,
    WindowsCompanionClient,
    default_fs_resource_for_user,
)
from orbi.modules.mod18_delivery import InteractionPresentation

pytestmark = pytest.mark.skipif(
    sys.platform != "win32",
    reason="DC-2 Windows Companion filesystem tests require Windows",
)

_COMPANION_SECRET = "dc2-companion-shared-secret-998877665544"
_HMAC_SECRET = "dc2-test-approval-hmac-secret-material-55667788"


def _fresh_int() -> int:
    return (int(uuid4().hex[:8], 16) % 900_000_000) + 100_000_000


def _find_free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _real_python_exe() -> Path:
    return Path(sys.executable).resolve()


class _StandaloneFsCompanion:
    """Real standalone ``orbi-companion`` subprocess with isolated authorized filesystem roots."""

    def __init__(
        self,
        *,
        port: int,
        secret: str,
        roots: dict[str, Path],
        log_path: Path,
    ) -> None:
        self.port = port
        self.secret = secret
        self.roots = roots
        self.log_path = log_path
        self.base_url = f"http://127.0.0.1:{port}"
        self._proc: subprocess.Popen[bytes] | None = None
        self._log_file: Any = None

    def start(self, timeout_seconds: float = 15.0) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_file = self.log_path.open("wb")
        env = dict(os.environ)
        env["ORBI_WINDOWS_COMPANION_SECRET"] = self.secret
        roots_arg = ";".join(f"{k}={v}" for k, v in self.roots.items())
        cmd = [
            str(_real_python_exe()),
            "-m",
            "orbi.modules.mod14_windows.server",
            "--no-env-file",
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--fs-roots-override",
            roots_arg,
        ]
        self._proc = subprocess.Popen(
            cmd,
            env=env,
            stdout=self._log_file,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            if self._proc.poll() is not None:
                self._log_file.flush()
                log_text = self.log_path.read_text(encoding="utf-8", errors="replace")
                raise RuntimeError(
                    f"Companion exited early (code={self._proc.returncode}): {log_text}"
                )
            try:
                resp = httpx.get(f"{self.base_url}/healthz", timeout=1.0)
                if resp.status_code == 200 and resp.json().get("status") == "ok":
                    return
            except Exception:
                pass
            time.sleep(0.15)
        raise TimeoutError(f"Standalone companion did not become healthy at {self.base_url}")

    def stop(self) -> None:
        if self._proc is not None and self._proc.poll() is None:
            self._proc.terminate()
            try:
                self._proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._proc.kill()
                self._proc.wait(timeout=3)
        self._proc = None
        if self._log_file is not None:
            try:
                self._log_file.close()
            except Exception:
                pass
            self._log_file = None


class _ScriptedModelAdapter(ModelAdapterPort):
    def __init__(
        self,
        handler: Callable[[ModelGenerateRequest, int], ModelGenerateResponse],
    ) -> None:
        self._handler = handler
        self._idx = 0

    def generate(self, request: ModelGenerateRequest) -> ModelGenerateResponse:
        idx = self._idx
        self._idx += 1
        return self._handler(request, idx)


class _RecordingTelegramSender:
    channel_name = "telegram"

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
        presentation: InteractionPresentation | None = None,
        content_format: Any = None,
    ) -> str:
        msg_id = str(len(self.sent) + 1)
        self.sent.append(
            {
                "message_id": msg_id,
                "chat_id": chat_id,
                "text": text,
                "presentation": presentation,
                "content_format": content_format,
            }
        )
        return msg_id


def _dc2_settings(
    tg_uid: int,
    *,
    companion_url: str,
    allow_approvals: bool = True,
) -> OrbiSettings:
    slug = f"dc2-{uuid4().hex[:8]}"
    return OrbiSettings(
        _env_file=None,
        openfga_api_url=os.environ.get("ORBI_OPENFGA_API_URL", "http://127.0.0.1:8080"),
        openfga_store_name=f"orbi-{slug}",
        owner_tenant_slug=slug,
        owner_user_email=f"owner-{slug}@orbi.local",
        telegram_bot_token="123456:TEST-DC2-BOT-TOKEN",
        telegram_owner_user_id=tg_uid,
        windows_companion_enabled=True,
        windows_companion_url=companion_url,
        windows_companion_secret=_COMPANION_SECRET,
        browser_enabled=False,
        allow_sensitive_tool_approvals=allow_approvals,
        approval_hmac_secret=_HMAC_SECRET,
        log_to_file=False,
        log_to_console=False,
        memory_extraction_enabled=False,
        memory_context_enabled=False,
        memory_tools_enabled=False,
        memory_curation_enabled=False,
    )


def _tg_msg(update_id: int, tg_uid: int, text: str) -> dict[str, Any]:
    return {
        "update_id": update_id,
        "message": {
            "message_id": update_id,
            "date": int(time.time()),
            "chat": {"id": tg_uid, "type": "private"},
            "from": {"id": tg_uid, "is_bot": False, "first_name": "Owner"},
            "text": text,
        },
    }


def _cleanup_tenant(pools: DatabasePools, tenant_id: UUID) -> None:
    with pools.app_connection() as conn:
        conn.execute("DELETE FROM orbi_app.tasks WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_app.conversations WHERE tenant_id = %s", (tenant_id,))
        conn.commit()


def _create_windows_junction(link_path: Path, target_path: Path) -> bool:
    res = subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(link_path), str(target_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    return res.returncode == 0 and link_path.exists()


# ---------------------------------------------------------------------------
# 1. Unit Tests: Path/Name Validation, Search, Reading, Change Detection, Security
# ---------------------------------------------------------------------------


def test_dc2_unit_validation_search_reading_change_detection_and_security(tmp_path: Path) -> None:
    """Verify path/filename security, bounded search, chunked reading, binary rejection, and change detection."""
    dl = tmp_path / "Downloads"
    docs = tmp_path / "Documents"
    desk = tmp_path / "Desktop"
    outside = tmp_path / "OutsideSecret"
    for d in (dl, docs, desk, outside):
        d.mkdir(parents=True)
    (outside / "secret.txt").write_text("TOP SECRET OUTSIDE ROOT", encoding="utf-8")

    ks = KillSwitchState()
    fs = GovernedFilesystemInspector(
        kill_switch=ks,
        approved_roots={"downloads": dl, "documents": docs, "desktop": desk},
        max_scan_entries=200,
    )
    t_a, u_a = uuid4(), uuid4()

    # 1. Path traversal, UNC/device paths, ADS, drive prefixes, and unauthorized roots rejected fail-closed.
    for bad_root in ("system32", "c:", "../", "windows"):
        with pytest.raises(CompanionSecurityError) as exc:
            fs.list_directory(root=bad_root)
        assert exc.value.error_code == "FS_ROOT_NOT_ALLOWED"

    for bad_rel in (
        "../OutsideSecret/secret.txt",
        "sub/../../OutsideSecret/secret.txt",
        "\\\\server\\share\\file.txt",
        "\\\\?\\C:\\Windows\\System32",
        "C:\\Windows\\win.ini",
        "notes.txt:hidden_ads",
    ):
        with pytest.raises(CompanionSecurityError):
            fs.get_file_metadata(root="downloads", relative_path=bad_rel)

    # 2. Windows junction escaping approved root is strictly blocked across inspection, reading, & deletion!
    junc = dl / "escape_junction"
    assert _create_windows_junction(junc, outside)
    try:
        listed_j = fs.list_directory(root="downloads")
        assert listed_j["skipped_unsafe_symlinks"] >= 1
        assert all(e["name"] != "escape_junction" for e in listed_j["entries"])

        with pytest.raises(CompanionSecurityError) as exc_j1:
            fs.read_file(root="downloads", relative_path="escape_junction/secret.txt")
        assert exc_j1.value.error_code == "FS_UNSAFE_SYMLINK_BLOCKED"

        with pytest.raises(CompanionSecurityError) as exc_j2:
            fs.preview_operation(
                tenant_id=t_a,
                user_id=u_a,
                operation="fs.delete_directory",
                arguments={"root": "downloads", "relative_path": "escape_junction", "recursive": True},
            )
        assert exc_j2.value.error_code == "FS_UNSAFE_SYMLINK_BLOCKED"
    finally:
        if junc.exists():
            os.rmdir(junc)

    # 3. Paginated list_directory & deterministic get_latest_file tie-breaking.
    same_mtime = time.time() - 60.0
    for fname in ("alpha.txt", "beta.txt", "gamma.txt", "delta.txt"):
        p = dl / fname
        p.write_text(f"content of {fname}", encoding="utf-8")
        os.utime(p, (same_mtime, same_mtime))

    page1 = fs.list_directory(root="downloads", sort_by="name_asc", offset=0, limit=2)
    assert [e["name"] for e in page1["entries"]] == ["alpha.txt", "beta.txt"]
    assert page1["has_more"] is True and page1["next_offset"] == 2
    page2 = fs.list_directory(root="downloads", sort_by="name_asc", offset=2, limit=2)
    assert [e["name"] for e in page2["entries"]] == ["delta.txt", "gamma.txt"]
    assert page2["has_more"] is False and page2["next_offset"] is None

    latest = fs.get_latest_file(root="downloads", limit=2)
    assert latest["found"] is True
    assert latest["latest"]["name"] == "alpha.txt"  # deterministic tie-break by name

    # 4. Recursive search with partial name, extension, modified_after/before, and max_depth ceiling.
    nested = dl / "proj" / "sub1" / "sub2"
    nested.mkdir(parents=True)
    old_file = dl / "proj" / "invoice_old.csv"
    old_file.write_text("id,amount\n1,100\n", encoding="utf-8")
    old_ts = (datetime.now(timezone.utc) - timedelta(days=10)).timestamp()
    os.utime(old_file, (old_ts, old_ts))

    new_file = nested / "invoice_2026_q4.json"
    new_file.write_text('{"quarter": "Q4", "total": 4200}', encoding="utf-8")

    s_partial = fs.search(root="downloads", name_contains="invoice")
    assert {e["name"] for e in s_partial["entries"]} == {"invoice_old.csv", "invoice_2026_q4.json"}

    s_ext = fs.search(root="downloads", extension="json")
    assert [e["relative_path"] for e in s_ext["entries"]] == ["proj/sub1/sub2/invoice_2026_q4.json"]

    cutoff_iso = (datetime.now(timezone.utc) - timedelta(days=2)).isoformat()
    s_recent = fs.search(root="downloads", name_contains="invoice", modified_after=cutoff_iso)
    assert [e["name"] for e in s_recent["entries"]] == ["invoice_2026_q4.json"]

    s_shallow = fs.search(root="downloads", name_contains="invoice_2026", max_depth=1)
    assert s_shallow["count"] == 0  # bounded by max_depth!

    # 5. Text file reading: small files, JSON/CSV, cp1252 fallback, large chunked reads, binary rejection, change detection.
    j_read = fs.read_file(root="downloads", relative_path="proj/sub1/sub2/invoice_2026_q4.json")
    assert j_read["encoding_used"] == "utf-8"
    assert j_read["truncated"] is False
    assert json.loads(j_read["content"])["total"] == 4200
    assert len(j_read["file_ref"]["target_fingerprint"]) == 64

    cp_file = dl / "legacy_cp1252.txt"
    cp_file.write_bytes("Café résumé — €50\n".encode("cp1252"))
    cp_read = fs.read_file(root="downloads", relative_path="legacy_cp1252.txt")
    assert cp_read["encoding_fallback_used"] is True
    assert "50" in cp_read["content"]

    large_file = dl / "large_log.txt"
    lines = [f"LINE-{i:04d}: " + ("X" * 70) + "\n" for i in range(600)]
    large_file.write_text("".join(lines), encoding="utf-8")
    l_prev = fs.read_file(root="downloads", relative_path="large_log.txt", max_bytes=4096)
    assert l_prev["truncated"] is True and l_prev["is_preview"] is True
    assert l_prev["next_offset_bytes"] is not None
    orig_fp = l_prev["file_ref"]["target_fingerprint"]

    chunk2 = fs.read_file_range(
        root="downloads",
        relative_path="large_log.txt",
        offset_bytes=l_prev["next_offset_bytes"],
        max_bytes=4096,
        expected_target_fingerprint=orig_fp,
    )
    assert chunk2["returned_bytes"] > 0
    assert chunk2["content"] != l_prev["content"]

    line_chunk = fs.read_file_range(
        root="downloads",
        relative_path="large_log.txt",
        start_line=500,
        max_lines=10,
        expected_target_fingerprint=orig_fp,
    )
    assert line_chunk["mode"] == "lines"
    assert line_chunk["returned_lines"] == 10
    assert "LINE-0499:" in line_chunk["content"]

    # Mutate file between preview and range read -> fail-closed 409 FS_FILE_CHANGED_SINCE_PREVIEW!
    large_file.write_text("MODIFIED CONTENT\n", encoding="utf-8")
    with pytest.raises(CompanionOperationError) as exc_chg:
        fs.read_file_range(
            root="downloads",
            relative_path="large_log.txt",
            offset_bytes=0,
            expected_target_fingerprint=orig_fp,
        )
    assert exc_chg.value.error_code == "FS_FILE_CHANGED_SINCE_PREVIEW"

    # Binary files rejected explicitly (never silently decoded as text).
    bin_png = dl / "photo.png"
    bin_png.write_bytes(b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x01")
    with pytest.raises(CompanionOperationError) as exc_bin1:
        fs.read_file(root="downloads", relative_path="photo.png")
    assert exc_bin1.value.error_code == "FS_BINARY_FILE_UNSUPPORTED"

    bin_unknown = dl / "blob.unknown"
    bin_unknown.write_bytes(b"\x00\x01\x02\xff\xfe\x00binary\x00payload")
    with pytest.raises(CompanionOperationError) as exc_bin2:
        fs.read_file(root="downloads", relative_path="blob.unknown")
    assert exc_bin2.value.error_code == "FS_BINARY_FILE_UNSUPPORTED"

    # 6. Invalid Windows filenames, reserved device names, & protected entries rejected.
    for bad_name in ("CON", "NUL.txt", "COM1", "LPT9.log", "a<b.txt", "a:b.txt", "dir/sub.txt", "bad.", "bad "):
        with pytest.raises(CompanionOperationError) as exc_fn:
            fs.preview_operation(
                tenant_id=t_a,
                user_id=u_a,
                operation="fs.rename",
                arguments={"root": "downloads", "relative_path": "alpha.txt", "new_name": bad_name},
            )
        assert exc_fn.value.error_code == "FS_INVALID_FILENAME"

    desktop_ini = dl / "desktop.ini"
    desktop_ini.write_text("[.ShellClassInfo]\n", encoding="utf-8")
    with pytest.raises(CompanionSecurityError) as exc_prot:
        fs.preview_operation(
            tenant_id=t_a,
            user_id=u_a,
            operation="fs.delete_file",
            arguments={"root": "downloads", "relative_path": "desktop.ini"},
        )
    assert exc_prot.value.error_code == "FS_PROTECTED_PATH_DENIED"

    # Kill-switch halts all filesystem operations immediately.
    ks.engage(reason="Unit kill switch", activated_by="test")
    with pytest.raises(CompanionKillSwitchError):
        fs.list_directory(root="downloads")


# ---------------------------------------------------------------------------
# 2. Real Windows E2E: Standalone Companion + Copy/Move/Rename + Recycle Bin Delete/Restore
# ---------------------------------------------------------------------------


def test_dc2_real_windows_e2e_standalone_companion_mutations_and_recycle_bin(tmp_path: Path) -> None:
    """Real standalone orbi-companion E2E covering search, reading, copy, move, rename, and Recycle Bin."""
    dl = tmp_path / "Downloads"
    docs = tmp_path / "Documents"
    desk = tmp_path / "Desktop"
    for d in (dl, docs, desk):
        d.mkdir(parents=True)

    # Seed realistic workspace files and directories.
    (dl / "readme.md").write_text("# Orbi DC-2\nReal Windows filesystem test.\n", encoding="utf-8")
    (dl / "data.csv").write_text("name,score\nalice,95\nbob,88\n", encoding="utf-8")
    (dl / "config.json").write_text('{"mode": "safe", "version": 2}', encoding="utf-8")
    src_folder = dl / "project_alpha"
    (src_folder / "nested").mkdir(parents=True)
    (src_folder / "main.py").write_text("print('hello dc2')\n", encoding="utf-8")
    (src_folder / "nested" / "notes.txt").write_text("nested file content\n", encoding="utf-8")

    port = _find_free_loopback_port()
    companion = _StandaloneFsCompanion(
        port=port,
        secret=_COMPANION_SECRET,
        roots={"downloads": dl, "documents": docs, "desktop": desk},
        log_path=tmp_path / "dc2_companion.log",
    )
    companion.start()
    client = WindowsCompanionClient(base_url=companion.base_url, secret=_COMPANION_SECRET)
    t_a, u_a, u_b = uuid4(), uuid4(), uuid4()

    try:
        # A. Inspection, Search, Metadata & Reading over live authenticated RPC.
        listed = client.fs_list_directory(tenant_id=t_a, user_id=u_a, root="downloads")
        assert listed["count"] >= 4

        searched = client.fs_search(tenant_id=t_a, user_id=u_a, root="downloads", extension=".py")
        assert [e["relative_path"] for e in searched["entries"]] == ["project_alpha/main.py"]

        meta = client.fs_get_file_metadata(tenant_id=t_a, user_id=u_a, root="downloads", relative_path="config.json")
        assert meta["entry"]["file_kind"] == "text"
        assert len(meta["entry"]["target_fingerprint"]) == 64

        read_csv = client.fs_read_file(tenant_id=t_a, user_id=u_a, root="downloads", relative_path="data.csv")
        assert "alice,95" in read_csv["content"]

        # B. Copy file & copy directory (with overwrite-conflict guard!).
        prev_cp = client.fs_preview_operation(
            tenant_id=t_a,
            user_id=u_a,
            operation=FS_COPY_ID,
            arguments={
                "source_root": "downloads",
                "source_relative_path": "readme.md",
                "destination_root": "documents",
                "destination_relative_path": "copies/readme_copy.md",
            },
        )
        cp_res = client.fs_copy(tenant_id=t_a, user_id=u_a, **prev_cp["bound_arguments"])
        assert cp_res["copied"] is True and cp_res["verified"] is True
        assert (docs / "copies" / "readme_copy.md").read_text(encoding="utf-8") == (dl / "readme.md").read_text(encoding="utf-8")

        # Duplicate copy without overwrite=True rejected (FS_DESTINATION_EXISTS).
        with pytest.raises(CompanionOperationError) as exc_dup:
            client.fs_copy(
                tenant_id=t_a,
                user_id=u_a,
                source_root="downloads",
                source_relative_path="readme.md",
                destination_root="documents",
                destination_relative_path="copies/readme_copy.md",
                overwrite=False,
            )
        assert exc_dup.value.error_code == "FS_DESTINATION_EXISTS"

        prev_cpdir = client.fs_preview_operation(
            tenant_id=t_a,
            user_id=u_a,
            operation=FS_COPY_ID,
            arguments={
                "source_root": "downloads",
                "source_relative_path": "project_alpha",
                "destination_root": "documents",
                "destination_relative_path": "project_alpha_backup",
            },
        )
        assert prev_cpdir["preview"]["entry_type"] == "directory"
        assert prev_cpdir["preview"]["estimated_item_count"] >= 3
        cpdir_res = client.fs_copy(tenant_id=t_a, user_id=u_a, **prev_cpdir["bound_arguments"])
        assert cpdir_res["copied"] is True
        assert (docs / "project_alpha_backup" / "nested" / "notes.txt").read_text(encoding="utf-8") == "nested file content\n"

        # C. Move file & move directory across approved roots.
        prev_mv = client.fs_preview_operation(
            tenant_id=t_a,
            user_id=u_a,
            operation=FS_MOVE_ID,
            arguments={
                "source_root": "downloads",
                "source_relative_path": "data.csv",
                "destination_root": "desktop",
                "destination_relative_path": "moved_data.csv",
            },
        )
        mv_res = client.fs_move(tenant_id=t_a, user_id=u_a, **prev_mv["bound_arguments"])
        assert mv_res["moved"] is True and mv_res["verified"] is True
        assert not (dl / "data.csv").exists()
        assert (desk / "moved_data.csv").read_text(encoding="utf-8").startswith("name,score")

        prev_mvdir = client.fs_preview_operation(
            tenant_id=t_a,
            user_id=u_a,
            operation=FS_MOVE_ID,
            arguments={
                "source_root": "documents",
                "source_relative_path": "project_alpha_backup",
                "destination_root": "desktop",
                "destination_relative_path": "moved_alpha",
            },
        )
        mvdir_res = client.fs_move(tenant_id=t_a, user_id=u_a, **prev_mvdir["bound_arguments"])
        assert mvdir_res["moved"] is True
        assert not (docs / "project_alpha_backup").exists()
        assert (desk / "moved_alpha" / "main.py").is_file()

        # D. Rename file & rename directory.
        prev_ren = client.fs_preview_operation(
            tenant_id=t_a,
            user_id=u_a,
            operation=FS_RENAME_ID,
            arguments={"root": "desktop", "relative_path": "moved_data.csv", "new_name": "renamed_data.csv"},
        )
        ren_res = client.fs_rename(tenant_id=t_a, user_id=u_a, **prev_ren["bound_arguments"])
        assert ren_res["renamed"] is True and ren_res["destination"]["name"] == "renamed_data.csv"
        assert not (desk / "moved_data.csv").exists()
        assert (desk / "renamed_data.csv").is_file()

        prev_rendir = client.fs_preview_operation(
            tenant_id=t_a,
            user_id=u_a,
            operation=FS_RENAME_ID,
            arguments={"root": "desktop", "relative_path": "moved_alpha", "new_name": "renamed_alpha"},
        )
        rendir_res = client.fs_rename(tenant_id=t_a, user_id=u_a, **prev_rendir["bound_arguments"])
        assert rendir_res["renamed"] is True
        assert (desk / "renamed_alpha" / "nested" / "notes.txt").is_file()

        # E. Delete file to REAL Windows Recycle Bin + target-change rejection + cross-user deny + conflict-safe restore!
        prev_del_file = client.fs_preview_operation(
            tenant_id=t_a,
            user_id=u_a,
            operation=FS_DELETE_FILE_ID,
            arguments={"root": "desktop", "relative_path": "renamed_data.csv"},
        )
        stale_fp = prev_del_file["bound_arguments"]["expected_target_fingerprint"]

        # Mutate file after preview -> stale fingerprint MUST be rejected fail-closed!
        (desk / "renamed_data.csv").write_text("name,score\nalice,99\n", encoding="utf-8")
        with pytest.raises(CompanionOperationError) as exc_stale:
            client.fs_delete_file(
                tenant_id=t_a,
                user_id=u_a,
                root="desktop",
                relative_path="renamed_data.csv",
                expected_target_fingerprint=stale_fp,
            )
        assert exc_stale.value.error_code == "FS_TARGET_CHANGED_SINCE_PREVIEW"
        assert (desk / "renamed_data.csv").is_file()  # file untouched!

        # Fresh preview -> delete to Recycle Bin succeeds!
        prev_del_file2 = client.fs_preview_operation(
            tenant_id=t_a,
            user_id=u_a,
            operation=FS_DELETE_FILE_ID,
            arguments={"root": "desktop", "relative_path": "renamed_data.csv"},
        )
        del_file_res = client.fs_delete_file(tenant_id=t_a, user_id=u_a, **prev_del_file2["bound_arguments"])
        assert del_file_res["deleted"] is True and del_file_res["recycled"] is True
        assert del_file_res["permanently_deleted"] is False
        assert not (desk / "renamed_data.csv").exists()
        file_rb_id = del_file_res["recycle_record_id"]

        # Cross-user restore denied (403 FS_RECYCLE_RECORD_FORBIDDEN).
        with pytest.raises(CompanionSecurityError) as exc_rb_forbid:
            client.fs_restore_from_recycle_bin(
                tenant_id=t_a, user_id=u_b, recycle_record_id=file_rb_id
            )
        assert exc_rb_forbid.value.error_code == "FS_RECYCLE_RECORD_FORBIDDEN"

        # Conflict check: place a conflicting file at destination -> restore refuses to overwrite!
        (desk / "renamed_data.csv").write_text("conflict placeholder", encoding="utf-8")
        with pytest.raises(CompanionOperationError) as exc_rb_conf:
            client.fs_restore_from_recycle_bin(
                tenant_id=t_a, user_id=u_a, recycle_record_id=file_rb_id
            )
        assert exc_rb_conf.value.error_code == "FS_DESTINATION_EXISTS"
        (desk / "renamed_data.csv").unlink()

        # Restore file cleanly from Recycle Bin -> verify exact modified contents returned!
        rest_file = client.fs_restore_from_recycle_bin(
            tenant_id=t_a, user_id=u_a, recycle_record_id=file_rb_id
        )
        assert rest_file["restored"] is True and rest_file["verified"] is True
        assert (desk / "renamed_data.csv").read_text(encoding="utf-8") == "name,score\nalice,99\n"

        # F. Delete directory recursively to REAL Windows Recycle Bin + restore whole directory!
        with pytest.raises(CompanionOperationError) as exc_rec:
            client.fs_preview_operation(
                tenant_id=t_a,
                user_id=u_a,
                operation=FS_DELETE_DIRECTORY_ID,
                arguments={"root": "desktop", "relative_path": "renamed_alpha", "recursive": False},
            )
        assert exc_rec.value.error_code == "FS_RECURSIVE_REQUIRED"

        prev_del_dir = client.fs_preview_operation(
            tenant_id=t_a,
            user_id=u_a,
            operation=FS_DELETE_DIRECTORY_ID,
            arguments={"root": "desktop", "relative_path": "renamed_alpha", "recursive": True},
        )
        assert prev_del_dir["preview"]["estimated_item_count"] >= 3
        del_dir_res = client.fs_delete_directory(tenant_id=t_a, user_id=u_a, **prev_del_dir["bound_arguments"])
        assert del_dir_res["deleted"] is True and del_dir_res["recycled"] is True
        assert not (desk / "renamed_alpha").exists()
        dir_rb_id = del_dir_res["recycle_record_id"]

        rest_dir = client.fs_restore_from_recycle_bin(
            tenant_id=t_a, user_id=u_a, recycle_record_id=dir_rb_id
        )
        assert rest_dir["restored"] is True and rest_dir["verified"] is True
        assert (desk / "renamed_alpha" / "main.py").read_text(encoding="utf-8") == "print('hello dc2')\n"
        assert (desk / "renamed_alpha" / "nested" / "notes.txt").read_text(encoding="utf-8") == "nested file content\n"

        # G. Companion disconnect produces CompanionUnavailableError.
        companion.stop()
        with pytest.raises(CompanionUnavailableError):
            client.fs_list_directory(tenant_id=t_a, user_id=u_a, root="downloads")
    finally:
        companion.stop()


# ---------------------------------------------------------------------------
# 3. PostgreSQL + OpenFGA: Preview-First ADR-004 Approvals, Telegram Presentation & Security
# ---------------------------------------------------------------------------


def test_dc2_postgres_openfga_preview_first_approvals_telegram_and_security(tmp_path: Path) -> None:
    """Verify full MOD-07/08/09/03/04/18/14 flow: preview-first ADR-004, Telegram card, tamper/replay/expiry/change fences."""
    dl = tmp_path / "Downloads"
    docs = tmp_path / "Documents"
    desk = tmp_path / "Desktop"
    for d in (dl, docs, desk):
        d.mkdir(parents=True)

    victim_file = dl / "victim_report.txt"
    victim_file.write_text("Important quarterly notes\n", encoding="utf-8")
    mutable_file = dl / "mutable_draft.txt"
    mutable_file.write_text("Version 1 draft\n", encoding="utf-8")
    folder_target = dl / "temp_bundle"
    folder_target.mkdir()
    (folder_target / "a.txt").write_text("file A", encoding="utf-8")
    (folder_target / "b.txt").write_text("file B", encoding="utf-8")

    port = _find_free_loopback_port()
    companion = _StandaloneFsCompanion(
        port=port,
        secret=_COMPANION_SECRET,
        roots={"downloads": dl, "documents": docs, "desktop": desk},
        log_path=tmp_path / "dc2_gov.log",
    )
    companion.start()
    tg_uid = _fresh_int()
    settings = _dc2_settings(tg_uid, companion_url=companion.base_url, allow_approvals=True)
    sender = _RecordingTelegramSender()
    state_bag: dict[str, Any] = {}

    def _model_handler(req: ModelGenerateRequest, _idx: int) -> ModelGenerateResponse:
        tool_msgs = [m for m in req.messages if m.role == ModelRole.TOOL]
        goal = next((m.content for m in reversed(req.messages) if m.role == ModelRole.USER), "")
        if "search and read" in goal.lower():
            if not tool_msgs:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"c-s-{uuid4().hex[:6]}",
                            tool_id=FS_SEARCH_ID,
                            arguments={"root": "downloads", "name_contains": "victim"},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=100, completion_tokens=20, total_tokens=120),
                )
            if len(tool_msgs) == 1:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"c-r-{uuid4().hex[:6]}",
                            tool_id=FS_READ_FILE_ID,
                            arguments={"root": "downloads", "relative_path": "victim_report.txt"},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=120, completion_tokens=20, total_tokens=140),
                )
            return ModelGenerateResponse(
                content=f"Read result: {tool_msgs[-1].content}",
                usage=TokenUsage(prompt_tokens=140, completion_tokens=25, total_tokens=165),
            )
        if "delete victim_report.txt" in goal.lower():
            if not tool_msgs:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"c-df-{uuid4().hex[:6]}",
                            tool_id=FS_DELETE_FILE_ID,
                            arguments={"root": "downloads", "relative_path": "victim_report.txt"},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=100, completion_tokens=20, total_tokens=120),
                )
            return ModelGenerateResponse(
                content=f"Deleted cleanly: {tool_msgs[-1].content}",
                usage=TokenUsage(prompt_tokens=120, completion_tokens=25, total_tokens=145),
            )
        if "delete mutable_draft.txt" in goal.lower():
            if not tool_msgs:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"c-dm-{uuid4().hex[:6]}",
                            tool_id=FS_DELETE_FILE_ID,
                            arguments={"root": "downloads", "relative_path": "mutable_draft.txt"},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=100, completion_tokens=20, total_tokens=120),
                )
            return ModelGenerateResponse(
                content=f"Target change handled: {tool_msgs[-1].content}",
                usage=TokenUsage(prompt_tokens=120, completion_tokens=25, total_tokens=145),
            )
        if "delete temp_bundle non-recursive" in goal.lower():
            if not tool_msgs:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"c-dnr-{uuid4().hex[:6]}",
                            tool_id=FS_DELETE_DIRECTORY_ID,
                            arguments={"root": "downloads", "relative_path": "temp_bundle", "recursive": False},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=100, completion_tokens=20, total_tokens=120),
                )
            return ModelGenerateResponse(
                content=f"Non-recursive rejected: {tool_msgs[-1].content}",
                usage=TokenUsage(prompt_tokens=120, completion_tokens=25, total_tokens=145),
            )
        if "delete temp_bundle recursively" in goal.lower():
            if not tool_msgs:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"c-dr-{uuid4().hex[:6]}",
                            tool_id=FS_DELETE_DIRECTORY_ID,
                            arguments={"root": "downloads", "relative_path": "temp_bundle", "recursive": True},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=100, completion_tokens=20, total_tokens=120),
                )
            return ModelGenerateResponse(
                content=f"Directory recycled: {tool_msgs[-1].content}",
                usage=TokenUsage(prompt_tokens=120, completion_tokens=25, total_tokens=145),
            )
        if "restore temp_bundle" in goal.lower():
            if not tool_msgs:
                return ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(
                            call_id=f"c-rst-{uuid4().hex[:6]}",
                            tool_id=FS_RESTORE_FROM_RECYCLE_BIN_ID,
                            arguments={"recycle_record_id": str(state_bag["dir_rb_id"])},
                        ),
                    ),
                    usage=TokenUsage(prompt_tokens=100, completion_tokens=20, total_tokens=120),
                )
            return ModelGenerateResponse(
                content=f"Directory restored: {tool_msgs[-1].content}",
                usage=TokenUsage(prompt_tokens=120, completion_tokens=25, total_tokens=145),
            )
        return ModelGenerateResponse(
            content="OK",
            usage=TokenUsage(prompt_tokens=50, completion_tokens=10, total_tokens=60),
        )

    container = OrbiRuntimeContainer(
        settings,
        model_adapter=_ScriptedModelAdapter(_model_handler),
        channel_sender=sender,
    )
    asyncio.run(container.start())
    assert container.pools is not None and container.owner_bootstrap is not None
    assert container.discovery_service is not None and container.gateway is not None
    assert container.task_manager is not None and container.telegram_ingress is not None
    assert container.agent_runtime is not None and container.delivery_service is not None
    tid = container.owner_bootstrap.tenant_id
    uid = container.owner_bootstrap.owner_user_id
    fs_res = default_fs_resource_for_user(uid)

    try:
        # 1. OpenFGA discovery authorizes all 12 DC-2 filesystem tools.
        disc = container.discovery_service.discover_tools_for_agent(
            tenant_id=tid,
            user_id=uid,
            agent_id=container.owner_bootstrap.agent_id,
            instance_id=settings.instance_id,
        )
        assert set(ALL_FS_TOOL_IDS).issubset({t.tool_id for t in disc.authorized_tools})

        # 2. Read-only search + read execute directly without approval prompts.
        r_read = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, "Search and read victim_report.txt in downloads")
        )
        assert r_read.outcome == IngressOutcome.ACCEPTED
        out_read = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-read")
        assert out_read is not None and out_read.status == TaskStatus.COMPLETED
        assert "Important quarterly notes" in (out_read.final_answer or "")

        # 3. Preview-first ADR-004 + Telegram confirmation card for fs.delete_file!
        r_del = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, "Delete victim_report.txt from downloads")
        )
        assert r_del.outcome == IngressOutcome.ACCEPTED and r_del.task_id is not None
        out_del_wait = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-del-1")
        assert out_del_wait is not None and out_del_wait.status == TaskStatus.WAITING_FOR_USER
        assert out_del_wait.interaction_id is not None
        assert victim_file.is_file()  # MUST NOT be deleted before human approval!

        # Verify MOD-18 -> Telegram presentation renders exact preview details + Confirm/Cancel buttons!
        for _ in range(20):
            if container.delivery_service.deliver_next_pending(worker_id="w-dc2-deliv") is None:
                break
        approval_msgs = [
            m
            for m in sender.sent
            if m["presentation"] is not None
            and m["presentation"].interaction_id == out_del_wait.interaction_id
        ]
        assert len(approval_msgs) == 1
        pres: InteractionPresentation = approval_msgs[0]["presentation"]
        assert "Delete File (Recycle Bin)" in pres.body_text
        assert "victim_report.txt" in pres.body_text
        assert "downloads:/victim_report.txt" in pres.body_text
        assert "Recycle Bin" in pres.body_text
        assert [b.label for b in pres.buttons] == ["Confirm", "Cancel"]

        inter_del = container.task_manager.get_interaction(out_del_wait.interaction_id)
        assert inter_del is not None and inter_del.prompt_payload.get("action_preview") is not None
        approval_row_id: UUID | None = None
        with container.pools.app_connection() as conn:
            arow = conn.execute(
                "SELECT approval_id FROM orbi_app.approval_requests WHERE interaction_id = %s",
                (out_del_wait.interaction_id,),
            ).fetchone()
            assert arow is not None
            approval_row_id = arow["approval_id"]

        # Approve via MOD-03 -> resume -> file moves to Windows Recycle Bin!
        container.task_manager.submit_interaction_response(
            interaction_id=out_del_wait.interaction_id,
            responder_user_id=uid,
            decision=ApprovalDecision.APPROVE,
            expected_tenant_id=tid,
        )
        out_del_done = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-del-2")
        assert out_del_done is not None and out_del_done.status == TaskStatus.COMPLETED
        assert not victim_file.exists()
        # Clean up recycled test file by restoring it via companion so host Recycle Bin stays clean.
        del_payload = json.loads((out_del_done.final_answer or "").split("Deleted cleanly: ", 1)[1])
        rb_victim_id = del_payload["recycle_record_id"]
        direct_client = WindowsCompanionClient(base_url=companion.base_url, secret=_COMPANION_SECRET)
        direct_client.fs_restore_from_recycle_bin(tenant_id=tid, user_id=uid, recycle_record_id=rb_victim_id)
        assert victim_file.is_file()

        # 4. Replay & Tampering protection: reusing consumed approval_id OR tampering with path is REJECTED!
        t_tamper = container.task_manager.create_task(
            tenant_id=tid,
            owner_user_id=uid,
            agent_id=container.owner_bootstrap.agent_id,
            title="DC2 Tamper & Replay Test",
            input_payload={"goal": "tamper"},
        )
        claimed_work = container.task_manager.claim_next_task(worker_id="w-dc2-tamp")
        assert claimed_work is not None and claimed_work.task.task_id == t_tamper.task_id
        claimed_t = claimed_work.task
        with pytest.raises(ApprovalInvalidatedError):
            container.gateway.execute_tool_intent(
                ToolCallIntent(
                    tenant_id=tid,
                    actor_user_id=uid,
                    agent_id=container.owner_bootstrap.agent_id,
                    instance_id=settings.instance_id,
                    task_id=t_tamper.task_id,
                    execution_id=claimed_t.execution_id,
                    logical_step_id="step-replay-1",
                    tool_id=FS_DELETE_FILE_ID,
                    arguments={
                        "root": "downloads",
                        "relative_path": "mutable_draft.txt",  # tampered path + replayed approval!
                        "expected_target_fingerprint": "0" * 64,
                    },
                    target_resource=fs_res,
                    worker_id="w-dc2-tamp",
                    claim_epoch=claimed_t.claim_epoch,
                    approval_id=approval_row_id,
                )
            )
        assert mutable_file.is_file()

        # 5. Unauthorized user denied on preview AND execution (OpenFGA fail-closed!).
        stranger_uid = uuid4()
        with pytest.raises(AuthorizationDeniedError):
            container.gateway.prepare_approval_preview(
                ToolCallIntent(
                    tenant_id=tid,
                    actor_user_id=stranger_uid,
                    agent_id=container.owner_bootstrap.agent_id,
                    instance_id=settings.instance_id,
                    task_id=t_tamper.task_id,
                    execution_id=claimed_t.execution_id,
                    logical_step_id="step-unauth-prev",
                    tool_id=FS_DELETE_FILE_ID,
                    arguments={"root": "downloads", "relative_path": "mutable_draft.txt"},
                    target_resource=fs_res,
                    worker_id="w-dc2-tamp",
                    claim_epoch=claimed_t.claim_epoch,
                )
            )

        # 6. Target modified AFTER preview -> old approval MUST NOT execute (FS_TARGET_CHANGED_SINCE_PREVIEW)!
        r_mut = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, "Delete mutable_draft.txt from downloads")
        )
        assert r_mut.outcome == IngressOutcome.ACCEPTED
        out_mut_wait = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-mut-1")
        assert out_mut_wait is not None and out_mut_wait.status == TaskStatus.WAITING_FOR_USER
        assert out_mut_wait.interaction_id is not None

        # Modify target file on disk WHILE waiting for approval!
        mutable_file.write_text("Version 2 IMPORTANT UPDATED CONTENT\n", encoding="utf-8")

        container.task_manager.submit_interaction_response(
            interaction_id=out_mut_wait.interaction_id,
            responder_user_id=uid,
            decision=ApprovalDecision.APPROVE,
            expected_tenant_id=tid,
        )
        out_mut_done = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-mut-2")
        assert out_mut_done is not None and out_mut_done.status == TaskStatus.COMPLETED
        assert "FS_TARGET_CHANGED_SINCE_PREVIEW" in (out_mut_done.final_answer or "")
        assert mutable_file.read_text(encoding="utf-8") == "Version 2 IMPORTANT UPDATED CONTENT\n"

        # 7. Expired approval rejected cleanly!
        r_exp = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, "Delete mutable_draft.txt from downloads")
        )
        assert r_exp.outcome == IngressOutcome.ACCEPTED and r_exp.task_id is not None
        out_exp_wait = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-exp-1")
        assert out_exp_wait is not None and out_exp_wait.status == TaskStatus.WAITING_FOR_USER
        assert out_exp_wait.interaction_id is not None
        with container.pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.approval_requests
                SET expires_at = now() - interval '5 minutes'
                WHERE interaction_id = %s
                """,
                (out_exp_wait.interaction_id,),
            )
            conn.execute(
                """
                UPDATE orbi_app.interaction_requests
                SET expires_at = now() - interval '5 minutes'
                WHERE interaction_id = %s
                """,
                (out_exp_wait.interaction_id,),
            )
            conn.commit()
        with pytest.raises(Exception):
            container.task_manager.submit_interaction_response(
                interaction_id=out_exp_wait.interaction_id,
                responder_user_id=uid,
                decision=ApprovalDecision.APPROVE,
                expected_tenant_id=tid,
            )
        assert mutable_file.is_file()

        # 8. Recursive directory delete: recursive=False rejected BEFORE approval; recursive=True -> preview -> approve -> restore!
        r_dnr = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, "Delete temp_bundle non-recursive in downloads")
        )
        assert r_dnr.outcome == IngressOutcome.ACCEPTED
        out_dnr = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-dnr")
        assert out_dnr is not None and out_dnr.status == TaskStatus.COMPLETED
        assert "FS_RECURSIVE_REQUIRED" in (out_dnr.final_answer or "")
        assert folder_target.is_dir()

        r_dr = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, "Delete temp_bundle recursively in downloads")
        )
        assert r_dr.outcome == IngressOutcome.ACCEPTED
        out_dr_wait = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-dr-1")
        assert out_dr_wait is not None and out_dr_wait.status == TaskStatus.WAITING_FOR_USER
        assert out_dr_wait.interaction_id is not None
        inter_dr = container.task_manager.get_interaction(out_dr_wait.interaction_id)
        assert inter_dr is not None
        assert inter_dr.prompt_payload["action_preview"]["estimated_item_count"] == 2
        assert folder_target.is_dir()

        container.task_manager.submit_interaction_response(
            interaction_id=out_dr_wait.interaction_id,
            responder_user_id=uid,
            decision=ApprovalDecision.APPROVE,
            expected_tenant_id=tid,
        )
        out_dr_done = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-dr-2")
        assert out_dr_done is not None and out_dr_done.status == TaskStatus.COMPLETED
        assert not folder_target.exists()
        dr_payload = json.loads((out_dr_done.final_answer or "").split("Directory recycled: ", 1)[1])
        state_bag["dir_rb_id"] = dr_payload["recycle_record_id"]

        # Restore folder via governed ADR-004 approval flow!
        r_rst = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, "Restore temp_bundle from recycle bin")
        )
        assert r_rst.outcome == IngressOutcome.ACCEPTED
        out_rst_wait = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-rst-1")
        assert out_rst_wait is not None and out_rst_wait.status == TaskStatus.WAITING_FOR_USER
        assert out_rst_wait.interaction_id is not None
        container.task_manager.submit_interaction_response(
            interaction_id=out_rst_wait.interaction_id,
            responder_user_id=uid,
            decision=ApprovalDecision.APPROVE,
            expected_tenant_id=tid,
        )
        out_rst_done = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-rst-2")
        assert out_rst_done is not None and out_rst_done.status == TaskStatus.COMPLETED
        assert (folder_target / "a.txt").read_text(encoding="utf-8") == "file A"
        assert (folder_target / "b.txt").read_text(encoding="utf-8") == "file B"

        # 9. Companion disconnect during non-idempotent fs.delete_file -> UNKNOWN_OUTCOME with zero blind retry!
        drop_calls = 0

        def _midflight_drop(_ctx: Any, _args: Any) -> dict[str, Any]:
            nonlocal drop_calls
            drop_calls += 1
            raise CompanionUncertainOutcomeError(
                "Simulated mid-flight disconnect during fs.delete_file",
                error_code="COMPANION_MIDFLIGHT_DISCONNECT",
            )

        container.gateway.register_adapter(FS_DELETE_FILE_ID, _midflight_drop)
        r_unc = container.telegram_ingress.handle_update(
            _tg_msg(_fresh_int(), tg_uid, "Delete victim_report.txt from downloads")
        )
        assert r_unc.outcome == IngressOutcome.ACCEPTED and r_unc.task_id is not None
        out_unc_wait = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-unc-1")
        assert out_unc_wait is not None and out_unc_wait.status == TaskStatus.WAITING_FOR_USER
        assert out_unc_wait.interaction_id is not None
        container.task_manager.submit_interaction_response(
            interaction_id=out_unc_wait.interaction_id,
            responder_user_id=uid,
            decision=ApprovalDecision.APPROVE,
            expected_tenant_id=tid,
        )
        out_unc_done = container.agent_runtime.poll_and_run_once(worker_id="w-dc2-unc-2")
        assert out_unc_done is not None and out_unc_done.status != TaskStatus.COMPLETED
        assert drop_calls == 1
        with container.pools.app_connection() as conn:
            rrow = conn.execute(
                """
                SELECT status FROM orbi_app.step_execution_receipts
                WHERE task_id = %s AND tool_id = %s
                ORDER BY created_at DESC LIMIT 1
                """,
                (r_unc.task_id, FS_DELETE_FILE_ID),
            ).fetchone()
        assert rrow is not None and rrow["status"] == "UNKNOWN_OUTCOME"
    finally:
        _cleanup_tenant(container.pools, tid)
        asyncio.run(container.stop())
        companion.stop()
