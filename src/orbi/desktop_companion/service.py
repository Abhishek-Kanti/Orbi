"""Standalone Phabric Desktop Companion Service (P3-0F Read-Only Core).

Operates completely independently of Orbi and Membri:
- Owns canonical device registration, exclusive desktop ownership locking (`FREE`/`ACTIVE`/
  `UNCERTAIN_HELD`), cooperative standalone `noca` CLI detection, and redacted SQLite WAL audit.
- Enforces P3-0F read-only mode fail-closed across both host and sandbox worker.
- Delivers ~3.0 s deterministic desktop inspection via persistent OpenShell stdio worker
  (with documented outer Lite CLI fallback transport).
"""

from __future__ import annotations

import base64
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator
from uuid import uuid4

from .errors import (
    CompanionControllerError,
    CompanionExternalCliConflictError,
    CompanionReadOnlyPolicyError,
    CompanionTransportError,
)
from .models import (
    CompanionAuditEntry,
    ControllerCallResult,
    DesktopLease,
    DeviceHealthSnapshot,
    DeviceRecord,
    ExecutionLevel,
    OwnershipAuthorityMode,
    OwnershipStatus,
    ScreenshotResult,
    TransportMode,
    UiaQueryResult,
    UiaSnapshotResult,
    WindowInfo,
)
from .ownership import (
    CompanionOwnershipPort,
    CompanionShutdownFence,
    CompanionStateStore,
    canonicalize_desktop_target,
)
from .routes import match_route, validate_call_parameters
from .transport import (
    DeterministicTransportPort,
    ExternalCliDetectorPort,
    ExternalNocaCliDetector,
    OuterLiteCliFallbackClient,
    PersistentOpenShellWorkerClient,
)


class CompanionWorkflowHandle:
    """Read-only workflow handle executing multiple calls under ONE fenced desktop lease.

    Runs cooperative external native `noca` CLI detection ONCE at workflow entry and
    validates the active fenced lease before every sub-call, avoiding N× external CLI
    polling overhead without weakening ownership or conflict checks.
    """

    def __init__(
        self,
        service: DesktopCompanionService,
        device_id: str,
        lease: DesktopLease,
    ) -> None:
        self._svc = service
        self.device_id = device_id
        self.lease = lease

    def observe_active_window(self, *, max_nodes: int = 10) -> UiaSnapshotResult:
        return self._svc.observe_active_window(self.device_id, max_nodes=max_nodes, _active_lease=self.lease)

    def observe_windows(self, *, query: str | None = None, limit: int = 15) -> list[WindowInfo]:
        return self._svc.observe_windows(self.device_id, query=query, limit=limit, _active_lease=self.lease)

    def capture_uia_snapshot(
        self,
        *,
        root_id: str | None = None,
        scope: str = "active_window",
        view: str = "actionable",
        max_nodes: int = 30,
        retain: bool = True,
    ) -> UiaSnapshotResult:
        return self._svc.capture_uia_snapshot(
            self.device_id,
            root_id=root_id,
            scope=scope,
            view=view,
            max_nodes=max_nodes,
            retain=retain,
            _active_lease=self.lease,
        )

    def search_uia(self, *, state_id: str, query: str, limit: int = 10) -> UiaQueryResult:
        return self._svc.search_uia(
            self.device_id, state_id=state_id, query=query, limit=limit, _active_lease=self.lease
        )

    def inspect_uia(
        self,
        *,
        state_id: str,
        ref: str,
        fields: tuple[str, ...] = ("name", "role", "value", "text", "states"),
        refresh: bool = False,
    ) -> UiaQueryResult:
        return self._svc.inspect_uia(
            self.device_id,
            state_id=state_id,
            ref=ref,
            fields=fields,
            refresh=refresh,
            _active_lease=self.lease,
        )

    def read_uia_text(
        self,
        *,
        state_id: str,
        ref: str,
        offset: int = 0,
        length: int = 4096,
        source: str = "snapshot",
    ) -> UiaQueryResult:
        return self._svc.read_uia_text(
            self.device_id,
            state_id=state_id,
            ref=ref,
            offset=offset,
            length=length,
            source=source,
            _active_lease=self.lease,
        )

    def capture_screenshot(self) -> ScreenshotResult:
        return self._svc.capture_screenshot(self.device_id, _active_lease=self.lease)


class DesktopCompanionService:
    """Narrow standalone Desktop Companion facade (strictly read-only in P3-0F).

    Single-authority ownership contract:
    - Standalone deployments use local SQLite WAL (`OwnershipAuthorityMode.STANDALONE_SQLITE`).
    - Integrated Orbi deployments MUST inject a single shared `ownership_provider`
      (`OwnershipAuthorityMode.SHARED_EXTERNAL_PROVIDER`) so SQLite and PostgreSQL never
      maintain competing ownership locks for the same physical desktop.
    """

    def __init__(
        self,
        *,
        db_path: Path,
        ownership_provider: CompanionOwnershipPort | None = None,
        transport: DeterministicTransportPort | None = None,
        transport_mode: TransportMode = TransportMode.PERSISTENT_STDIO_WORKER,
        external_cli_detector: ExternalCliDetectorPort | None = None,
        shutdown_fence: CompanionShutdownFence | None = None,
        read_only_only: bool = True,
        check_external_cli: bool = True,
        wsl_distro: str | None = None,
    ) -> None:
        if not read_only_only:
            raise CompanionReadOnlyPolicyError(
                "read_only_required_in_p30f",
                "P3-0F DesktopCompanionService is strictly read-only; mutations are deferred to P3-0G",
            )
        self._store = CompanionStateStore(db_path)
        self._ownership: CompanionOwnershipPort = ownership_provider if ownership_provider is not None else self._store
        self._ownership_mode = (
            OwnershipAuthorityMode.SHARED_EXTERNAL_PROVIDER
            if ownership_provider is not None
            else OwnershipAuthorityMode.STANDALONE_SQLITE
        )
        self._fence = shutdown_fence or CompanionShutdownFence()
        self._read_only_only = True
        self._transport_mode = transport_mode
        self._check_external_cli = check_external_cli
        self._wsl_distro = wsl_distro
        self._external_detector: ExternalCliDetectorPort = (
            external_cli_detector or ExternalNocaCliDetector(wsl_distro=wsl_distro)
        )
        self._injected_transport = transport
        self._transports: dict[str, DeterministicTransportPort] = {}

    @property
    def ownership_authority_mode(self) -> OwnershipAuthorityMode:
        return self._ownership_mode

    @property
    def shutdown_fence(self) -> CompanionShutdownFence:
        return self._fence

    def register_device(
        self,
        *,
        device_id: str,
        vm_name: str,
        host: str,
        sandbox_name: str,
        sandbox_interface: str = "regular",
        desktop_session_id: int = 1,
    ) -> DeviceRecord:
        self._fence.check_open()
        canonical = canonicalize_desktop_target(vm_name, host, desktop_session_id)
        return self._store.register_device(
            DeviceRecord(
                device_id=device_id,
                canonical_target=canonical,
                vm_name=vm_name,
                sandbox_name=sandbox_name,
                sandbox_interface=sandbox_interface,
                desktop_session_id=desktop_session_id,
            )
        )

    def _require_device(self, device_id: str) -> DeviceRecord:
        dev = self._store.get_device(device_id)
        if dev is None:
            raise KeyError(f"Unknown desktop device_id: {device_id!r}")
        return dev

    def _transport_for(self, device: DeviceRecord) -> DeterministicTransportPort:
        if self._injected_transport is not None:
            if (
                self._injected_transport.mode == TransportMode.OUTER_LITE_CLI
                and device.sandbox_interface != "lite"
            ):
                raise CompanionTransportError(
                    "lite_fallback_requires_lite_sandbox",
                    f"Cannot use OUTER_LITE_CLI fallback against {device.sandbox_interface!r} sandbox {device.sandbox_name!r}",
                )
            return self._injected_transport
        existing = self._transports.get(device.device_id)
        if existing is not None:
            return existing
        if self._transport_mode == TransportMode.OUTER_LITE_CLI:
            client: DeterministicTransportPort = OuterLiteCliFallbackClient(
                sandbox_name=device.sandbox_name,
                sandbox_interface=device.sandbox_interface,
                wsl_distro=self._wsl_distro,
                shutdown_fence=self._fence,
                read_only_only=True,
            )
        else:
            client = PersistentOpenShellWorkerClient(
                sandbox_name=device.sandbox_name,
                wsl_distro=self._wsl_distro,
                shutdown_fence=self._fence,
                read_only_only=True,
            )
        self._transports[device.device_id] = client
        return client

    @contextmanager
    def workflow_session(
        self,
        device_id: str,
        *,
        lease_ttl_s: float = 30.0,
    ) -> Iterator[CompanionWorkflowHandle]:
        """Acquire ONE exclusive desktop lease and run cooperative external CLI detection ONCE."""
        self._fence.check_open()
        device = self._require_device(device_id)
        transport = self._transport_for(device)
        if self._check_external_cli:
            probe = self._external_detector.probe(sandbox_name=device.sandbox_name, vm_name=device.vm_name)
            if probe.has_conflict:
                self._store.record_audit_request(
                    device_id=device.device_id,
                    execution_level=ExecutionLevel.L2_DETERMINISTIC_NOCA,
                    transport=transport.mode.value,
                    route_name="companion.workflow_session",
                    service="companion",
                    method="LEASE",
                    path="/workflow",
                    mutating=False,
                    error_code=probe.conflict_reason,
                )
                raise CompanionExternalCliConflictError(
                    "external_noca_cli_conflict",
                    f"Refusing desktop workflow due to external NOCA CLI conflict: {probe.conflict_reason}",
                )
        lease = self._ownership.acquire_lease(
            device.canonical_target,
            owner_id=f"companion-wf:{uuid4().hex[:12]}",
            execution_level=ExecutionLevel.L2_DETERMINISTIC_NOCA,
            lease_ttl_s=lease_ttl_s,
        )
        try:
            yield CompanionWorkflowHandle(self, device_id, lease)
        finally:
            if self._ownership.get_ownership_status(device.canonical_target) != OwnershipStatus.UNCERTAIN_HELD:
                try:
                    self._ownership.release_lease(lease)
                except Exception:
                    pass

    def _guarded_call(
        self,
        device_id: str,
        *,
        service: str,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        body: Any = None,
        timeout_s: float = 30.0,
        allow_status_codes: tuple[int, ...] = (200,),
        skip_external_cli_check: bool = False,
        active_lease: DesktopLease | None = None,
    ) -> ControllerCallResult:
        self._fence.check_open()
        device = self._require_device(device_id)
        route = match_route(service, method, path, read_only_only=self._read_only_only)
        validate_call_parameters(route, params=params, timeout_s=timeout_s)
        transport = self._transport_for(device)

        owns_lease = active_lease is None
        if active_lease is not None:
            self._ownership.assert_lease_valid(active_lease)
            lease = active_lease
        else:
            if self._check_external_cli and not skip_external_cli_check:
                probe = self._external_detector.probe(sandbox_name=device.sandbox_name, vm_name=device.vm_name)
                if probe.has_conflict:
                    self._store.record_audit_request(
                        device_id=device.device_id,
                        execution_level=ExecutionLevel.L2_DETERMINISTIC_NOCA,
                        transport=transport.mode.value,
                        route_name=route.name,
                        service=route.service,
                        method=route.method,
                        path=path,
                        mutating=route.mutating,
                        params=params,
                        body=body,
                        error_code=probe.conflict_reason,
                    )
                    raise CompanionExternalCliConflictError(
                        "external_noca_cli_conflict",
                        f"Refusing desktop access due to external NOCA CLI conflict: {probe.conflict_reason}",
                    )
            lease = self._ownership.acquire_lease(
                device.canonical_target,
                owner_id=f"companion-ro:{uuid4().hex[:12]}",
                execution_level=ExecutionLevel.L2_DETERMINISTIC_NOCA,
                lease_ttl_s=max(15.0, timeout_s + 10.0),
            )
        try:
            res = transport.call(
                service=route.service,
                method=route.method,
                path=path,
                params=params,
                body=body,
                timeout_s=timeout_s,
            )
            err_code: str | None = None
            if res.status_code not in allow_status_codes:
                err_code = f"controller_http_{res.status_code}"
            elif isinstance(res.body, dict) and res.body.get("ok") is False:
                err_obj = res.body.get("error") or {}
                err_code = str(err_obj.get("code") or "controller_rejected")

            self._store.record_audit_request(
                device_id=device.device_id,
                execution_level=ExecutionLevel.L2_DETERMINISTIC_NOCA,
                transport=res.transport.value,
                route_name=route.name,
                service=route.service,
                method=route.method,
                path=path,
                mutating=route.mutating,
                params=params,
                body=body,
                status_code=res.status_code,
                ctrl_ms=res.ctrl_ms,
                wall_ms=res.wall_ms,
                raw_bytes=res.raw_bytes,
                error_code=err_code,
            )
            if err_code is not None:
                raise CompanionControllerError(
                    err_code,
                    f"Controller {route.name} failed ({err_code}, HTTP {res.status_code})",
                    status_code=res.status_code,
                )
            return res
        except Exception as exc:
            if not isinstance(exc, CompanionControllerError):
                self._store.record_audit_request(
                    device_id=device.device_id,
                    execution_level=ExecutionLevel.L2_DETERMINISTIC_NOCA,
                    transport=transport.mode.value,
                    route_name=route.name,
                    service=route.service,
                    method=route.method,
                    path=path,
                    mutating=route.mutating,
                    params=params,
                    body=body,
                    error_code=getattr(exc, "code", type(exc).__name__),
                    uncertain=bool(getattr(exc, "uncertain", False)),
                )
                if getattr(exc, "uncertain", False):
                    self._ownership.mark_uncertain_held(lease, reason=getattr(exc, "code", type(exc).__name__))
                    raise
            raise
        finally:
            if owns_lease and self._ownership.get_ownership_status(device.canonical_target) != OwnershipStatus.UNCERTAIN_HELD:
                try:
                    self._ownership.release_lease(lease)
                except Exception:
                    pass

    # --- Narrow Read-Only Deterministic Execution Interface (P3-0F) ---

    def probe_health(self, device_id: str) -> DeviceHealthSnapshot:
        self._fence.check_open()
        device = self._require_device(device_id)
        transport = self._transport_for(device)
        ext_conflict: str | None = None
        if self._check_external_cli:
            probe = self._external_detector.probe(sandbox_name=device.sandbox_name, vm_name=device.vm_name)
            ext_conflict = probe.conflict_reason

        live_ok = False
        ready_ok = False
        live_ms: float | None = None
        ready_ms: float | None = None
        ready_detail: dict[str, Any] | None = None

        r_live = self._guarded_call(
            device_id,
            service="computer",
            method="GET",
            path="/health/live",
            allow_status_codes=(200, 503),
            skip_external_cli_check=True,
        )
        live_ok = r_live.status_code == 200
        live_ms = r_live.ctrl_ms

        r_ready = self._guarded_call(
            device_id,
            service="computer",
            method="GET",
            path="/health/ready",
            allow_status_codes=(200, 503),
            skip_external_cli_check=True,
        )
        ready_ok = r_ready.status_code == 200
        ready_ms = r_ready.ctrl_ms
        if isinstance(r_ready.body, dict):
            ready_detail = r_ready.body.get("data")

        return DeviceHealthSnapshot(
            device_id=device.device_id,
            canonical_target=device.canonical_target,
            sandbox_name=device.sandbox_name,
            transport=transport.mode,
            worker_running=transport.is_running,
            worker_pid=transport.worker_pid,
            worker_request_count=transport.request_count,
            controller_live=live_ok,
            controller_ready=ready_ok,
            controller_live_ms=live_ms,
            controller_ready_ms=ready_ms,
            ownership_status=self._ownership.get_ownership_status(device.canonical_target),
            external_cli_conflict=ext_conflict,
            ready_detail=ready_detail,
        )

    def observe_windows(
        self,
        device_id: str,
        *,
        query: str | None = None,
        limit: int = 15,
        _active_lease: DesktopLease | None = None,
    ) -> list[WindowInfo]:
        params: dict[str, Any] = {"limit": max(1, min(int(limit), 200))}
        if query:
            params["query"] = query
        res = self._guarded_call(
            device_id,
            service="computer",
            method="GET",
            path="/accessibility/windows",
            params=params,
            active_lease=_active_lease,
        )
        roots = ((res.body or {}).get("data") or {}).get("roots") or []
        return [
            WindowInfo(
                root_id=str(item.get("root_id") or ""),
                provider=str(item.get("provider") or ""),
                title=item.get("title"),
                app_name=item.get("app_name"),
                kind=item.get("kind"),
                raw=dict(item),
            )
            for item in roots
            if isinstance(item, dict)
        ]

    def observe_active_window(
        self,
        device_id: str,
        *,
        max_nodes: int = 10,
        _active_lease: DesktopLease | None = None,
    ) -> UiaSnapshotResult:
        return self.capture_uia_snapshot(
            device_id,
            scope="active_window",
            view="actionable",
            max_nodes=max_nodes,
            retain=False,
            _active_lease=_active_lease,
        )

    def capture_uia_snapshot(
        self,
        device_id: str,
        *,
        root_id: str | None = None,
        scope: str = "active_window",
        view: str = "actionable",
        max_nodes: int = 30,
        retain: bool = True,
        _active_lease: DesktopLease | None = None,
    ) -> UiaSnapshotResult:
        scope_obj: dict[str, Any] = {"type": "root", "root_id": root_id} if root_id else {"type": scope}
        res = self._guarded_call(
            device_id,
            service="computer",
            method="POST",
            path="/accessibility/snapshot",
            body={
                "scope": scope_obj,
                "view": view,
                "retain": bool(retain),
                "max_nodes": max(1, min(int(max_nodes), 200)),
            },
            active_lease=_active_lease,
        )
        data = (res.body or {}).get("data") or {}
        state = data.get("state") or {}
        header = state.get("header") or {}
        outline = tuple(state.get("outline") or ())
        return UiaSnapshotResult(
            state_id=header.get("state_id"),
            root_id=header.get("root_id"),
            lane=header.get("lane"),
            created_at=header.get("created_at"),
            expires_at=header.get("expires_at"),
            retained=bool(data.get("retained", state.get("retained", False))),
            outline=outline,
            counts=dict(state.get("counts") or {}),
            ctrl_ms=res.ctrl_ms,
            wall_ms=res.wall_ms,
            raw_bytes=res.raw_bytes,
        )

    def search_uia(
        self,
        device_id: str,
        *,
        state_id: str,
        query: str,
        limit: int = 10,
        _active_lease: DesktopLease | None = None,
    ) -> UiaQueryResult:
        res = self._guarded_call(
            device_id,
            service="computer",
            method="POST",
            path="/accessibility/search",
            body={"state_id": state_id, "query": query, "limit": max(1, min(int(limit), 200))},
            active_lease=_active_lease,
        )
        return UiaQueryResult(
            operation="search",
            state_id=state_id,
            data=dict((res.body or {}).get("data") or {}),
            ctrl_ms=res.ctrl_ms,
            wall_ms=res.wall_ms,
            raw_bytes=res.raw_bytes,
        )

    def inspect_uia(
        self,
        device_id: str,
        *,
        state_id: str,
        ref: str,
        fields: tuple[str, ...] = ("name", "role", "value", "text", "states"),
        refresh: bool = False,
        _active_lease: DesktopLease | None = None,
    ) -> UiaQueryResult:
        res = self._guarded_call(
            device_id,
            service="computer",
            method="POST",
            path="/accessibility/inspect",
            body={"state_id": state_id, "ref": ref, "fields": list(fields), "refresh": bool(refresh)},
            active_lease=_active_lease,
        )
        return UiaQueryResult(
            operation="inspect",
            state_id=state_id,
            data=dict((res.body or {}).get("data") or {}),
            ctrl_ms=res.ctrl_ms,
            wall_ms=res.wall_ms,
            raw_bytes=res.raw_bytes,
        )

    def read_uia_text(
        self,
        device_id: str,
        *,
        state_id: str,
        ref: str,
        offset: int = 0,
        length: int = 4096,
        source: str = "snapshot",
        _active_lease: DesktopLease | None = None,
    ) -> UiaQueryResult:
        res = self._guarded_call(
            device_id,
            service="computer",
            method="POST",
            path="/accessibility/read-text",
            body={
                "state_id": state_id,
                "ref": ref,
                "offset": max(0, int(offset)),
                "length": max(1, min(int(length), 65536)),
                "source": source,
            },
            active_lease=_active_lease,
        )
        return UiaQueryResult(
            operation="read_text",
            state_id=state_id,
            data=dict((res.body or {}).get("data") or {}),
            ctrl_ms=res.ctrl_ms,
            wall_ms=res.wall_ms,
            raw_bytes=res.raw_bytes,
        )

    def capture_screenshot(
        self,
        device_id: str,
        *,
        _active_lease: DesktopLease | None = None,
    ) -> ScreenshotResult:
        res = self._guarded_call(
            device_id,
            service="computer",
            method="GET",
            path="/screenshot/",
            active_lease=_active_lease,
        )
        state = ((res.body or {}).get("data") or {}).get("state") or {}
        header = state.get("header") or {}
        img = state.get("image") or {}
        media_type = str(img.get("media_type") or "image/png")
        if img.get("disposition") == "inline" and isinstance(img.get("base64"), str):
            png = base64.b64decode(img["base64"])
        elif img.get("disposition") == "artifact" and isinstance(img.get("artifact_id"), str):
            art = self._guarded_call(
                device_id,
                service="computer",
                method="GET",
                path=f"/artifacts/{img['artifact_id']}",
                active_lease=_active_lease,
            )
            b64 = art.body.get("base64") if isinstance(art.body, dict) else ""
            png = base64.b64decode(b64) if b64 else b""
        else:
            raise CompanionControllerError("screenshot_unavailable", "Screenshot image payload missing or unsupported")
        return ScreenshotResult(
            state_id=header.get("state_id"),
            created_at=header.get("created_at"),
            expires_at=header.get("expires_at"),
            media_type=media_type,
            decoded_bytes=len(png),
            png_bytes=png,
            ctrl_ms=res.ctrl_ms,
            wall_ms=res.wall_ms,
        )

    def list_audit_entries(self, device_id: str | None = None, *, limit: int = 50) -> list[CompanionAuditEntry]:
        return self._store.list_audit_entries(device_id, limit=limit)

    def shutdown(self, *, reason: str = "companion_shutdown") -> None:
        self._fence.invalidate(reason=reason)
        if self._injected_transport is not None:
            self._injected_transport.close()
        for client in list(self._transports.values()):
            client.close()
        self._transports.clear()
