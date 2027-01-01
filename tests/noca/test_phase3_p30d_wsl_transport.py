"""P3-0D tests for Windows-to-WSL2 NOCA subprocess transport, read-only diagnostics, and Linux child cleanup.

Separates:
- Pure unit tests (always run, zero WSL/Docker dependency).
- Real Windows-to-WSL2 tests (run when ``ORBI_NOCA_P30D_REAL_WSL=1`` against installed ``Ubuntu-24.04`` + ``noca 0.0.2``).
"""

from __future__ import annotations

import os
import sys
import threading
import time

import pytest

from orbi.config import OrbiSettings
from orbi.modules.mod19_noca import (
    FakeNocaTransport,
    NocaCancelledError,
    NocaDisabledError,
    NocaEmergencyArgvRejectedError,
    NocaProtocolClient,
    NocaTimeoutError,
    SubprocessNocaTransport,
    redact_noca_secrets,
    validate_readonly_diagnostic_argv,
    validate_wsl_distro,
)

REAL_WSL_ENABLED = os.environ.get("ORBI_NOCA_P30D_REAL_WSL", "").strip() == "1"
REAL_WSL_DISTRO = os.environ.get("ORBI_NOCA_WSL_DISTRO", "Ubuntu-24.04").strip() or "Ubuntu-24.04"


# ---------------------------------------------------------------------------
# 1. Pure Unit Tests — Validation, Secret Redaction, Read-Only Grammar & Config
# ---------------------------------------------------------------------------


def test_validate_wsl_distro_and_settings_default() -> None:
    assert validate_wsl_distro(None) is None
    assert validate_wsl_distro("   ") is None
    assert validate_wsl_distro("Ubuntu-24.04") == "Ubuntu-24.04"
    assert validate_wsl_distro("  Ubuntu-24.04 ") == "Ubuntu-24.04"

    for bad in ("-d", "Ubuntu 24.04", "Ubuntu;id", "Ubuntu|cat", "Ubuntu$(id)", "../etc"):
        with pytest.raises(ValueError):
            validate_wsl_distro(bad)
        with pytest.raises(ValueError):
            SubprocessNocaTransport(wsl_distro=bad)
        with pytest.raises(ValueError):
            OrbiSettings(_env_file=None, model_provider="stub", model_name="stub-v1", noca_wsl_distro=bad)

    s = OrbiSettings(_env_file=None, model_provider="stub", model_name="stub-v1")
    assert s.noca_allow_live_execution is False
    if sys.platform == "win32":
        assert s.noca_wsl_distro == "Ubuntu-24.04"
    else:
        assert s.noca_wsl_distro is None


def test_build_command_preserves_native_linux_and_wsl_env_tagging_without_shell() -> None:
    native = SubprocessNocaTransport(wsl_distro=None)
    assert native.build_command(["noca", "version"]) == ["noca", "version"]

    wsl = SubprocessNocaTransport(wsl_distro="Ubuntu-24.04")
    # Backward-compatible Phase 1 signature
    assert wsl.build_command(["noca", "version"]) == [
        "wsl.exe", "-d", "Ubuntu-24.04", "--", "noca", "version"
    ]
    # Invocation-tagged command uses /usr/bin/env directly (zero shell interpolation)
    tagged = wsl.build_command(["noca", "version"], invocation_token="orbi-noca-deadbeef")
    assert tagged == [
        "wsl.exe",
        "-d",
        "Ubuntu-24.04",
        "--",
        "/usr/bin/env",
        "ORBI_NOCA_INVOCATION_ID=orbi-noca-deadbeef",
        "noca",
        "version",
    ]


@pytest.mark.parametrize(
    "argv",
    [
        ["noca", "version"],
        ["noca", "gateway", "status"],
        ["noca", "gateway", "status", "-o", "json"],
        ["noca", "router", "status"],
        ["noca", "router", "status", "-o", "json"],
        ["noca", "sandbox", "list"],
        ["noca", "sandbox", "list", "-o", "json"],
        ["noca", "vm", "list"],
        ["noca", "vm", "list", "-o", "json"],
        ["noca", "vm", "services", "status", "win-desktop", "-o", "json"],
        ["noca", "task", "list", "sbx-1"],
        ["noca", "task", "status", "sbx-1", "--task-id", "t-1"],
        ["noca", "task", "feedback", "list", "sbx-1", "--task-id", "t-1"],
        ["noca", "task", "feedback", "show", "sbx-1", "--task-id", "t-1", "--request-id", "r-1"],
    ],
)
def test_validate_readonly_diagnostic_argv_accepts_closed_readonly_shapes(argv: list[str]) -> None:
    assert validate_readonly_diagnostic_argv(argv) == tuple(argv)


@pytest.mark.parametrize(
    "bad_argv",
    [
        ["noca", "task", "start", "sbx-1", "--task-id", "t-1", "--query", "open notepad"],
        ["noca", "task", "stop", "sbx-1", "--task-id", "t-1"],
        ["noca", "task", "pause", "sbx-1", "--task-id", "t-1"],
        ["noca", "task", "respond", "sbx-1", "--task-id", "t-1", "--request-id", "r-1", "--decision", "approve"],
        ["noca", "task", "inject", "sbx-1", "--task-id", "t-1", "--message", "hi"],
        ["noca", "gateway", "start"],
        ["noca", "gateway", "destroy"],
        ["noca", "router", "start"],
        ["noca", "sandbox", "create", "--name", "sbx-1"],
        ["noca", "vm", "add", "local"],
        ["noca", "vm", "services", "start", "win-desktop"],
        ["bash", "-c", "echo pwned"],
        ["noca", "version", ";id"],
    ],
)
def test_validate_readonly_diagnostic_argv_rejects_mutating_and_injection_commands(
    bad_argv: list[str],
) -> None:
    with pytest.raises(NocaEmergencyArgvRejectedError):
        validate_readonly_diagnostic_argv(bad_argv)

    ro_transport = SubprocessNocaTransport(
        allow_live_execution=False,
        allow_emergency_control=False,
        allow_readonly_diagnostics=True,
        wsl_distro="Ubuntu-24.04",
    )
    with pytest.raises(NocaEmergencyArgvRejectedError):
        ro_transport.execute(bad_argv, timeout_seconds=5.0)


def test_default_transport_still_disabled_for_readonly_commands() -> None:
    disabled = SubprocessNocaTransport()
    with pytest.raises(NocaDisabledError):
        disabled.execute(["noca", "version"], timeout_seconds=5.0)


def test_redact_noca_secrets() -> None:
    raw = (
        "Authorization: Bearer supersecret_token_12345 "
        "sk-abcdefghijklmnopqrstuv nvapi-1234567890abcdef "
        "COHERE_API_KEY=my_real_secret_key_999"
    )
    redacted = redact_noca_secrets(raw)
    assert "supersecret_token_12345" not in redacted
    assert "sk-abcdefghijklmnopqrstuv" not in redacted
    assert "nvapi-1234567890abcdef" not in redacted
    assert "my_real_secret_key_999" not in redacted
    assert redacted.count("<REDACTED>") >= 4


def test_protocol_readonly_diagnostic_parsers_mocked() -> None:
    fake = FakeNocaTransport()
    client = NocaProtocolClient(fake)

    fake.enqueue_text("noca 0.0.2 (commit: 0807956d52a0da2664259973ceb5d1e9122dd00f)\n")
    ver = client.get_cli_version()
    assert "0.0.2" in ver["raw_version"]

    fake.enqueue_text("Gateway: noca-123\nStatus: running\nServer: https://127.0.0.1:8080\n")
    gw = client.get_gateway_status()
    assert gw["fields"]["gateway"] == "noca-123"
    assert gw["fields"]["status"] == "running"

    fake.enqueue_text("Status:  stopped\n")
    rt = client.get_router_status()
    assert rt["status"] == "stopped"

    fake.enqueue_text("no registered vms\n")
    vms = client.list_vms()
    assert "no registered vms" in vms["stdout"]


# ---------------------------------------------------------------------------
# 2. Real Windows -> WSL2 Transport Verification (Opt-In Live Env Flag)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(
    not REAL_WSL_ENABLED or sys.platform != "win32",
    reason="Set ORBI_NOCA_P30D_REAL_WSL=1 on Windows to run real WSL2 NOCA transport verification",
)
def test_p30d_real_wsl2_readonly_noca_diagnostics_and_mutation_block() -> None:
    transport = SubprocessNocaTransport(
        allow_live_execution=False,
        allow_emergency_control=False,
        allow_readonly_diagnostics=True,
        wsl_distro=REAL_WSL_DISTRO,
    )
    client = NocaProtocolClient(transport, default_timeout_seconds=15.0)

    # 1. Real version probe
    ver = client.get_cli_version()
    assert ver["exit_code"] == 0
    assert "noca 0.0.2" in ver["raw_version"]
    assert "0807956d52a0da2664259973ceb5d1e9122dd00f" in ver["raw_version"]
    assert ver["duration_ms"] > 0

    # 2. Real gateway, router, sandbox, VM read-only probes (zero mutations)
    gw = client.get_gateway_status()
    assert gw["duration_ms"] > 0
    assert gw["stdout"] or gw["stderr"]

    rt = client.get_router_status()
    assert rt["exit_code"] == 0
    assert rt["status"] in ("stopped", "running")

    sbx = client.list_sandboxes()
    assert sbx["duration_ms"] > 0

    vms = client.list_vms()
    assert vms["exit_code"] == 0

    # 3. Mutating task start is strictly blocked BEFORE launching wsl.exe!
    with pytest.raises(NocaEmergencyArgvRejectedError):
        client.start_new_task("sbx-demo", "t-blocked-1", "Never execute this")

    # 4. If noca-smoke-1 is ready, verify live outer Go CLI exit_code=1 corroborated absence!
    if "noca-smoke-1" in sbx["stdout"] and "ready" in sbx["stdout"]:
        obs_def = client.observe_defensive_absence("noca-smoke-1", "p30d-nonexistent-probe-01")
        assert obs_def.status_exit_code == 1
        assert obs_def.status_error_code == "task_not_found"
        assert obs_def.evidence_payload["status_wire_format"] == "go_cli_stderr"

        obs_cor = client.observe_corroborated_absence("noca-smoke-1", "p30d-nonexistent-probe-01")
        assert obs_cor.status_exit_code == 1
        assert obs_cor.status_error_code == "task_not_found"
        assert obs_cor.evidence_payload["status_wire_format"] == "go_cli_stderr"
        assert obs_cor.list_corroborated is True
        assert obs_cor.list_complete is True
        assert obs_cor.list_response_sha256 is not None


@pytest.mark.skipif(
    not REAL_WSL_ENABLED or sys.platform != "win32",
    reason="Set ORBI_NOCA_P30D_REAL_WSL=1 on Windows to verify real WSL2 Linux child reaping",
)
def test_p30d_real_wsl2_linux_child_cleanup_on_timeout_and_cancel() -> None:
    # Uses a harmless non-NOCA Python sleep inside WSL2 to prove Linux child reaping works across Windows->WSL2.
    transport = SubprocessNocaTransport(
        allow_live_execution=True,
        wsl_distro=REAL_WSL_DISTRO,
    )

    # A. Timeout cleanup
    with pytest.raises(NocaTimeoutError):
        transport.execute(
            ["/usr/bin/python3", "-c", "import time; time.sleep(30)"],
            timeout_seconds=0.5,
        )
    assert transport.last_wsl_reap_result is not None
    assert transport.last_wsl_reap_result.get("remaining") == []

    # B. Cooperative cancellation cleanup
    cancel = threading.Event()

    def _cancel_soon() -> None:
        time.sleep(0.35)
        cancel.set()

    t = threading.Thread(target=_cancel_soon, daemon=True)
    t.start()
    try:
        with pytest.raises(NocaCancelledError):
            transport.execute(
                ["/usr/bin/python3", "-c", "import time; time.sleep(30)"],
                timeout_seconds=15.0,
                cancel_event=cancel,
            )
    finally:
        t.join(timeout=2.0)

    assert transport.last_wsl_reap_result is not None
    assert transport.last_wsl_reap_result.get("remaining") == []
