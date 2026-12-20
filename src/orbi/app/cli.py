"""Local CLI commands for Orbi v0.1 (`orbi serve`, `orbi status`, `orbi chat`)."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable, Sequence
from typing import Any, TextIO

import httpx

from orbi.config import OrbiSettings, get_settings

_LOOPBACK_DISPLAY_HOSTS: frozenset[str] = frozenset({"0.0.0.0", "::", ""})


def default_api_base_url(settings: OrbiSettings) -> str:
    """Resolve the default local HTTP base URL from settings."""
    host = (settings.api_host or "127.0.0.1").strip()
    if host in _LOOPBACK_DISPLAY_HOSTS:
        host = "127.0.0.1"
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    return f"http://{host}:{settings.api_port}"


def _build_auth_headers(token: str | None) -> dict[str, str]:
    cleaned = (token or "").strip()
    if not cleaned:
        return {}
    return {"Authorization": f"Bearer {cleaned}"}


def _resolve_token(cli_token: str | None, settings: OrbiSettings) -> str | None:
    if cli_token is not None and cli_token.strip():
        return cli_token.strip()
    if settings.local_api_token is not None:
        raw = settings.local_api_token.get_secret_value().strip()
        return raw or None
    return None


def format_status_report(data: dict[str, Any]) -> str:
    """Render a concise human-readable local status report."""
    ready = bool(data.get("ready"))
    model = data.get("model") or {}
    memory = data.get("memory") or {}
    owner = data.get("owner") or {}
    runtime = data.get("runtime") or {}
    components = data.get("components") or {}

    lines = [
        f"Orbi v{data.get('version', '0.1.0')} — {'READY' if ready else 'NOT READY'}",
        f"  Instance: {data.get('instance_id')} (agent: {data.get('agent_id')})",
        f"  Owner: {owner.get('user_handle')} @ {owner.get('tenant_slug')}",
        f"  Model: {model.get('provider')}:{model.get('name')}",
        (
            "  Memory: "
            f"profile={'on' if memory.get('local_profile') else 'off'}, "
            f"conversation={'on' if memory.get('conversation_memory_enabled') else 'off'}, "
            f"tools={'on' if memory.get('memory_tools_enabled') else 'off'}, "
            f"curation={'on' if memory.get('memory_curation_enabled') else 'off'}, "
            f"extraction={'on' if memory.get('memory_extraction_enabled') else 'off'}"
        ),
        (
            "  Components: "
            f"postgres={'ok' if components.get('postgres') else 'down'}, "
            f"checkpointer={'ok' if components.get('checkpointer') else 'down'}, "
            f"openfga={'ok' if components.get('openfga') else 'down'}, "
            f"workers={'ok' if components.get('workers') else 'down'}, "
            f"local_chat={'ok' if components.get('local_chat_ready') else 'down'}"
        ),
    ]
    pending = runtime.get("pending_interactions_count")
    approvals_on = bool(runtime.get("sensitive_tool_approvals_enabled"))
    browser_on = bool(components.get("browser_tools_enabled"))
    companion_on = bool(components.get("windows_companion_enabled"))
    lines.append(f"  Approvals (ADR-004): {'enabled' if approvals_on else 'disabled'}")
    lines.append(
        f"  Automation: browser={'enabled' if browser_on else 'disabled'}, "
        f"windows_companion={'enabled' if companion_on else 'disabled'}"
    )
    if pending is not None:
        lines.append(f"  Pending interactions: {pending}")
    return "\n".join(lines)


def run_status_command(
    *,
    base_url: str,
    token: str | None = None,
    as_json: bool = False,
    timeout_seconds: float = 10.0,
    client: httpx.Client | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """Query ``GET /api/v1/status`` and print local runtime status."""
    out = stdout or sys.stdout
    err = stderr or sys.stderr
    headers = _build_auth_headers(token)
    owns_client = client is None
    http = client or httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout_seconds)
    try:
        try:
            resp = http.get("/api/v1/status", headers=headers)
        except httpx.HTTPError as exc:
            print(
                f"Unable to reach Orbi at {base_url.rstrip('/')}: {exc}\n"
                "Start the local runtime first with `orbi serve` (or `orbi`).",
                file=err,
            )
            return 2

        if resp.status_code in (401, 403):
            print(
                f"Authentication rejected ({resp.status_code}): check --token or ORBI_LOCAL_API_TOKEN.",
                file=err,
            )
            return 1

        try:
            payload = resp.json()
        except ValueError:
            print(f"Unexpected non-JSON response ({resp.status_code}): {resp.text[:200]}", file=err)
            return 1

        if as_json:
            print(json.dumps(payload, indent=2), file=out)
        else:
            print(format_status_report(payload), file=out)
        return 0 if (resp.status_code == 200 and payload.get("ready")) else 1
    finally:
        if owns_client:
            http.close()


def _prompt_interaction_response(
    interaction: dict[str, Any],
    *,
    input_fn: Callable[[str], str],
    out: TextIO,
) -> dict[str, Any] | None:
    """Render an open interaction and collect the owner's selection or free-text answer."""
    title = interaction.get("title")
    if title:
        print(f"\n[{title}]", file=out)
    approval = interaction.get("approval")
    if isinstance(approval, dict):
        print(
            f"  Action: {approval.get('tool_id')}@{approval.get('tool_version')} "
            f"({approval.get('sensitivity_tier') or 'SENSITIVE'})",
            file=out,
        )
        print(f"  Target: {approval.get('target_resource')}", file=out)
        print(
            f"  Policy v{approval.get('policy_version')} | Expires: {approval.get('expires_at')}",
            file=out,
        )
    prompt_text = interaction.get("prompt") or interaction.get("rendered_text") or "Input required:"
    print(f"Orbi asks: {prompt_text}", file=out)

    options = interaction.get("options") or []
    if options:
        for idx, opt in enumerate(options, start=1):
            print(f"  {idx}. {opt.get('label')} ({opt.get('option_id')})", file=out)
        raw = input_fn("Select option number or ID (blank to skip): ").strip()
        if not raw:
            return None
        if raw.isdigit():
            num = int(raw)
            if 1 <= num <= len(options):
                return {
                    "selected_option_id": options[num - 1]["option_id"],
                    "expected_interaction_version": interaction.get("interaction_version"),
                }
        for opt in options:
            if raw == opt.get("option_id") or raw.lower() == str(opt.get("label", "")).lower():
                return {
                    "selected_option_id": opt["option_id"],
                    "expected_interaction_version": interaction.get("interaction_version"),
                }
        print(f"Invalid selection {raw!r}; skipping.", file=out)
        return None

    raw = input_fn("Your reply (blank to skip): ").strip()
    if not raw:
        return None
    return {
        "answer": raw,
        "expected_interaction_version": interaction.get("interaction_version"),
    }


def _display_task_outcome(
    data: dict[str, Any],
    *,
    out: TextIO,
) -> None:
    """Print the assistant reply, error, or waiting state from a task view payload."""
    status_val = data.get("status")
    reply_text = data.get("reply_text")
    if reply_text:
        print(f"\nOrbi> {reply_text}", file=out)
    elif status_val == "FAILED":
        print(
            f"\nOrbi [FAILED/{data.get('error_code')}]: {data.get('error_message') or 'Task failed.'}",
            file=out,
        )
    elif status_val == "WAITING_FOR_USER":
        pass
    elif data.get("timed_out"):
        print(
            f"\nOrbi is still working (task {data.get('task_id')}, status={status_val}). "
            "Check progress via /status or GET /api/v1/tasks/{task_id}.",
            file=out,
        )
    else:
        print(f"\nOrbi [{status_val}]: (no reply text)", file=out)


def _handle_interaction_loop(
    http: httpx.Client,
    *,
    headers: dict[str, str],
    task_view: dict[str, Any],
    timeout_seconds: float,
    input_fn: Callable[[str], str],
    out: TextIO,
    err: TextIO,
) -> dict[str, Any]:
    """Resolve active in-turn interactions until the task completes or user skips."""
    current = task_view
    while current.get("status") == "WAITING_FOR_USER":
        inter = current.get("active_interaction")
        if not inter:
            pending = current.get("pending_interactions") or []
            inter = pending[0] if pending else None
        if not inter:
            break
        choice = _prompt_interaction_response(inter, input_fn=input_fn, out=out)
        if choice is None:
            print(
                f"Interaction {inter['interaction_id']} left pending. Use /interactions to respond later.",
                file=out,
            )
            break
        choice["wait"] = True
        choice["timeout_seconds"] = timeout_seconds
        resp = http.post(
            f"/api/v1/interactions/{inter['interaction_id']}/respond",
            headers=headers,
            json=choice,
            timeout=timeout_seconds + 10.0,
        )
        if resp.status_code >= 400:
            print(f"Failed to submit response ({resp.status_code}): {resp.text}", file=err)
            break
        body = resp.json()
        if isinstance(body.get("task"), dict):
            current = body["task"]
            _display_task_outcome(current, out=out)
        else:
            print(f"Response recorded (status={body.get('status')}).", file=out)
            break
    return current


def run_chat_command(
    *,
    base_url: str,
    session_id: str = "default",
    message: str | None = None,
    token: str | None = None,
    timeout_seconds: float = 60.0,
    client: httpx.Client | None = None,
    input_fn: Callable[[str], str] = input,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """Run one-shot or interactive local chat against Orbi's owner-scoped local HTTP API."""
    out = stdout or sys.stdout
    err = stderr or sys.stderr
    headers = _build_auth_headers(token)
    owns_client = client is None
    http = client or httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout_seconds + 10.0)
    active_session = (session_id or "default").strip() or "default"

    try:
        if message is not None:
            try:
                resp = http.post(
                    "/api/v1/chat",
                    headers=headers,
                    json={
                        "message": message,
                        "session_id": active_session,
                        "wait": True,
                        "timeout_seconds": timeout_seconds,
                    },
                )
            except httpx.HTTPError as exc:
                print(f"Unable to reach Orbi at {base_url.rstrip('/')}: {exc}", file=err)
                return 2
            if resp.status_code >= 400:
                print(f"Chat request failed ({resp.status_code}): {resp.text}", file=err)
                return 1
            data = resp.json()
            _display_task_outcome(data, out=out)
            if data.get("status") == "WAITING_FOR_USER":
                _handle_interaction_loop(
                    http,
                    headers=headers,
                    task_view=data,
                    timeout_seconds=timeout_seconds,
                    input_fn=input_fn,
                    out=out,
                    err=err,
                )
            return 0

        print(
            f"Orbi local chat (session: {active_session}). "
            "Commands: /status, /interactions, /session <name>, /exit",
            file=out,
        )
        while True:
            try:
                line = input_fn("\nYou> ").strip()
            except (EOFError, KeyboardInterrupt):
                print("\nBye.", file=out)
                return 0

            if not line:
                continue
            if line in ("/exit", "/quit"):
                print("Bye.", file=out)
                return 0
            if line == "/status":
                run_status_command(
                    base_url=base_url,
                    token=token,
                    client=http,
                    stdout=out,
                    stderr=err,
                )
                continue
            if line.startswith("/session "):
                new_sess = line.split(" ", 1)[1].strip()
                if new_sess:
                    active_session = new_sess
                    print(f"Switched session to {active_session!r}.", file=out)
                continue
            if line == "/interactions":
                try:
                    resp = http.get(
                        "/api/v1/interactions",
                        headers=headers,
                        params={"session_id": active_session},
                    )
                except httpx.HTTPError as exc:
                    print(f"Error fetching interactions: {exc}", file=err)
                    continue
                if resp.status_code >= 400:
                    print(f"Error ({resp.status_code}): {resp.text}", file=err)
                    continue
                items = resp.json().get("interactions") or []
                if not items:
                    print("No pending interactions.", file=out)
                    continue
                for inter in items:
                    choice = _prompt_interaction_response(inter, input_fn=input_fn, out=out)
                    if choice is None:
                        continue
                    choice["wait"] = not bool(inter.get("standalone"))
                    choice["timeout_seconds"] = timeout_seconds
                    r_resp = http.post(
                        f"/api/v1/interactions/{inter['interaction_id']}/respond",
                        headers=headers,
                        json=choice,
                    )
                    if r_resp.status_code >= 400:
                        print(f"Response rejected ({r_resp.status_code}): {r_resp.text}", file=err)
                    else:
                        r_body = r_resp.json()
                        if isinstance(r_body.get("task"), dict):
                            _display_task_outcome(r_body["task"], out=out)
                        else:
                            print(f"Interaction {inter['interaction_id']} updated.", file=out)
                continue

            try:
                resp = http.post(
                    "/api/v1/chat",
                    headers=headers,
                    json={
                        "message": line,
                        "session_id": active_session,
                        "wait": True,
                        "timeout_seconds": timeout_seconds,
                    },
                )
            except httpx.HTTPError as exc:
                print(f"Unable to reach Orbi at {base_url.rstrip('/')}: {exc}", file=err)
                continue
            if resp.status_code >= 400:
                print(f"Chat request failed ({resp.status_code}): {resp.text}", file=err)
                continue
            data = resp.json()
            _display_task_outcome(data, out=out)
            if data.get("status") == "WAITING_FOR_USER":
                _handle_interaction_loop(
                    http,
                    headers=headers,
                    task_view=data,
                    timeout_seconds=timeout_seconds,
                    input_fn=input_fn,
                    out=out,
                    err=err,
                )
    finally:
        if owns_client:
            http.close()


def build_cli_parser() -> argparse.ArgumentParser:
    """Build the ``orbi`` CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="orbi",
        description="Orbi local personal AI assistant CLI.",
    )
    sub = parser.add_subparsers(dest="command")

    sub.add_parser("serve", help="Start the local Orbi FastAPI server and background workers.")

    p_status = sub.add_parser("status", help="Inspect local Orbi runtime health and memory status.")
    p_status.add_argument("--url", default=None, help="Orbi server base URL.")
    p_status.add_argument("--token", default=None, help="Local API bearer token.")
    p_status.add_argument("--json", action="store_true", dest="as_json", help="Emit raw JSON.")

    p_chat = sub.add_parser("chat", help="Start an interactive local chat session (or send -m).")
    p_chat.add_argument("--url", default=None, help="Orbi server base URL.")
    p_chat.add_argument("--token", default=None, help="Local API bearer token.")
    p_chat.add_argument("--session", default="default", help="Logical local chat session ID.")
    p_chat.add_argument(
        "-m",
        "--message",
        default=None,
        help="Send a single message non-interactively and print the response.",
    )
    p_chat.add_argument(
        "--timeout",
        type=float,
        default=60.0,
        help="Seconds to wait per turn for completion (default: 60).",
    )

    return parser


def run_cli(
    argv: Sequence[str] | None = None,
    *,
    serve_fn: Callable[[], None],
    settings: OrbiSettings | None = None,
) -> int:
    """Dispatch ``orbi [serve|status|chat]`` cleanly (defaulting to ``serve`` with no args)."""
    parser = build_cli_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.command is None or args.command == "serve":
        serve_fn()
        return 0

    resolved_settings = settings or get_settings()
    base_url = (args.url or default_api_base_url(resolved_settings)).strip()
    token = _resolve_token(getattr(args, "token", None), resolved_settings)

    if args.command == "status":
        return run_status_command(
            base_url=base_url,
            token=token,
            as_json=bool(args.as_json),
        )
    if args.command == "chat":
        return run_chat_command(
            base_url=base_url,
            session_id=str(args.session),
            message=args.message,
            token=token,
            timeout_seconds=float(args.timeout),
        )
    parser.print_help()
    return 2
