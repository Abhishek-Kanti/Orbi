"""v0.1-I3 real Playwright Chromium + real PostgreSQL/OpenFGA integration tests."""

from __future__ import annotations

import html
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from orbi.app.container import OrbiRuntimeContainer
from orbi.app.main import create_app
from orbi.config import OrbiSettings
from orbi.modules.mod04_runtime import (
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelRole,
    ModelToolCall,
    StubModelAdapter,
)
from orbi.modules.mod13_browser import (
    ALL_BROWSER_TOOL_IDS,
    BROWSER_BACK_ID,
    BROWSER_CLICK_ID,
    BROWSER_CLOSE_ID,
    BROWSER_EXTRACT_ID,
    BROWSER_FILL_ID,
    BROWSER_NAVIGATE_ID,
    BROWSER_SCREENSHOT_ID,
    BrowserNetworkPolicy,
    BrowserOperationError,
    BrowserSecurityError,
    BrowserSessionForbiddenError,
    PlaywrightBrowserManager,
)

_STRONG_HMAC = "orbi-i3-test-hmac-secret-at-least-32-bytes!!"


class _LocalTestSite:
    """In-process multi-page local HTTP test website for deterministic real-Chromium E2E tests."""

    def __init__(self) -> None:
        self.orders: list[dict[str, str]] = []
        self._lock = threading.Lock()
        site = self

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def _send_html(self, body: str, *, status: int = 200, cookie: str | None = None) -> None:
                raw = body.encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                if cookie:
                    self.send_header("Set-Cookie", cookie)
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                path = parsed.path
                qs = parse_qs(parsed.query)
                cookie_hdr = self.headers.get("Cookie") or ""

                if path == "/":
                    user_cookie = ""
                    if "orbi_visit=" in cookie_hdr:
                        user_cookie = cookie_hdr.split("orbi_visit=", 1)[1].split(";", 1)[0]
                    else:
                        user_cookie = f"visit-{uuid4().hex[:6]}"
                    self._send_html(
                        f"""<!doctype html>
                        <html>
                        <head><title>Orbi Demo Store</title></head>
                        <body>
                            <h1>Welcome to Orbi Demo Store</h1>
                            <p id="summary">Local deterministic test storefront for Playwright verification.</p>
                            <p id="js-banner">Loading...</p>
                            <p id="visit-token">VisitCookie:{html.escape(user_cookie)}</p>
                            <form action="/search" method="get">
                                <label for="search-q">Search Products</label>
                                <input id="search-q" name="q" type="search" placeholder="Search catalog..." />
                                <button type="submit">Find</button>
                            </form>
                            <nav>
                                <a href="/order">Place Order</a>
                                <a href="/long">Long Article</a>
                            </nav>
                            <script>
                                document.getElementById('js-banner').textContent = 'JS_RENDERED_READY_42';
                            </script>
                        </body>
                        </html>""",
                        cookie=f"orbi_visit={user_cookie}; Path=/",
                    )
                    return

                if path == "/search":
                    q = (qs.get("q") or [""])[0].strip()
                    self._send_html(
                        f"""<!doctype html>
                        <html>
                        <head><title>Search Results</title></head>
                        <body>
                            <h1>Results for {html.escape(q)}</h1>
                            <div class="result">
                                <a href="/product/orbi-dock">Orbi Smart Dock</a>
                                <span>Price: $129</span>
                            </div>
                        </body>
                        </html>"""
                    )
                    return

                if path == "/product/orbi-dock":
                    self._send_html(
                        """<!doctype html>
                        <html>
                        <head><title>Orbi Smart Dock</title></head>
                        <body>
                            <h1>Orbi Smart Dock</h1>
                            <p>Specs: USB-C Thunderbolt, Dual 4K Display, Local-First Edition.</p>
                            <a href="/order">Order Now</a>
                        </body>
                        </html>"""
                    )
                    return

                if path == "/order":
                    self._send_html(
                        """<!doctype html>
                        <html>
                        <head><title>Order Form</title></head>
                        <body>
                            <h1>Submit Product Order</h1>
                            <form action="/order" method="post">
                                <label for="customer-name">Customer Name</label>
                                <input id="customer-name" name="customer" type="text" placeholder="Full Name" />
                                <button type="submit">Confirm Order</button>
                            </form>
                        </body>
                        </html>"""
                    )
                    return

                if path == "/long":
                    filler = " ".join(f"Paragraph-{i}-Orbi-Content" for i in range(400))
                    self._send_html(
                        f"<!doctype html><html><head><title>Long Page</title></head><body><h1>Long</h1><p>{filler}</p></body></html>"
                    )
                    return

                if path == "/redirect-chain-ssrf":
                    self.send_response(302)
                    self.send_header("Location", "/redirect-ssrf-metadata")
                    self.end_headers()
                    return

                if path == "/redirect-ssrf-metadata":
                    self.send_response(302)
                    self.send_header("Location", "http://169.254.169.254/latest/meta-data/")
                    self.end_headers()
                    return

                if path == "/redirect-disallowed-domain":
                    self.send_response(302)
                    self.send_header("Location", "https://not-allowed.example.org/secret")
                    self.end_headers()
                    return

                if path == "/captcha":
                    self._send_html(
                        """<!doctype html>
                        <html>
                        <head><title>Just a moment...</title></head>
                        <body>
                            <h1>Verify you are human</h1>
                            <div class="cf-turnstile" data-captcha="true">Human challenge widget</div>
                            <button type="button">Continue</button>
                        </body>
                        </html>"""
                    )
                    return

                if path == "/login":
                    self._send_html(
                        """<!doctype html>
                        <html>
                        <head><title>Sign in</title></head>
                        <body>
                            <h1>Sign in to your account</h1>
                            <form>
                                <label for="email">Email</label>
                                <input id="email" type="email" />
                                <label for="pw">Password</label>
                                <input id="pw" type="password" />
                                <button type="submit">Log in</button>
                            </form>
                        </body>
                        </html>"""
                    )
                    return

                self._send_html("<h1>Not Found</h1>", status=404)

            def do_POST(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                if parsed.path == "/order":
                    length = int(self.headers.get("Content-Length") or "0")
                    body = self.rfile.read(length).decode("utf-8", errors="replace")
                    form = parse_qs(body)
                    customer = (form.get("customer") or ["anonymous"])[0]
                    with site._lock:
                        order_num = len(site.orders) + 1
                        site.orders.append({"order_id": f"ORD-{order_num}", "customer": customer})
                    self._send_html(
                        f"""<!doctype html>
                        <html>
                        <head><title>Order Confirmed</title></head>
                        <body>
                            <h1>Order Confirmed: ORD-{order_num}</h1>
                            <p>Thank you, {html.escape(customer)}!</p>
                        </body>
                        </html>"""
                    )
                    return
                self._send_html("<h1>Method Not Allowed</h1>", status=405)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.host, self.port = self._server.server_address
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.port}"

    def __enter__(self) -> _LocalTestSite:
        self._thread.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5.0)


def _make_i3_settings(
    *,
    slug_suffix: str,
    allow_sensitive_tool_approvals: bool = True,
    screenshot_dir: str,
) -> OrbiSettings:
    return OrbiSettings(
        _env_file=None,
        openfga_store_name=f"v01-i3-store-{slug_suffix}",
        model_provider="stub",
        model_name="stub-deterministic-v1",
        instance_id=f"orbi-v01-i3-{slug_suffix}",
        default_agent_id=f"orbi_i3_agent_{slug_suffix}",
        owner_tenant_slug=f"v01-i3-owner-{slug_suffix}",
        owner_user_handle=f"v01_i3_owner_{slug_suffix}",
        owner_display_name="I3 Owner",
        telegram_enabled=False,
        enable_background_workers=True,
        worker_poll_interval_seconds=0.05,
        reconcile_interval_seconds=0.25,
        allow_sensitive_tool_approvals=allow_sensitive_tool_approvals,
        approval_hmac_secret=SecretStr(_STRONG_HMAC),
        browser_tools_enabled=True,
        browser_headless=True,
        browser_screenshot_dir=screenshot_dir,
        log_to_file=False,
        log_to_console=False,
    )


def test_browser_network_policy_ssrf_dns_rebinding_and_domain_allowlist() -> None:
    """Verify URL scheme, localhost/private/metadata IP, DNS rebinding, and domain allowlist enforcement."""
    # Deterministic fake DNS resolver returning public IP for public.example and private IP for evil-rebind.example.
    def _fake_dns(host: str, port: int) -> tuple[str, ...]:
        del port
        mapping = {
            "example.com": ("93.184.216.34",),
            "sub.example.com": ("93.184.216.34",),
            "other.org": ("93.184.216.34",),
            "private-dns.example": ("10.0.0.42",),
            "loopback-dns.example": ("127.0.0.1",),
            "v4mapped-dns.example": ("::ffff:127.0.0.1",),
            "metadata-dns.example": ("169.254.169.254",),
        }
        if host not in mapping:
            raise OSError(f"NXDOMAIN: {host}")
        return mapping[host]

    policy = BrowserNetworkPolicy(dns_resolver=_fake_dns)

    # 1. Valid public HTTPS/HTTP URL passes.
    dest = policy.validate_url("https://example.com/docs")
    assert dest.host == "example.com" and dest.resolved_ips == ("93.184.216.34",)

    # 2. Forbidden schemes, credentials, and control characters fail closed.
    for bad_url in (
        "",
        "file:///C:/Windows/win.ini",
        "javascript:alert(1)",
        "data:text/html,<h1>hi</h1>",
        "ftp://example.com/file",
        "chrome://settings",
        "http://user:pass@example.com/",
        "https://example.com/bad\r\nHeader:x",
    ):
        with pytest.raises(BrowserSecurityError):
            policy.validate_url(bad_url)

    # 3. Localhost, private IPs, CGNAT, link-local, metadata, and internal hostnames fail closed.
    for ssrf_url in (
        "http://127.0.0.1/",
        "http://127.0.0.1:8080/",
        "http://127.0.0.1:54329/",
        "http://[::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://localhost/",
        "http://sub.localhost/",
        "http://10.0.0.1/",
        "http://172.16.0.5/",
        "http://192.168.1.1/",
        "http://100.64.0.1/",
        "http://169.254.169.254/latest/meta-data/",
        "http://[fd00:ec2::254]/latest/meta-data/",
        "http://metadata.google.internal/",
        "http://host.docker.internal:8080/",
        "http://service.internal/",
        "http://private-dns.example/",
        "http://loopback-dns.example/",
        "http://v4mapped-dns.example/",
        "http://metadata-dns.example/",
        "http://does-not-resolve.invalid/",
    ):
        with pytest.raises(BrowserSecurityError):
            policy.validate_url(ssrf_url)

    # 4. Connected-peer DNS rebinding protection rejects private/loopback/metadata connected IPs.
    for rebind_ip in ("127.0.0.1", "169.254.169.254", "10.0.0.1", "::ffff:127.0.0.1"):
        with pytest.raises(BrowserSecurityError) as exc_rb:
            policy.validate_connected_peer(
                url="https://example.com/",
                remote_ip=rebind_ip,
                remote_port=443,
            )
        assert exc_rb.value.error_code == "BROWSER_DNS_REBINDING_BLOCKED"

    # 5. Domain allowlist permits exact + subdomain matches and rejects everything else.
    allow_policy = BrowserNetworkPolicy(
        allowed_domains="example.com",
        dns_resolver=_fake_dns,
    )
    assert allow_policy.validate_url("https://example.com/").host == "example.com"
    assert allow_policy.validate_url("https://sub.example.com/").host == "sub.example.com"
    with pytest.raises(BrowserSecurityError) as exc_dom:
        allow_policy.validate_url("https://other.org/")
    assert exc_dom.value.error_code == "BROWSER_DOMAIN_BLOCKED"

    # 6. Even in loopback test mode, internal Orbi infrastructure ports (54329, 8080, 11434) stay blocked.
    test_policy = BrowserNetworkPolicy(
        allow_loopback_origins_for_tests=[("127.0.0.1", 54329), ("127.0.0.1", 8080), ("127.0.0.1", 19999)]
    )
    assert test_policy.validate_url("http://127.0.0.1:19999/").port == 19999
    with pytest.raises(BrowserSecurityError):
        test_policy.validate_url("http://127.0.0.1:54329/")
    with pytest.raises(BrowserSecurityError):
        test_policy.validate_url("http://127.0.0.1:8080/")


def test_real_chromium_lifecycle_navigation_extraction_interaction_redirects_isolation_and_crash(
    tmp_path: Path,
) -> None:
    """Real Chromium: navigate, JS extract, fill/click, back, screenshot, redirect SSRF, isolation, crash recovery."""
    tenant_a = uuid4()
    user_a = uuid4()
    user_b = uuid4()

    with _LocalTestSite() as site:
        policy = BrowserNetworkPolicy(
            allowed_domains="127.0.0.1",
            allow_loopback_origins_for_tests=[(site.host, site.port)],
        )
        mgr = PlaywrightBrowserManager(
            network_policy=policy,
            headless=True,
            screenshot_dir=tmp_path / "shots",
        )
        try:
            # 1. Navigate & JS-rendered extraction (bounded).
            nav = mgr.navigate(tenant_id=tenant_a, user_id=user_a, url=f"{site.base_url}/")
            assert nav["status_code"] == 200
            assert nav["title"] == "Orbi Demo Store"
            assert nav["human_takeover_required"] is False
            sid_a = nav["session_id"]

            ext = mgr.extract(tenant_id=tenant_a, user_id=user_a, session_id=sid_a)
            assert "JS_RENDERED_READY_42" in ext["text"]
            assert any(el.get("label") == "Search Products" for el in ext["interactive_elements"])
            assert any(
                el.get("role") == "button" and el.get("name") == "Find"
                for el in ext["interactive_elements"]
            )
            visit_cookie_a = [
                line for line in ext["text"].splitlines() if line.startswith("VisitCookie:")
            ][0]

            # 2. Bounded extraction truncates long pages cleanly.
            mgr.navigate(tenant_id=tenant_a, user_id=user_a, url=f"{site.base_url}/long", session_id=sid_a)
            ext_long = mgr.extract(
                tenant_id=tenant_a, user_id=user_a, session_id=sid_a, max_chars=400
            )
            assert ext_long["truncated"] is True
            assert len(ext_long["text"]) <= 400

            # 3. Back navigation returns to home page with preserved cookie/session state.
            back_res = mgr.back(tenant_id=tenant_a, user_id=user_a, session_id=sid_a)
            assert back_res["navigated_back"] is True
            assert back_res["title"] == "Orbi Demo Store"

            # 4. Fill search box by accessible label & submit -> click product link by role+name.
            fill_res = mgr.fill(
                tenant_id=tenant_a,
                user_id=user_a,
                session_id=sid_a,
                label="Search Products",
                value="Orbi Dock",
                submit=True,
            )
            assert fill_res["filled"] is True and fill_res["submitted"] is True
            assert "/search" in fill_res["url"]

            click_res = mgr.click(
                tenant_id=tenant_a,
                user_id=user_a,
                session_id=sid_a,
                role="link",
                name="Orbi Smart Dock",
            )
            assert click_res["clicked"] is True
            assert click_res["title"] == "Orbi Smart Dock"

            # 5. Screenshot produces a real PNG file on disk.
            shot = mgr.screenshot(tenant_id=tenant_a, user_id=user_a, session_id=sid_a)
            shot_path = Path(shot["file_path"])
            assert shot_path.exists()
            assert shot["mime_type"] == "image/png"
            assert shot["bytes_size"] > 100
            assert shot_path.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"

            # 6. Session isolation: User B gets a separate context/cookie and CANNOT touch User A's session.
            nav_b = mgr.navigate(tenant_id=tenant_a, user_id=user_b, url=f"{site.base_url}/")
            assert nav_b["session_id"] != sid_a
            ext_b = mgr.extract(tenant_id=tenant_a, user_id=user_b, session_id=nav_b["session_id"])
            visit_cookie_b = [
                line for line in ext_b["text"].splitlines() if line.startswith("VisitCookie:")
            ][0]
            assert visit_cookie_b != visit_cookie_a

            with pytest.raises(BrowserSessionForbiddenError):
                mgr.extract(tenant_id=tenant_a, user_id=user_b, session_id=sid_a)
            with pytest.raises(BrowserSessionForbiddenError):
                mgr.close_session(tenant_id=tenant_a, user_id=user_b, session_id=sid_a)

            # 7. Single-hop & multi-hop redirect SSRF + disallowed-domain redirect are blocked mid-navigation in real Chromium.
            with pytest.raises(BrowserSecurityError) as exc_ssrf:
                mgr.navigate(
                    tenant_id=tenant_a,
                    user_id=user_a,
                    session_id=sid_a,
                    url=f"{site.base_url}/redirect-ssrf-metadata",
                )
            assert exc_ssrf.value.error_code in ("BROWSER_SSRF_BLOCKED", "BROWSER_DOMAIN_BLOCKED")

            with pytest.raises(BrowserSecurityError) as exc_chain:
                mgr.navigate(
                    tenant_id=tenant_a,
                    user_id=user_a,
                    session_id=sid_a,
                    url=f"{site.base_url}/redirect-chain-ssrf",
                )
            assert exc_chain.value.error_code in ("BROWSER_SSRF_BLOCKED", "BROWSER_DOMAIN_BLOCKED")

            with pytest.raises(BrowserSecurityError) as exc_dom:
                mgr.navigate(
                    tenant_id=tenant_a,
                    user_id=user_a,
                    session_id=sid_a,
                    url=f"{site.base_url}/redirect-disallowed-domain",
                )
            assert exc_dom.value.error_code == "BROWSER_DOMAIN_BLOCKED"

            # 8. CAPTCHA and Login walls are detected cleanly without attempting bypass.
            cap_nav = mgr.navigate(
                tenant_id=tenant_a, user_id=user_a, session_id=sid_a, url=f"{site.base_url}/captcha"
            )
            assert cap_nav["human_takeover_required"] is True
            assert cap_nav["barrier"]["kind"] == "CAPTCHA"
            cap_click = mgr.click(
                tenant_id=tenant_a, user_id=user_a, session_id=sid_a, role="button", name="Continue"
            )
            assert cap_click["clicked"] is False
            assert cap_click["human_takeover_required"] is True

            login_nav = mgr.navigate(
                tenant_id=tenant_a, user_id=user_a, session_id=sid_a, url=f"{site.base_url}/login"
            )
            assert login_nav["human_takeover_required"] is True
            assert login_nav["barrier"]["kind"] == "AUTHENTICATION"

            # 9. Browser crash & stale-session recovery.
            mgr.simulate_browser_disconnect()
            with pytest.raises(BrowserOperationError) as exc_stale:
                mgr.extract(tenant_id=tenant_a, user_id=user_a, session_id=sid_a)
            assert exc_stale.value.error_code == "BROWSER_SESSION_RECOVERED_REQUIRES_NAVIGATE"

            nav_rec = mgr.navigate(tenant_id=tenant_a, user_id=user_a, url=f"{site.base_url}/")
            assert nav_rec["status_code"] == 200
            assert nav_rec["title"] == "Orbi Demo Store"

            # 10. Clean session close.
            closed = mgr.close_session(
                tenant_id=tenant_a, user_id=user_a, session_id=nav_rec["session_id"]
            )
            assert closed["closed"] is True
        finally:
            mgr.close_all()
            assert mgr.active_session_count() == 0


def test_e2e_orbi_browser_discovery_readonly_summary_approval_submit_and_captcha_handoff(
    tmp_path: Path,
) -> None:
    """Full Orbi E2E (real PG + OpenFGA + real Chromium): read-only flow, I2 approved form submit, and CAPTCHA takeover."""
    suffix = uuid4().hex[:8]
    shot_dir = str(tmp_path / "e2e_shots")

    with _LocalTestSite() as site:
        policy = BrowserNetworkPolicy(
            allowed_domains="127.0.0.1",
            allow_loopback_origins_for_tests=[(site.host, site.port)],
        )
        browser_mgr = PlaywrightBrowserManager(
            network_policy=policy,
            headless=True,
            screenshot_dir=shot_dir,
        )
        settings = _make_i3_settings(
            slug_suffix=suffix,
            allow_sensitive_tool_approvals=True,
            screenshot_dir=shot_dir,
        )

        discovered_tool_ids: list[set[str]] = []

        def _capture_and_reply(
            response_factory: Any,
        ) -> Any:
            def _fn(req: ModelGenerateRequest) -> ModelGenerateResponse:
                discovered_tool_ids.append({t.tool_id for t in req.authorized_tools})
                return response_factory(req)

            return _fn

        # Scripted multi-turn agent responses exercising discovery, sequential tools, approval, and CAPTCHA handoff.
        adapter = StubModelAdapter(
            responses=[
                # Turn 1: Open site -> extract -> screenshot -> summarize (all READ_ONLY, zero approval pauses).
                _capture_and_reply(
                    lambda _req: ModelGenerateResponse(
                        content="Opening the storefront.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-nav-1",
                                tool_id=BROWSER_NAVIGATE_ID,
                                arguments={"url": f"{site.base_url}/"},
                            ),
                        ),
                    )
                ),
                _capture_and_reply(
                    lambda _req: ModelGenerateResponse(
                        content="Extracting content and capturing screenshot.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-ext-1",
                                tool_id=BROWSER_EXTRACT_ID,
                                arguments={"max_chars": 1500},
                            ),
                            ModelToolCall(
                                call_id="tc-shot-1",
                                tool_id=BROWSER_SCREENSHOT_ID,
                                arguments={"full_page": False},
                            ),
                        ),
                    )
                ),
                _capture_and_reply(
                    lambda req: ModelGenerateResponse(
                        content=(
                            "Summary: "
                            + next(
                                m.content
                                for m in reversed(req.messages)
                                if m.role == ModelRole.TOOL and m.tool_name == BROWSER_EXTRACT_ID
                            )[:160]
                        )
                    )
                ),
                # Turn 2: Navigate to /order (READ_ONLY) -> fill & submit form (SENSITIVE_WRITE -> I2 approval!) -> extract confirmation.
                _capture_and_reply(
                    lambda _req: ModelGenerateResponse(
                        content="Opening order page.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-nav-2",
                                tool_id=BROWSER_NAVIGATE_ID,
                                arguments={"url": f"{site.base_url}/order"},
                            ),
                        ),
                    )
                ),
                _capture_and_reply(
                    lambda _req: ModelGenerateResponse(
                        content="Filling and submitting order form.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-fill-2",
                                tool_id=BROWSER_FILL_ID,
                                arguments={
                                    "label": "Customer Name",
                                    "value": "Abhishek",
                                    "submit": True,
                                },
                            ),
                        ),
                    )
                ),
                _capture_and_reply(
                    lambda _req: ModelGenerateResponse(
                        content="Checking confirmation page.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-ext-2",
                                tool_id=BROWSER_EXTRACT_ID,
                                arguments={"max_chars": 1000},
                            ),
                        ),
                    )
                ),
                _capture_and_reply(
                    lambda req: ModelGenerateResponse(
                        content=(
                            "Order placed! Confirmation: "
                            + json.loads(
                                next(
                                    m.content
                                    for m in reversed(req.messages)
                                    if m.role == ModelRole.TOOL
                                    and m.tool_name == BROWSER_EXTRACT_ID
                                )
                            ).get("title", "")
                        )
                    )
                ),
                # Turn 3: Rejected approval on browser.fill must NOT submit a second order.
                _capture_and_reply(
                    lambda _req: ModelGenerateResponse(
                        content="Opening order page for second order.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-nav-2b",
                                tool_id=BROWSER_NAVIGATE_ID,
                                arguments={"url": f"{site.base_url}/order"},
                            ),
                        ),
                    )
                ),
                _capture_and_reply(
                    lambda _req: ModelGenerateResponse(
                        content="Attempting second order.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-fill-2b",
                                tool_id=BROWSER_FILL_ID,
                                arguments={
                                    "label": "Customer Name",
                                    "value": "Unapproved Buyer",
                                    "submit": True,
                                },
                            ),
                        ),
                    )
                ),
                _capture_and_reply(
                    lambda _req: ModelGenerateResponse(
                        content="Understood, I did not submit the second order."
                    )
                ),
                # Turn 4: Navigate to /captcha -> MOD-04 pauses in SESSION_HANDOFF without clicking -> user cancels.
                _capture_and_reply(
                    lambda _req: ModelGenerateResponse(
                        content="Navigating to protected page.",
                        tool_calls=(
                            ModelToolCall(
                                call_id="tc-nav-3",
                                tool_id=BROWSER_NAVIGATE_ID,
                                arguments={"url": f"{site.base_url}/captcha"},
                            ),
                            ModelToolCall(
                                call_id="tc-click-skipped",
                                tool_id=BROWSER_CLICK_ID,
                                arguments={"role": "button", "name": "Continue"},
                            ),
                        ),
                    )
                ),
                _capture_and_reply(
                    lambda _req: ModelGenerateResponse(
                        content="Stopped cleanly after human cancelled CAPTCHA takeover."
                    )
                ),
            ]
        )

        app = create_app(
            settings=settings,
            model_adapter=adapter,
            browser_manager=browser_mgr,
        )
        with TestClient(app) as client:
            # --- E2E 1: Read-only navigate + extract + screenshot without approval pause ---
            r1 = client.post(
                "/api/v1/chat",
                json={"message": f"Open {site.base_url}/ and summarize it.", "session_id": "i3-e2e"},
            )
            assert r1.status_code == 200
            b1 = r1.json()
            assert b1["status"] == "COMPLETED"
            assert "Orbi Demo Store" in (b1["reply_text"] or "")
            # Confirm all 7 browser tools were discovered through MOD-09 OpenFGA.
            assert set(ALL_BROWSER_TOOL_IDS).issubset(discovered_tool_ids[0])
            # Confirm screenshot was saved to disk.
            shots = list((tmp_path / "e2e_shots").glob("*.png"))
            assert len(shots) == 1

            # --- E2E 2: Sensitive form fill + submit pauses for ADR-004 approval, then executes ONCE ---
            r2 = client.post(
                "/api/v1/chat",
                json={"message": "Order for Abhishek", "session_id": "i3-e2e"},
            )
            assert r2.status_code == 200
            b2 = r2.json()
            assert b2["status"] == "WAITING_FOR_USER"
            assert b2["waiting_reason"] == "APPROVAL_REQUIRED"
            assert site.orders == []  # Form NOT submitted before human approval!

            app_inter = b2["active_interaction"]
            assert app_inter is not None
            assert app_inter["interaction_type"] == "APPROVAL"
            assert app_inter["approval"]["tool_id"] == BROWSER_FILL_ID

            r2_approve = client.post(
                f"/api/v1/interactions/{app_inter['interaction_id']}/respond",
                json={
                    "selected_option_id": "approve",
                    "expected_interaction_version": app_inter["interaction_version"],
                    "wait": True,
                    "timeout_seconds": 30.0,
                },
            )
            assert r2_approve.status_code == 200
            b2_done = r2_approve.json()["task"]
            assert b2_done["status"] == "COMPLETED"
            assert "Order Confirmed" in (b2_done["reply_text"] or "")
            assert len(site.orders) == 1
            assert site.orders[0]["customer"] == "Abhishek"

            # --- E2E 2b: Rejected approval blocks sensitive form fill & leaves orders unchanged ---
            r2b = client.post(
                "/api/v1/chat",
                json={"message": "Order for Unapproved Buyer", "session_id": "i3-e2e"},
            )
            assert r2b.status_code == 200
            b2b = r2b.json()
            assert b2b["status"] == "WAITING_FOR_USER"
            assert b2b["waiting_reason"] == "APPROVAL_REQUIRED"
            rej_inter = b2b["active_interaction"]
            assert rej_inter is not None
            r2b_reject = client.post(
                f"/api/v1/interactions/{rej_inter['interaction_id']}/respond",
                json={
                    "selected_option_id": "reject",
                    "expected_interaction_version": rej_inter["interaction_version"],
                    "wait": True,
                    "timeout_seconds": 30.0,
                },
            )
            assert r2b_reject.status_code == 200
            assert r2b_reject.json()["task"]["status"] == "COMPLETED"
            assert len(site.orders) == 1  # Still only the approved order!

            # --- E2E 3: CAPTCHA pauses safely for human takeover (SESSION_HANDOFF) ---
            r3 = client.post(
                "/api/v1/chat",
                json={"message": "Open protected page", "session_id": "i3-e2e"},
            )
            assert r3.status_code == 200
            b3 = r3.json()
            assert b3["status"] == "WAITING_FOR_USER"
            assert b3["waiting_reason"] == "SESSION_HANDOFF"
            handoff_inter = b3["active_interaction"]
            assert handoff_inter is not None
            assert handoff_inter["interaction_type"] == "SESSION_HANDOFF"
            assert "CAPTCHA" in (handoff_inter["title"] or "")

            r3_cancel = client.post(
                f"/api/v1/interactions/{handoff_inter['interaction_id']}/respond",
                json={
                    "selected_option_id": "cancel",
                    "expected_interaction_version": handoff_inter["interaction_version"],
                    "wait": True,
                    "timeout_seconds": 30.0,
                },
            )
            assert r3_cancel.status_code == 200
            assert r3_cancel.json()["task"]["status"] == "COMPLETED"
            assert "cancelled CAPTCHA takeover" in (r3_cancel.json()["task"]["reply_text"] or "")

            # Confirm container stop shuts down browser cleanly after context exit.
            container: OrbiRuntimeContainer = app.state.container
            assert container.browser_manager is browser_mgr

        assert browser_mgr.active_session_count() == 0
