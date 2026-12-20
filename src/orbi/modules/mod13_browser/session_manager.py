"""MOD-13: Thread-safe Playwright Chromium session manager with SSRF/redirect interception and recovery."""

from __future__ import annotations

import logging
import queue
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urljoin
from uuid import UUID, uuid4

from orbi.logging_config import log_event
from orbi.modules.mod13_browser.barriers import BarrierDetection, detect_page_barrier
from orbi.modules.mod13_browser.security import BrowserNetworkPolicy, BrowserSecurityError

_LOGGER = logging.getLogger("orbi.mod13_browser")

_DEFAULT_EXTRACT_MAX_CHARS = 2500
_HARD_EXTRACT_MAX_CHARS = 3500
_MAX_INTERACTIVE_ELEMENTS = 40
_MAX_HEADINGS = 15
_MAX_LINKS = 25


class BrowserOperationError(RuntimeError):
    """Structured non-security operational error from MOD-13 Playwright execution."""

    def __init__(
        self,
        message: str,
        *,
        error_code: str = "BROWSER_OPERATION_FAILED",
        retryable: bool = False,
        outcome_uncertain: bool = False,
    ) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.retryable = retryable
        self.outcome_uncertain = outcome_uncertain


class BrowserSessionForbiddenError(BrowserOperationError):
    """Raised when a caller attempts to access another tenant/user's browser session."""

    def __init__(self, message: str = "Browser session access denied") -> None:
        super().__init__(message, error_code="BROWSER_SESSION_FORBIDDEN", retryable=False)


@dataclass
class _BrowserSession:
    session_id: str
    tenant_id: UUID
    user_id: UUID
    session_key: str
    context: Any
    page: Any
    cdp: Any
    created_at: float
    last_used_at: float
    history_depth: int = 0
    last_security_block: tuple[str, str] | None = None
    security_blocks: list[tuple[str, str]] = field(default_factory=list)


_EXTRACT_PAGE_JS = """
({ maxChars, maxHeadings, maxLinks, maxElements }) => {
    const cleanText = (s) => (s || '').replace(/\\s+/g, ' ').trim();
    const isVisible = (el) => {
        if (!el) return false;
        const style = window.getComputedStyle(el);
        if (!style || style.visibility === 'hidden' || style.display === 'none' || style.opacity === '0') {
            return false;
        }
        const rect = el.getBoundingClientRect();
        return rect.width > 0 && rect.height > 0;
    };

    const rawBody = document.body ? (document.body.innerText || '') : '';
    const normalizedLines = rawBody
        .split(/\\r?\\n/)
        .map((line) => line.replace(/[ \\t]+/g, ' ').trim())
        .filter((line) => line.length > 0);
    const fullText = normalizedLines.join('\\n');
    const truncated = fullText.length > maxChars;
    const text = truncated ? fullText.slice(0, maxChars) : fullText;

    const headings = [];
    for (const h of document.querySelectorAll('h1, h2, h3')) {
        if (headings.length >= maxHeadings) break;
        if (!isVisible(h)) continue;
        const t = cleanText(h.innerText);
        if (t) headings.push({ level: h.tagName.toLowerCase(), text: t.slice(0, 200) });
    }

    const links = [];
    for (const a of document.querySelectorAll('a[href]')) {
        if (links.length >= maxLinks) break;
        if (!isVisible(a)) continue;
        const t = cleanText(a.innerText || a.getAttribute('aria-label') || '');
        const href = a.href || a.getAttribute('href') || '';
        if (href && (href.startsWith('http://') || href.startsWith('https://'))) {
            links.push({ text: t.slice(0, 140), href: href.slice(0, 400) });
        }
    }

    const labelFor = (el) => {
        const aria = cleanText(el.getAttribute('aria-label') || '');
        if (aria) return aria;
        if (el.id) {
            const lbl = document.querySelector(`label[for="${CSS.escape(el.id)}"]`);
            if (lbl) {
                const lt = cleanText(lbl.innerText);
                if (lt) return lt;
            }
        }
        const parentLabel = el.closest('label');
        if (parentLabel) {
            const pt = cleanText(parentLabel.innerText);
            if (pt) return pt;
        }
        return '';
    };

    const interactive = [];
    const selector = 'a[href], button, input, textarea, select, [role="button"], [role="link"], [role="textbox"], [role="searchbox"], [role="combobox"], [role="checkbox"]';
    for (const el of document.querySelectorAll(selector)) {
        if (interactive.length >= maxElements) break;
        if (!isVisible(el)) continue;
        const tag = el.tagName.toLowerCase();
        const inputType = tag === 'input' ? (el.getAttribute('type') || 'text').toLowerCase() : null;
        if (inputType === 'hidden') continue;
        const explicitRole = (el.getAttribute('role') || '').toLowerCase();
        let role = explicitRole;
        if (!role) {
            if (tag === 'a') role = 'link';
            else if (tag === 'button' || (tag === 'input' && ['submit', 'button', 'reset'].includes(inputType))) role = 'button';
            else if (tag === 'textarea') role = 'textbox';
            else if (tag === 'select') role = 'combobox';
            else if (tag === 'input' && inputType === 'checkbox') role = 'checkbox';
            else if (tag === 'input' && inputType === 'radio') role = 'radio';
            else if (tag === 'input' && inputType === 'search') role = 'searchbox';
            else role = 'textbox';
        }
        const lbl = labelFor(el);
        const placeholder = cleanText(el.getAttribute('placeholder') || '');
        const textName = cleanText(el.innerText || el.getAttribute('value') || '');
        const name = (lbl || textName || placeholder || el.getAttribute('name') || '').slice(0, 120);
        const item = {
            role,
            tag,
            name,
            disabled: Boolean(el.disabled || el.getAttribute('aria-disabled') === 'true'),
        };
        if (lbl) item.label = lbl.slice(0, 120);
        if (placeholder) item.placeholder = placeholder.slice(0, 120);
        if (inputType) item.input_type = inputType;
        const testId = el.getAttribute('data-testid');
        if (testId) item.test_id = testId.slice(0, 80);
        interactive.push(item);
    }

    return {
        url: window.location.href || '',
        title: document.title || '',
        text,
        text_length: fullText.length,
        truncated,
        headings,
        links,
        interactive_elements: interactive,
    };
}
"""


class PlaywrightBrowserManager:
    """Owns a dedicated single-thread Playwright Chromium instance and isolated user sessions."""

    def __init__(
        self,
        *,
        network_policy: BrowserNetworkPolicy,
        headless: bool = True,
        navigation_timeout_ms: int = 20000,
        action_timeout_ms: int = 10000,
        max_sessions_per_user: int = 2,
        session_idle_ttl_seconds: float = 900.0,
        screenshot_dir: str | Path = "artifacts/browser_screenshots",
    ) -> None:
        self._policy = network_policy
        self._headless = bool(headless)
        self._navigation_timeout_ms = max(1000, int(navigation_timeout_ms))
        self._action_timeout_ms = max(500, int(action_timeout_ms))
        self._max_sessions_per_user = max(1, int(max_sessions_per_user))
        self._session_idle_ttl_seconds = max(5.0, float(session_idle_ttl_seconds))
        self._screenshot_dir = Path(screenshot_dir)

        self._lifecycle_lock = threading.Lock()
        self._queue: queue.Queue[tuple[Callable[[], Any], Future[Any]] | None] | None = None
        self._thread: threading.Thread | None = None
        self._closed = False

        # Accessed exclusively on the dedicated Playwright thread:
        self._playwright: Any = None
        self._browser: Any = None
        self._sessions_by_id: dict[str, _BrowserSession] = {}
        self._session_id_by_owner_key: dict[tuple[UUID, UUID, str], str] = {}

    @property
    def network_policy(self) -> BrowserNetworkPolicy:
        return self._policy

    def _ensure_worker_thread(self) -> queue.Queue[tuple[Callable[[], Any], Future[Any]] | None]:
        with self._lifecycle_lock:
            if self._closed:
                raise BrowserOperationError(
                    "Browser manager has been shut down",
                    error_code="BROWSER_MANAGER_CLOSED",
                )
            if self._queue is not None and self._thread is not None and self._thread.is_alive():
                return self._queue
            q: queue.Queue[tuple[Callable[[], Any], Future[Any]] | None] = queue.Queue()
            self._queue = q
            self._thread = threading.Thread(
                target=self._worker_loop,
                args=(q,),
                name="orbi-mod13-playwright",
                daemon=True,
            )
            self._thread.start()
            return q

    def _submit(self, fn: Callable[[], Any]) -> Any:
        q = self._ensure_worker_thread()
        fut: Future[Any] = Future()
        q.put((fn, fut))
        return fut.result()

    def _worker_loop(
        self,
        q: queue.Queue[tuple[Callable[[], Any], Future[Any]] | None],
    ) -> None:
        while True:
            item = q.get()
            if item is None:
                self._teardown_all_on_thread()
                return
            fn, fut = item
            try:
                res = fn()
            except BaseException as exc:
                fut.set_exception(exc)
            else:
                fut.set_result(res)

    def _ensure_browser_on_thread(self) -> bool:
        """Ensure Chromium is running and connected; returns True if recovered from a crash."""
        recovered = False
        if self._browser is not None:
            try:
                if self._browser.is_connected():
                    return False
            except Exception:
                pass
            # Browser disconnected or crashed: clean up stale handles before relaunching.
            recovered = True
            log_event(
                _LOGGER,
                logging.WARNING,
                "browser.crash_detected",
                "Chromium browser disconnected; cleaning stale sessions and relaunching",
                module="MOD-13",
                metadata={"stale_sessions": len(self._sessions_by_id)},
            )
            self._teardown_sessions_on_thread()
            try:
                self._browser.close()
            except Exception:
                pass
            self._browser = None

        if self._playwright is None:
            from playwright.sync_api import sync_playwright

            self._playwright = sync_playwright().start()

        self._browser = self._playwright.chromium.launch(
            headless=self._headless,
            args=[
                "--disable-dev-shm-usage",
                "--no-first-run",
                "--no-default-browser-check",
            ],
        )
        log_event(
            _LOGGER,
            logging.INFO,
            "browser.launched",
            "Launched Chromium browser for MOD-13",
            module="MOD-13",
            metadata={"headless": self._headless, "recovered": recovered},
        )
        return recovered

    def _teardown_sessions_on_thread(self) -> None:
        for sess in list(self._sessions_by_id.values()):
            try:
                sess.context.close()
            except Exception:
                pass
        self._sessions_by_id.clear()
        self._session_id_by_owner_key.clear()

    def _teardown_all_on_thread(self) -> None:
        self._teardown_sessions_on_thread()
        if self._browser is not None:
            try:
                self._browser.close()
            except Exception:
                pass
            self._browser = None
        if self._playwright is not None:
            try:
                self._playwright.stop()
            except Exception:
                pass
            self._playwright = None

    def _prune_expired_and_dead_sessions_on_thread(self) -> None:
        now = time.monotonic()
        stale_ids: list[str] = []
        for sid, sess in self._sessions_by_id.items():
            expired = (now - sess.last_used_at) >= self._session_idle_ttl_seconds
            page_dead = False
            try:
                page_dead = bool(sess.page.is_closed())
            except Exception:
                page_dead = True
            if expired or page_dead:
                stale_ids.append(sid)
        for sid in stale_ids:
            self._close_session_by_id_on_thread(sid)

    def _close_session_by_id_on_thread(self, session_id: str) -> bool:
        sess = self._sessions_by_id.pop(session_id, None)
        if sess is None:
            return False
        owner_key = (sess.tenant_id, sess.user_id, sess.session_key)
        if self._session_id_by_owner_key.get(owner_key) == session_id:
            self._session_id_by_owner_key.pop(owner_key, None)
        try:
            sess.context.close()
        except Exception:
            pass
        return True

    def _create_session_on_thread(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        session_key: str,
    ) -> _BrowserSession:
        # Enforce per-user concurrent session ceiling by evicting oldest idle session if needed.
        user_sessions = [
            s
            for s in self._sessions_by_id.values()
            if s.tenant_id == tenant_id and s.user_id == user_id
        ]
        while len(user_sessions) >= self._max_sessions_per_user:
            oldest = min(user_sessions, key=lambda s: s.last_used_at)
            self._close_session_by_id_on_thread(oldest.session_id)
            user_sessions = [s for s in user_sessions if s.session_id != oldest.session_id]

        assert self._browser is not None
        context = self._browser.new_context(
            accept_downloads=False,
            ignore_https_errors=False,
            service_workers="block",
            viewport={"width": 1280, "height": 800},
        )
        context.set_default_navigation_timeout(self._navigation_timeout_ms)
        context.set_default_timeout(self._action_timeout_ms)
        page = context.new_page()
        cdp = context.new_cdp_session(page)

        # Prevent untrusted pages from escaping our CDP Fetch guard via window.open popups.
        def _block_unexpected_popup(new_page: Any) -> None:
            if new_page is not page:
                try:
                    new_page.close()
                except Exception:
                    pass

        context.on("page", _block_unexpected_popup)

        now = time.monotonic()
        sid = f"bsess-{uuid4().hex[:16]}"
        sess = _BrowserSession(
            session_id=sid,
            tenant_id=tenant_id,
            user_id=user_id,
            session_key=session_key,
            context=context,
            page=page,
            cdp=cdp,
            created_at=now,
            last_used_at=now,
        )

        # Install mandatory CDP Fetch Request+Response interceptor so initial loads,
        # multi-hop HTTP 3xx redirects, subframes, and XHR/fetch are all validated
        # BEFORE Chromium ever opens a socket to a blocked target.
        cdp.send(
            "Fetch.enable",
            {
                "patterns": [
                    {"urlPattern": "*", "requestStage": "Request"},
                    {"urlPattern": "*", "requestStage": "Response"},
                ]
            },
        )

        def _fail_cdp_request(
            request_id: str,
            exc: BrowserSecurityError,
            *,
            resource_type: str,
            stage: str,
        ) -> None:
            is_doc = resource_type == "Document"
            if is_doc:
                sess.last_security_block = (exc.error_code, str(exc))
            sess.security_blocks.append((exc.error_code, str(exc)))
            log_event(
                _LOGGER,
                logging.WARNING,
                "browser.network.blocked",
                f"Blocked browser {stage} ({exc.error_code})",
                module="MOD-13",
                metadata={
                    "session_id": sid,
                    "error_code": exc.error_code,
                    "is_navigation": is_doc,
                    "resource_type": resource_type,
                    "stage": stage,
                },
            )
            try:
                cdp.send(
                    "Fetch.failRequest",
                    {"requestId": request_id, "errorReason": "BlockedByClient"},
                )
            except Exception:
                pass

        def _on_fetch_paused(event: dict[str, Any]) -> None:
            request_id = str(event.get("requestId") or "")
            request = event.get("request") or {}
            req_url = str(request.get("url") or "")
            resource_type = str(event.get("resourceType") or "")
            is_response_stage = (
                "responseStatusCode" in event or "responseErrorReason" in event
            )

            try:
                if not is_response_stage:
                    if req_url in ("", "about:blank") or req_url.startswith(
                        "chrome-error://"
                    ):
                        cdp.send("Fetch.continueRequest", {"requestId": request_id})
                        return
                    try:
                        self._policy.validate_url(req_url)
                    except BrowserSecurityError as exc:
                        _fail_cdp_request(
                            request_id,
                            exc,
                            resource_type=resource_type,
                            stage="request",
                        )
                        return
                    cdp.send("Fetch.continueRequest", {"requestId": request_id})
                    return

                # Response stage: inspect HTTP 3xx Location headers BEFORE Chromium follows redirects.
                status_code = event.get("responseStatusCode")
                if status_code in (301, 302, 303, 307, 308):
                    location = ""
                    for hdr in event.get("responseHeaders") or ():
                        if str(hdr.get("name") or "").lower() == "location":
                            location = str(hdr.get("value") or "").strip()
                            break
                    if location:
                        redirect_target = urljoin(req_url, location)
                        try:
                            self._policy.validate_url(redirect_target)
                        except BrowserSecurityError as exc:
                            _fail_cdp_request(
                                request_id,
                                exc,
                                resource_type=resource_type,
                                stage="redirect",
                            )
                            return

                cdp.send("Fetch.continueResponse", {"requestId": request_id})
            except Exception:
                # Best-effort fail closed if CDP state transitions concurrently with close().
                try:
                    cdp.send(
                        "Fetch.failRequest",
                        {"requestId": request_id, "errorReason": "BlockedByClient"},
                    )
                except Exception:
                    pass

        cdp.on("Fetch.requestPaused", _on_fetch_paused)
        self._sessions_by_id[sid] = sess
        self._session_id_by_owner_key[(tenant_id, user_id, session_key)] = sid
        return sess

    def _reset_page_to_blank_on_thread(self, sess: _BrowserSession) -> None:
        """Settle a session page onto about:blank cleanly after a blocked navigation."""
        for _ in range(3):
            try:
                sess.page.wait_for_timeout(40)
                sess.page.goto("about:blank", wait_until="load", timeout=2000)
                return
            except Exception:
                continue

    def _resolve_session_on_thread(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        session_id: str | None,
        create_if_missing: bool,
    ) -> _BrowserSession:
        self._prune_expired_and_dead_sessions_on_thread()
        cleaned_id = (session_id or "").strip() or None

        if cleaned_id is not None:
            existing = self._sessions_by_id.get(cleaned_id)
            if existing is not None:
                if existing.tenant_id != tenant_id or existing.user_id != user_id:
                    raise BrowserSessionForbiddenError(
                        "Access denied: browser session belongs to another user or tenant"
                    )
                existing.last_used_at = time.monotonic()
                return existing
            if not create_if_missing:
                raise BrowserOperationError(
                    f"Browser session {cleaned_id!r} does not exist, expired, or was closed. "
                    "Call browser.navigate first to start a new session.",
                    error_code="BROWSER_SESSION_NOT_FOUND",
                )
            # Treat caller-supplied label as an owner-scoped session_key when creating.
            owner_key = (tenant_id, user_id, cleaned_id)
            mapped_sid = self._session_id_by_owner_key.get(owner_key)
            if mapped_sid and mapped_sid in self._sessions_by_id:
                sess = self._sessions_by_id[mapped_sid]
                sess.last_used_at = time.monotonic()
                return sess
            return self._create_session_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                session_key=cleaned_id,
            )

        owner_key = (tenant_id, user_id, "default")
        mapped_sid = self._session_id_by_owner_key.get(owner_key)
        if mapped_sid and mapped_sid in self._sessions_by_id:
            sess = self._sessions_by_id[mapped_sid]
            sess.last_used_at = time.monotonic()
            return sess
        if not create_if_missing:
            raise BrowserOperationError(
                "No active browser session for user. Call browser.navigate first.",
                error_code="BROWSER_SESSION_NOT_FOUND",
            )
        return self._create_session_on_thread(
            tenant_id=tenant_id,
            user_id=user_id,
            session_key="default",
        )

    def _enforce_post_navigation_security_on_thread(
        self,
        sess: _BrowserSession,
        response: Any | None,
    ) -> None:
        """Check recorded route blocks, actual connected peer IP (DNS rebinding), and final URL."""
        if sess.last_security_block is not None:
            err_code, err_msg = sess.last_security_block
            sess.last_security_block = None
            self._reset_page_to_blank_on_thread(sess)
            raise BrowserSecurityError(err_msg, error_code=err_code)

        if response is not None:
            try:
                addr = response.server_addr()
            except Exception:
                addr = None
            if isinstance(addr, dict):
                try:
                    self._policy.validate_connected_peer(
                        url=str(response.url or sess.page.url or ""),
                        remote_ip=addr.get("ipAddress"),
                        remote_port=addr.get("port"),
                    )
                except BrowserSecurityError:
                    self._reset_page_to_blank_on_thread(sess)
                    raise

        final_url = str(sess.page.url or "")
        if final_url and final_url != "about:blank":
            try:
                self._policy.validate_url(final_url)
            except BrowserSecurityError:
                self._reset_page_to_blank_on_thread(sess)
                raise

    def _resolve_locator_on_thread(
        self,
        page: Any,
        *,
        role: str | None = None,
        name: str | None = None,
        label: str | None = None,
        placeholder: str | None = None,
        text: str | None = None,
        test_id: str | None = None,
        selector: str | None = None,
        exact: bool = False,
        index: int | None = None,
    ) -> tuple[Any, str]:
        """Resolve a target element preferring accessibility locators over raw CSS selectors."""
        if role:
            kwargs: dict[str, Any] = {"exact": bool(exact)}
            if name is not None and name.strip():
                kwargs["name"] = name.strip()
            locator = page.get_by_role(role.strip(), **kwargs)
            desc = f"role={role!r}" + (f", name={name!r}" if name else "")
        elif label:
            locator = page.get_by_label(label.strip(), exact=bool(exact))
            desc = f"label={label!r}"
        elif placeholder:
            locator = page.get_by_placeholder(placeholder.strip(), exact=bool(exact))
            desc = f"placeholder={placeholder!r}"
        elif text:
            locator = page.get_by_text(text.strip(), exact=bool(exact))
            desc = f"text={text!r}"
        elif test_id:
            locator = page.get_by_test_id(test_id.strip())
            desc = f"test_id={test_id!r}"
        elif selector:
            locator = page.locator(selector.strip())
            desc = f"selector={selector!r}"
        else:
            raise BrowserOperationError(
                "Target element locator is required (provide role+name, label, placeholder, text, test_id, or selector)",
                error_code="BROWSER_INVALID_LOCATOR",
            )

        count = int(locator.count())
        if count == 0:
            raise BrowserOperationError(
                f"No element matched target ({desc})",
                error_code="BROWSER_ELEMENT_NOT_FOUND",
            )
        if index is not None:
            if index < 0 or index >= count:
                raise BrowserOperationError(
                    f"Element index {index} out of range for target ({desc}, matched={count})",
                    error_code="BROWSER_ELEMENT_INDEX_OUT_OF_RANGE",
                )
            return locator.nth(index), desc
        if count > 1:
            raise BrowserOperationError(
                f"Target ({desc}) matched {count} elements; provide a more specific name/label or explicit index",
                error_code="BROWSER_AMBIGUOUS_TARGET",
            )
        return locator.first, desc

    def navigate(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        url: str,
        session_id: str | None = None,
        wait_until: str = "domcontentloaded",
    ) -> dict[str, Any]:
        """Validate URL and navigate an isolated user browser session to ``url``."""
        self._policy.validate_url(url)

        def _op() -> dict[str, Any]:
            recovered = self._ensure_browser_on_thread()
            sess = self._resolve_session_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                session_id=session_id,
                create_if_missing=True,
            )
            sess.last_security_block = None
            try:
                response = sess.page.goto(
                    url,
                    wait_until=wait_until,
                    timeout=self._navigation_timeout_ms,
                )
            except Exception as exc:
                if sess.last_security_block is not None:
                    code, msg = sess.last_security_block
                    sess.last_security_block = None
                    self._reset_page_to_blank_on_thread(sess)
                    raise BrowserSecurityError(msg, error_code=code) from exc
                raise BrowserOperationError(
                    f"Browser navigation failed: {type(exc).__name__}: {exc}",
                    error_code="BROWSER_NAVIGATION_FAILED",
                    retryable=True,
                ) from exc

            self._enforce_post_navigation_security_on_thread(sess, response)
            sess.history_depth += 1
            sess.last_used_at = time.monotonic()

            barrier: BarrierDetection = detect_page_barrier(sess.page)
            status_code = int(response.status) if response is not None else 0
            content_type = ""
            if response is not None:
                try:
                    content_type = str(response.headers.get("content-type") or "")
                except Exception:
                    content_type = ""

            result: dict[str, Any] = {
                "session_id": sess.session_id,
                "url": str(sess.page.url or url),
                "title": str(sess.page.title() or ""),
                "status_code": status_code,
                "content_type": content_type,
                "recovered_from_crash": recovered,
                "human_takeover_required": barrier.detected,
            }
            if barrier.detected:
                result["barrier"] = barrier.to_dict()
            return result

        return self._submit(_op)

    def extract(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        session_id: str | None = None,
        max_chars: int = _DEFAULT_EXTRACT_MAX_CHARS,
        include_links: bool = True,
        include_interactive: bool = True,
    ) -> dict[str, Any]:
        """Extract bounded readable text, headings, links, and accessible interactive elements."""
        bounded_chars = max(200, min(int(max_chars), _HARD_EXTRACT_MAX_CHARS))

        def _op() -> dict[str, Any]:
            recovered = self._ensure_browser_on_thread()
            if recovered:
                raise BrowserOperationError(
                    "Browser restarted after crash; call browser.navigate to open a page first.",
                    error_code="BROWSER_SESSION_RECOVERED_REQUIRES_NAVIGATE",
                )
            sess = self._resolve_session_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                session_id=session_id,
                create_if_missing=False,
            )
            self._enforce_post_navigation_security_on_thread(sess, None)
            barrier = detect_page_barrier(sess.page)
            extracted = sess.page.evaluate(
                _EXTRACT_PAGE_JS,
                {
                    "maxChars": bounded_chars,
                    "maxHeadings": _MAX_HEADINGS,
                    "maxLinks": _MAX_LINKS if include_links else 0,
                    "maxElements": _MAX_INTERACTIVE_ELEMENTS if include_interactive else 0,
                },
            )
            sess.last_used_at = time.monotonic()
            result: dict[str, Any] = {
                "session_id": sess.session_id,
                "url": str(extracted.get("url") or sess.page.url or ""),
                "title": str(extracted.get("title") or ""),
                "text": str(extracted.get("text") or ""),
                "text_length": int(extracted.get("text_length") or 0),
                "truncated": bool(extracted.get("truncated")),
                "headings": list(extracted.get("headings") or []),
                "links": list(extracted.get("links") or []) if include_links else [],
                "interactive_elements": (
                    list(extracted.get("interactive_elements") or [])
                    if include_interactive
                    else []
                ),
                "human_takeover_required": barrier.detected,
            }
            if barrier.detected:
                result["barrier"] = barrier.to_dict()
            return result

        return self._submit(_op)

    def click(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        session_id: str | None = None,
        role: str | None = None,
        name: str | None = None,
        label: str | None = None,
        placeholder: str | None = None,
        text: str | None = None,
        test_id: str | None = None,
        selector: str | None = None,
        exact: bool = False,
        index: int | None = None,
    ) -> dict[str, Any]:
        """Validate target element and click it inside the user's isolated session."""

        def _op() -> dict[str, Any]:
            recovered = self._ensure_browser_on_thread()
            if recovered:
                raise BrowserOperationError(
                    "Browser restarted after crash; call browser.navigate before clicking.",
                    error_code="BROWSER_SESSION_RECOVERED_REQUIRES_NAVIGATE",
                )
            sess = self._resolve_session_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                session_id=session_id,
                create_if_missing=False,
            )
            barrier_before = detect_page_barrier(sess.page)
            if barrier_before.detected:
                return {
                    "session_id": sess.session_id,
                    "clicked": False,
                    "url": str(sess.page.url or ""),
                    "title": str(sess.page.title() or ""),
                    "target_description": "blocked_by_barrier",
                    "human_takeover_required": True,
                    "barrier": barrier_before.to_dict(),
                }

            target, desc = self._resolve_locator_on_thread(
                sess.page,
                role=role,
                name=name,
                label=label,
                placeholder=placeholder,
                text=text,
                test_id=test_id,
                selector=selector,
                exact=exact,
                index=index,
            )
            sess.last_security_block = None
            prev_url = str(sess.page.url or "")
            dispatched = False
            try:
                target.wait_for(state="visible", timeout=self._action_timeout_ms)
                dispatched = True
                target.click(timeout=self._action_timeout_ms)
                try:
                    sess.page.wait_for_load_state("domcontentloaded", timeout=min(5000, self._navigation_timeout_ms))
                except Exception:
                    pass
            except Exception as exc:
                if sess.last_security_block is not None:
                    code, msg = sess.last_security_block
                    sess.last_security_block = None
                    self._reset_page_to_blank_on_thread(sess)
                    raise BrowserSecurityError(msg, error_code=code) from exc
                raise BrowserOperationError(
                    f"Click failed on target ({desc}): {type(exc).__name__}: {exc}",
                    error_code="BROWSER_CLICK_UNCERTAIN" if dispatched else "BROWSER_CLICK_FAILED",
                    outcome_uncertain=dispatched,
                ) from exc

            self._enforce_post_navigation_security_on_thread(sess, None)
            new_url = str(sess.page.url or "")
            if new_url and new_url != prev_url:
                sess.history_depth += 1
            sess.last_used_at = time.monotonic()

            barrier_after = detect_page_barrier(sess.page)
            result: dict[str, Any] = {
                "session_id": sess.session_id,
                "clicked": True,
                "target_description": desc,
                "url": new_url,
                "title": str(sess.page.title() or ""),
                "navigated": new_url != prev_url,
                "human_takeover_required": barrier_after.detected,
            }
            if barrier_after.detected:
                result["barrier"] = barrier_after.to_dict()
            return result

        return self._submit(_op)

    def fill(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        value: str,
        session_id: str | None = None,
        role: str | None = None,
        name: str | None = None,
        label: str | None = None,
        placeholder: str | None = None,
        text: str | None = None,
        test_id: str | None = None,
        selector: str | None = None,
        exact: bool = False,
        index: int | None = None,
        submit: bool = False,
    ) -> dict[str, Any]:
        """Validate target form field and fill it (optionally submitting via Enter)."""

        def _op() -> dict[str, Any]:
            recovered = self._ensure_browser_on_thread()
            if recovered:
                raise BrowserOperationError(
                    "Browser restarted after crash; call browser.navigate before filling fields.",
                    error_code="BROWSER_SESSION_RECOVERED_REQUIRES_NAVIGATE",
                )
            sess = self._resolve_session_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                session_id=session_id,
                create_if_missing=False,
            )
            barrier_before = detect_page_barrier(sess.page)
            if barrier_before.detected:
                return {
                    "session_id": sess.session_id,
                    "filled": False,
                    "submitted": False,
                    "url": str(sess.page.url or ""),
                    "title": str(sess.page.title() or ""),
                    "target_description": "blocked_by_barrier",
                    "human_takeover_required": True,
                    "barrier": barrier_before.to_dict(),
                }

            target, desc = self._resolve_locator_on_thread(
                sess.page,
                role=role,
                name=name,
                label=label,
                placeholder=placeholder,
                text=text,
                test_id=test_id,
                selector=selector,
                exact=exact,
                index=index,
            )
            # Never automate typing into password inputs; pause for human authentication takeover.
            try:
                input_type = str(target.get_attribute("type") or "").strip().lower()
            except Exception:
                input_type = ""
            if input_type == "password":
                return {
                    "session_id": sess.session_id,
                    "filled": False,
                    "submitted": False,
                    "url": str(sess.page.url or ""),
                    "title": str(sess.page.title() or ""),
                    "target_description": "blocked_password_field",
                    "human_takeover_required": True,
                    "barrier": {
                        "detected": True,
                        "kind": "AUTHENTICATION",
                        "reason": "Password input field detected; human authentication takeover required",
                        "url": str(sess.page.url or ""),
                        "title": str(sess.page.title() or ""),
                    },
                }

            sess.last_security_block = None
            prev_url = str(sess.page.url or "")
            dispatched = False
            try:
                target.wait_for(state="visible", timeout=self._action_timeout_ms)
                dispatched = True
                target.fill(value, timeout=self._action_timeout_ms)
                if submit:
                    target.press("Enter", timeout=self._action_timeout_ms)
                    try:
                        sess.page.wait_for_load_state(
                            "domcontentloaded",
                            timeout=min(5000, self._navigation_timeout_ms),
                        )
                    except Exception:
                        pass
            except Exception as exc:
                if sess.last_security_block is not None:
                    code, msg = sess.last_security_block
                    sess.last_security_block = None
                    self._reset_page_to_blank_on_thread(sess)
                    raise BrowserSecurityError(msg, error_code=code) from exc
                raise BrowserOperationError(
                    f"Fill failed on target ({desc}): {type(exc).__name__}: {exc}",
                    error_code="BROWSER_FILL_UNCERTAIN" if dispatched else "BROWSER_FILL_FAILED",
                    outcome_uncertain=dispatched,
                ) from exc

            self._enforce_post_navigation_security_on_thread(sess, None)
            new_url = str(sess.page.url or "")
            if new_url and new_url != prev_url:
                sess.history_depth += 1
            sess.last_used_at = time.monotonic()

            barrier_after = detect_page_barrier(sess.page)
            result: dict[str, Any] = {
                "session_id": sess.session_id,
                "filled": True,
                "submitted": bool(submit),
                "target_description": desc,
                "url": new_url,
                "title": str(sess.page.title() or ""),
                "navigated": new_url != prev_url,
                "human_takeover_required": barrier_after.detected,
            }
            if barrier_after.detected:
                result["barrier"] = barrier_after.to_dict()
            return result

        return self._submit(_op)

    def screenshot(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        session_id: str | None = None,
        full_page: bool = False,
    ) -> dict[str, Any]:
        """Capture a PNG screenshot of the current browser page and persist an owner-scoped file."""

        def _op() -> dict[str, Any]:
            recovered = self._ensure_browser_on_thread()
            if recovered:
                raise BrowserOperationError(
                    "Browser restarted after crash; call browser.navigate before taking a screenshot.",
                    error_code="BROWSER_SESSION_RECOVERED_REQUIRES_NAVIGATE",
                )
            sess = self._resolve_session_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                session_id=session_id,
                create_if_missing=False,
            )
            self._enforce_post_navigation_security_on_thread(sess, None)

            self._screenshot_dir.mkdir(parents=True, exist_ok=True)
            screenshot_id = f"shot-{uuid4().hex[:16]}"
            filename = f"{tenant_id.hex[:8]}_{user_id.hex[:8]}_{screenshot_id}.png"
            out_path = (self._screenshot_dir / filename).resolve()
            # Defense-in-depth path confinement check.
            base_resolved = self._screenshot_dir.resolve()
            if base_resolved not in out_path.parents:
                raise BrowserOperationError(
                    "Screenshot path escapes configured screenshot directory",
                    error_code="BROWSER_SCREENSHOT_PATH_INVALID",
                )

            sess.page.screenshot(path=str(out_path), full_page=bool(full_page), type="png")
            size_bytes = out_path.stat().st_size
            sess.last_used_at = time.monotonic()

            return {
                "session_id": sess.session_id,
                "screenshot_id": screenshot_id,
                "file_path": str(out_path),
                "mime_type": "image/png",
                "bytes_size": int(size_bytes),
                "full_page": bool(full_page),
                "url": str(sess.page.url or ""),
                "title": str(sess.page.title() or ""),
            }

        return self._submit(_op)

    def back(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        """Navigate back one step in the user's browser session history."""

        def _op() -> dict[str, Any]:
            recovered = self._ensure_browser_on_thread()
            if recovered:
                raise BrowserOperationError(
                    "Browser restarted after crash; call browser.navigate first.",
                    error_code="BROWSER_SESSION_RECOVERED_REQUIRES_NAVIGATE",
                )
            sess = self._resolve_session_on_thread(
                tenant_id=tenant_id,
                user_id=user_id,
                session_id=session_id,
                create_if_missing=False,
            )
            sess.last_security_block = None
            prev_url = str(sess.page.url or "")
            try:
                response = sess.page.go_back(
                    wait_until="domcontentloaded",
                    timeout=self._navigation_timeout_ms,
                )
            except Exception as exc:
                if sess.last_security_block is not None:
                    code, msg = sess.last_security_block
                    sess.last_security_block = None
                    self._reset_page_to_blank_on_thread(sess)
                    raise BrowserSecurityError(msg, error_code=code) from exc
                raise BrowserOperationError(
                    f"Back navigation failed: {type(exc).__name__}: {exc}",
                    error_code="BROWSER_NAVIGATION_FAILED",
                    retryable=True,
                ) from exc
            self._enforce_post_navigation_security_on_thread(sess, response)
            new_url = str(sess.page.url or "")
            navigated_back = response is not None or (new_url != prev_url)
            if navigated_back and sess.history_depth > 0:
                sess.history_depth -= 1
            sess.last_used_at = time.monotonic()

            barrier = detect_page_barrier(sess.page)
            result: dict[str, Any] = {
                "session_id": sess.session_id,
                "navigated_back": bool(navigated_back),
                "url": new_url,
                "title": str(sess.page.title() or ""),
                "human_takeover_required": barrier.detected,
            }
            if barrier.detected:
                result["barrier"] = barrier.to_dict()
            return result

        return self._submit(_op)

    def close_session(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        """Close the caller's browser session safely (enforcing strict ownership)."""

        def _op() -> dict[str, Any]:
            cleaned_id = (session_id or "").strip() or None
            if cleaned_id is not None:
                existing = self._sessions_by_id.get(cleaned_id)
                if existing is not None:
                    if existing.tenant_id != tenant_id or existing.user_id != user_id:
                        raise BrowserSessionForbiddenError(
                            "Access denied: cannot close another user's browser session"
                        )
                    closed = self._close_session_by_id_on_thread(cleaned_id)
                    return {"session_id": cleaned_id, "closed": closed}
                owner_key = (tenant_id, user_id, cleaned_id)
                mapped = self._session_id_by_owner_key.get(owner_key)
                if mapped:
                    closed = self._close_session_by_id_on_thread(mapped)
                    return {"session_id": mapped, "closed": closed}
                return {"session_id": cleaned_id, "closed": False}

            owner_key = (tenant_id, user_id, "default")
            mapped = self._session_id_by_owner_key.get(owner_key)
            if mapped:
                closed = self._close_session_by_id_on_thread(mapped)
                return {"session_id": mapped, "closed": closed}
            return {"session_id": "default", "closed": False}

        return self._submit(_op)

    def active_session_count(self) -> int:
        """Return count of currently active Chromium sessions (for diagnostics/tests)."""
        with self._lifecycle_lock:
            if self._closed or self._thread is None or not self._thread.is_alive():
                return 0
        return int(self._submit(lambda: len(self._sessions_by_id)))

    def simulate_browser_disconnect(self) -> None:
        """Force-close underlying Chromium process to exercise crash recovery paths in tests."""

        def _op() -> None:
            if self._browser is not None:
                try:
                    self._browser.close()
                except Exception:
                    pass

        self._submit(_op)

    def close_all(self) -> None:
        """Shut down all browser contexts, Chromium, Playwright, and the dedicated worker thread."""
        with self._lifecycle_lock:
            if self._closed:
                return
            self._closed = True
            q = self._queue
            thread = self._thread
            self._queue = None
            self._thread = None
        if q is not None:
            q.put(None)
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=15.0)
