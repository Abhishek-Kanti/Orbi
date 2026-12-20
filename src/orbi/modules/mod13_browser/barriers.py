"""MOD-13: CAPTCHA and authentication barrier detection (strictly safe-stop, never bypass)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

_CAPTCHA_TEXT_RE = re.compile(
    r"(?i)\b("
    r"verify you are human|"
    r"checking your browser|"
    r"just a moment|"
    r"complete the captcha|"
    r"solve the captcha|"
    r"i'm not a robot|"
    r"security check required|"
    r"bot verification|"
    r"cloudflare turnstile|"
    r"hcaptcha|"
    r"recaptcha"
    r")\b"
)

_AUTH_URL_RE = re.compile(
    r"(?i)(^|[/._-])(login|signin|sign-in|auth|oauth|sso|mfa|2fa|two-factor|verify-identity)([/?#._-]|$)"
)

_AUTH_TEXT_RE = re.compile(
    r"(?i)\b("
    r"sign in|"
    r"log in|"
    r"enter your password|"
    r"two-factor authentication|"
    r"2fa code|"
    r"verification code|"
    r"one-time password|"
    r"authentication required"
    r")\b"
)


@dataclass(frozen=True)
class BarrierDetection:
    """Structured result when a CAPTCHA or authentication wall requires human takeover."""

    detected: bool
    kind: str | None = None  # "CAPTCHA" | "AUTHENTICATION"
    reason: str | None = None
    url: str | None = None
    title: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "detected": self.detected,
            "kind": self.kind,
            "reason": self.reason,
            "url": self.url,
            "title": self.title,
        }


_DOM_BARRIER_PROBE_JS = """
() => {
    const isVisible = (el) => {
        if (!el) return false;
        const style = window.getComputedStyle(el);
        if (!style || style.visibility === 'hidden' || style.display === 'none' || style.opacity === '0') {
            return false;
        }
        const rect = el.getBoundingClientRect();
        return rect.width > 0 && rect.height > 0;
    };

    const captchaSelectors = [
        'iframe[src*="recaptcha"]',
        'iframe[src*="hcaptcha"]',
        'iframe[src*="challenges.cloudflare.com"]',
        '.g-recaptcha',
        '.h-captcha',
        '.cf-turnstile',
        '#challenge-running',
        '#cf-challenge-running',
        '[data-captcha]',
        'input[name*="captcha" i]',
        'input[id*="captcha" i]'
    ];
    let captchaSignal = null;
    for (const sel of captchaSelectors) {
        const el = document.querySelector(sel);
        if (el) {
            captchaSignal = sel;
            break;
        }
    }

    const passwordInputs = Array.from(document.querySelectorAll('input[type="password"]'));
    const hasVisiblePassword = passwordInputs.some(isVisible);
    const otpInputs = Array.from(
        document.querySelectorAll('input[autocomplete="one-time-code"], input[name*="otp" i], input[name*="2fa" i], input[name*="mfa" i]')
    );
    const hasVisibleOtp = otpInputs.some(isVisible);

    const bodyText = (document.body && document.body.innerText ? document.body.innerText : '').slice(0, 4000);
    return {
        url: window.location.href || '',
        title: document.title || '',
        captcha_signal: captchaSignal,
        has_visible_password: hasVisiblePassword,
        has_visible_otp: hasVisibleOtp,
        body_sample: bodyText,
    };
}
"""


def detect_page_barrier(page: Any) -> BarrierDetection:
    """Inspect a Playwright page for CAPTCHA or authentication gates without modifying the DOM."""
    try:
        probe = page.evaluate(_DOM_BARRIER_PROBE_JS)
    except Exception:
        return BarrierDetection(detected=False)

    if not isinstance(probe, dict):
        return BarrierDetection(detected=False)

    url = str(probe.get("url") or "")
    title = str(probe.get("title") or "")
    body = str(probe.get("body_sample") or "")
    captcha_signal = probe.get("captcha_signal")
    has_password = bool(probe.get("has_visible_password"))
    has_otp = bool(probe.get("has_visible_otp"))

    if captcha_signal:
        return BarrierDetection(
            detected=True,
            kind="CAPTCHA",
            reason=f"CAPTCHA / anti-bot challenge detected ({captcha_signal}); human takeover required",
            url=url,
            title=title,
        )

    captcha_match = _CAPTCHA_TEXT_RE.search(f"{title}\n{body}")
    if captcha_match:
        return BarrierDetection(
            detected=True,
            kind="CAPTCHA",
            reason=f"CAPTCHA / human verification prompt detected ({captcha_match.group(0)!r}); human takeover required",
            url=url,
            title=title,
        )

    if has_otp:
        return BarrierDetection(
            detected=True,
            kind="AUTHENTICATION",
            reason="Multi-factor / one-time verification code input detected; human authentication required",
            url=url,
            title=title,
        )

    if has_password and (
        _AUTH_URL_RE.search(url) is not None
        or _AUTH_TEXT_RE.search(f"{title}\n{body}") is not None
    ):
        return BarrierDetection(
            detected=True,
            kind="AUTHENTICATION",
            reason="Login / password authentication wall detected; human sign-in required",
            url=url,
            title=title,
        )

    return BarrierDetection(detected=False, url=url, title=title)
