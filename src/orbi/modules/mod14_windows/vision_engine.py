"""MOD-14 Tier 3: Controlled Vision fallback (window-scoped capture, pluggable perception, safe-stop)."""

from __future__ import annotations

import base64
import ctypes
import ctypes.wintypes as wintypes
import hashlib
import io
import json
import re
import threading
import time
from collections import OrderedDict, deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID, uuid4

import httpx

from orbi.modules.mod14_windows.native_win32 import NativeWindowInfo, NativeWindowsController
from orbi.modules.mod14_windows.security import (
    CompanionOperationError,
    CompanionSecurityError,
    KillSwitchState,
    validate_loopback_base_url,
)

DEFAULT_VISION_MIN_CONFIDENCE = 0.85
DEFAULT_VISION_SNAPSHOT_TTL_SECONDS = 30.0
DEFAULT_VISION_MAX_SNAPSHOTS = 16
DEFAULT_VISION_TIMEOUT_SECONDS = 15.0

_CAPTCHA_OR_BYPASS_RE = re.compile(
    r"(?i)\b("
    r"captcha|recaptcha|hcaptcha|turnstile|"
    r"verify you are human|i am not a robot|i'm not a robot|"
    r"bypass|security check|user account control|uac|windows security|"
    r"password|passcode|otp|2fa|mfa|credential"
    r")\b"
)

_MOUSEEVENTF_LEFTDOWN = 0x0002
_MOUSEEVENTF_LEFTUP = 0x0004


def _enable_dpi_awareness() -> None:
    """Align Win32 GetWindowRect, mss screen capture, and SetCursorPos in physical pixels."""
    try:
        # DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2 = -4
        ctypes.windll.user32.SetProcessDpiAwarenessContext(ctypes.c_void_p(-4))
        return
    except Exception:
        pass
    try:
        ctypes.windll.user32.SetProcessDPIAware()
    except Exception:
        pass


@dataclass(frozen=True)
class VisualBBox:
    """Window-relative bounding box in physical pixels."""

    left: int
    top: int
    right: int
    bottom: int

    def to_dict(self) -> dict[str, int]:
        return {
            "left": self.left,
            "top": self.top,
            "right": self.right,
            "bottom": self.bottom,
            "width": max(0, self.right - self.left),
            "height": max(0, self.bottom - self.top),
        }


@dataclass(frozen=True)
class VisualTargetCandidate:
    """Single visual target candidate returned by a perception backend."""

    description: str
    bbox: VisualBBox
    center_x: int
    center_y: int
    confidence: float
    notes: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "description": self.description,
            "bbox": self.bbox.to_dict(),
            "center": {"x": self.center_x, "y": self.center_y},
            "confidence": round(float(self.confidence), 4),
        }


@dataclass(frozen=True)
class VisionPerceptionResponse:
    """Structured output from a perception backend before engine validation."""

    provider: str
    candidates: tuple[VisualTargetCandidate, ...] = ()
    error_code: str | None = None
    error_message: str | None = None


class VisionPerceptionBackend(Protocol):
    """Pluggable perception adapter contract decoupled from MOD-08 tool definitions."""

    @property
    def provider_name(self) -> str: ...

    @property
    def is_external(self) -> bool: ...

    def locate_target(
        self,
        *,
        image_png: bytes,
        width: int,
        height: int,
        target_description: str,
        window_title: str,
        process_name: str,
        timeout_seconds: float,
    ) -> VisionPerceptionResponse: ...


class DisabledVisionBackend:
    """Fail-closed default backend when no vision provider is configured."""

    @property
    def provider_name(self) -> str:
        return "disabled"

    @property
    def is_external(self) -> bool:
        return False

    def locate_target(
        self,
        *,
        image_png: bytes,
        width: int,
        height: int,
        target_description: str,
        window_title: str,
        process_name: str,
        timeout_seconds: float,
    ) -> VisionPerceptionResponse:
        del image_png, width, height, target_description, window_title, process_name, timeout_seconds
        return VisionPerceptionResponse(
            provider=self.provider_name,
            error_code="VISION_PROVIDER_UNCONFIGURED",
            error_message=(
                "No vision perception provider is configured "
                "(set ORBI_WINDOWS_VISION_PROVIDER explicitly)"
            ),
        )


def _extract_json_payload(raw_text: str) -> dict[str, Any]:
    """Parse strict JSON object from a vision model response (supporting fenced JSON)."""
    cleaned = (raw_text or "").strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start < 0 or end <= start:
        raise ValueError("Vision provider returned non-JSON response")
    parsed = json.loads(cleaned[start : end + 1])
    if not isinstance(parsed, dict):
        raise ValueError("Vision provider response root must be a JSON object")
    return parsed


def _parse_candidates_from_model_json(
    data: Mapping[str, Any],
    *,
    default_description: str,
    provider: str,
) -> VisionPerceptionResponse:
    raw_list = data.get("candidates")
    if raw_list is None and "bbox" in data:
        raw_list = [data]
    if not isinstance(raw_list, list):
        return VisionPerceptionResponse(
            provider=provider,
            error_code="VISION_MALFORMED_RESPONSE",
            error_message="Vision provider JSON did not include a valid candidates list",
        )

    candidates: list[VisualTargetCandidate] = []
    for item in raw_list:
        if not isinstance(item, Mapping):
            return VisionPerceptionResponse(
                provider=provider,
                error_code="VISION_MALFORMED_RESPONSE",
                error_message="Vision candidate entry is not an object",
            )
        bbox_raw = item.get("bbox")
        if not isinstance(bbox_raw, Mapping):
            return VisionPerceptionResponse(
                provider=provider,
                error_code="VISION_INVALID_BBOX",
                error_message="Vision candidate is missing a bbox object",
            )
        try:
            left = int(bbox_raw["left"])
            top = int(bbox_raw["top"])
            right = int(bbox_raw["right"])
            bottom = int(bbox_raw["bottom"])
            conf = float(item["confidence"])
        except (KeyError, TypeError, ValueError):
            return VisionPerceptionResponse(
                provider=provider,
                error_code="VISION_INVALID_BBOX",
                error_message="Vision candidate has missing or non-numeric bbox/confidence fields",
            )
        center_raw = item.get("center")
        if isinstance(center_raw, Mapping) and "x" in center_raw and "y" in center_raw:
            try:
                cx = int(center_raw["x"])
                cy = int(center_raw["y"])
            except (TypeError, ValueError):
                return VisionPerceptionResponse(
                    provider=provider,
                    error_code="VISION_INVALID_BBOX",
                    error_message="Vision candidate has non-numeric center coordinates",
                )
        else:
            cx = (left + right) // 2
            cy = (top + bottom) // 2
        candidates.append(
            VisualTargetCandidate(
                description=str(item.get("description") or default_description)[:200],
                bbox=VisualBBox(left=left, top=top, right=right, bottom=bottom),
                center_x=cx,
                center_y=cy,
                confidence=conf,
            )
        )
    return VisionPerceptionResponse(provider=provider, candidates=tuple(candidates))


def _grounding_prompt(*, target_description: str, width: int, height: int, window_title: str) -> str:
    return (
        "Locate the requested UI control inside this single application window screenshot.\n"
        f"Window title: {window_title!r}\n"
        f"Image dimensions: width={width}, height={height} (origin top-left 0,0).\n"
        f"Target to locate: {target_description!r}\n"
        "Respond ONLY with strict JSON of the form:\n"
        '{"candidates":[{"description":"...","bbox":{"left":0,"top":0,"right":0,"bottom":0},'
        '"center":{"x":0,"y":0},"confidence":0.0}]}\n'
        "If the control is absent or uncertain, return {\"candidates\":[]} or low confidence (<0.5). "
        "If multiple identical matching controls exist, include all of them."
    )


class OllamaVisionBackend:
    """Local Ollama multimodal grounding backend (localhost-only by default)."""

    def __init__(
        self,
        *,
        base_url: str = "http://127.0.0.1:11434",
        model: str = "qwen2.5vl:7b",
        allow_external: bool = False,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        cleaned_url = base_url.strip().rstrip("/")
        if not allow_external:
            validate_loopback_base_url(cleaned_url)
        self._base_url = cleaned_url
        self._model = model.strip()
        self._allow_external = bool(allow_external)
        self._transport = transport

    @property
    def provider_name(self) -> str:
        return f"ollama:{self._model}"

    @property
    def is_external(self) -> bool:
        return self._allow_external

    def locate_target(
        self,
        *,
        image_png: bytes,
        width: int,
        height: int,
        target_description: str,
        window_title: str,
        process_name: str,
        timeout_seconds: float,
    ) -> VisionPerceptionResponse:
        del process_name
        b64_img = base64.b64encode(image_png).decode("ascii")
        prompt = _grounding_prompt(
            target_description=target_description,
            width=width,
            height=height,
            window_title=window_title,
        )
        payload = {
            "model": self._model,
            "stream": False,
            "format": "json",
            "messages": [
                {
                    "role": "user",
                    "content": prompt,
                    "images": [b64_img],
                }
            ],
        }
        try:
            with httpx.Client(
                base_url=self._base_url,
                timeout=timeout_seconds,
                transport=self._transport,
            ) as client:
                resp = client.post("/api/chat", json=payload)
            resp.raise_for_status()
            body = resp.json()
            content = str(((body.get("message") or {}).get("content")) or "")
            parsed = _extract_json_payload(content)
            return _parse_candidates_from_model_json(
                parsed,
                default_description=target_description,
                provider=self.provider_name,
            )
        except httpx.TimeoutException:
            return VisionPerceptionResponse(
                provider=self.provider_name,
                error_code="VISION_PROVIDER_TIMEOUT",
                error_message=f"Ollama vision request timed out after {timeout_seconds:.1f}s",
            )
        except Exception as exc:
            return VisionPerceptionResponse(
                provider=self.provider_name,
                error_code="VISION_PROVIDER_FAILED",
                error_message=f"Ollama vision request failed ({type(exc).__name__})",
            )


class OpenAICompatibleVisionBackend:
    """Explicitly opted-in remote OpenAI-compatible multimodal grounding backend."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        allow_external: bool = False,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        if not allow_external:
            raise CompanionSecurityError(
                "External vision provider blocked: set ORBI_WINDOWS_VISION_ALLOW_EXTERNAL=true explicitly",
                error_code="VISION_EXTERNAL_PROVIDER_FORBIDDEN",
                status_code=403,
            )
        if not (api_key or "").strip():
            raise CompanionSecurityError(
                "API key is required for external vision provider",
                error_code="VISION_PROVIDER_UNCONFIGURED",
                status_code=403,
            )
        self._base_url = base_url.strip().rstrip("/")
        self._api_key = api_key.strip()
        self._model = model.strip()
        self._transport = transport

    @property
    def provider_name(self) -> str:
        return f"openai_compatible:{self._model}"

    @property
    def is_external(self) -> bool:
        return True

    def locate_target(
        self,
        *,
        image_png: bytes,
        width: int,
        height: int,
        target_description: str,
        window_title: str,
        process_name: str,
        timeout_seconds: float,
    ) -> VisionPerceptionResponse:
        del process_name
        b64_img = base64.b64encode(image_png).decode("ascii")
        prompt = _grounding_prompt(
            target_description=target_description,
            width=width,
            height=height,
            window_title=window_title,
        )
        payload = {
            "model": self._model,
            "temperature": 0.0,
            "response_format": {"type": "json_object"},
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": prompt},
                        {
                            "type": "image_url",
                            "image_url": {"url": f"data:image/png;base64,{b64_img}"},
                        },
                    ],
                }
            ],
        }
        try:
            with httpx.Client(
                base_url=self._base_url,
                timeout=timeout_seconds,
                transport=self._transport,
            ) as client:
                resp = client.post(
                    "/v1/chat/completions",
                    json=payload,
                    headers={"Authorization": f"Bearer {self._api_key}"},
                )
            resp.raise_for_status()
            body = resp.json()
            choices = body.get("choices") or []
            content = str(((choices[0].get("message") or {}).get("content")) or "") if choices else ""
            parsed = _extract_json_payload(content)
            return _parse_candidates_from_model_json(
                parsed,
                default_description=target_description,
                provider=self.provider_name,
            )
        except httpx.TimeoutException:
            return VisionPerceptionResponse(
                provider=self.provider_name,
                error_code="VISION_PROVIDER_TIMEOUT",
                error_message=f"External vision request timed out after {timeout_seconds:.1f}s",
            )
        except Exception as exc:
            return VisionPerceptionResponse(
                provider=self.provider_name,
                error_code="VISION_PROVIDER_FAILED",
                error_message=f"External vision request failed ({type(exc).__name__})",
            )


class GeminiVisionBackend:
    """Explicitly opted-in Google Gemini multimodal grounding backend."""

    def __init__(
        self,
        *,
        api_key: str,
        model: str = "gemini-2.5-flash",
        base_url: str = "https://generativelanguage.googleapis.com",
        allow_external: bool = False,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        if not allow_external:
            raise CompanionSecurityError(
                "External Gemini vision provider blocked: set ORBI_WINDOWS_VISION_ALLOW_EXTERNAL=true explicitly",
                error_code="VISION_EXTERNAL_PROVIDER_FORBIDDEN",
                status_code=403,
            )
        if not (api_key or "").strip():
            raise CompanionSecurityError(
                "API key is required for Gemini vision provider",
                error_code="VISION_PROVIDER_UNCONFIGURED",
                status_code=403,
            )
        self._api_key = api_key.strip()
        self._model = model.strip()
        self._base_url = base_url.strip().rstrip("/")
        self._transport = transport

    @property
    def provider_name(self) -> str:
        return f"google_genai:{self._model}"

    @property
    def is_external(self) -> bool:
        return True

    def locate_target(
        self,
        *,
        image_png: bytes,
        width: int,
        height: int,
        target_description: str,
        window_title: str,
        process_name: str,
        timeout_seconds: float,
    ) -> VisionPerceptionResponse:
        del process_name
        b64_img = base64.b64encode(image_png).decode("ascii")
        prompt = _grounding_prompt(
            target_description=target_description,
            width=width,
            height=height,
            window_title=window_title,
        )
        payload = {
            "contents": [
                {
                    "parts": [
                        {"text": prompt},
                        {"inline_data": {"mime_type": "image/png", "data": b64_img}},
                    ]
                }
            ],
            "generationConfig": {
                "temperature": 0.0,
                "responseMimeType": "application/json",
            },
        }
        try:
            with httpx.Client(
                base_url=self._base_url,
                timeout=timeout_seconds,
                transport=self._transport,
            ) as client:
                resp = client.post(
                    f"/v1beta/models/{self._model}:generateContent",
                    params={"key": self._api_key},
                    json=payload,
                )
            resp.raise_for_status()
            body = resp.json()
            cands = body.get("candidates") or []
            parts = ((cands[0].get("content") or {}).get("parts") or []) if cands else []
            content = str((parts[0].get("text") if parts else "") or "")
            parsed = _extract_json_payload(content)
            return _parse_candidates_from_model_json(
                parsed,
                default_description=target_description,
                provider=self.provider_name,
            )
        except httpx.TimeoutException:
            return VisionPerceptionResponse(
                provider=self.provider_name,
                error_code="VISION_PROVIDER_TIMEOUT",
                error_message=f"Gemini vision request timed out after {timeout_seconds:.1f}s",
            )
        except Exception as exc:
            return VisionPerceptionResponse(
                provider=self.provider_name,
                error_code="VISION_PROVIDER_FAILED",
                error_message=f"Gemini vision request failed ({type(exc).__name__})",
            )


class LocalColorRegionVisionBackend:
    """Strictly offline local pixel-region detector over captured PNG screenshots.

    Used for deterministic local visual grounding of high-contrast owner-drawn controls
    (zero external network calls; operates directly on real captured window pixels).
    """

    _COLOR_PREDICATES: dict[str, Callable[[int, int, int], bool]] = {
        "blue": lambda r, g, b: b >= 140 and b - max(r, g) >= 55,
        "green": lambda r, g, b: g >= 120 and g - max(r, b) >= 45,
        "red": lambda r, g, b: r >= 150 and g <= 80 and b <= 80,
        "orange": lambda r, g, b: r >= 190 and 85 <= g <= 175 and b <= 80,
        "purple": lambda r, g, b: r >= 110 and b >= 140 and g <= 90,
        "teal": lambda r, g, b: g >= 120 and b >= 120 and r <= 80,
    }

    @property
    def provider_name(self) -> str:
        return "local_color_region"

    @property
    def is_external(self) -> bool:
        return False

    def locate_target(
        self,
        *,
        image_png: bytes,
        width: int,
        height: int,
        target_description: str,
        window_title: str,
        process_name: str,
        timeout_seconds: float,
    ) -> VisionPerceptionResponse:
        del window_title, process_name, timeout_seconds
        from PIL import Image

        lowered = target_description.lower()
        selected_color: str | None = None
        for color_name in self._COLOR_PREDICATES:
            if re.search(rf"\b{re.escape(color_name)}\b", lowered):
                selected_color = color_name
                break
        if selected_color is None:
            return VisionPerceptionResponse(provider=self.provider_name, candidates=())

        pred = self._COLOR_PREDICATES[selected_color]
        img = Image.open(io.BytesIO(image_png)).convert("RGB")
        # Downsample 2x for fast connected-component detection while keeping pixel-accurate coords.
        step = 2 if (width >= 100 and height >= 100) else 1
        sw = max(1, img.width // step)
        sh = max(1, img.height // step)
        small = img.resize((sw, sh), Image.Resampling.NEAREST) if step > 1 else img
        px = small.load()

        # Skip the top title bar band (first ~32px) so OS title bar chrome isn't confused with canvas controls.
        y_start = min(sh, max(0, 32 // step))
        mask = [[False] * sw for _ in range(sh)]
        for y in range(y_start, sh):
            for x in range(sw):
                r, g, b = px[x, y]
                if pred(r, g, b):
                    mask[y][x] = True

        visited = [[False] * sw for _ in range(sh)]
        candidates: list[VisualTargetCandidate] = []
        min_cells = max(12, 300 // (step * step))

        for y in range(y_start, sh):
            for x in range(sw):
                if not mask[y][x] or visited[y][x]:
                    continue
                q: deque[tuple[int, int]] = deque([(x, y)])
                visited[y][x] = True
                count = 0
                min_x = max_x = x
                min_y = max_y = y
                while q:
                    cx, cy = q.popleft()
                    count += 1
                    if cx < min_x:
                        min_x = cx
                    if cx > max_x:
                        max_x = cx
                    if cy < min_y:
                        min_y = cy
                    if cy > max_y:
                        max_y = cy
                    for nx, ny in ((cx + 1, cy), (cx - 1, cy), (cx, cy + 1), (cx, cy - 1)):
                        if 0 <= nx < sw and y_start <= ny < sh and mask[ny][nx] and not visited[ny][nx]:
                            visited[ny][nx] = True
                            q.append((nx, ny))

                if count < min_cells:
                    continue
                box_cells = (max_x - min_x + 1) * (max_y - min_y + 1)
                fill_ratio = float(count) / float(max(1, box_cells))
                left = min_x * step
                top = min_y * step
                right = min(width, (max_x + 1) * step)
                bottom = min(height, (max_y + 1) * step)
                if (right - left) < 20 or (bottom - top) < 12:
                    continue
                # Crisp drawn rectangular buttons (even with centered text) fill >= 0.72 of their bbox;
                # calibrate confidence smoothly while keeping irregular/scattered noise below 0.85.
                confidence = min(0.98, max(0.30, fill_ratio + 0.14)) if fill_ratio >= 0.72 else min(0.75, fill_ratio)
                candidates.append(
                    VisualTargetCandidate(
                        description=target_description[:200],
                        bbox=VisualBBox(left=left, top=top, right=right, bottom=bottom),
                        center_x=(left + right) // 2,
                        center_y=(top + bottom) // 2,
                        confidence=round(confidence, 4),
                    )
                )

        return VisionPerceptionResponse(
            provider=self.provider_name,
            candidates=tuple(candidates),
        )


def build_vision_backend(
    *,
    provider: str = "disabled",
    model: str | None = None,
    base_url: str | None = None,
    api_key: str | None = None,
    allow_external: bool = False,
) -> VisionPerceptionBackend:
    """Construct the configured Tier-3 perception backend cleanly (fail-closed by default)."""
    cleaned = (provider or "disabled").strip().lower()
    if cleaned in ("", "none", "disabled"):
        return DisabledVisionBackend()
    if cleaned == "local_color_region":
        return LocalColorRegionVisionBackend()
    if cleaned == "ollama":
        return OllamaVisionBackend(
            base_url=base_url or "http://127.0.0.1:11434",
            model=model or "qwen2.5vl:7b",
            allow_external=allow_external,
        )
    if cleaned == "openai_compatible":
        return OpenAICompatibleVisionBackend(
            base_url=base_url or "https://api.openai.com",
            api_key=api_key or "",
            model=model or "gpt-4o-mini",
            allow_external=allow_external,
        )
    if cleaned == "google_genai":
        return GeminiVisionBackend(
            api_key=api_key or "",
            model=model or "gemini-2.5-flash",
            base_url=base_url or "https://generativelanguage.googleapis.com",
            allow_external=allow_external,
        )
    raise CompanionSecurityError(
        f"Unsupported vision perception provider {provider!r}",
        error_code="VISION_PROVIDER_UNSUPPORTED",
        status_code=400,
    )


@dataclass
class _CapturedWindowImage:
    png_bytes: bytes
    width: int
    height: int
    sha256: str
    captured_at_utc: datetime
    captured_at_mono: float
    retained_path: Path | None = None


@dataclass
class _VisionTargetRecord:
    target_id: str
    snapshot_id: str
    tenant_id: UUID
    user_id: UUID
    hwnd: int
    pid: int
    process_name: str
    window_title: str
    window_rect: dict[str, int]
    image_width: int
    image_height: int
    image_sha256: str
    target_description: str
    candidate: VisualTargetCandidate
    captured_at_mono: float
    expires_at_mono: float
    consumed: bool = False
    retained_path: Path | None = None


def _execute_win32_left_click(*, screen_x: int, screen_y: int) -> None:
    """Perform a single controlled physical-pixel left click at companion-computed coordinates."""
    user32 = ctypes.windll.user32
    user32.SetCursorPos(int(screen_x), int(screen_y))
    time.sleep(0.03)
    user32.mouse_event(_MOUSEEVENTF_LEFTDOWN, 0, 0, 0, 0)
    time.sleep(0.03)
    user32.mouse_event(_MOUSEEVENTF_LEFTUP, 0, 0, 0, 0)


class WindowsVisionEngine:
    """Tier 3 controlled Vision fallback operating strictly inside authorized active windows."""

    def __init__(
        self,
        *,
        native: NativeWindowsController,
        kill_switch: KillSwitchState,
        backend: VisionPerceptionBackend | None = None,
        min_confidence: float = DEFAULT_VISION_MIN_CONFIDENCE,
        snapshot_ttl_seconds: float = DEFAULT_VISION_SNAPSHOT_TTL_SECONDS,
        max_snapshots: int = DEFAULT_VISION_MAX_SNAPSHOTS,
        provider_timeout_seconds: float = DEFAULT_VISION_TIMEOUT_SECONDS,
        screenshot_retention_dir: str | Path | None = None,
        max_retained_files: int = 8,
        clock: Callable[[], float] | None = None,
        click_executor: Callable[..., None] | None = None,
    ) -> None:
        _enable_dpi_awareness()
        self._native = native
        self._kill_switch = kill_switch
        self._backend: VisionPerceptionBackend = backend or DisabledVisionBackend()
        self._min_confidence = max(0.50, min(0.99, float(min_confidence)))
        self._snapshot_ttl_seconds = max(1.0, float(snapshot_ttl_seconds))
        self._max_snapshots = max(1, int(max_snapshots))
        self._provider_timeout_seconds = max(1.0, float(provider_timeout_seconds))
        self._retention_dir = Path(screenshot_retention_dir).resolve() if screenshot_retention_dir else None
        self._max_retained_files = max(1, int(max_retained_files))
        self._clock = clock or time.monotonic
        self._click_executor = click_executor or _execute_win32_left_click

        self._lock = threading.Lock()
        self._targets: OrderedDict[str, _VisionTargetRecord] = OrderedDict()
        self._latest_snapshot_by_owner_hwnd: dict[tuple[UUID, UUID, int], str] = {}
        self._retained_files: OrderedDict[Path, float] = OrderedDict()

    @property
    def backend(self) -> VisionPerceptionBackend:
        return self._backend

    @property
    def min_confidence(self) -> float:
        return self._min_confidence

    @property
    def is_enabled(self) -> bool:
        return self._backend.provider_name != "disabled"

    def status_summary(self) -> dict[str, Any]:
        with self._lock:
            active_targets = len(self._targets)
            retained_count = len(self._retained_files)
        return {
            "enabled": self.is_enabled,
            "provider": self._backend.provider_name,
            "external_provider": self._backend.is_external,
            "min_confidence": self._min_confidence,
            "snapshot_ttl_seconds": self._snapshot_ttl_seconds,
            "active_targets": active_targets,
            "retained_screenshot_files": retained_count,
        }

    def cleanup_expired(self) -> int:
        """Purge expired in-memory targets and expired/excess temporary screenshot files."""
        now = self._clock()
        removed = 0
        with self._lock:
            expired_ids = [
                tid
                for tid, rec in self._targets.items()
                if now >= rec.expires_at_mono or rec.consumed
            ]
            for tid in expired_ids:
                self._targets.pop(tid, None)
                removed += 1
            while len(self._targets) > self._max_snapshots:
                self._targets.popitem(last=False)
                removed += 1

            expired_paths = [
                p
                for p, exp in self._retained_files.items()
                if now >= exp or not p.exists()
            ]
            for p in expired_paths:
                self._retained_files.pop(p, None)
                self._unlink_quietly(p)
                removed += 1
            while len(self._retained_files) > self._max_retained_files:
                old_p, _ = self._retained_files.popitem(last=False)
                self._unlink_quietly(old_p)
                removed += 1
        return removed

    def close(self) -> None:
        """Purge all in-memory snapshots and any temporary retained screenshots on shutdown."""
        with self._lock:
            self._targets.clear()
            self._latest_snapshot_by_owner_hwnd.clear()
            paths = list(self._retained_files.keys())
            self._retained_files.clear()
        for p in paths:
            self._unlink_quietly(p)

    def _unlink_quietly(self, path: Path) -> None:
        try:
            if path.exists() and path.is_file():
                path.unlink()
        except Exception:
            pass

    def _assert_not_captcha_or_sensitive_request(
        self,
        *,
        target_description: str,
        window_title: str,
    ) -> None:
        if _CAPTCHA_OR_BYPASS_RE.search(target_description) or _CAPTCHA_OR_BYPASS_RE.search(
            window_title
        ):
            raise CompanionSecurityError(
                "Vision automation refuses CAPTCHA, authentication, password, or security-control bypass targets",
                error_code="VISION_CAPTCHA_OR_SENSITIVE_FORBIDDEN",
                status_code=403,
            )

    def _resolve_active_authorized_window(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int | None,
    ) -> NativeWindowInfo:
        """Resolve an authorized window and require it to be the active foreground window."""
        self._kill_switch.assert_not_engaged()
        win_info = self._native.resolve_authorized_window(
            tenant_id=tenant_id,
            user_id=user_id,
            hwnd=hwnd,
        )
        if not win_info.is_foreground:
            raise CompanionSecurityError(
                f"Active-window mismatch: target hwnd={win_info.hwnd} is not the active foreground window",
                error_code="VISION_ACTIVE_WINDOW_MISMATCH",
                status_code=409,
            )
        if win_info.is_minimized or win_info.rect["width"] < 20 or win_info.rect["height"] < 20:
            raise CompanionOperationError(
                "Target window is minimized or has invalid dimensions for visual capture",
                error_code="VISION_WINDOW_NOT_VISIBLE",
                status_code=409,
            )
        return win_info

    def _capture_window_image(
        self,
        *,
        win_info: NativeWindowInfo,
        tenant_id: UUID,
        user_id: UUID,
        snapshot_id: str,
    ) -> _CapturedWindowImage:
        """Capture ONLY the bounding box of the active authorized application window."""
        import mss
        from PIL import Image

        rect = win_info.rect
        with mss.MSS() as sct:
            # Clamp strictly inside the virtual screen so off-screen borders do not crash mss.
            virt = sct.monitors[0]
            v_left = int(virt["left"])
            v_top = int(virt["top"])
            v_right = v_left + int(virt["width"])
            v_bottom = v_top + int(virt["height"])

            cap_left = max(v_left, rect["left"])
            cap_top = max(v_top, rect["top"])
            cap_right = min(v_right, rect["right"])
            cap_bottom = min(v_bottom, rect["bottom"])
            cap_w = cap_right - cap_left
            cap_h = cap_bottom - cap_top
            if cap_w < 20 or cap_h < 20:
                raise CompanionOperationError(
                    "Active window is outside visible screen bounds",
                    error_code="VISION_WINDOW_NOT_VISIBLE",
                    status_code=409,
                )

            raw = sct.grab({"left": cap_left, "top": cap_top, "width": cap_w, "height": cap_h})
            img = Image.frombytes("RGB", raw.size, raw.bgra, "raw", "BGRX")

        buf = io.BytesIO()
        img.save(buf, format="PNG")
        png_bytes = buf.getvalue()
        digest = hashlib.sha256(png_bytes).hexdigest()
        now_mono = self._clock()
        now_utc = datetime.now(timezone.utc)

        retained_path: Path | None = None
        if self._retention_dir is not None:
            self._retention_dir.mkdir(parents=True, exist_ok=True)
            fname = f"{tenant_id.hex[:8]}_{user_id.hex[:8]}_{snapshot_id}.png"
            out = (self._retention_dir / fname).resolve()
            if self._retention_dir in out.parents:
                out.write_bytes(png_bytes)
                retained_path = out
                with self._lock:
                    self._retained_files[out] = now_mono + self._snapshot_ttl_seconds
                    while len(self._retained_files) > self._max_retained_files:
                        old_p, _ = self._retained_files.popitem(last=False)
                        self._unlink_quietly(old_p)

        return _CapturedWindowImage(
            png_bytes=png_bytes,
            width=int(img.width),
            height=int(img.height),
            sha256=digest,
            captured_at_utc=now_utc,
            captured_at_mono=now_mono,
            retained_path=retained_path,
        )

    def _validate_candidate_geometry(
        self,
        *,
        candidate: VisualTargetCandidate,
        image_width: int,
        image_height: int,
    ) -> tuple[bool, str | None]:
        bb = candidate.bbox
        if bb.left < 0 or bb.top < 0 or bb.right > image_width or bb.bottom > image_height:
            return (
                False,
                f"Bounding box ({bb.left},{bb.top},{bb.right},{bb.bottom}) exceeds active window image bounds ({image_width}x{image_height})",
            )
        if bb.right <= bb.left or bb.bottom <= bb.top:
            return (False, "Bounding box has non-positive width or height")
        if not (bb.left <= candidate.center_x <= bb.right and bb.top <= candidate.center_y <= bb.bottom):
            return (False, "Center coordinates fall outside candidate bounding box")
        if not (0.0 <= candidate.confidence <= 1.0):
            return (False, f"Confidence score {candidate.confidence} is outside [0.0, 1.0]")
        return (True, None)

    def inspect_visual_target(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        target_description: str,
        hwnd: int | None = None,
        min_confidence: float | None = None,
    ) -> dict[str, Any]:
        """Capture the active authorized window and locate a visual target with strict safe-stops."""
        self.cleanup_expired()
        cleaned_desc = str(target_description or "").strip()
        if not cleaned_desc:
            raise CompanionOperationError(
                "target_description must not be empty",
                error_code="VISION_INVALID_TARGET_DESCRIPTION",
                status_code=400,
            )

        # Effective threshold can only be tightened, NEVER silently downgraded below policy floor.
        effective_threshold = self._min_confidence
        if min_confidence is not None:
            requested = float(min_confidence)
            if requested < self._min_confidence:
                raise CompanionSecurityError(
                    f"Requested confidence threshold {requested:.2f} is below enforced minimum floor {self._min_confidence:.2f}",
                    error_code="VISION_THRESHOLD_DOWNGRADE_FORBIDDEN",
                    status_code=403,
                )
            effective_threshold = min(0.99, requested)

        win_info = self._resolve_active_authorized_window(
            tenant_id=tenant_id,
            user_id=user_id,
            hwnd=hwnd,
        )
        self._assert_not_captcha_or_sensitive_request(
            target_description=cleaned_desc,
            window_title=win_info.title,
        )

        snapshot_id = f"vsnap-{uuid4().hex[:16]}"
        captured = self._capture_window_image(
            win_info=win_info,
            tenant_id=tenant_id,
            user_id=user_id,
            snapshot_id=snapshot_id,
        )

        expires_utc = captured.captured_at_utc + timedelta(seconds=self._snapshot_ttl_seconds)
        base_result: dict[str, Any] = {
            "tier": "VISION",
            "provider": self._backend.provider_name,
            "snapshot_id": snapshot_id,
            "captured_at": captured.captured_at_utc.isoformat(),
            "expires_at": expires_utc.isoformat(),
            "target_description": cleaned_desc[:200],
            "threshold": effective_threshold,
            "window": win_info.to_dict(),
            "image": {
                "width": captured.width,
                "height": captured.height,
                "sha256": captured.sha256,
                "bytes_size": len(captured.png_bytes),
            },
        }

        try:
            perception = self._backend.locate_target(
                image_png=captured.png_bytes,
                width=captured.width,
                height=captured.height,
                target_description=cleaned_desc,
                window_title=win_info.title,
                process_name=win_info.process_name,
                timeout_seconds=self._provider_timeout_seconds,
            )
        except TimeoutError:
            perception = VisionPerceptionResponse(
                provider=self._backend.provider_name,
                error_code="VISION_PROVIDER_TIMEOUT",
                error_message="Vision perception backend timed out",
            )
        except Exception as exc:
            perception = VisionPerceptionResponse(
                provider=self._backend.provider_name,
                error_code="VISION_PROVIDER_FAILED",
                error_message=f"Vision perception backend failed ({type(exc).__name__})",
            )

        if perception.error_code:
            return {
                **base_result,
                "matched": False,
                "actionable": False,
                "safe_stop_code": perception.error_code,
                "safe_stop_reason": perception.error_message or "Vision backend error",
                "candidate_count": 0,
            }

        # Re-verify window did not change while perception ran!
        post_win = self._native.resolve_authorized_window(
            tenant_id=tenant_id,
            user_id=user_id,
            hwnd=win_info.hwnd,
        )
        if (
            not post_win.is_foreground
            or post_win.pid != win_info.pid
            or post_win.title != win_info.title
            or post_win.rect != win_info.rect
        ):
            return {
                **base_result,
                "matched": False,
                "actionable": False,
                "safe_stop_code": "VISION_ACTIVE_WINDOW_CHANGED",
                "safe_stop_reason": "Active window moved, changed title, or lost focus during perception",
                "candidate_count": len(perception.candidates),
            }

        if not perception.candidates:
            return {
                **base_result,
                "matched": False,
                "actionable": False,
                "safe_stop_code": "VISION_TARGET_NOT_FOUND",
                "safe_stop_reason": f"No visual control matched {cleaned_desc!r} in the active window",
                "candidate_count": 0,
            }

        # Validate every candidate's geometry first.
        valid_candidates: list[VisualTargetCandidate] = []
        for cand in perception.candidates:
            ok, reason = self._validate_candidate_geometry(
                candidate=cand,
                image_width=captured.width,
                image_height=captured.height,
            )
            if not ok:
                return {
                    **base_result,
                    "matched": False,
                    "actionable": False,
                    "safe_stop_code": "VISION_INVALID_BBOX",
                    "safe_stop_reason": reason or "Malformed or out-of-bounds bounding box",
                    "candidate_count": len(perception.candidates),
                }
            valid_candidates.append(cand)

        # Distinguish ambiguous high-confidence targets from below-threshold confidence stops.
        ordered = sorted(valid_candidates, key=lambda c: c.confidence, reverse=True)
        high_conf = [c for c in ordered if c.confidence >= effective_threshold]
        if len(high_conf) > 1:
            return {
                **base_result,
                "matched": False,
                "actionable": False,
                "safe_stop_code": "VISION_AMBIGUOUS_TARGET",
                "safe_stop_reason": (
                    f"STOP_INSUFFICIENT_CONFIDENCE: Visual target {cleaned_desc!r} matched "
                    f"{len(high_conf)} ambiguous high-confidence regions in the active window"
                ),
                "candidate_count": len(valid_candidates),
                "candidates": [c.to_dict() for c in ordered[:5]],
            }
        if len(high_conf) == 1 and len(ordered) > 1 and (ordered[0].confidence - ordered[1].confidence) < 0.15:
            return {
                **base_result,
                "matched": False,
                "actionable": False,
                "safe_stop_code": "VISION_AMBIGUOUS_TARGET",
                "safe_stop_reason": (
                    f"STOP_INSUFFICIENT_CONFIDENCE: Multiple similar regions matched {cleaned_desc!r}"
                ),
                "candidate_count": len(valid_candidates),
                "candidates": [c.to_dict() for c in ordered[:5]],
            }
        chosen = ordered[0]

        if chosen.confidence < effective_threshold:
            return {
                **base_result,
                "matched": False,
                "actionable": False,
                "safe_stop_code": "STOP_INSUFFICIENT_CONFIDENCE",
                "safe_stop_reason": (
                    f"Confidence {chosen.confidence:.2f} is below required threshold {effective_threshold:.2f}; "
                    "halting safely without acting"
                ),
                "confidence": round(chosen.confidence, 4),
                "candidate_count": len(valid_candidates),
                "target": chosen.to_dict(),
            }

        target_id = f"vtgt-{uuid4().hex[:16]}"
        record = _VisionTargetRecord(
            target_id=target_id,
            snapshot_id=snapshot_id,
            tenant_id=tenant_id,
            user_id=user_id,
            hwnd=win_info.hwnd,
            pid=win_info.pid,
            process_name=win_info.process_name,
            window_title=win_info.title,
            window_rect=dict(win_info.rect),
            image_width=captured.width,
            image_height=captured.height,
            image_sha256=captured.sha256,
            target_description=cleaned_desc[:200],
            candidate=chosen,
            captured_at_mono=captured.captured_at_mono,
            expires_at_mono=captured.captured_at_mono + self._snapshot_ttl_seconds,
            retained_path=captured.retained_path,
        )
        with self._lock:
            self._targets[target_id] = record
            self._latest_snapshot_by_owner_hwnd[(tenant_id, user_id, win_info.hwnd)] = snapshot_id
            while len(self._targets) > self._max_snapshots:
                self._targets.popitem(last=False)

        return {
            **base_result,
            "matched": True,
            "actionable": True,
            "target_id": target_id,
            "confidence": round(chosen.confidence, 4),
            "candidate_count": 1,
            "target": chosen.to_dict(),
        }

    def click_visual_target(
        self,
        *,
        tenant_id: UUID,
        user_id: UUID,
        hwnd: int,
        snapshot_id: str,
        target_id: str,
    ) -> dict[str, Any]:
        """Click a validated visual target ref (never raw model coords) and verify post-action state."""
        self._kill_switch.assert_not_engaged()
        now = self._clock()

        with self._lock:
            rec = self._targets.get(target_id.strip())
            if rec is None:
                raise CompanionOperationError(
                    f"Visual target {target_id!r} is expired, consumed, or unknown; re-inspect required",
                    error_code="VISION_STALE_SNAPSHOT",
                    status_code=409,
                )
            if rec.tenant_id != tenant_id or rec.user_id != user_id:
                raise CompanionSecurityError(
                    "Access denied: visual target snapshot belongs to another tenant or user",
                    error_code="DESKTOP_SESSION_FORBIDDEN",
                    status_code=403,
                )
            if rec.snapshot_id != snapshot_id.strip():
                raise CompanionOperationError(
                    "snapshot_id does not match visual target reference",
                    error_code="VISION_STALE_SNAPSHOT",
                    status_code=409,
                )
            if rec.consumed or now >= rec.expires_at_mono:
                self._targets.pop(rec.target_id, None)
                raise CompanionOperationError(
                    "Visual screenshot snapshot is stale or already consumed; re-inspect required",
                    error_code="VISION_STALE_SNAPSHOT",
                    status_code=409,
                )
            latest_sid = self._latest_snapshot_by_owner_hwnd.get((tenant_id, user_id, rec.hwnd))
            if latest_sid is not None and latest_sid != rec.snapshot_id:
                raise CompanionOperationError(
                    "Visual snapshot has been superseded by a newer capture; re-inspect required",
                    error_code="VISION_STALE_SNAPSHOT",
                    status_code=409,
                )
            if int(hwnd) != rec.hwnd:
                raise CompanionSecurityError(
                    f"Active-window mismatch: requested hwnd={hwnd} does not match perceived hwnd={rec.hwnd}",
                    error_code="VISION_ACTIVE_WINDOW_MISMATCH",
                    status_code=409,
                )

        # Re-check all security, freshness, confidence, and active-window invariants right before clicking.
        live_win = self._resolve_active_authorized_window(
            tenant_id=tenant_id,
            user_id=user_id,
            hwnd=rec.hwnd,
        )
        self._assert_not_captcha_or_sensitive_request(
            target_description=rec.target_description,
            window_title=live_win.title,
        )
        if (
            live_win.pid != rec.pid
            or live_win.title != rec.window_title
            or live_win.rect != rec.window_rect
        ):
            raise CompanionOperationError(
                "Active window moved, resized, or changed state between perception and execution; refusing to click",
                error_code="VISION_ACTIVE_WINDOW_CHANGED",
                status_code=409,
            )

        ok_geom, geom_reason = self._validate_candidate_geometry(
            candidate=rec.candidate,
            image_width=rec.image_width,
            image_height=rec.image_height,
        )
        if not ok_geom:
            raise CompanionOperationError(
                geom_reason or "Visual target bounding box is invalid",
                error_code="VISION_INVALID_BBOX",
                status_code=409,
            )
        if rec.candidate.confidence < self._min_confidence:
            raise CompanionOperationError(
                f"STOP_INSUFFICIENT_CONFIDENCE: Confidence {rec.candidate.confidence:.2f} below {self._min_confidence:.2f}",
                error_code="STOP_INSUFFICIENT_CONFIDENCE",
                status_code=409,
            )

        # Compute absolute click coordinate strictly inside the companion and verify bounds.
        screen_x = live_win.rect["left"] + rec.candidate.center_x
        screen_y = live_win.rect["top"] + rec.candidate.center_y
        if not (
            live_win.rect["left"] <= screen_x <= live_win.rect["right"]
            and live_win.rect["top"] <= screen_y <= live_win.rect["bottom"]
        ):
            raise CompanionOperationError(
                "Computed click point falls outside authorized active window bounds",
                error_code="VISION_INVALID_BBOX",
                status_code=409,
            )

        # Final kill-switch check immediately before injecting physical click.
        self._kill_switch.assert_not_engaged()
        with self._lock:
            if rec.consumed:
                raise CompanionOperationError(
                    "Visual target was already consumed",
                    error_code="VISION_STALE_SNAPSHOT",
                    status_code=409,
                )
            rec.consumed = True

        self._click_executor(screen_x=screen_x, screen_y=screen_y)
        time.sleep(0.15)

        # Post-action verification: capture a fresh window-scoped screenshot to verify state transition.
        after_snapshot_id = f"vsnap-{uuid4().hex[:16]}"
        after_sha256: str | None = None
        visual_state_changed = False
        after_title = live_win.title
        try:
            after_win = self._native.resolve_authorized_window(
                tenant_id=tenant_id,
                user_id=user_id,
                hwnd=live_win.hwnd,
            )
            after_title = after_win.title
            if after_win.is_foreground and not after_win.is_minimized:
                after_img = self._capture_window_image(
                    win_info=after_win,
                    tenant_id=tenant_id,
                    user_id=user_id,
                    snapshot_id=after_snapshot_id,
                )
                after_sha256 = after_img.sha256
                visual_state_changed = (after_sha256 != rec.image_sha256) or (
                    after_title != rec.window_title
                )
            else:
                visual_state_changed = after_title != rec.window_title
        except Exception:
            # Window may have legitimately closed or navigated after the click.
            after_snapshot_id = ""
            visual_state_changed = True

        self.cleanup_expired()
        return {
            "tier": "VISION",
            "clicked": True,
            "hwnd": live_win.hwnd,
            "process_name": live_win.process_name,
            "snapshot_id": rec.snapshot_id,
            "target_id": rec.target_id,
            "target_description": rec.target_description,
            "confidence": round(rec.candidate.confidence, 4),
            "verification": {
                "before_sha256": rec.image_sha256,
                "after_sha256": after_sha256,
                "after_snapshot_id": after_snapshot_id or None,
                "before_title": rec.window_title,
                "after_title": after_title,
                "visual_state_changed": bool(visual_state_changed),
            },
        }
