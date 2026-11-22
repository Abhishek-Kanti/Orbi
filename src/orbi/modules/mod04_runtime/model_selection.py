"""MOD-04: Backend-controlled model catalog and future dashboard selection resolver.

Separates four concepts so dashboard model selection can be enabled later without
redesigning MOD-04, MOD-08, or MOD-09:
1. Default provider/model configuration (``OrbiSettings.model_provider`` / ``model_name``).
2. Available backend-permitted catalog (``OrbiSettings.allowed_models`` / curated options
   backed by configured backend credentials).
3. User-level preferred model identifier (future dashboard/user profile setting).
4. Per-request model override identifier (future per-task/per-turn selection).

Untrusted callers may supply only a logical ``selection_id`` (``<provider>:<model_name>``),
never raw API keys, endpoints, or unapproved provider/model combinations.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any

from pydantic import SecretStr

from orbi.config import (
    DEFAULT_COHERE_MODEL_NAME,
    HOSTED_KEY_REQUIRED_PROVIDERS,
    ModelProvider,
    OrbiSettings,
)
from orbi.modules.mod04_runtime.model_adapter import (
    ModelAdapterPort,
    ModelConfigurationError,
    create_model_adapter,
    resolve_cohere_api_key,
    resolve_gemini_api_key,
)


class ModelSelectionError(ModelConfigurationError):
    """Raised when a requested model selection is unknown, disallowed, or unconfigured."""

    def __init__(self, message: str, **kwargs: Any) -> None:
        kwargs.setdefault("error_code", "MODEL_SELECTION_NOT_PERMITTED")
        super().__init__(message, **kwargs)


@dataclass(frozen=True)
class ModelOption:
    """Backend-approved selectable model entry safe to expose to future dashboard UI."""

    selection_id: str
    provider: ModelProvider
    model_name: str
    display_label: str
    is_default: bool = False

    def to_public_dict(self) -> dict[str, Any]:
        """Serialize non-secret model metadata suitable for a dashboard dropdown."""
        return {
            "selection_id": self.selection_id,
            "provider": self.provider,
            "model_name": self.model_name,
            "display_label": self.display_label,
            "is_default": self.is_default,
        }


@dataclass(frozen=True)
class ModelSelectionContext:
    """Caller-supplied selection preferences resolved against the backend catalog."""

    user_preferred_selection_id: str | None = None
    request_override_selection_id: str | None = None


_CURATED_OPTIONS: tuple[tuple[ModelProvider, str, str], ...] = (
    ("cohere", DEFAULT_COHERE_MODEL_NAME, "Cohere — Command A+"),
    ("google_genai", "gemini-3.6-flash", "Google — Gemini"),
)


def _format_display_label(provider: str, model_name: str) -> str:
    if provider == "cohere":
        return "Cohere — Command A+" if model_name.startswith("command-a-plus") else f"Cohere — {model_name}"
    if provider == "google_genai":
        return "Google — Gemini" if model_name.startswith("gemini") else f"Google — {model_name}"
    if provider == "ollama":
        return f"Local — Ollama ({model_name})" if model_name else "Local — Ollama"
    if provider == "stub":
        return "Stub — Deterministic"
    return f"{provider} — {model_name}"


def _resolve_provider_api_key(provider: str, settings: OrbiSettings) -> str | None:
    if provider == "cohere":
        return resolve_cohere_api_key(settings)
    if provider == "google_genai":
        return resolve_gemini_api_key(settings)
    if provider in HOSTED_KEY_REQUIRED_PROVIDERS and provider == settings.model_provider:
        if settings.model_api_key is None:
            return None
        raw = (
            settings.model_api_key.get_secret_value()
            if hasattr(settings.model_api_key, "get_secret_value")
            else str(settings.model_api_key)
        )
        return raw.strip() or None
    return None


def _is_provider_configured(provider: str, settings: OrbiSettings) -> bool:
    if provider == "stub":
        return True
    if provider == "ollama":
        return bool(settings.ollama_base_url.strip())
    return _resolve_provider_api_key(provider, settings) is not None


class ModelSelector:
    """Resolves configured/allowlisted backend model options into cached ``ModelAdapterPort`` instances."""

    def __init__(self, settings: OrbiSettings) -> None:
        self._settings = settings
        self._lock = threading.Lock()
        self._default_option, self._options_by_id = self._build_catalog(settings)
        self._adapters: dict[str, ModelAdapterPort] = {}

    @property
    def default_option(self) -> ModelOption:
        """Return the configured backend default provider/model option."""
        return self._default_option

    def list_available_options(self) -> tuple[ModelOption, ...]:
        """Return all backend-permitted, credential-ready model options."""
        return tuple(self._options_by_id.values())

    def resolve_option(self, context: ModelSelectionContext | None = None) -> ModelOption:
        """Resolve per-request override -> user preference -> default against backend catalog."""
        if context is not None:
            if context.request_override_selection_id is not None:
                return self._require_option(
                    context.request_override_selection_id, source="request_override"
                )
            if context.user_preferred_selection_id is not None:
                return self._require_option(
                    context.user_preferred_selection_id, source="user_preference"
                )
        return self._default_option

    def get_adapter(self, context: ModelSelectionContext | None = None) -> ModelAdapterPort:
        """Return cached ``ModelAdapterPort`` for the resolved backend-approved selection."""
        option = self.resolve_option(context)
        with self._lock:
            cached = self._adapters.get(option.selection_id)
            if cached is not None:
                return cached

        option_settings = self._build_settings_for_option(option)
        adapter = create_model_adapter(option_settings)

        with self._lock:
            existing = self._adapters.get(option.selection_id)
            if existing is not None:
                return existing
            self._adapters[option.selection_id] = adapter
            return adapter

    def _require_option(self, selection_id: str, *, source: str) -> ModelOption:
        cleaned = str(selection_id).strip()
        option = self._options_by_id.get(cleaned)
        if option is None:
            raise ModelSelectionError(
                f"Model selection {cleaned!r} from {source} is not enabled in the backend catalog",
            )
        return option

    def _build_settings_for_option(self, option: ModelOption) -> OrbiSettings:
        if (
            option.provider == self._settings.model_provider
            and option.model_name == self._settings.model_name
        ):
            return self._settings

        resolved_key = _resolve_provider_api_key(option.provider, self._settings)
        updates: dict[str, Any] = {
            "model_provider": option.provider,
            "model_name": option.model_name,
        }
        if option.provider == "cohere":
            updates["model_api_key"] = None
            updates["cohere_api_key"] = SecretStr(resolved_key) if resolved_key else None
        elif option.provider in HOSTED_KEY_REQUIRED_PROVIDERS:
            updates["model_api_key"] = SecretStr(resolved_key) if resolved_key else None
        else:
            updates["model_api_key"] = None
        return self._settings.model_copy(update=updates)

    def _build_catalog(
        self, settings: OrbiSettings
    ) -> tuple[ModelOption, dict[str, ModelOption]]:
        default_id = f"{settings.model_provider}:{settings.model_name}"
        default_opt = ModelOption(
            selection_id=default_id,
            provider=settings.model_provider,
            model_name=settings.model_name,
            display_label=_format_display_label(settings.model_provider, settings.model_name),
            is_default=True,
        )
        catalog: dict[str, ModelOption] = {default_id: default_opt}

        raw_allowlist = getattr(settings, "allowed_models", None)
        if raw_allowlist is not None and raw_allowlist.strip():
            for raw_entry in raw_allowlist.split(","):
                entry = raw_entry.strip()
                if not entry:
                    continue
                provider_raw, sep, model_raw = entry.partition(":")
                provider: ModelProvider = provider_raw.strip()  # type: ignore[assignment]
                model_name = model_raw.strip()
                if not sep or not model_name:
                    continue
                if not _is_provider_configured(provider, settings):
                    continue
                sel_id = f"{provider}:{model_name}"
                if sel_id not in catalog:
                    catalog[sel_id] = ModelOption(
                        selection_id=sel_id,
                        provider=provider,
                        model_name=model_name,
                        display_label=_format_display_label(provider, model_name),
                        is_default=False,
                    )
            return default_opt, catalog

        for curated_provider, curated_model, curated_label in _CURATED_OPTIONS:
            sel_id = f"{curated_provider}:{curated_model}"
            if sel_id in catalog:
                continue
            if _is_provider_configured(curated_provider, settings):
                catalog[sel_id] = ModelOption(
                    selection_id=sel_id,
                    provider=curated_provider,
                    model_name=curated_model,
                    display_label=curated_label,
                    is_default=False,
                )
        return default_opt, catalog
