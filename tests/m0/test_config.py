"""Tests for free-first Orbi configuration and DSN normalization."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from orbi.config import OrbiSettings
from orbi.logging_config import extract_secrets_from_settings


def test_default_settings_are_free_first(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in (
        "ORBI_MODEL_PROVIDER",
        "ORBI_MODEL_NAME",
        "ORBI_MODEL_API_KEY",
        "COHERE_API_KEY",
        "ORBI_COHERE_API_KEY",
        "ORBI_ENABLE_LANGSMITH_TRACING",
    ):
        monkeypatch.delenv(var, raising=False)

    settings = OrbiSettings(_env_file=None)
    assert settings.model_provider == "stub"
    assert settings.model_api_key is None
    assert settings.cohere_api_key is None
    assert settings.enable_langsmith_tracing is False


def test_ollama_provider_requires_no_api_key() -> None:
    settings = OrbiSettings(
        _env_file=None,
        model_provider="ollama",
        model_name="qwen2.5:7b",
    )
    assert settings.model_provider == "ollama"
    assert settings.ollama_base_url == "http://127.0.0.1:11434"
    assert settings.model_api_key is None


@pytest.mark.parametrize("provider", ["google_genai", "cohere", "groq", "openai", "anthropic"])
def test_hosted_providers_require_non_empty_api_key(
    provider: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    for var in ("ORBI_MODEL_API_KEY", "COHERE_API_KEY", "ORBI_COHERE_API_KEY"):
        monkeypatch.delenv(var, raising=False)

    with pytest.raises(ValidationError, match="model_api_key is required"):
        OrbiSettings(_env_file=None, model_provider=provider, model_name="test-model")

    with pytest.raises(ValidationError, match="model_api_key is required"):
        OrbiSettings(
            _env_file=None,
            model_provider=provider,
            model_name="test-model",
            model_api_key="   ",
        )

    configured = OrbiSettings(
        _env_file=None,
        model_provider=provider,
        model_name="test-model",
        model_api_key="dummy-key-value",
    )
    assert configured.model_api_key is not None
    assert "dummy-key-value" not in repr(configured)


def test_cohere_config_accepts_cohere_api_key_or_model_api_key_and_redacts_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("ORBI_MODEL_API_KEY", raising=False)
    monkeypatch.delenv("ORBI_COHERE_API_KEY", raising=False)
    monkeypatch.setenv("COHERE_API_KEY", "cohere-env-secret-12345")

    via_env = OrbiSettings(
        _env_file=None,
        model_provider="cohere",
        model_name="command-a-plus-05-2026",
    )
    assert via_env.cohere_api_key is not None
    assert via_env.cohere_api_key.get_secret_value() == "cohere-env-secret-12345"
    assert "cohere-env-secret-12345" not in repr(via_env)
    assert "cohere-env-secret-12345" in extract_secrets_from_settings(via_env)

    monkeypatch.setenv("ORBI_COHERE_API_KEY", "cohere-orbi-priority-67890")
    via_orbi_env = OrbiSettings(
        _env_file=None,
        model_provider="cohere",
        model_name="command-a-plus-05-2026",
    )
    assert via_orbi_env.cohere_api_key is not None
    assert via_orbi_env.cohere_api_key.get_secret_value() == "cohere-orbi-priority-67890"


def test_allowed_models_and_retry_config_validation() -> None:
    ok = OrbiSettings(
        _env_file=None,
        model_provider="ollama",
        model_name="qwen2.5:7b",
        allowed_models="cohere:command-a-plus-05-2026, google_genai:gemini-3.6-flash, ollama:qwen2.5:7b",
    )
    assert ok.allowed_models is not None

    with pytest.raises(ValidationError, match="allowed_models"):
        OrbiSettings(_env_file=None, allowed_models="unknown_provider:model-x")

    with pytest.raises(ValidationError, match="allowed_models"):
        OrbiSettings(_env_file=None, allowed_models="cohere")

    with pytest.raises(ValidationError, match="model_name must not be empty"):
        OrbiSettings(_env_file=None, model_name="   ")

    with pytest.raises(ValidationError, match="model_retry_max_delay_seconds"):
        OrbiSettings(
            _env_file=None,
            model_retry_base_delay_seconds=10.0,
            model_retry_max_delay_seconds=2.0,
        )


def test_pool_bounds_validation() -> None:
    with pytest.raises(ValidationError, match="db_pool_max_size"):
        OrbiSettings(_env_file=None, db_pool_min_size=5, db_pool_max_size=2)

    with pytest.raises(ValidationError, match="checkpoint_pool_max_size"):
        OrbiSettings(_env_file=None, checkpoint_pool_min_size=4, checkpoint_pool_max_size=1)


def test_database_url_normalization() -> None:
    raw = OrbiSettings(_env_file=None, database_url="postgresql://u:p@localhost:5432/orbi")
    assert raw.psycopg_database_url == "postgresql://u:p@localhost:5432/orbi"
    assert raw.sqlalchemy_database_url == "postgresql+psycopg://u:p@localhost:5432/orbi"

    sqla = OrbiSettings(
        _env_file=None,
        database_url="postgresql+psycopg://u:p@localhost:5432/orbi",
    )
    assert sqla.psycopg_database_url == "postgresql://u:p@localhost:5432/orbi"
    assert sqla.sqlalchemy_database_url == "postgresql+psycopg://u:p@localhost:5432/orbi"

    legacy = OrbiSettings(_env_file=None, database_url="postgres://u:p@localhost:5432/orbi")
    assert legacy.psycopg_database_url == "postgresql://u:p@localhost:5432/orbi"
    assert legacy.sqlalchemy_database_url == "postgresql+psycopg://u:p@localhost:5432/orbi"
