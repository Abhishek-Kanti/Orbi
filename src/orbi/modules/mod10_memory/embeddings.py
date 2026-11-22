"""MOD-10: Provider-independent EmbeddingPort, space identity, strict 1024-d validation, and adapters."""

from __future__ import annotations

import hashlib
import json
import math
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

import httpx

from orbi.config import DEFAULT_EMBEDDING_DIMENSIONS, OrbiSettings
from orbi.modules.mod10_memory.errors import (
    EmbeddingUnavailableError,
    EmbeddingValidationError,
)

_TOKEN_RE = re.compile(r"[a-z0-9]+")
_TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


@dataclass(frozen=True)
class EmbeddingSpaceIdentity:
    """Authoritative identity isolating one embedding vector space from all others.

    Vectors from distinct ``(provider, model, config_hash)`` tuples must NEVER be compared
    even when ``dimensions`` match.
    """

    provider: str
    model: str
    dimensions: int
    config_hash: str

    def __post_init__(self) -> None:
        if not self.provider or not self.provider.strip():
            raise EmbeddingValidationError("embedding provider must not be empty")
        if not self.model or not self.model.strip():
            raise EmbeddingValidationError("embedding model must not be empty")
        if self.dimensions != DEFAULT_EMBEDDING_DIMENSIONS:
            raise EmbeddingValidationError(
                f"embedding dimensions must be {DEFAULT_EMBEDDING_DIMENSIONS}, got {self.dimensions}"
            )
        if not self.config_hash or not self.config_hash.strip():
            raise EmbeddingValidationError("embedding config_hash must not be empty")


def compute_embedding_config_hash(
    *,
    provider: str,
    model: str,
    dimensions: int,
    config_version: str = "v1",
    extra_config: Mapping[str, Any] | None = None,
) -> str:
    """Compute canonical SHA-256 hex digest identifying an embedding provider/model/config space."""
    payload: dict[str, Any] = {
        "provider": provider.strip().lower(),
        "model": model.strip(),
        "dimensions": int(dimensions),
        "config_version": config_version.strip(),
    }
    if extra_config:
        payload["extra"] = {str(k): extra_config[k] for k in sorted(extra_config.keys())}
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def validate_embedding_vector(
    vector: Sequence[Any],
    *,
    expected_dim: int = DEFAULT_EMBEDDING_DIMENSIONS,
) -> list[float]:
    """Fail-closed validation ensuring exact dimensionality, finite floats, and non-zero norm."""
    if not isinstance(vector, Sequence) or isinstance(vector, (str, bytes, bytearray)):
        raise EmbeddingValidationError("Embedding vector must be a numeric sequence")
    if len(vector) != expected_dim:
        raise EmbeddingValidationError(
            f"Expected {expected_dim}-dimensional embedding vector, got {len(vector)}"
        )

    cleaned: list[float] = []
    norm_sq = 0.0
    for idx, raw in enumerate(vector):
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raise EmbeddingValidationError(
                f"Embedding element at index {idx} is not a numeric float ({type(raw).__name__})"
            )
        val = float(raw)
        if not math.isfinite(val):
            raise EmbeddingValidationError(
                f"Embedding element at index {idx} is non-finite ({val!r})"
            )
        cleaned.append(val)
        norm_sq += val * val

    if norm_sq <= 0.0 or not math.isfinite(norm_sq):
        raise EmbeddingValidationError(
            "Embedding vector has zero or non-finite L2 norm (invalid for cosine similarity)"
        )
    return cleaned


def format_pgvector_literal(
    vector: Sequence[Any],
    *,
    expected_dim: int = DEFAULT_EMBEDDING_DIMENSIONS,
) -> str:
    """Validate and format a 1024-d vector for zero-dependency parameterized psycopg3 ``%s::vector``."""
    cleaned = validate_embedding_vector(vector, expected_dim=expected_dim)
    return "[" + ",".join(f"{v:.8g}" for v in cleaned) + "]"


@runtime_checkable
class EmbeddingPort(Protocol):
    """Provider-independent embedding contract separating document and query embedding."""

    @property
    def identity(self) -> EmbeddingSpaceIdentity:
        """Exact provider/model/config identity isolating this vector space."""
        ...

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        """Embed one or more memory documents into validated 1024-d vectors."""
        ...

    def embed_query(self, text: str) -> list[float]:
        """Embed a single search query into a validated 1024-d vector."""
        ...


class StubEmbeddingAdapter:
    """Deterministic, offline 1024-d hashing embedding adapter for tests and local dev."""

    def __init__(
        self,
        *,
        model: str = "stub-hash-v1",
        dimensions: int = DEFAULT_EMBEDDING_DIMENSIONS,
        config_version: str = "v1",
    ) -> None:
        if dimensions != DEFAULT_EMBEDDING_DIMENSIONS:
            raise EmbeddingValidationError(
                f"StubEmbeddingAdapter requires {DEFAULT_EMBEDDING_DIMENSIONS} dimensions, got {dimensions}"
            )
        cfg_hash = compute_embedding_config_hash(
            provider="stub",
            model=model,
            dimensions=dimensions,
            config_version=config_version,
            extra_config={"algorithm": "signed_token_bigram_trigram_v1"},
        )
        self._identity = EmbeddingSpaceIdentity(
            provider="stub",
            model=model.strip(),
            dimensions=dimensions,
            config_hash=cfg_hash,
        )

    @property
    def identity(self) -> EmbeddingSpaceIdentity:
        return self._identity

    def _embed_one(self, text: str) -> list[float]:
        dims = self._identity.dimensions
        vec = [0.0] * dims
        normalized = " ".join(text.strip().lower().split())
        tokens = _TOKEN_RE.findall(normalized)

        features: list[tuple[str, float]] = []
        for tok in tokens:
            features.append((f"tok:{tok}", 2.0))
            if len(tok) >= 4:
                for i in range(len(tok) - 2):
                    features.append((f"tri:{tok[i : i + 3]}", 0.5))
        for i in range(len(tokens) - 1):
            features.append((f"bi:{tokens[i]}_{tokens[i + 1]}", 1.5))

        if not features:
            features.append((f"raw:{normalized or '<empty>'}", 1.0))

        seed_prefix = f"{self._identity.model}:{self._identity.config_hash[:12]}:"
        for feat, weight in features:
            digest = hashlib.blake2b((seed_prefix + feat).encode("utf-8"), digest_size=8).digest()
            raw_int = int.from_bytes(digest, "big")
            bucket = raw_int % dims
            sign = 1.0 if ((raw_int >> 16) & 1) == 0 else -1.0
            vec[bucket] += sign * weight

        norm = math.sqrt(sum(v * v for v in vec))
        if norm <= 0.0:
            vec[0] = 1.0
            norm = 1.0
        unit_vec = [v / norm for v in vec]
        return validate_embedding_vector(unit_vec, expected_dim=dims)

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        return [self._embed_one(str(t)) for t in texts]

    def embed_query(self, text: str) -> list[float]:
        return self._embed_one(str(text))


class CohereEmbeddingAdapter:
    """Cohere Embed v2 HTTP adapter enforcing distinct ``search_document`` vs ``search_query`` input types."""

    def __init__(
        self,
        *,
        api_key: str,
        model: str = "embed-english-v3.0",
        dimensions: int = DEFAULT_EMBEDDING_DIMENSIONS,
        timeout_seconds: float = 15.0,
        max_retries: int = 2,
        base_url: str = "https://api.cohere.com",
        config_version: str = "v1",
        http_client: httpx.Client | None = None,
    ) -> None:
        cleaned_key = api_key.strip()
        if not cleaned_key:
            raise EmbeddingValidationError("CohereEmbeddingAdapter requires a non-empty API key")
        if dimensions != DEFAULT_EMBEDDING_DIMENSIONS:
            raise EmbeddingValidationError(
                f"CohereEmbeddingAdapter requires {DEFAULT_EMBEDDING_DIMENSIONS} dimensions, got {dimensions}"
            )
        cleaned_model = model.strip()
        cfg_hash = compute_embedding_config_hash(
            provider="cohere",
            model=cleaned_model,
            dimensions=dimensions,
            config_version=config_version,
            extra_config={
                "api": "v2/embed",
                "embedding_type": "float",
                "asymmetric_input_types": True,
            },
        )
        self._identity = EmbeddingSpaceIdentity(
            provider="cohere",
            model=cleaned_model,
            dimensions=dimensions,
            config_hash=cfg_hash,
        )
        self._api_key = cleaned_key
        self._timeout_seconds = float(timeout_seconds)
        self._max_retries = max(0, int(max_retries))
        self._base_url = base_url.rstrip("/")
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(
            base_url=self._base_url,
            timeout=self._timeout_seconds,
        )

    @property
    def identity(self) -> EmbeddingSpaceIdentity:
        return self._identity

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _call_embed(self, texts: Sequence[str], *, input_type: str) -> list[list[float]]:
        if not texts:
            return []
        payload: dict[str, Any] = {
            "model": self._identity.model,
            "texts": [str(t) for t in texts],
            "input_type": input_type,
            "embedding_types": ["float"],
        }
        if "v4" in self._identity.model.lower():
            payload["output_dimension"] = self._identity.dimensions

        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

        last_exc: Exception | None = None
        for attempt in range(self._max_retries + 1):
            try:
                resp = self._client.post(
                    f"{self._base_url}/v2/embed",
                    headers=headers,
                    json=payload,
                    timeout=self._timeout_seconds,
                )
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc
                if attempt < self._max_retries:
                    time.sleep(min(2.0, 0.25 * (2**attempt)))
                    continue
                raise EmbeddingUnavailableError(
                    f"Cohere embed request failed ({type(exc).__name__})"
                ) from exc

            if resp.status_code in _TRANSIENT_HTTP_STATUSES:
                last_exc = RuntimeError(f"HTTP {resp.status_code}")
                if attempt < self._max_retries:
                    time.sleep(min(2.0, 0.25 * (2**attempt)))
                    continue
                raise EmbeddingUnavailableError(
                    f"Cohere embed returned transient HTTP {resp.status_code}"
                )

            if resp.status_code >= 400:
                raise EmbeddingUnavailableError(
                    f"Cohere embed rejected request with HTTP {resp.status_code}"
                )

            try:
                data = resp.json()
            except ValueError as exc:
                raise EmbeddingValidationError("Cohere embed returned non-JSON response") from exc

            embeddings_obj = data.get("embeddings")
            raw_vectors: Any = None
            if isinstance(embeddings_obj, Mapping):
                raw_vectors = embeddings_obj.get("float")
            elif isinstance(embeddings_obj, list):
                raw_vectors = embeddings_obj

            if not isinstance(raw_vectors, list) or len(raw_vectors) != len(texts):
                raise EmbeddingValidationError(
                    f"Cohere embed returned unexpected vector count "
                    f"(expected {len(texts)}, got {len(raw_vectors) if isinstance(raw_vectors, list) else type(raw_vectors).__name__})"
                )
            return [
                validate_embedding_vector(vec, expected_dim=self._identity.dimensions)
                for vec in raw_vectors
            ]

        raise EmbeddingUnavailableError(f"Cohere embed failed: {type(last_exc).__name__}")

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        return self._call_embed(texts, input_type="search_document")

    def embed_query(self, text: str) -> list[float]:
        return self._call_embed([text], input_type="search_query")[0]


class OllamaEmbeddingAdapter:
    """Local Ollama ``/api/embed`` HTTP adapter with strict 1024-d validation."""

    def __init__(
        self,
        *,
        base_url: str = "http://127.0.0.1:11434",
        model: str = "mxbai-embed-large",
        dimensions: int = DEFAULT_EMBEDDING_DIMENSIONS,
        timeout_seconds: float = 15.0,
        max_retries: int = 2,
        config_version: str = "v1",
        http_client: httpx.Client | None = None,
    ) -> None:
        if dimensions != DEFAULT_EMBEDDING_DIMENSIONS:
            raise EmbeddingValidationError(
                f"OllamaEmbeddingAdapter requires {DEFAULT_EMBEDDING_DIMENSIONS} dimensions, got {dimensions}"
            )
        cleaned_model = model.strip()
        cfg_hash = compute_embedding_config_hash(
            provider="ollama",
            model=cleaned_model,
            dimensions=dimensions,
            config_version=config_version,
            extra_config={"api": "/api/embed"},
        )
        self._identity = EmbeddingSpaceIdentity(
            provider="ollama",
            model=cleaned_model,
            dimensions=dimensions,
            config_hash=cfg_hash,
        )
        self._base_url = base_url.rstrip("/")
        self._timeout_seconds = float(timeout_seconds)
        self._max_retries = max(0, int(max_retries))
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(
            base_url=self._base_url,
            timeout=self._timeout_seconds,
        )

    @property
    def identity(self) -> EmbeddingSpaceIdentity:
        return self._identity

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _call_embed(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        payload = {
            "model": self._identity.model,
            "input": [str(t) for t in texts],
        }
        last_exc: Exception | None = None
        for attempt in range(self._max_retries + 1):
            try:
                resp = self._client.post(
                    f"{self._base_url}/api/embed",
                    json=payload,
                    timeout=self._timeout_seconds,
                )
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc
                if attempt < self._max_retries:
                    time.sleep(min(2.0, 0.25 * (2**attempt)))
                    continue
                raise EmbeddingUnavailableError(
                    f"Ollama embed request failed ({type(exc).__name__})"
                ) from exc

            if resp.status_code in _TRANSIENT_HTTP_STATUSES:
                last_exc = RuntimeError(f"HTTP {resp.status_code}")
                if attempt < self._max_retries:
                    time.sleep(min(2.0, 0.25 * (2**attempt)))
                    continue
                raise EmbeddingUnavailableError(
                    f"Ollama embed returned transient HTTP {resp.status_code}"
                )

            if resp.status_code >= 400:
                raise EmbeddingUnavailableError(
                    f"Ollama embed rejected request with HTTP {resp.status_code}"
                )

            try:
                data = resp.json()
            except ValueError as exc:
                raise EmbeddingValidationError("Ollama embed returned non-JSON response") from exc

            raw_vectors = data.get("embeddings")
            if not isinstance(raw_vectors, list) or len(raw_vectors) != len(texts):
                raise EmbeddingValidationError(
                    f"Ollama embed returned unexpected vector count "
                    f"(expected {len(texts)}, got {len(raw_vectors) if isinstance(raw_vectors, list) else type(raw_vectors).__name__})"
                )
            return [
                validate_embedding_vector(vec, expected_dim=self._identity.dimensions)
                for vec in raw_vectors
            ]

        raise EmbeddingUnavailableError(f"Ollama embed failed: {type(last_exc).__name__}")

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        return self._call_embed(texts)

    def embed_query(self, text: str) -> list[float]:
        return self._call_embed([text])[0]


def build_embedding_adapter(settings: OrbiSettings) -> EmbeddingPort:
    """Instantiate the configured provider-independent ``EmbeddingPort`` adapter."""
    provider = settings.embedding_provider
    if provider == "stub":
        return StubEmbeddingAdapter(
            model=settings.embedding_model,
            dimensions=settings.embedding_dimensions,
            config_version=settings.embedding_config_version,
        )
    if provider == "cohere":
        dedicated = (
            settings.cohere_api_key.get_secret_value().strip()
            if settings.cohere_api_key is not None
            else ""
        )
        generic = (
            settings.model_api_key.get_secret_value().strip()
            if settings.model_api_key is not None
            else ""
        )
        api_key = dedicated or generic
        if not api_key:
            raise EmbeddingValidationError(
                "Cohere API key is required when embedding_provider='cohere'"
            )
        return CohereEmbeddingAdapter(
            api_key=api_key,
            model=settings.embedding_model,
            dimensions=settings.embedding_dimensions,
            timeout_seconds=settings.embedding_timeout_seconds,
            max_retries=settings.embedding_max_retries,
            config_version=settings.embedding_config_version,
        )
    if provider == "ollama":
        return OllamaEmbeddingAdapter(
            base_url=settings.ollama_base_url,
            model=settings.embedding_model,
            dimensions=settings.embedding_dimensions,
            timeout_seconds=settings.embedding_timeout_seconds,
            max_retries=settings.embedding_max_retries,
            config_version=settings.embedding_config_version,
        )
    raise EmbeddingValidationError(f"Unsupported embedding_provider: {provider!r}")
