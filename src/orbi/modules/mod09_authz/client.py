"""Synchronous HTTP client for OpenFGA with strict validation and fail-closed errors."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import httpx

_USER_REF_RE = re.compile(
    r"^[a-z][a-z0-9_]*:[A-Za-z0-9._-]+(?:#[a-z][a-z0-9_]*)?$"
)
_RELATION_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_OBJECT_REF_RE = re.compile(r"^[a-z][a-z0-9_]*:[A-Za-z0-9._-]+$")
_BATCH_CHECK_CHUNK_SIZE = 50
_DEFAULT_READ_MAX_PAGES = 500


class OpenFGAError(RuntimeError):
    """Base error for OpenFGA client operations."""


class OpenFGAUnavailableError(OpenFGAError):
    """Raised when OpenFGA is unreachable, times out, returns 5xx, or produces invalid responses."""


class OpenFGAClientError(OpenFGAError):
    """Raised when OpenFGA rejects an invalid 4xx request (bad tuple/model/store)."""


@dataclass(frozen=True)
class TupleKey:
    """Validated OpenFGA relationship tuple ``(user, relation, object)``."""

    user: str
    relation: str
    object: str

    def __post_init__(self) -> None:
        if not isinstance(self.user, str) or not _USER_REF_RE.match(self.user):
            raise ValueError(f"Invalid OpenFGA user reference: {self.user!r}")
        if not isinstance(self.relation, str) or not _RELATION_RE.match(self.relation):
            raise ValueError(f"Invalid OpenFGA relation name: {self.relation!r}")
        if not isinstance(self.object, str) or not _OBJECT_REF_RE.match(self.object):
            raise ValueError(f"Invalid OpenFGA object reference: {self.object!r}")

    def to_api_dict(self) -> dict[str, str]:
        """Serialize into the JSON structure expected by OpenFGA APIs."""
        return {
            "user": self.user,
            "relation": self.relation,
            "object": self.object,
        }


class OpenFGAClient:
    """Thin fail-closed HTTP client over OpenFGA's REST API."""

    def __init__(
        self,
        base_url: str,
        *,
        timeout_seconds: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be > 0")
        self._base_url = base_url.rstrip("/")
        self._client = httpx.Client(
            base_url=self._base_url,
            timeout=timeout_seconds,
            transport=transport,
        )

    def close(self) -> None:
        """Close the underlying HTTP connection pool."""
        self._client.close()

    def __enter__(self) -> OpenFGAClient:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        timeout_seconds: float | None = None,
    ) -> dict[str, Any]:
        if timeout_seconds is not None and timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be > 0")
        try:
            if timeout_seconds is not None:
                response = self._client.request(
                    method,
                    path,
                    json=json_body,
                    timeout=timeout_seconds,
                )
            else:
                response = self._client.request(method, path, json=json_body)
        except httpx.RequestError as exc:
            raise OpenFGAUnavailableError(
                f"OpenFGA request {method} {path} failed: {exc}"
            ) from exc

        if response.status_code >= 500:
            raise OpenFGAUnavailableError(
                f"OpenFGA server error {response.status_code} on {method} {path}: {response.text}"
            )
        if response.status_code >= 400:
            raise OpenFGAClientError(
                f"OpenFGA client error {response.status_code} on {method} {path}: {response.text}"
            )

        try:
            payload = response.json()
        except ValueError as exc:
            raise OpenFGAUnavailableError(
                f"OpenFGA returned invalid JSON on {method} {path}"
            ) from exc

        if not isinstance(payload, dict):
            raise OpenFGAUnavailableError(
                f"OpenFGA returned unexpected payload type on {method} {path}"
            )
        return payload

    def healthz(self) -> dict[str, Any]:
        """Query OpenFGA `/healthz` endpoint."""
        return self._request("GET", "/healthz")

    def list_stores(self) -> list[dict[str, Any]]:
        """List all OpenFGA stores across continuation pages."""
        stores: list[dict[str, Any]] = []
        continuation_token = ""
        while True:
            path = "/stores"
            if continuation_token:
                path = f"/stores?continuation_token={continuation_token}"
            payload = self._request("GET", path)
            batch = payload.get("stores", [])
            if isinstance(batch, list):
                stores.extend(batch)
            continuation_token = payload.get("continuation_token") or ""
            if not continuation_token:
                break
        return stores

    def create_store(self, name: str) -> dict[str, Any]:
        """Create a named OpenFGA store."""
        cleaned = name.strip()
        if not cleaned:
            raise ValueError("Store name must not be empty")
        return self._request("POST", "/stores", json_body={"name": cleaned})

    def write_authorization_model(
        self,
        store_id: str,
        model: dict[str, Any],
    ) -> str:
        """Upload an authorization model JSON document and return its ``authorization_model_id``."""
        payload = self._request(
            "POST",
            f"/stores/{store_id}/authorization-models",
            json_body=model,
        )
        model_id = payload.get("authorization_model_id")
        if not isinstance(model_id, str) or not model_id:
            raise OpenFGAUnavailableError(
                "OpenFGA write_authorization_model response missing authorization_model_id"
            )
        return model_id

    def list_authorization_models(self, store_id: str) -> list[dict[str, Any]]:
        """Return authorization models registered inside ``store_id``."""
        payload = self._request("GET", f"/stores/{store_id}/authorization-models")
        models = payload.get("authorization_models", [])
        return list(models) if isinstance(models, list) else []

    def write_tuples(
        self,
        store_id: str,
        *,
        writes: Sequence[TupleKey] = (),
        deletes: Sequence[TupleKey] = (),
        authorization_model_id: str | None = None,
        timeout_seconds: float | None = None,
    ) -> None:
        """Write and/or delete relationship tuples in a single OpenFGA `/write` call."""
        if not writes and not deletes:
            return
        body: dict[str, Any] = {}
        if writes:
            body["writes"] = {"tuple_keys": [t.to_api_dict() for t in writes]}
        if deletes:
            body["deletes"] = {"tuple_keys": [t.to_api_dict() for t in deletes]}
        if authorization_model_id:
            body["authorization_model_id"] = authorization_model_id
        self._request(
            "POST",
            f"/stores/{store_id}/write",
            json_body=body,
            timeout_seconds=timeout_seconds,
        )

    def delete_tuples(
        self,
        store_id: str,
        *,
        deletes: Sequence[TupleKey],
        authorization_model_id: str | None = None,
        timeout_seconds: float | None = None,
    ) -> None:
        """Delete relationship tuples in a single OpenFGA `/write` call."""
        self.write_tuples(
            store_id,
            deletes=deletes,
            authorization_model_id=authorization_model_id,
            timeout_seconds=timeout_seconds,
        )

    def read_tuples(
        self,
        store_id: str,
        *,
        user: str | None = None,
        relation: str | None = None,
        object: str | None = None,
        page_size: int | None = None,
        max_pages: int = _DEFAULT_READ_MAX_PAGES,
        timeout_seconds: float | None = None,
    ) -> list[TupleKey]:
        """Exhaustively read all matching tuples from ``store_id``, failing closed on pagination errors."""
        if max_pages < 1:
            raise ValueError("max_pages must be >= 1")
        if page_size is not None and page_size < 1:
            raise ValueError("page_size must be >= 1")

        tuple_filter: dict[str, str] = {}
        if user is not None:
            tuple_filter["user"] = user
        if relation is not None:
            tuple_filter["relation"] = relation
        if object is not None:
            tuple_filter["object"] = object

        parsed: list[TupleKey] = []
        seen_tokens: set[str] = set()
        continuation_token = ""
        pages_read = 0

        while True:
            pages_read += 1
            if pages_read > max_pages:
                raise OpenFGAUnavailableError(
                    f"OpenFGA /read exceeded max_pages={max_pages} for store {store_id}"
                )

            body: dict[str, Any] = {}
            if tuple_filter:
                body["tuple_key"] = tuple_filter
            if page_size is not None:
                body["page_size"] = page_size
            if continuation_token:
                body["continuation_token"] = continuation_token

            payload = self._request(
                "POST",
                f"/stores/{store_id}/read",
                json_body=body,
                timeout_seconds=timeout_seconds,
            )

            tuples = payload.get("tuples")
            if not isinstance(tuples, list):
                raise OpenFGAUnavailableError(
                    f"OpenFGA /read response missing list 'tuples': {payload!r}"
                )
            for entry in tuples:
                if not isinstance(entry, dict):
                    raise OpenFGAUnavailableError(
                        f"OpenFGA /read returned malformed tuple entry: {entry!r}"
                    )
                key = entry.get("key")
                if not isinstance(key, dict):
                    raise OpenFGAUnavailableError(
                        f"OpenFGA /read tuple entry missing 'key' map: {entry!r}"
                    )
                try:
                    parsed.append(
                        TupleKey(
                            user=key["user"],
                            relation=key["relation"],
                            object=key["object"],
                        )
                    )
                except (KeyError, TypeError, ValueError) as exc:
                    raise OpenFGAUnavailableError(
                        f"OpenFGA /read returned malformed tuple key: {key!r}"
                    ) from exc

            raw_next_token = payload.get("continuation_token", "")
            if raw_next_token is None:
                next_token = ""
            elif isinstance(raw_next_token, str):
                next_token = raw_next_token
            else:
                raise OpenFGAUnavailableError(
                    f"OpenFGA /read returned non-string continuation_token: {raw_next_token!r}"
                )

            if not next_token:
                break
            if next_token == continuation_token or next_token in seen_tokens:
                raise OpenFGAUnavailableError(
                    f"OpenFGA /read returned duplicate or cycling continuation_token={next_token!r}"
                )
            seen_tokens.add(next_token)
            continuation_token = next_token

        return parsed

    def check(
        self,
        store_id: str,
        tuple_key: TupleKey,
        *,
        authorization_model_id: str | None = None,
    ) -> bool:
        """Execute a single OpenFGA `/check` and return exact boolean ``allowed``."""
        body: dict[str, Any] = {"tuple_key": tuple_key.to_api_dict()}
        if authorization_model_id:
            body["authorization_model_id"] = authorization_model_id
        payload = self._request("POST", f"/stores/{store_id}/check", json_body=body)
        allowed = payload.get("allowed")
        if not isinstance(allowed, bool):
            raise OpenFGAUnavailableError(
                f"OpenFGA /check response missing boolean 'allowed': {payload!r}"
            )
        return allowed

    def batch_check(
        self,
        store_id: str,
        checks: Sequence[TupleKey],
        *,
        authorization_model_id: str | None = None,
    ) -> list[bool]:
        """Execute ``/batch-check`` in bounded chunks and fail closed on any partial error."""
        if not checks:
            return []

        results: list[bool] = []
        for start in range(0, len(checks), _BATCH_CHECK_CHUNK_SIZE):
            chunk = checks[start : start + _BATCH_CHECK_CHUNK_SIZE]
            payload_checks = [
                {
                    "tuple_key": tuple_key.to_api_dict(),
                    "correlation_id": f"c{idx}",
                }
                for idx, tuple_key in enumerate(chunk)
            ]
            body: dict[str, Any] = {"checks": payload_checks}
            if authorization_model_id:
                body["authorization_model_id"] = authorization_model_id

            payload = self._request("POST", f"/stores/{store_id}/batch-check", json_body=body)
            result_map = payload.get("result")
            if not isinstance(result_map, dict):
                raise OpenFGAUnavailableError(
                    f"OpenFGA /batch-check response missing 'result' map: {payload!r}"
                )

            for idx in range(len(chunk)):
                cid = f"c{idx}"
                item = result_map.get(cid)
                if not isinstance(item, dict):
                    raise OpenFGAUnavailableError(
                        f"OpenFGA /batch-check missing result for correlation_id={cid}"
                    )
                if item.get("error"):
                    raise OpenFGAUnavailableError(
                        f"OpenFGA /batch-check item error for {cid}: {item['error']!r}"
                    )
                allowed = item.get("allowed")
                if not isinstance(allowed, bool):
                    raise OpenFGAUnavailableError(
                        f"OpenFGA /batch-check item {cid} missing boolean 'allowed': {item!r}"
                    )
                results.append(allowed)

        return results

    def list_objects(
        self,
        store_id: str,
        *,
        object_type: str,
        relation: str,
        user: str,
        authorization_model_id: str | None = None,
    ) -> list[str]:
        """Query OpenFGA `/list-objects` for objects of ``object_type`` reachable by ``user``."""
        body: dict[str, Any] = {
            "type": object_type,
            "relation": relation,
            "user": user,
        }
        if authorization_model_id:
            body["authorization_model_id"] = authorization_model_id
        payload = self._request("POST", f"/stores/{store_id}/list-objects", json_body=body)
        objects = payload.get("objects", [])
        if not isinstance(objects, list):
            raise OpenFGAUnavailableError(
                f"OpenFGA /list-objects response missing list 'objects': {payload!r}"
            )
        return [str(obj) for obj in objects]
