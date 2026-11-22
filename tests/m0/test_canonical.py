"""Tests for Stage 1 typed normalization and Stage 2 RFC 8785 canonicalization."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import MappingProxyType
from uuid import UUID

import pytest

from orbi.security.canonical import (
    canonicalize_json,
    compute_action_idempotency_key,
    normalize_utc_timestamp,
    normalize_uuid,
    sha256_canonical_json,
    validate_json_value,
)


def test_rfc8785_key_ordering_and_whitespace_removal() -> None:
    payload_a = {"b": 2, "a": 1, "nested": {"z": True, "m": [3, 2, 1]}}
    payload_b = {"nested": {"m": [3, 2, 1], "z": True}, "a": 1, "b": 2}

    canonical_a = canonicalize_json(payload_a)
    canonical_b = canonicalize_json(payload_b)

    assert canonical_a == '{"a":1,"b":2,"nested":{"m":[3,2,1],"z":true}}'
    assert canonical_a == canonical_b
    assert sha256_canonical_json(payload_a) == sha256_canonical_json(payload_b)


def test_rfc8785_utf16_key_sort_order() -> None:
    # RFC 8785 sorts object keys by UTF-16 code units:
    # U+00E9 ('\u00e9', 0x00E9) < U+E000 ('\ue000') < U+1F600 (surrogate 0xD83D 0xDE00) < U+FFFD
    # Verify exact UTF-16 code-unit order vs UTF-8 / codepoint order:
    # '\ue000' (0xE000) sorts AFTER '\U0001f600' (lead surrogate 0xD83D).
    payload = {"\ue000": 1, "\U0001f600": 2}
    canonical = canonicalize_json(payload)
    assert canonical == '{"\U0001f600":2,"\ue000":1}'


def test_stage2_rejects_floats_by_default_and_non_finite_always() -> None:
    with pytest.raises(ValueError, match="Floating-point values are disallowed"):
        canonicalize_json({"amount": 1.25})

    assert canonicalize_json({"amount": 1.25, "zero": -0.0}, allow_floats=True) == (
        '{"amount":1.25,"zero":0}'
    )

    for bad_float in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="Non-finite float"):
            canonicalize_json({"v": bad_float}, allow_floats=True)


def test_stage2_rejects_non_json_types_and_non_str_keys() -> None:
    with pytest.raises(TypeError, match="Dictionary key must be str"):
        validate_json_value({1: "one"})

    with pytest.raises(TypeError, match="Unsupported non-JSON value"):
        validate_json_value({"items": (1, 2, 3)})

    with pytest.raises(TypeError, match="Unsupported non-JSON value"):
        validate_json_value({"ts": datetime.now(timezone.utc)})

    with pytest.raises(TypeError, match="Unsupported non-JSON value"):
        validate_json_value({"id": UUID("12345678-1234-5678-1234-567812345678")})


def test_normalize_uuid_canonicalization() -> None:
    uid = UUID("12345678-1234-5678-1234-567812345678")
    assert normalize_uuid(uid) == "12345678-1234-5678-1234-567812345678"
    assert (
        normalize_uuid("  12345678123456781234567812345678  ")
        == "12345678-1234-5678-1234-567812345678"
    )
    assert (
        normalize_uuid("12345678-1234-5678-1234-567812345678".upper())
        == "12345678-1234-5678-1234-567812345678"
    )

    with pytest.raises(ValueError):
        normalize_uuid("")
    with pytest.raises(ValueError):
        normalize_uuid("not-a-uuid")


def test_normalize_utc_timestamp_equivalent_offsets_and_fractional_precision() -> None:
    with pytest.raises(ValueError, match="naive"):
        normalize_utc_timestamp(datetime(2026, 11, 19, 12, 0, 0))

    utc_whole = datetime(2026, 11, 19, 12, 0, 0, tzinfo=timezone.utc)
    ist_whole = datetime(2026, 11, 19, 17, 30, 0, tzinfo=timezone(timedelta(hours=5, minutes=30)))
    assert normalize_utc_timestamp(utc_whole) == "2026-11-19T12:00:00Z"
    assert normalize_utc_timestamp(ist_whole) == "2026-11-19T12:00:00Z"

    utc_frac_a = datetime(2026, 11, 19, 12, 0, 0, 123456, tzinfo=timezone.utc)
    est_frac_a = datetime(
        2026, 11, 19, 7, 0, 0, 123456, tzinfo=timezone(timedelta(hours=-5))
    )
    utc_frac_b = datetime(2026, 11, 19, 12, 0, 0, 123457, tzinfo=timezone.utc)

    assert normalize_utc_timestamp(utc_frac_a) == "2026-11-19T12:00:00.123456Z"
    assert normalize_utc_timestamp(est_frac_a) == "2026-11-19T12:00:00.123456Z"
    assert normalize_utc_timestamp(utc_frac_b) == "2026-11-19T12:00:00.123457Z"
    assert normalize_utc_timestamp(utc_frac_a) != normalize_utc_timestamp(utc_whole)
    assert normalize_utc_timestamp(utc_frac_a) != normalize_utc_timestamp(utc_frac_b)


def test_compute_action_idempotency_key_determinism_and_sensitivity() -> None:
    tenant = UUID("11111111-1111-4111-8111-111111111111")
    task = UUID("22222222-2222-4222-8222-222222222222")

    key1 = compute_action_idempotency_key(
        tenant_id=tenant,
        task_id=task,
        step_id="step-1",
        tool_id="notes.add_note",
        action_args={"title": "Groceries", "tags": ["home", "urgent"]},
        attempt_index=0,
    )
    key2 = compute_action_idempotency_key(
        tenant_id=str(tenant).upper(),
        task_id="22222222222242228222222222222222",
        step_id="step-1",
        tool_id="notes.add_note",
        action_args=MappingProxyType({"tags": ["home", "urgent"], "title": "Groceries"}),
        attempt_index=0,
    )
    key_retry = compute_action_idempotency_key(
        tenant_id=tenant,
        task_id=task,
        step_id="step-1",
        tool_id="notes.add_note",
        action_args={"title": "Groceries", "tags": ["home", "urgent"]},
        attempt_index=1,
    )
    key_diff_tool = compute_action_idempotency_key(
        tenant_id=tenant,
        task_id=task,
        step_id="step-1",
        tool_id="notes.list_notes",
        action_args={"title": "Groceries", "tags": ["home", "urgent"]},
        attempt_index=0,
    )

    assert len(key1) == 64
    assert key1 == key2
    assert key1 != key_retry
    assert key1 != key_diff_tool
