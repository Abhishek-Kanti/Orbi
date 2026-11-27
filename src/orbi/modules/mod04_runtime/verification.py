"""MOD-04: Deterministic postcondition assertion and path evaluator for Verification Loop V1.2."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from orbi.modules.mod07_tool_registry import PostconditionAssertion, ToolVerificationSpec

_HEX_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")


class VerificationArgumentMappingError(ValueError):
    """Raised when ``probe_arg_mapping`` cannot resolve a required source path."""


@dataclass(frozen=True)
class AssertionEvaluationResult:
    """Deterministic outcome of evaluating ``ToolVerificationSpec.assertions``."""

    passed: bool
    expected_summary: dict[str, Any]
    observed_summary: dict[str, Any]
    mismatch_reason: str | None = None


def resolve_field_path(payload: Any, path: str) -> tuple[bool, Any, bool]:
    """Resolve a dotted field path (supporting ``[*]`` list projection) against ``payload``.

    Returns ``(found, value, is_wildcard)``.
    """
    cleaned = path.strip()
    if not cleaned:
        return False, None, False
    segments = [seg.strip() for seg in cleaned.split(".") if seg.strip()]
    if not segments:
        return False, None, False
    return _traverse_segments(payload, segments)


def _traverse_segments(current: Any, segments: list[str]) -> tuple[bool, Any, bool]:
    if not segments:
        return True, current, False

    head = segments[0]
    tail = segments[1:]

    if head.endswith("[*]"):
        field_name = head[:-3].strip()
        target_seq: Any = current
        if field_name:
            if not isinstance(current, Mapping) or field_name not in current:
                return False, None, True
            target_seq = current[field_name]
        if not isinstance(target_seq, (list, tuple)):
            return False, None, True
        projected: list[Any] = []
        for item in target_seq:
            if not tail:
                projected.append(item)
            else:
                found, sub_val, sub_wild = _traverse_segments(item, tail)
                if found:
                    if sub_wild and isinstance(sub_val, list):
                        projected.extend(sub_val)
                    else:
                        projected.append(sub_val)
        return True, projected, True

    if isinstance(current, Mapping):
        if head not in current:
            return False, None, False
        return _traverse_segments(current[head], tail)

    if isinstance(current, (list, tuple)) and head.isdigit():
        idx = int(head)
        if idx < 0 or idx >= len(current):
            return False, None, False
        return _traverse_segments(current[idx], tail)

    return False, None, False


def build_probe_arguments(
    spec: ToolVerificationSpec,
    *,
    action_args: Mapping[str, Any],
    action_output: Mapping[str, Any],
) -> dict[str, Any]:
    """Deterministically construct ``READ_BACK_PROBE`` input arguments from ``probe_arg_mapping``."""
    probe_args: dict[str, Any] = {}
    for probe_param, source_expr in spec.probe_arg_mapping.items():
        expr = source_expr.strip()
        if expr.startswith("action_args."):
            rel_path = expr.removeprefix("action_args.").strip()
            found, val, _ = resolve_field_path(action_args, rel_path)
        elif expr.startswith("action_output."):
            rel_path = expr.removeprefix("action_output.").strip()
            found, val, _ = resolve_field_path(action_output, rel_path)
        else:
            raise VerificationArgumentMappingError(
                f"Unsupported probe_arg_mapping source expression {source_expr!r}"
            )
        if not found or val is None:
            raise VerificationArgumentMappingError(
                f"Could not resolve probe argument {probe_param!r} from {source_expr!r}"
            )
        probe_args[probe_param] = val
    return probe_args


def _resolve_expected_value(
    assertion: PostconditionAssertion,
    *,
    action_args: Mapping[str, Any],
    action_output: Mapping[str, Any],
) -> tuple[bool, Any]:
    if assertion.expected_from is None:
        return True, None
    if assertion.expected_from == "literal":
        return True, assertion.expected_path_or_value
    path_str = str(assertion.expected_path_or_value or "").strip()
    if assertion.expected_from == "action_args":
        found, val, _ = resolve_field_path(action_args, path_str)
        return found, val
    if assertion.expected_from == "action_output":
        found, val, _ = resolve_field_path(action_output, path_str)
        return found, val
    return False, None


def _sha256_hex(value: Any) -> str:
    if isinstance(value, bytes):
        return hashlib.sha256(value).hexdigest()
    text = value if isinstance(value, str) else str(value)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def evaluate_postcondition_assertions(
    assertions: Sequence[PostconditionAssertion],
    *,
    action_args: Mapping[str, Any],
    action_output: Mapping[str, Any],
    target_payload: Mapping[str, Any],
) -> AssertionEvaluationResult:
    """Evaluate all configured deterministic ``PostconditionAssertion`` rules in order."""
    expected_summary: dict[str, Any] = {}
    observed_summary: dict[str, Any] = {}

    for idx, assertion in enumerate(assertions):
        label = f"{idx}:{assertion.kind}:{assertion.probe_field}"
        found, observed_val, is_wildcard = resolve_field_path(
            target_payload, assertion.probe_field
        )
        observed_summary[assertion.probe_field] = observed_val if found else "<MISSING>"

        exp_found, expected_val = _resolve_expected_value(
            assertion,
            action_args=action_args,
            action_output=action_output,
        )
        if assertion.expected_from is not None:
            expected_summary[label] = expected_val if exp_found else "<MISSING_EXPECTED>"
        else:
            expected_summary[label] = assertion.kind

        if assertion.kind == "exists":
            passed = found and (
                len(observed_val) > 0
                if is_wildcard and isinstance(observed_val, list)
                else observed_val is not None
            )
            if not passed:
                return AssertionEvaluationResult(
                    passed=False,
                    expected_summary=expected_summary,
                    observed_summary=observed_summary,
                    mismatch_reason=(
                        f"Postcondition 'exists' failed: field {assertion.probe_field!r} "
                        "was missing or empty in verification observation"
                    ),
                )

        elif assertion.kind == "non_empty":
            if not found or observed_val is None:
                passed = False
            elif isinstance(observed_val, str):
                passed = bool(observed_val.strip())
            elif isinstance(observed_val, (list, tuple, dict, set, frozenset)):
                passed = len(observed_val) > 0
            else:
                passed = True
            if not passed:
                return AssertionEvaluationResult(
                    passed=False,
                    expected_summary=expected_summary,
                    observed_summary=observed_summary,
                    mismatch_reason=(
                        f"Postcondition 'non_empty' failed: field {assertion.probe_field!r} "
                        "was missing or empty"
                    ),
                )

        elif assertion.kind == "provider_ref_present":
            passed = (
                found
                and isinstance(observed_val, str)
                and bool(observed_val.strip())
            )
            if not passed:
                return AssertionEvaluationResult(
                    passed=False,
                    expected_summary=expected_summary,
                    observed_summary=observed_summary,
                    mismatch_reason=(
                        f"Postcondition 'provider_ref_present' failed: "
                        f"{assertion.probe_field!r} was missing or blank"
                    ),
                )

        elif assertion.kind == "equals":
            if not exp_found:
                return AssertionEvaluationResult(
                    passed=False,
                    expected_summary=expected_summary,
                    observed_summary=observed_summary,
                    mismatch_reason=(
                        f"Postcondition 'equals' failed: expected source "
                        f"{assertion.expected_from}.{assertion.expected_path_or_value} was missing"
                    ),
                )
            if not found or observed_val != expected_val:
                return AssertionEvaluationResult(
                    passed=False,
                    expected_summary=expected_summary,
                    observed_summary=observed_summary,
                    mismatch_reason=(
                        f"Postcondition 'equals' failed on {assertion.probe_field!r}: "
                        f"expected {expected_val!r}, observed {observed_val!r}"
                    ),
                )

        elif assertion.kind == "contains":
            if not exp_found:
                return AssertionEvaluationResult(
                    passed=False,
                    expected_summary=expected_summary,
                    observed_summary=observed_summary,
                    mismatch_reason=(
                        f"Postcondition 'contains' failed: expected source "
                        f"{assertion.expected_from}.{assertion.expected_path_or_value} was missing"
                    ),
                )
            if not found or observed_val is None:
                passed = False
            elif isinstance(observed_val, (list, tuple, set, frozenset)):
                passed = expected_val in observed_val
            elif isinstance(observed_val, str) and isinstance(expected_val, str):
                passed = expected_val in observed_val
            elif isinstance(observed_val, Mapping) and isinstance(expected_val, str):
                passed = expected_val in observed_val
            else:
                passed = False
            if not passed:
                return AssertionEvaluationResult(
                    passed=False,
                    expected_summary=expected_summary,
                    observed_summary=observed_summary,
                    mismatch_reason=(
                        f"Postcondition 'contains' failed on {assertion.probe_field!r}: "
                        f"expected {expected_val!r} not found in observed {observed_val!r}"
                    ),
                )

        elif assertion.kind == "sha256_matches":
            if not exp_found or not found or observed_val is None:
                return AssertionEvaluationResult(
                    passed=False,
                    expected_summary=expected_summary,
                    observed_summary=observed_summary,
                    mismatch_reason=(
                        f"Postcondition 'sha256_matches' failed: field {assertion.probe_field!r} "
                        "or expected value was missing"
                    ),
                )
            expected_digest = (
                expected_val.lower()
                if isinstance(expected_val, str) and _HEX_SHA256_RE.match(expected_val)
                else _sha256_hex(expected_val)
            )
            observed_digest = (
                observed_val.lower()
                if isinstance(observed_val, str) and _HEX_SHA256_RE.match(observed_val)
                else _sha256_hex(observed_val)
            )
            if observed_digest != expected_digest:
                return AssertionEvaluationResult(
                    passed=False,
                    expected_summary=expected_summary,
                    observed_summary=observed_summary,
                    mismatch_reason=(
                        f"Postcondition 'sha256_matches' failed on {assertion.probe_field!r}: "
                        f"expected sha256 {expected_digest}, observed {observed_digest}"
                    ),
                )

    return AssertionEvaluationResult(
        passed=True,
        expected_summary=expected_summary,
        observed_summary=observed_summary,
        mismatch_reason=None,
    )
