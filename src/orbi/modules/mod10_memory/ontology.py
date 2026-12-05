"""MOD-10: Small, versioned, extensible, strictly opt-in core ontology helpers (ADR-014).

Phase 1 Scope (Decision 2 — Option 2A):
- Pure opt-in helpers only; NOT wired into ``extraction.py``, ``write_unit_facts()``, or existing
  persistence paths in Phase 1.
- Never mutates ``entity_id``, ``canonical_key``, or historical assertion semantics.
- Applies only explicit tested synonym mappings and passes unknown entity types / predicates
  through cleanly while preserving original raw values and ``ONTOLOGY_VERSION``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

ONTOLOGY_VERSION: str = "1.0.0"

_SLUG_SEP_RE = re.compile(r"[\s\-]+")
_NON_SNAKE_RE = re.compile(r"[^a-z0-9_]+")
_MULTI_UNDERSCORE_RE = re.compile(r"_+")


class CanonicalEntityType(StrEnum):
    """Small extensible core entity-type vocabulary for Orbi's Brain."""

    PERSON = "person"
    ORGANIZATION = "organization"
    PLACE = "place"
    PROJECT = "project"
    TOPIC = "topic"
    PREFERENCE = "preference"
    ASSET = "asset"
    EVENT = "event"
    DECISION = "decision"
    COMMITMENT = "commitment"
    ARTIFACT = "artifact"


CANONICAL_ENTITY_TYPES: frozenset[str] = frozenset(et.value for et in CanonicalEntityType)

ENTITY_TYPE_SYNONYMS: Mapping[str, str] = {
    "org": CanonicalEntityType.ORGANIZATION.value,
    "company": CanonicalEntityType.ORGANIZATION.value,
    "employer": CanonicalEntityType.ORGANIZATION.value,
    "location": CanonicalEntityType.PLACE.value,
    "city": CanonicalEntityType.PLACE.value,
    "meeting": CanonicalEntityType.EVENT.value,
    "document": CanonicalEntityType.ARTIFACT.value,
    "doc": CanonicalEntityType.ARTIFACT.value,
    "email": CanonicalEntityType.ARTIFACT.value,
}

CANONICAL_PREDICATES: frozenset[str] = frozenset(
    {
        "works_at",
        "lives_in",
        "member_of",
        "attended",
        "decided_in",
        "affects",
        "supersedes_decision",
        "authored",
        "references",
        "assigned_to",
        "depends_on",
        "prefers",
        "related_to",
        "parent_of",
        "spouse_of",
        "owns",
        "located_in",
    }
)

PREDICATE_SYNONYMS: Mapping[str, str] = {
    "works_for": "works_at",
    "employed_at": "works_at",
    "employed_by": "works_at",
    "resides_in": "lives_in",
    "lives_at": "lives_in",
    "made_decision": "decided_in",
    "decided_on": "decided_in",
    "participated_in": "attended",
    "joined_event": "attended",
    "belongs_to": "member_of",
    "created_by": "authored",
    "wrote": "authored",
}


@dataclass(frozen=True)
class NormalizedEntityType:
    """Non-destructive normalization result for a raw entity type."""

    canonical: str
    raw_original: str
    was_normalized: bool
    is_canonical_core: bool
    ontology_version: str = ONTOLOGY_VERSION


@dataclass(frozen=True)
class NormalizedPredicate:
    """Non-destructive normalization result for a raw relationship predicate."""

    canonical: str
    raw_original: str
    was_normalized: bool
    is_canonical_core: bool
    ontology_version: str = ONTOLOGY_VERSION


def _to_snake_slug(raw: str) -> str:
    cleaned = raw.strip().lower()
    cleaned = _SLUG_SEP_RE.sub("_", cleaned)
    cleaned = _NON_SNAKE_RE.sub("_", cleaned)
    cleaned = _MULTI_UNDERSCORE_RE.sub("_", cleaned).strip("_")
    return cleaned


def normalize_entity_type(raw_type: str) -> NormalizedEntityType:
    """Normalize an entity type via explicit tested synonyms; unknown types pass through verbatim."""
    if not isinstance(raw_type, str) or not raw_type.strip():
        raise ValueError("entity_type must be a non-empty string")
    raw_clean = raw_type.strip()
    slug = _to_snake_slug(raw_clean)
    if not slug:
        raise ValueError("entity_type must contain at least one alphanumeric character")

    if slug in CANONICAL_ENTITY_TYPES:
        return NormalizedEntityType(
            canonical=slug,
            raw_original=raw_clean,
            was_normalized=(slug != raw_clean),
            is_canonical_core=True,
            ontology_version=ONTOLOGY_VERSION,
        )

    mapped = ENTITY_TYPE_SYNONYMS.get(slug)
    if mapped is not None:
        return NormalizedEntityType(
            canonical=mapped,
            raw_original=raw_clean,
            was_normalized=True,
            is_canonical_core=True,
            ontology_version=ONTOLOGY_VERSION,
        )

    # Unknown extension entity types pass through cleanly without error.
    return NormalizedEntityType(
        canonical=raw_clean,
        raw_original=raw_clean,
        was_normalized=False,
        is_canonical_core=False,
        ontology_version=ONTOLOGY_VERSION,
    )


def normalize_predicate(raw_predicate: str) -> NormalizedPredicate:
    """Normalize a predicate via explicit tested synonyms; unknown predicates pass through verbatim."""
    if not isinstance(raw_predicate, str) or not raw_predicate.strip():
        raise ValueError("predicate must be a non-empty string")
    raw_clean = raw_predicate.strip()
    slug = _to_snake_slug(raw_clean)
    if not slug:
        raise ValueError("predicate must contain at least one alphanumeric character")

    if slug in CANONICAL_PREDICATES:
        return NormalizedPredicate(
            canonical=slug,
            raw_original=raw_clean,
            was_normalized=(slug != raw_clean),
            is_canonical_core=True,
            ontology_version=ONTOLOGY_VERSION,
        )

    mapped = PREDICATE_SYNONYMS.get(slug)
    if mapped is not None:
        return NormalizedPredicate(
            canonical=mapped,
            raw_original=raw_clean,
            was_normalized=True,
            is_canonical_core=True,
            ontology_version=ONTOLOGY_VERSION,
        )

    # Unknown extension predicates pass through cleanly without error.
    return NormalizedPredicate(
        canonical=raw_clean,
        raw_original=raw_clean,
        was_normalized=False,
        is_canonical_core=False,
        ontology_version=ONTOLOGY_VERSION,
    )


def attach_ontology_provenance(
    attributes: Mapping[str, Any],
    *,
    field_name: str,
    raw_original: str,
    canonical: str,
    ontology_version: str = ONTOLOGY_VERSION,
) -> dict[str, Any]:
    """Return a copy of ``attributes`` recording non-destructive ontology normalization provenance."""
    if not field_name or not field_name.strip():
        raise ValueError("field_name must be non-empty")
    out = dict(attributes)
    if raw_original != canonical:
        out[f"_raw_{field_name.strip()}"] = raw_original
        out["_ontology_version"] = ontology_version
    return out
