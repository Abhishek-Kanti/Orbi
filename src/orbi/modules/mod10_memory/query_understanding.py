"""MOD-10: Stage-1 Tier-1 Deterministic Query Understanding (zero LLM calls, selective branch activation)."""

from __future__ import annotations

import calendar
import re
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone

from orbi.modules.mod10_memory.branches import extract_identifier_tokens
from orbi.modules.mod10_memory.models import (
    QueryIntent,
    QueryPlan,
    TemporalConstraint,
    TemporalQueryMode,
)

_STOP_WORDS: frozenset[str] = frozenset(
    {
        "a",
        "about",
        "all",
        "am",
        "an",
        "and",
        "any",
        "are",
        "as",
        "at",
        "be",
        "been",
        "between",
        "by",
        "can",
        "did",
        "do",
        "does",
        "during",
        "everything",
        "find",
        "for",
        "from",
        "get",
        "had",
        "has",
        "have",
        "her",
        "his",
        "how",
        "i",
        "in",
        "is",
        "it",
        "its",
        "kind",
        "me",
        "my",
        "of",
        "on",
        "or",
        "our",
        "please",
        "show",
        "tell",
        "that",
        "the",
        "their",
        "them",
        "there",
        "these",
        "they",
        "this",
        "to",
        "was",
        "we",
        "were",
        "what",
        "when",
        "where",
        "which",
        "who",
        "whom",
        "whose",
        "why",
        "with",
        "you",
        "your",
    }
)

_NON_ENTITY_PROPER_WORDS: frozenset[str] = frozenset(
    {
        "What",
        "Where",
        "Who",
        "Whom",
        "Whose",
        "When",
        "Which",
        "Why",
        "How",
        "Tell",
        "Find",
        "Show",
        "List",
        "Give",
        "Check",
        "Get",
        "Did",
        "Do",
        "Does",
        "Is",
        "Are",
        "Was",
        "Were",
        "Can",
        "Could",
        "Would",
        "Should",
        "My",
        "Our",
        "The",
        "This",
        "That",
        "In",
        "On",
        "At",
        "From",
        "Between",
        "During",
        "January",
        "February",
        "March",
        "April",
        "May",
        "June",
        "July",
        "August",
        "September",
        "October",
        "November",
        "December",
        "Jan",
        "Feb",
        "Mar",
        "Apr",
        "Jun",
        "Jul",
        "Aug",
        "Sep",
        "Sept",
        "Oct",
        "Nov",
        "Dec",
        "I",
        "Orbi",
    }
)

_RELATIONAL_MARKERS: tuple[str, ...] = (
    "who ",
    "with ",
    "son of",
    "daughter of",
    "parent of",
    "father",
    "mother",
    "spouse",
    "wife",
    "husband",
    "partner",
    "lives in",
    "live in",
    "works at",
    "work at",
    "worked at",
    "advising",
    "advisor",
    "contractor",
    "plumber",
    "discussed with",
    "related to",
    "connected to",
    "reports to",
    "managed by",
    "member of",
    "household",
    "fixed",
    "tell me everything about",
)

_PREFERENCE_MARKERS: tuple[str, ...] = (
    "prefer",
    "preference",
    "favorite",
    "favourite",
    "like ",
    "likes ",
    "love ",
    "hate ",
    "allergy",
    "allergic",
    "diet",
    "setup",
)

_CURRENT_TIME_MARKERS: tuple[str, ...] = (
    "right now",
    "currently",
    "current ",
    "at the moment",
    "these days",
    "work now",
    "live now",
    "today",
)

_MONTHS: dict[str, int] = {
    "jan": 1,
    "january": 1,
    "feb": 2,
    "february": 2,
    "mar": 3,
    "march": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "jun": 6,
    "june": 6,
    "jul": 7,
    "july": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "sept": 9,
    "september": 9,
    "oct": 10,
    "october": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "december": 12,
}

_MONTH_PATTERN = (
    r"(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|"
    r"jul(?:y)?|aug(?:ust)?|sep(?:t|tember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
)

_ISO_DATE_RE = re.compile(r"\b(\d{4})-(\d{2})-(\d{2})\b")
_MONTH_DAY_YEAR_RE = re.compile(
    rf"\b({_MONTH_PATTERN})\s+(\d{{1,2}})(?:st|nd|rd|th)?,?\s+(\d{{4}})\b",
    re.IGNORECASE,
)
_MONTH_YEAR_RE = re.compile(
    rf"\b({_MONTH_PATTERN})\s+(\d{{4}})\b",
    re.IGNORECASE,
)
_BETWEEN_MONTH_YEAR_RE = re.compile(
    rf"\b(?:between|from)\s+({_MONTH_PATTERN})\s+(\d{{4}})\s+(?:and|to)\s+({_MONTH_PATTERN})\s+(\d{{4}})\b",
    re.IGNORECASE,
)
_BETWEEN_ISO_RE = re.compile(
    r"\b(?:between|from)\s+(\d{4}-\d{2}-\d{2})\s+(?:and|to)\s+(\d{4}-\d{2}-\d{2})\b",
    re.IGNORECASE,
)
_BETWEEN_YEARS_RE = re.compile(
    r"\b(?:between|from)\s+((?:19|20)\d{2})\s+(?:and|to)\s+((?:19|20)\d{2})\b",
    re.IGNORECASE,
)
_BELIEF_ON_RE = re.compile(
    rf"\b(?:believed?|recorded|known|stored)\s+(?:on|as of)\s+"
    rf"(?:(\d{{4}}-\d{{2}}-\d{{2}})|({_MONTH_PATTERN})\s+(\d{{1,2}})(?:st|nd|rd|th)?,?\s+(\d{{4}})|({_MONTH_PATTERN})\s+(\d{{4}}))",
    re.IGNORECASE,
)
_IN_YEAR_RE = re.compile(r"\b(?:in|during)\s+((?:19|20)\d{2})\b", re.IGNORECASE)
_PROPER_PHRASE_RE = re.compile(r"\b[A-Z][a-zA-Z0-9_-]*(?:\s+[A-Z][a-zA-Z0-9_-]*){0,2}\b")
_QUOTED_RE = re.compile(r'"([^"]{2,80})"|\'([^\']{2,80})\'')
_WORD_RE = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._:/-]*")


def _month_end_exclusive(year: int, month: int) -> datetime:
    last_day = calendar.monthrange(year, month)[1]
    return datetime(year, month, last_day, tzinfo=timezone.utc) + timedelta(days=1)


def _parse_single_date_expr(text: str) -> datetime | None:
    m_iso = _ISO_DATE_RE.search(text)
    if m_iso:
        return datetime(int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3)), tzinfo=timezone.utc)
    m_mdy = _MONTH_DAY_YEAR_RE.search(text)
    if m_mdy:
        month = _MONTHS[m_mdy.group(1).lower()]
        return datetime(int(m_mdy.group(3)), month, int(m_mdy.group(2)), tzinfo=timezone.utc)
    m_my = _MONTH_YEAR_RE.search(text)
    if m_my:
        month = _MONTHS[m_my.group(1).lower()]
        return datetime(int(m_my.group(2)), month, 15, tzinfo=timezone.utc)
    return None


def _extract_temporal_constraint(raw_query: str, *, now_utc: datetime) -> TemporalConstraint | None:
    """Deterministically parse explicit temporal constraints; returns ``None`` for non-temporal queries."""
    lowered = raw_query.lower()

    # 1. Combined system-time belief snapshot ("What did Orbi believe on Feb 1, 2025 about June 1, 2023?")
    as_of_recorded_ts: datetime | None = None
    remaining_for_valid = raw_query
    m_belief = _BELIEF_ON_RE.search(raw_query)
    if m_belief is not None:
        if m_belief.group(1):
            y, mo, d = (int(p) for p in m_belief.group(1).split("-"))
            as_of_recorded_ts = datetime(y, mo, d, tzinfo=timezone.utc)
        elif m_belief.group(2) and m_belief.group(3) and m_belief.group(4):
            mo = _MONTHS[m_belief.group(2).lower()]
            as_of_recorded_ts = datetime(
                int(m_belief.group(4)), mo, int(m_belief.group(3)), tzinfo=timezone.utc
            )
        elif m_belief.group(5) and m_belief.group(6):
            mo = _MONTHS[m_belief.group(5).lower()]
            as_of_recorded_ts = datetime(int(m_belief.group(6)), mo, 1, tzinfo=timezone.utc)
        remaining_for_valid = raw_query[: m_belief.start()] + " " + raw_query[m_belief.end() :]

    # 2. RANGE patterns ("between Nov 2024 and Jan 2025", "from 2024-11-01 to 2025-01-15", "from 2022 to 2024")
    m_rng_iso = _BETWEEN_ISO_RE.search(remaining_for_valid)
    if m_rng_iso:
        y1, m1, d1 = (int(p) for p in m_rng_iso.group(1).split("-"))
        y2, m2, d2 = (int(p) for p in m_rng_iso.group(2).split("-"))
        start = datetime(y1, m1, d1, tzinfo=timezone.utc)
        end = datetime(y2, m2, d2, tzinfo=timezone.utc) + timedelta(days=1)
        if end >= start:
            return TemporalConstraint(
                mode=TemporalQueryMode.RANGE,
                range_start=start,
                range_end=end,
                as_of_recorded_ts=as_of_recorded_ts,
            )

    m_rng_my = _BETWEEN_MONTH_YEAR_RE.search(remaining_for_valid)
    if m_rng_my:
        m1 = _MONTHS[m_rng_my.group(1).lower()]
        y1 = int(m_rng_my.group(2))
        m2 = _MONTHS[m_rng_my.group(3).lower()]
        y2 = int(m_rng_my.group(4))
        start = datetime(y1, m1, 1, tzinfo=timezone.utc)
        end = _month_end_exclusive(y2, m2)
        if end >= start:
            return TemporalConstraint(
                mode=TemporalQueryMode.RANGE,
                range_start=start,
                range_end=end,
                as_of_recorded_ts=as_of_recorded_ts,
            )

    m_rng_yr = _BETWEEN_YEARS_RE.search(remaining_for_valid)
    if m_rng_yr:
        y1, y2 = int(m_rng_yr.group(1)), int(m_rng_yr.group(2))
        if y2 >= y1:
            return TemporalConstraint(
                mode=TemporalQueryMode.RANGE,
                range_start=datetime(y1, 1, 1, tzinfo=timezone.utc),
                range_end=datetime(y2 + 1, 1, 1, tzinfo=timezone.utc),
                as_of_recorded_ts=as_of_recorded_ts,
            )

    # 3. HISTORICAL point-in-time date ("June 1, 2023", "2023-06-01", "December 2022", "in 2023")
    point_ts = _parse_single_date_expr(remaining_for_valid)
    if point_ts is not None:
        return TemporalConstraint(
            mode=TemporalQueryMode.HISTORICAL,
            target_ts=point_ts,
            as_of_recorded_ts=as_of_recorded_ts,
        )

    m_in_year = _IN_YEAR_RE.search(remaining_for_valid)
    if m_in_year:
        year = int(m_in_year.group(1))
        return TemporalConstraint(
            mode=TemporalQueryMode.HISTORICAL,
            target_ts=datetime(year, 6, 15, tzinfo=timezone.utc),
            as_of_recorded_ts=as_of_recorded_ts,
        )

    if "last month" in lowered:
        first_this = now_utc.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        prev_month_end = first_this
        prev_month_start = (first_this - timedelta(days=1)).replace(day=1)
        return TemporalConstraint(
            mode=TemporalQueryMode.RANGE,
            range_start=prev_month_start,
            range_end=prev_month_end,
            as_of_recorded_ts=as_of_recorded_ts,
        )

    if "last year" in lowered:
        yr = now_utc.year - 1
        return TemporalConstraint(
            mode=TemporalQueryMode.RANGE,
            range_start=datetime(yr, 1, 1, tzinfo=timezone.utc),
            range_end=datetime(yr + 1, 1, 1, tzinfo=timezone.utc),
            as_of_recorded_ts=as_of_recorded_ts,
        )

    if "yesterday" in lowered:
        yday = (now_utc - timedelta(days=1)).replace(hour=12, minute=0, second=0, microsecond=0)
        return TemporalConstraint(
            mode=TemporalQueryMode.HISTORICAL,
            target_ts=yday,
            as_of_recorded_ts=as_of_recorded_ts,
        )

    if as_of_recorded_ts is not None:
        return TemporalConstraint(
            mode=TemporalQueryMode.HISTORICAL,
            target_ts=as_of_recorded_ts,
            as_of_recorded_ts=as_of_recorded_ts,
        )

    # 4. Explicit CURRENT time anchors ("Where do I work now?", "currently")
    if any(marker in lowered for marker in _CURRENT_TIME_MARKERS):
        return TemporalConstraint(mode=TemporalQueryMode.CURRENT, target_ts=now_utc)

    # 5. Non-temporal query -> selective skip of TemporalBranch (MEM-EVAL-05).
    return None


def _extract_entities(raw_query: str, *, explicit_subject_entity_ids: Sequence[str] = ()) -> tuple[str, ...]:
    entities: list[str] = []
    for eid in explicit_subject_entity_ids:
        cleaned = eid.strip()
        if cleaned and cleaned not in entities:
            entities.append(cleaned)

    for m in _QUOTED_RE.finditer(raw_query):
        phrase = (m.group(1) or m.group(2) or "").strip()
        if phrase and phrase not in entities:
            entities.append(phrase)

    for m in _PROPER_PHRASE_RE.finditer(raw_query):
        phrase = m.group(0).strip()
        words = phrase.split()
        # Strip leading non-entity question words ("Where AlphaCorp" -> "AlphaCorp")
        while words and words[0] in _NON_ENTITY_PROPER_WORDS:
            words.pop(0)
        while words and words[-1] in _NON_ENTITY_PROPER_WORDS:
            words.pop()
        if not words:
            continue
        candidate = " ".join(words)
        if len(candidate) >= 2 and candidate not in entities:
            entities.append(candidate)

    return tuple(entities[:12])


def _extract_keywords(raw_query: str, *, identifier_tokens: Sequence[str]) -> tuple[str, ...]:
    keywords: list[str] = []
    for tok in identifier_tokens:
        if tok not in keywords:
            keywords.append(tok)
    for m in _WORD_RE.finditer(raw_query):
        tok = m.group(0).strip(".,;:'\"()[]{}").lower()
        if len(tok) < 2 or tok in _STOP_WORDS:
            continue
        if tok not in keywords:
            keywords.append(tok)
    return tuple(keywords[:20])


class DeterministicQueryUnderstanding:
    """Tier-1 deterministic parser producing ``QueryPlan`` with zero LLM calls (`DOC-HLD-001` §4)."""

    def analyze(
        self,
        raw_query: str,
        *,
        now_utc: datetime | None = None,
        explicit_subject_entity_ids: Sequence[str] = (),
        explicit_temporal_constraint: TemporalConstraint | None = None,
    ) -> QueryPlan:
        """Analyze ``raw_query`` deterministically and choose active retrieval branches."""
        cleaned = raw_query.strip()
        resolved_now = now_utc or datetime.now(timezone.utc)
        if resolved_now.tzinfo is None or resolved_now.utcoffset() is None:
            raise ValueError("now_utc must be timezone-aware")

        identifier_tokens = extract_identifier_tokens(cleaned)
        keywords = _extract_keywords(cleaned, identifier_tokens=identifier_tokens)
        entities = _extract_entities(
            cleaned,
            explicit_subject_entity_ids=explicit_subject_entity_ids,
        )

        temporal_constraint = (
            explicit_temporal_constraint
            if explicit_temporal_constraint is not None
            else _extract_temporal_constraint(cleaned, now_utc=resolved_now)
        )

        lowered = cleaned.lower()
        has_relational_signal = any(marker in lowered for marker in _RELATIONAL_MARKERS)
        use_graph_traversal = bool(explicit_subject_entity_ids) or has_relational_signal

        # Intent classification
        if temporal_constraint is not None and temporal_constraint.mode in (
            TemporalQueryMode.HISTORICAL,
            TemporalQueryMode.RANGE,
        ):
            intent = QueryIntent.TEMPORAL_RECALL
        elif use_graph_traversal and len(entities) >= 2:
            intent = QueryIntent.MULTI_HOP_SYNTHESIS
        elif use_graph_traversal:
            intent = QueryIntent.ENTITY_RELATION
        elif any(marker in lowered for marker in _PREFERENCE_MARKERS):
            intent = QueryIntent.PREFERENCE_CHECK
        else:
            intent = QueryIntent.FACT_LOOKUP

        branches: set[str] = set()
        if cleaned:
            branches.add("vector")
        if keywords or identifier_tokens:
            branches.add("fts")
        if use_graph_traversal:
            branches.add("graph")
        if temporal_constraint is not None:
            branches.add("temporal")

        return QueryPlan(
            raw_query=cleaned,
            intent=intent,
            entities=entities,
            keywords=keywords,
            identifier_tokens=identifier_tokens,
            temporal_constraint=temporal_constraint,
            use_graph_traversal=use_graph_traversal,
            activated_branches=frozenset(branches),
            analyzer_mode="DETERMINISTIC_PARSER",
        )
