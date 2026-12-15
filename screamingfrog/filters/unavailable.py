"""Find the "unavailable_after" directives whose date had passed at crawl time.

The date is free text, so it is read here and the matching values are handed to
the indexability SQL (see ``filters.population``).
"""
from __future__ import annotations

import logging
import re
from datetime import date, datetime, timezone
from typing import Any, Optional

logger = logging.getLogger(__name__)

DIRECTIVE_COLUMNS = tuple(
    f"{prefix}_{index}"
    for prefix in ("META_CONTENT", "META_CONTENT_JS", "X_ROBOT_TAG")
    for index in range(1, 21)
)
_MONTHS = "jan feb mar apr may jun jul aug sep oct nov dec".split()
# ISO 8601, RFC 822 ("25 Jun 2010") and RFC 850 ("Friday, 25-Jun-10").
_DATE_RE = re.compile(
    r"unavailable_after\s*:\s*(?:[a-z]+,?\s+)?"
    r"(?:(\d{4})-(\d{2})-(\d{2})|(\d{1,2})[ -]([a-z]{3})[a-z]*[ -](\d{4}|\d{2}))",
    re.IGNORECASE,
)
# A value is written into SQL text, so only these characters are accepted.
_SAFE_VALUE_RE = re.compile(r"[A-Za-z0-9_ ,.:;+\-/]+")
# Bounds the size of the SQL; Derby limits how large one statement can be.
_MAX_VALUES = 100


def unavailable_after_date(value: str) -> Optional[date]:
    match = _DATE_RE.search(value)
    if not match:
        return None
    year, month, day, rfc_day, rfc_month, rfc_year = match.groups()
    try:
        if year:
            return date(int(year), int(month), int(day))
        full_year = int(rfc_year)
        if len(rfc_year) == 2:
            full_year += 2000 if full_year < 70 else 1900
        return date(full_year, _MONTHS.index(rfc_month.lower()) + 1, int(rfc_day))
    except ValueError:
        return None


def _crawl_date(timestamp: Any) -> date:
    if isinstance(timestamp, (int, float)):
        return datetime.fromtimestamp(timestamp / 1000, timezone.utc).date()
    try:
        return date.fromisoformat(str(timestamp)[:10])
    except ValueError:
        return datetime.now(timezone.utc).date()


def find_past_unavailable(conn: Any, columns: Any) -> tuple:
    """((column, ((value, cutoff_ms), ...)), ...) for ``population.indexability_expression``."""
    known = {str(column).upper() for column in columns}
    candidates = [c for c in DIRECTIVE_COLUMNS if c in known]
    if not candidates or "TIMESTAMP" not in known:
        return ()
    where = " OR ".join(f"LOWER({c}) LIKE '%unavailable_after%'" for c in candidates)
    cursor = conn.cursor()
    cursor.execute(
        f"SELECT APP.URLS.TIMESTAMP, {', '.join(candidates)} FROM APP.URLS WHERE {where}"
    )
    found: dict[str, dict[str, int]] = {}
    total = 0
    while rows := cursor.fetchmany(1000):
        for row in rows:
            crawled = _crawl_date(row[0])
            for column, raw in zip(candidates, row[1:]):
                if raw is None:
                    continue
                value = str(raw)
                until = unavailable_after_date(value)
                if until is None or until >= crawled or not _SAFE_VALUE_RE.fullmatch(value):
                    continue
                values = found.setdefault(column, {})
                if value in values:
                    continue
                if total >= _MAX_VALUES:
                    logger.warning(
                        "More than %d past unavailable_after values; the rest read as available",
                        _MAX_VALUES,
                    )
                    return tuple((c, tuple(v.items())) for c, v in found.items())
                # SF stores crawl timestamps as epoch milliseconds. Match the
                # expiry against each row, not against another page's crawl date.
                values[value] = ((until - date(1970, 1, 1)).days + 1) * 86_400_000
                total += 1
    return tuple((c, tuple(v.items())) for c, v in found.items() if v)
