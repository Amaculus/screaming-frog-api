"""Which URLs the Spider's tabs list, as SQL over a URL table.

Established against SEO Spider 25.2 exports; the "Crawl Overview" report names
the same populations beside every filter.
"""
from __future__ import annotations

# application/xhtml+xml counts as HTML.
_HTML_TYPES = ("text/html", "application/xhtml+xml")


def _content_type(alias: str, *types: str) -> str:
    return "(" + " OR ".join(
        f"LOWER({alias}.CONTENT_TYPE) LIKE '{kind}%'" for kind in types
    ) + ")"


def _internal_success(alias: str) -> str:
    return f"{alias}.IS_INTERNAL = TRUE AND {alias}.RESPONSE_CODE BETWEEN 200 AND 299"


def population_sql(name: str, alias: str = "APP.URLS") -> str:
    """The condition a URL meets to be listed in a tab of population ``name``."""
    if name == "html":  # "Internal HTML pages with 2xx response"
        return f"{_internal_success(alias)} AND {_content_type(alias, *_HTML_TYPES)}"
    raise ValueError(f"Unknown population: {name!r}")
