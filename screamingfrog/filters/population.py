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


# Indexability, as the Spider reports it. One definition for the mapped
# "Indexability" columns and for the filters that skip non-indexable pages.

_ROBOT_NAMES = "'robots', 'googlebot', 'bingbot', 'yandex', 'baiduspider', 'slurp'"


def _column(alias: str, name: str) -> str:
    return f"{alias}.{name}" if alias else name


def _flag(alias: str, name: str) -> str:
    return f"LOWER(CAST({_column(alias, name)} AS VARCHAR(10))) IN ('1','true')"


def none_directive_sql(column: str) -> str:
    """A robots value carrying "none". "max-image-preview:none" is not one."""
    return (
        f"(LOWER({column}) LIKE '%none%' AND LOWER({column}) NOT LIKE '%preview:none%' "
        f"AND LOWER({column}) NOT LIKE '%preview: none%')"
    )


def _forbids_indexing(column: str) -> str:
    return f"(LOWER({column}) LIKE '%noindex%' OR {none_directive_sql(column)})"


def noindex_sql(alias: str = "") -> str:
    """A noindex or none directive in meta robots or X-Robots-Tag."""
    clauses = [
        f"(LOWER({_column(alias, f'META_NAME{js}_{index}')}) IN ({_ROBOT_NAMES}) "
        f"AND {_forbids_indexing(_column(alias, f'META_CONTENT{js}_{index}'))})"
        for js in ("", "_JS")
        for index in range(1, 21)
    ]
    clauses.extend(
        _forbids_indexing(_column(alias, f"X_ROBOT_TAG_{index}")) for index in range(1, 21)
    )
    return "(" + " OR ".join(clauses) + ")"


def _meta_refresh_redirect_sql(alias: str) -> str:
    # A meta refresh to another URL; a page that refreshes itself stays indexable.
    return (
        f"({_column(alias, 'NUM_METAREFRESH')} > 0 AND "
        f"LOWER(CAST({_column(alias, 'IS_SELF_REF_META_REFRESH')} AS VARCHAR(10))) IN ('0','false'))"
    )


def indexability_expression(alias: str = "") -> str:
    code = _column(alias, "RESPONSE_CODE")
    return (
        f"CASE WHEN {_flag(alias, 'BLOCKED_BY_ROBOTS_TXT')} THEN 'Non-Indexable' "
        f"WHEN {code} IS NOT NULL AND ({code} < 200 OR {code} >= 300) THEN 'Non-Indexable' "
        f"WHEN {_meta_refresh_redirect_sql(alias)} THEN 'Non-Indexable' "
        f"WHEN {_flag(alias, 'IS_CANONICALISED')} THEN 'Non-Indexable' "
        f"WHEN {noindex_sql(alias)} THEN 'Non-Indexable' ELSE 'Indexable' END"
    )


def indexability_status_expression(alias: str = "") -> str:
    code = _column(alias, "RESPONSE_CODE")
    canonicalised = _flag(alias, "IS_CANONICALISED")
    return (
        f"CASE WHEN {_flag(alias, 'BLOCKED_BY_ROBOTS_TXT')} THEN 'Blocked by robots.txt' "
        f"WHEN {code} >= 300 AND {code} < 400 THEN 'Redirected' "
        f"WHEN {code} >= 400 AND {code} < 500 THEN 'Client Error' "
        f"WHEN {code} >= 500 THEN 'Server Error' "
        f"WHEN {code} IS NOT NULL AND {code} < 200 THEN 'No Response' "
        f"WHEN {_meta_refresh_redirect_sql(alias)} THEN 'Redirected' "
        f"WHEN {noindex_sql(alias)} THEN "
        f"CASE WHEN {canonicalised} THEN 'Canonicalised,noindex' ELSE 'noindex' END "
        f"WHEN {canonicalised} THEN 'Canonicalised' ELSE NULL END"
    )


def indexable_sql(alias: str = "APP.URLS") -> str:
    """The condition for an indexable URL, for use in WHERE."""
    return (
        f"({_column(alias, 'RESPONSE_CODE')} BETWEEN 200 AND 299 "
        f"AND CASE WHEN {_flag(alias, 'BLOCKED_BY_ROBOTS_TXT')} "
        f"OR {_flag(alias, 'IS_CANONICALISED')} "
        f"OR {_meta_refresh_redirect_sql(alias)} "
        f"OR {noindex_sql(alias)} THEN 1 ELSE 0 END = 0)"
    )


# Placeholders in mapping.json, so the long expressions are written once.
MAPPING_EXPRESSIONS = {
    "SF_INDEXABILITY_STATUS_U": lambda: indexability_status_expression("u"),
    "SF_INDEXABILITY_STATUS": lambda: indexability_status_expression(),
    "SF_INDEXABILITY_U": lambda: indexability_expression("u"),
    "SF_INDEXABILITY": lambda: indexability_expression(),
}
