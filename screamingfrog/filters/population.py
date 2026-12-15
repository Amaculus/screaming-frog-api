"""Which URLs the Spider's tabs list, as SQL over a URL table.

Established against SEO Spider 25.2 exports; the "Crawl Overview" report names
the same populations beside every filter.
"""
from __future__ import annotations

# application/xhtml+xml counts as HTML.
_HTML_TYPES = ("text/html", "application/xhtml+xml")

# The population of the "*_all" tabs (and the other tabs that list one).
TAB_POPULATIONS: dict[str, str] = {
    **dict.fromkeys(
        (
            "accessibility_all.csv", "custom_extraction_all.csv", "h1_all.csv", "h2_all.csv",
            "hreflang_all.csv", "javascript_all.csv", "links_all.csv",
            "meta_description_all.csv", "meta_keywords_all.csv", "page_titles_all.csv",
            "pagination_all.csv", "structured_data_all.csv",
        ),
        "html",
    ),
    **dict.fromkeys(
        ("canonicals_all.csv", "content_all.csv", "custom_search_all.csv"), "html_or_pdf"
    ),
    **dict.fromkeys(
        ("ai_all.csv", "custom_javascript_all.csv", "directives_all.csv"), "internal_success"
    ),
    **dict.fromkeys(
        (
            "internal_all.csv", "response_codes_internal_all.csv", "security_all.csv",
            "url_all.csv", "validation_all.csv",
        ),
        "internal",
    ),
    **dict.fromkeys(("external_all.csv", "response_codes_external_all.csv"), "external"),
    "images_all.csv": "image",
}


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
    if name == "html_or_pdf":  # "Internal HTML or PDF pages with 2xx response"
        return (
            f"{_internal_success(alias)} AND "
            f"{_content_type(alias, *_HTML_TYPES, 'application/pdf')}"
        )
    if name == "internal_success":  # "Internal URLs with 2xx response"
        return _internal_success(alias)
    if name == "image":  # "Images with 2xx response", internal and external
        return (
            f"{alias}.RESPONSE_CODE BETWEEN 200 AND 299 AND {_content_type(alias, 'image/')}"
        )
    if name == "image_target":  # image trackers: 2xx images and redirected image URLs
        return (
            f"(({alias}.RESPONSE_CODE BETWEEN 200 AND 299 AND {_content_type(alias, 'image/')}) "
            f"OR {alias}.RESPONSE_CODE BETWEEN 300 AND 399)"
        )
    if name == "internal":
        return f"{alias}.IS_INTERNAL = TRUE"
    if name == "external":
        return f"{alias}.IS_INTERNAL = FALSE"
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
    # Match a standalone comma-separated directive. A preview setting in a
    # different token must not suppress an explicit "none" on the same line.
    value = f"TRIM(LOWER({column}))"
    patterns = ("none", "none,%", "none %", "%,none", "%, none",
                "%,none,%", "%, none,%", "%,none %", "%, none %")
    standalone = " OR ".join(f"{value} LIKE '{pattern}'" for pattern in patterns)
    # Preserve existing agent-prefixed X-Robots-Tag forms ("googlebot: none").
    targeted = (f"({value} LIKE '%none%' AND {value} NOT LIKE '%preview:none%' "
                f"AND {value} NOT LIKE '%preview: none%')")
    return f"({targeted} OR {standalone})"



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


def _refresh_redirect_sql(alias: str) -> str:
    # A refresh to another URL; a page that refreshes itself stays indexable.
    # Without a meta refresh, IS_REDIRECT on a 2xx page is an HTTP Refresh header.
    count = _column(alias, "NUM_METAREFRESH")
    self_ref = _column(alias, "IS_SELF_REF_META_REFRESH")
    other = f"LOWER(CAST({self_ref} AS VARCHAR(10))) IN ('0','false')"
    return (
        f"(({count} > 0 AND {other}) OR (({count} IS NULL OR {count} = 0) "
        f"AND {_flag(alias, 'IS_REDIRECT')} AND ({self_ref} IS NULL OR {other})))"
    )


# Directive columns with the values whose "unavailable_after" date had passed
# when the page was crawled: ((column, ((value, cutoff_ms), ...)), ...). The dates are free
# text, so they are read in Python, per crawl (see ``filters.unavailable``).
PastUnavailable = tuple


def _past_unavailable_sql(alias: str, past: PastUnavailable) -> str:
    clauses = []
    for column, values in past:
        clause = "(" + " OR ".join(
            f"({_column(alias, column)} = '{value}' AND {_column(alias, 'TIMESTAMP')} >= {cutoff})"
            for value, cutoff in values
        ) + ")"
        if column.startswith("META_CONTENT"):
            name = _column(alias, column.replace("CONTENT", "NAME"))
            clause = f"(LOWER({name}) IN ({_ROBOT_NAMES}) AND {clause})"
        clauses.append(clause)
    return "(" + " OR ".join(clauses) + ")" if clauses else ""


def indexability_expression(alias: str = "", past: PastUnavailable = ()) -> str:
    code = _column(alias, "RESPONSE_CODE")
    return (
        f"CASE WHEN {_flag(alias, 'BLOCKED_BY_ROBOTS_TXT')} THEN 'Non-Indexable' "
        f"WHEN {code} IS NOT NULL AND ({code} < 200 OR {code} >= 300) THEN 'Non-Indexable' "
        f"WHEN {_refresh_redirect_sql(alias)} THEN 'Non-Indexable' "
        f"WHEN {_flag(alias, 'IS_CANONICALISED')} THEN 'Non-Indexable' "
        f"WHEN {noindex_sql(alias)} THEN 'Non-Indexable' "
        + (f"WHEN {_past_unavailable_sql(alias, past)} THEN 'Non-Indexable' " if past else "")
        + "ELSE 'Indexable' END"
    )


def indexability_status_expression(alias: str = "", past: PastUnavailable = ()) -> str:
    code = _column(alias, "RESPONSE_CODE")
    canonicalised = _flag(alias, "IS_CANONICALISED")
    unavailable = (
        f"WHEN {_past_unavailable_sql(alias, past)} THEN 'Unavailable After' " if past else ""
    )
    return (
        f"CASE WHEN {_flag(alias, 'BLOCKED_BY_ROBOTS_TXT')} THEN 'Blocked by robots.txt' "
        f"WHEN {code} >= 300 AND {code} < 400 THEN 'Redirected' "
        f"WHEN {code} >= 400 AND {code} < 500 THEN 'Client Error' "
        f"WHEN {code} >= 500 THEN 'Server Error' "
        f"WHEN {code} IS NOT NULL AND {code} < 200 THEN 'No Response' "
        f"WHEN {_refresh_redirect_sql(alias)} THEN 'Redirected' "
        f"WHEN {noindex_sql(alias)} THEN "
        f"CASE WHEN {canonicalised} THEN 'Canonicalised,noindex' ELSE 'noindex' END "
        f"{unavailable}"
        f"WHEN {canonicalised} THEN 'Canonicalised' ELSE NULL END"
    )


def indexable_sql(alias: str = "APP.URLS", past: PastUnavailable = ()) -> str:
    """The condition for an indexable URL, for use in WHERE."""
    unavailable = f"OR {_past_unavailable_sql(alias, past)} " if past else ""
    return (
        f"({_column(alias, 'RESPONSE_CODE')} BETWEEN 200 AND 299 "
        f"AND CASE WHEN {_flag(alias, 'BLOCKED_BY_ROBOTS_TXT')} "
        f"OR {_flag(alias, 'IS_CANONICALISED')} "
        f"OR {_refresh_redirect_sql(alias)} "
        f"OR {noindex_sql(alias)} {unavailable}THEN 1 ELSE 0 END = 0)"
    )


# Placeholders in mapping.json, so the long expressions are written once.
MAPPING_EXPRESSIONS = {
    "SF_INDEXABILITY_STATUS_U": lambda past=(): indexability_status_expression("u", past),
    "SF_INDEXABILITY_STATUS": lambda past=(): indexability_status_expression("", past),
    "SF_INDEXABILITY_U": lambda past=(): indexability_expression("u", past),
    "SF_INDEXABILITY": lambda past=(): indexability_expression("", past),
}


def paginated_sql(alias: str = "APP.URLS") -> str:
    """A page that names a previous page: rel="prev" in HTML or the HTTP header.

    Set based: a correlated form grows with pages x links on a Derby crawl.
    """
    return (
        f"{alias}.ENCODED_URL IN (SELECT ps.ENCODED_URL FROM APP.LINKS pl "
        "JOIN APP.UNIQUE_URLS ps ON ps.ID = pl.SRC_ID WHERE pl.LINK_TYPE IN (8, 9))"
    )


def repeated_value_sql(column: str) -> str:
    """The first two values of ``column`` ("TITLE", "H1", "H2") are the same.

    Only where the duplicate table holds the page once. A table with a row per
    occurrence (SF 24) already pairs the page with itself, and the Spider does
    not list it for that.
    """
    return (
        f"({column}_1 <> '' AND UPPER({column}_1) = UPPER({column}_2) "
        f"AND APP.URLS.ENCODED_URL IN (SELECT o.ENCODED_URL FROM APP.DUPLICATES_{column} o "
        "GROUP BY o.ENCODED_URL HAVING COUNT(*) = 1))"
    )


def duplicate_in_table(table: str, repeated_on_page: str):
    """Pages with a duplicated value.

    A value counts when another eligible page has it too (the crawl's duplicate
    table holds each value of a URL once), or when the page itself gives it twice
    (``repeated_on_page``). ``eligible`` gives the condition for a URL alias to
    take part.
    """

    def build(eligible) -> str:
        return (
            f"{repeated_on_page} OR "
            f"APP.URLS.ENCODED_URL IN (SELECT a.ENCODED_URL FROM {table} a "
            f"WHERE a.DUPLICATE_KEY IN (SELECT b.DUPLICATE_KEY FROM {table} b "
            f"JOIN APP.URLS u ON u.ENCODED_URL = b.ENCODED_URL WHERE {eligible('u')} "
            "GROUP BY b.DUPLICATE_KEY HAVING COUNT(DISTINCT b.ENCODED_URL) > 1))"
        )

    return build
