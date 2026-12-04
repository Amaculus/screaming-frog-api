from __future__ import annotations

from screamingfrog.filters.population import duplicate_in_table
from screamingfrog.filters.registry import FilterDef, register_filter


_META_NAME_COLUMNS = [f"META_NAME_{i}" for i in range(1, 21)]
_META_CONTENT_COLUMNS = [f"META_CONTENT_{i}" for i in range(1, 21)]
_META_NAME_JS_COLUMNS = [f"META_NAME_JS_{i}" for i in range(1, 21)]
_META_CONTENT_JS_COLUMNS = [f"META_CONTENT_JS_{i}" for i in range(1, 21)]


def _name_is_description(col: str) -> str:
    return f"COALESCE(LOWER({col}), '') = 'description'"


def _description_exists_expr() -> str:
    return "(" + " OR ".join(
        _name_is_description(col) for col in (_META_NAME_COLUMNS + _META_NAME_JS_COLUMNS)
    ) + ")"


def _description_count_expr() -> str:
    parts = [
        f"CASE WHEN {_name_is_description(col)} THEN 1 ELSE 0 END"
        for col in (_META_NAME_COLUMNS + _META_NAME_JS_COLUMNS)
    ]
    return "(" + " + ".join(parts) + ")"


def _description_value_expr() -> str:
    names = _META_NAME_COLUMNS + _META_NAME_JS_COLUMNS
    contents = _META_CONTENT_COLUMNS + _META_CONTENT_JS_COLUMNS
    parts = [
        f"CASE WHEN {_name_is_description(name)} THEN NULLIF({content}, '') END"
        for name, content in zip(names, contents)
    ]
    return "COALESCE(" + ", ".join(parts) + ")"


def _any_description(first: str, comparison: str) -> str:
    """The first description, or any further one, has a length that compares."""
    others = " OR ".join(
        f"({_name_is_description(name)} AND {content} <> '' AND LENGTH({content}) {comparison})"
        for name, content in zip(_META_NAME_COLUMNS, _META_CONTENT_COLUMNS)
    )
    return f"LENGTH({first}) {comparison} OR {others}"


def _repeated_description() -> str:
    """The page gives more descriptions than it has distinct values."""
    given = " + ".join(
        f"CASE WHEN {_name_is_description(name)} AND {content} <> '' THEN 1 ELSE 0 END"
        for name, content in zip(_META_NAME_COLUMNS, _META_CONTENT_COLUMNS)
    )
    distinct = (
        "(SELECT COUNT(*) FROM APP.DUPLICATES_META_DESCRIPTION r "
        "WHERE r.ENCODED_URL = APP.URLS.ENCODED_URL)"
    )
    # A crawl without the duplicate table rows says nothing about repetition.
    return f"(({given}) > 1 AND {distinct} > 0 AND ({given}) > {distinct})"


def register_meta_description_filters() -> None:
    desc_value = _description_value_expr()
    desc_exists = _description_exists_expr()
    desc_count = _description_count_expr()

    filters = [
        FilterDef(
            name="All",
            tab="Meta Description",
            description="All meta descriptions.",
        ),
        FilterDef(
            name="Missing",
            tab="Meta Description",
            description="Missing meta description tag.",
            sql_where=f"NOT {desc_exists}",
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Duplicate",
            tab="Meta Description",
            description="Duplicate meta description text.",
            duplicate=duplicate_in_table("APP.DUPLICATES_META_DESCRIPTION", _repeated_description()),
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Over X Characters",
            tab="Meta Description",
            description="Meta description over 155 characters.",
            sql_where=_any_description(desc_value, "> 155"),
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Below X Characters",
            tab="Meta Description",
            description="Meta description below 70 characters.",
            sql_where=_any_description(desc_value, "< 70"),
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Over X Pixels",
            tab="Meta Description",
            description="Meta description over 985 pixels.",
            row_predicate=lambda row: _number(row.get("Meta Description 1 Pixel Width")) > 985,
            columns=["Meta Description 1 Pixel Width"],
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Below X Pixels",
            tab="Meta Description",
            description="Meta description below 400 pixels.",
            row_predicate=lambda row: 0 < _number(row.get("Meta Description 1 Pixel Width")) < 400,
            columns=["Meta Description 1 Pixel Width"],
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Multiple",
            tab="Meta Description",
            description="Multiple meta description tags.",
            sql_where=f"{desc_count} > 1",
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Outside <head>",
            tab="Meta Description",
            description="Meta description outside <head>.",
            sql_where="j.META_DESCRIPTION_OUTSIDE_HEAD = 1",
            join_table="APP.HTML_VALIDATION_DATA",
            join_on="APP.URLS.ENCODED_URL = j.ENCODED_URL",
            population="html",
            indexable_only=True,
        ),
    ]

    for filt in filters:
        register_filter(filt)


register_meta_description_filters()


def _number(value: object) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0
