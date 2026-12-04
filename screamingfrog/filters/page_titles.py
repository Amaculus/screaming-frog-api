from __future__ import annotations

from screamingfrog.filters.population import duplicate_in_table, repeated_value_sql
from screamingfrog.filters.registry import FilterDef, register_filter


def register_page_title_filters() -> None:
    filters = [
        FilterDef(
            name="All",
            tab="Page Titles",
            description="All page titles.",
        ),
        FilterDef(
            name="Missing",
            tab="Page Titles",
            description="Missing title tag.",
            sql_where="TITLE_1 IS NULL OR TRIM(TITLE_1) = ''",
            columns=["Title 1"],
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Duplicate",
            tab="Page Titles",
            description="Duplicate title tag text.",
            duplicate=duplicate_in_table("APP.DUPLICATES_TITLE", repeated_value_sql("TITLE")),
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Over X Characters",
            tab="Page Titles",
            description="Title length over 60 characters.",
            sql_where="LENGTH(TITLE_1) > 60 OR LENGTH(TITLE_2) > 60",
            columns=["Title 1"],
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Below X Characters",
            tab="Page Titles",
            description="Title length below 30 characters.",
            sql_where=(
                "(TRIM(TITLE_1) <> '' AND LENGTH(TITLE_1) < 30) "
                "OR (TRIM(TITLE_2) <> '' AND LENGTH(TITLE_2) < 30)"
            ),
            columns=["Title 1"],
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Over X Pixels",
            tab="Page Titles",
            description="Title pixel width over 561 pixels.",
            row_predicate=lambda row: _number(row.get("Title 1 Pixel Width")) > 561,
            columns=["Title 1 Pixel Width"],
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Below X Pixels",
            tab="Page Titles",
            description="Title pixel width below 200 pixels.",
            row_predicate=lambda row: 0 < _number(row.get("Title 1 Pixel Width")) < 200,
            columns=["Title 1 Pixel Width"],
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Same as H1",
            tab="Page Titles",
            description="Title text matches H1.",
            sql_where=(
                "TITLE_1 IS NOT NULL AND TRIM(TITLE_1) <> '' "
                "AND (UPPER(TITLE_1) = UPPER(H1_1) OR UPPER(TITLE_1) = UPPER(H1_2))"
            ),
            columns=["Title 1", "H1-1"],
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Multiple",
            tab="Page Titles",
            description="Multiple title tags on the page.",
            sql_where="NUM_TITLES > 1",
            columns=["Title 1", "Title 2"],
            population="html",
            indexable_only=True,
        ),
        FilterDef(
            name="Outside <head>",
            tab="Page Titles",
            description="Title tag outside <head>.",
            sql_where="j.TITLE_OUTSIDE_HEAD = 1",
            join_table="APP.HTML_VALIDATION_DATA",
            join_on="APP.URLS.ENCODED_URL = j.ENCODED_URL",
            population="html",
            indexable_only=True,
        ),
    ]
    for filt in filters:
        register_filter(filt)


register_page_title_filters()


def _number(value: object) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0
