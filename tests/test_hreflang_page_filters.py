from __future__ import annotations

import sqlite3

import pytest

from screamingfrog import Crawl
from test_native_sqlite import isolate_snapshot_cache, native_project  # noqa: F401

BASE = "https://example.test"


@pytest.fixture
def hreflang_project(native_project):
    conn = sqlite3.connect(native_project / "results_test/sql")
    conn.execute("DELETE FROM links")
    # 1 "/" (200), 2 "/old" (301), 3 "/new" (200)
    rows = [
        (1, 1, "en"), (1, 3, "fr"),  # "/new" does not annotate "/" back
        (3, 3, "fr"), (3, 2, "FR"),  # one code twice, and a redirected target
    ]
    conn.executemany(
        "INSERT INTO links(src_id,dst_id,link_type,scope,origin,href_lang,nofollow) VALUES (?,?,13,1,0,?,0)",
        rows,
    )
    conn.commit()
    conn.close()
    return native_project


@pytest.mark.parametrize("name, expected", [
    ("Non-200 hreflang URLs", {"/new"}),
    ("Missing Return Links", {"/"}),
    ("Multiple Entries", {"/new"}),
])
@pytest.mark.parametrize("options", [{}, {"dbseospider_backend": "sqlite", "csv_fallback": False}])
def test_hreflang_page_filters_list_pages(hreflang_project, name, expected, options):
    with Crawl.load(str(hreflang_project), **options) as crawl:
        rows = list(crawl.tab("Hreflang").filter(gui=name))
        assert {row["Address"] for row in rows} == {BASE + path for path in expected}


@pytest.mark.parametrize("name, expected", [
    ("Missing Return Links", {"/"}),
    ("missing_return_links", {"/"}),
    ("non-200_hreflang_urls", {"/new"}),
    ("Multiple Entries", {"/new"}),
])
def test_cached_report_tabs_do_not_answer_page_filters(hreflang_project, tmp_path, name, expected):
    with Crawl.load(
        str(hreflang_project),
        duckdb_path=str(tmp_path / "reports.duckdb"),
        duckdb_tabs=("hreflang_missing_return_links", "hreflang_multiple_entries"),
    ) as crawl:
        view = crawl.tab("Hreflang").filter(gui=name)
        assert {row["Address"] for row in view} == {BASE + path for path in expected}
        assert view.count() == len(expected)


def test_multiple_entries_tab_applies_the_filter(hreflang_project):
    with Crawl.load(str(hreflang_project)) as crawl:
        assert {row["Address"] for row in crawl.tab("hreflang_multiple_entries")} == {BASE + "/new"}
