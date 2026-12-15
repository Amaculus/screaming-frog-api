"""Tabs and filters list the URLs the SEO Spider's tabs and filters list.

The rows here are synthetic; each case was established against Spider exports.
"""
from __future__ import annotations

import sqlite3

import pytest

from screamingfrog import Crawl
from test_native_sqlite import isolate_snapshot_cache, native_project  # noqa: F401

BASE = "https://example.test"
EXTERNAL = "https://elsewhere.test"

# The same cases through direct reads and through the default DuckDB load.
LOADS = [{}, {"dbseospider_backend": "sqlite", "csv_fallback": False}]


class Site:
    """Writes synthetic URLs and links into a native SQLite crawl project."""

    def __init__(self, project):
        self.project = project
        self.conn = sqlite3.connect(project / "results_test/sql")
        for table in ("links", "urls", "unique_urls"):
            self.conn.execute(f"DELETE FROM {table}")
        self.ids: dict[str, int] = {}

    def url(self, path: str, **values) -> str:
        address = path if "://" in path else BASE + path
        row = {r[1]: 0 for r in self.conn.execute("PRAGMA table_info(urls)") if r[3]}
        row.update(encoded_url=address, response_code=200, content_type="text/html",
                   is_internal=int(address.startswith(BASE)), blocked_by_robots_txt=0,
                   is_canonicalised=0, num_metarefresh=0, is_self_ref_meta_refresh=0)
        row.update(values)
        self.conn.execute(
            f"INSERT INTO urls({','.join(row)}) VALUES ({','.join('?' * len(row))})",
            list(row.values()),
        )
        self._id(address)
        return address

    def _id(self, address: str) -> int:
        if address not in self.ids:
            self.ids[address] = len(self.ids) + 1
            self.conn.execute(
                "INSERT INTO unique_urls(id,encoded_url) VALUES (?,?)",
                (self.ids[address], address),
            )
        return self.ids[address]

    def link(self, from_url: str, to_url: str, link_type: int, /, **values) -> None:
        row = dict(src_id=self._id(from_url if "://" in from_url else BASE + from_url),
                   dst_id=self._id(to_url if "://" in to_url else BASE + to_url),
                   link_type=link_type, scope=1, origin=0, nofollow=0)
        row.update(values)
        self.conn.execute(
            f"INSERT INTO links({','.join(row)}) VALUES ({','.join('?' * len(row))})",
            list(row.values()),
        )

    def insert(self, table: str, **row) -> None:
        self.conn.execute(
            f"INSERT INTO {table}({','.join(row)}) VALUES ({','.join('?' * len(row))})",
            list(row.values()),
        )

    def save(self):
        self.conn.commit()
        self.conn.close()
        return self.project


def load(project, options, tmp_path):
    if options:
        return Crawl.load(str(project), **options)
    return Crawl.load(str(project), duckdb_path=str(tmp_path / "cache.duckdb"))


def paths(rows) -> set[str]:
    return {row["Address"].replace(BASE, "") for row in rows}


def check(crawl, tab: str, gui: str, expected: set[str]) -> None:
    view = crawl.tab(tab).filter(gui=gui)
    assert paths(view) == expected, f"{tab}: {gui}"
    assert view.count() == len(expected), f"{tab}: {gui} count"


@pytest.fixture
def hreflang_site(native_project):
    site = Site(native_project)
    site.url("/page")
    site.url("/header-only")
    site.url("/gone", response_code=404)
    site.url("/file.pdf", content_type="application/pdf")
    site.url(EXTERNAL + "/page")
    site.url("/plain")
    # HTML annotations on an internal page, an external page and a non-HTML file.
    for source in ("/page", EXTERNAL + "/page", "/file.pdf"):
        site.link(source, "/gone", 13, href_lang="en")
        site.link(source, "/gone", 13, href_lang="en")
    # An annotation given in the HTTP header only, without self reference.
    site.link("/header-only", "/page", 12, href_lang="de")
    return site.save()


@pytest.mark.parametrize("options", LOADS)
@pytest.mark.parametrize("name, expected", [
    ("Contains hreflang", {"/page", "/header-only"}),
    ("Non-200 hreflang URLs", {"/page"}),
    ("Multiple Entries", {"/page"}),
    ("Missing X-Default", {"/page", "/header-only"}),
    ("Missing Self Reference", {"/page", "/header-only"}),
])
def test_hreflang_filters_list_internal_html_pages(hreflang_site, tmp_path, options, name, expected):
    with load(hreflang_site, options, tmp_path) as crawl:
        check(crawl, "Hreflang", name, expected)


@pytest.fixture
def many_annotations_site(native_project):
    site = Site(native_project)
    site.url("/many")
    site.url("/none")
    languages = ["en", "fr", "de", "nl", "es"]
    for number, language in enumerate(languages):
        site.url(f"/{language}")
        site.link("/many", f"/{language}", 13, href_lang=language)
        if number < 3:
            site.link("/many", f"/{language}", 12, href_lang=language)
    for language in ("it", "pt"):
        site.url(f"/{language}")
        site.insert("sitemap_results", sitemap_url=BASE + "/sitemap.xml", src=BASE + "/many",
                    dst=BASE + f"/{language}", href_lang=language, path_type=0,
                    element_path="", element_position="")
    return site.save()


@pytest.mark.parametrize("options", LOADS)
def test_hreflang_tab_carries_every_annotation(many_annotations_site, tmp_path, options):
    with load(many_annotations_site, options, tmp_path) as crawl:
        rows = {row["Address"]: row for row in crawl.tab("hreflang_all")}
        row = rows[BASE + "/many"]
        assert [row[f"HTML hreflang {n}"] for n in range(1, 6)] == ["en", "fr", "de", "nl", "es"]
        assert [row[f"HTML hreflang {n} URL"] for n in range(1, 6)] == [
            BASE + path for path in ("/en", "/fr", "/de", "/nl", "/es")
        ]
        assert [row[f"HTTP hreflang {n}"] for n in range(1, 4)] == ["en", "fr", "de"]
        assert [row[f"Sitemap hreflang {n} URL"] for n in (1, 2)] == [BASE + "/it", BASE + "/pt"]
        assert rows[BASE + "/none"]["HTML hreflang 5"] is None
        columns = [c for c in row if "hreflang" in c]
        assert len(columns) == (5 + 3 + 2) * 2
        assert list(row)[-2:] == ["Indexability", "Indexability Status"]
        # a caller filter on a slot beyond the mapped ones
        view = crawl.tab("hreflang_all").filter(**{"HTML hreflang 4": "nl"})
        assert [r["Address"] for r in view] == [BASE + "/many"]
        assert view.count() == 1
        filtered = list(crawl.tab("Hreflang").filter(gui="Missing X-Default"))
        assert filtered[0]["HTML hreflang 5"] == "es"


@pytest.fixture
def indexability_site(native_project):
    site = Site(native_project)
    site.url("/page")
    site.url("/canonicalised", is_canonicalised=1)
    site.url("/noindex", meta_name_1="robots", meta_content_1="noindex")
    site.url("/none", meta_name_1="robots", meta_content_1="none")
    site.url("/preview-none", meta_name_1="robots", meta_content_1="max-image-preview:none")
    site.url("/to-canonicalised")
    site.url("/to-page")
    # noindex pages that name themselves are not "Non-Indexable Canonical"
    site.link("/noindex", "/noindex", 6)
    site.link("/to-canonicalised", "/canonicalised", 6)
    site.link("/to-page", "/page", 6)
    return site.save()


@pytest.mark.parametrize("options", LOADS)
def test_canonicalised_pages_are_not_indexable(indexability_site, tmp_path, options):
    with load(indexability_site, options, tmp_path) as crawl:
        for tab in ("internal_all", "response_codes_all", "page_titles_all"):
            rows = {r["Address"]: r for r in crawl.tab(tab)}
            assert rows[BASE + "/canonicalised"]["Indexability"] == "Non-Indexable", tab
            assert rows[BASE + "/canonicalised"]["Indexability Status"] == "Canonicalised", tab
            assert rows[BASE + "/page"]["Indexability"] == "Indexable", tab
            assert rows[BASE + "/preview-none"]["Indexability"] == "Indexable", tab
        assert paths(r for r in crawl.tab("internal_all") if r["Indexability"] == "Indexable") == {
            "/page", "/preview-none", "/to-canonicalised", "/to-page"
        }
        check(crawl, "Directives", "None", {"/none"})
        check(crawl, "Canonicals", "Non-Indexable Canonical", {"/to-canonicalised"})


@pytest.fixture
def population_site(native_project):
    site = Site(native_project)
    page = dict(title_1="Same title", title_2="", h1_1="Same h1", h1_2="", h2_1="Sub", h2_2="",
                meta_name_1="description", meta_content_1="Shared description",
                num_titles=1, num_h1=1)
    for path in ("/a", "/b"):
        site.url(path, **page)
    others = {
        "/canonicalised": dict(is_canonicalised=1),
        "/noindex": dict(meta_name_2="robots", meta_content_2="noindex"),
        "/paginated": {},
    }
    for path, values in others.items():
        site.url(path, **{**page, **values})
    site.link("/paginated", "/a", 8)
    empty = dict(title_1="", h1_1="", h2_1="")
    site.url("/empty", **empty)
    site.url("/empty-noindex", **empty, meta_name_1="robots", meta_content_1="noindex")
    site.url("/blocked", response_code=0, blocked_by_robots_txt=1, content_type="")
    site.url("/timeout", response_code=0, content_type="")
    site.url("/file.pdf", content_type="application/pdf")
    site.url("/script.js", content_type="application/javascript")
    site.url("/picture.png", content_type="image/png")
    site.url("/gone", response_code=404)
    site.url(EXTERNAL + "/page", **{**empty, "title_1": "Same title"})
    site.url(EXTERNAL + "/picture.png", content_type="image/png")
    # one page with the same heading twice
    site.url("/twice", title_1="Twice", h1_1="Repeated", h1_2="repeated", h2_1="Own")
    for path in ("/a", "/b", "/canonicalised", "/noindex", "/paginated", "/twice"):
        address = BASE + path
        title = "TWICE" if path == "/twice" else "SAME TITLE"
        site.insert("duplicates_title", duplicate_key=title, encoded_url=address)
        h1 = "REPEATED" if path == "/twice" else "SAME H1"
        site.insert("duplicates_h1", duplicate_key=h1, encoded_url=address)
        if path != "/twice":
            site.insert("duplicates_meta_description", duplicate_key="SHARED DESCRIPTION",
                        encoded_url=address)
    return site.save()


HTML_PAGES = {"/a", "/b", "/canonicalised", "/noindex", "/paginated", "/empty",
              "/empty-noindex", "/twice"}
INTERNAL = HTML_PAGES | {"/blocked", "/timeout", "/file.pdf", "/script.js", "/picture.png", "/gone"}


@pytest.mark.parametrize("options", LOADS)
def test_tabs_list_the_urls_the_spider_lists(population_site, tmp_path, options):
    externals = {EXTERNAL + "/page", EXTERNAL + "/picture.png"}
    expected = {
        "internal_all": INTERNAL,
        "security_all": INTERNAL,
        "external_all": externals,
        "page_titles_all": HTML_PAGES,
        "h1_all": HTML_PAGES,
        "structured_data_all": HTML_PAGES,
        "canonicals_all": HTML_PAGES | {"/file.pdf"},
        "directives_all": HTML_PAGES | {"/file.pdf", "/script.js", "/picture.png"},
        "images_all": {"/picture.png", EXTERNAL + "/picture.png"},
    }
    with load(population_site, options, tmp_path) as crawl:
        for tab, urls in expected.items():
            assert paths(crawl.tab(tab)) == urls, tab
            assert crawl.tab_count(tab) == len(urls), tab
        assert paths(crawl.tab("H1")) == HTML_PAGES


@pytest.mark.parametrize("options", LOADS)
def test_on_page_filters_skip_non_indexable_and_paginated_pages(population_site, tmp_path, options):
    with load(population_site, options, tmp_path) as crawl:
        check(crawl, "Page Titles", "Missing", {"/empty"})
        check(crawl, "H1", "Missing", {"/empty"})
        check(crawl, "Page Titles", "Duplicate", {"/a", "/b"})
        check(crawl, "H1", "Duplicate", {"/a", "/b", "/twice"})
        check(crawl, "Meta Description", "Duplicate", {"/a", "/b"})
        check(crawl, "Response Codes", "No Response", {"/timeout"})
        check(crawl, "Directives", "Noindex", {"/noindex", "/empty-noindex"})


def test_crawl_settings_are_followed(population_site, tmp_path):
    folder = population_site / "serialised_data"
    folder.mkdir()
    (folder / "spiderconfig.json").write_text(
        '{"crawlConfig": {"ignoreNonIndexableUrlsForIssues": false,'
        ' "ignorePaginatedUrlsForDuplicateFilters": false}}'
    )
    with load(population_site, LOADS[1], tmp_path) as crawl:
        check(crawl, "Page Titles", "Missing", {"/empty", "/empty-noindex"})
        check(crawl, "Page Titles", "Duplicate",
              {"/a", "/b", "/canonicalised", "/noindex", "/paginated"})


@pytest.mark.parametrize("options", LOADS)
def test_a_tab_named_after_a_filter_lists_what_the_filter_lists(population_site, tmp_path, options):
    with load(population_site, options, tmp_path) as crawl:
        assert paths(crawl.tab("page_titles_missing")) == {"/empty"}
        assert crawl.tab_count("h1_missing") == 1
        assert paths(crawl.tab("directives_noindex")) == {"/noindex", "/empty-noindex"}
        assert paths(crawl.tab("response_codes_client_error_(4xx)")) == {"/gone"}


def test_cached_response_code_counts_agree_with_their_rows(population_site, tmp_path):
    with load(population_site, {}, tmp_path) as crawl:
        tab = crawl.tab("response_codes_internal_client_error_(4xx)")
        assert tab.count() == len(list(tab)) == 1


@pytest.fixture
def link_site(native_project):
    site = Site(native_project)
    site.url("/page", title_1="Page")
    site.url("/noindex", meta_name_1="robots", meta_content_1="noindex")
    site.url("/gone", response_code=404)
    site.url("/picture.png", content_type="image/png")
    site.url("http://localhost:8000/dev", is_internal=0)
    site.url(EXTERNAL + "/page")
    hyperlink = dict(path_type=2, target="", link_text="text", alt_text="")
    site.link("/page", "/noindex", 1, **hyperlink)
    site.link("/page", "/gone", 1, **{**hyperlink, "path_type": 4, "nofollow": 1})
    site.link("/page", "/page", 1, **{**hyperlink, "nofollow": 1, "link_text": ""})
    site.link("/noindex", "/page", 1, **{**hyperlink, "path_type": 3, "link_text": ""})
    site.link("/page", EXTERNAL + "/page", 1, **{**hyperlink, "scope": 2, "target": "_blank"})
    site.link("/page", EXTERNAL + "/never-crawled", 1, **{**hyperlink, "scope": 2})
    site.link("/page", "http://localhost:8000/dev", 1, **{**hyperlink, "scope": 2})
    site.link("/page", "/picture.png", 4, path_type=5, link_text="", target="")
    return site.save()


def edges(rows) -> set[tuple[str, str]]:
    return {(r["Source"].replace(BASE, ""), r["Destination"].replace(BASE, "")) for r in rows}


@pytest.mark.parametrize("options", LOADS)
@pytest.mark.parametrize("report, expected", [
    ("noindex_inlinks", {("/page", "/noindex")}),
    ("client_error_(4xx)_inlinks", {("/page", "/gone")}),
    ("internal_client_error_(4xx)_inlinks", {("/page", "/gone")}),
    ("external_client_error_(4xx)_inlinks", set()),
    ("absolute_outlinks", {("/page", "/noindex"), ("/page", "/page"),
                           ("/page", EXTERNAL + "/page"),
                           ("/page", EXTERNAL + "/never-crawled"),
                           ("/page", "http://localhost:8000/dev")}),
    ("rootrelative_outlinks", {("/page", "/gone")}),
    ("pathrelative_outlinks", {("/noindex", "/page")}),
    ("protocolrelative_outlinks", {("/page", "/picture.png")}),
    ("external_links", {("/page", EXTERNAL + "/page"),
                        ("/page", EXTERNAL + "/never-crawled"),
                        ("/page", "http://localhost:8000/dev")}),
    ("outlinks_to_localhost", {("/page", "http://localhost:8000/dev")}),
    ("unsafe_crossorigin_links", {("/page", EXTERNAL + "/page")}),
    ("internal_nofollow_outlinks", {("/page", "/gone")}),
    ("internal_outlinks_with_no_anchor_text", {("/noindex", "/page")}),
    ("all_image_inlinks", {("/page", "/picture.png")}),
    ("images_missing_alt_attribute_inlinks", set()),
])
def test_link_reports_hold_their_own_links(link_site, tmp_path, options, report, expected):
    with load(link_site, options, tmp_path) as crawl:
        assert edges(crawl.tab(report)) == expected
        assert crawl.tab_count(report) == len(expected)


def test_all_inlinks_and_all_outlinks_keep_every_link(link_site, tmp_path):
    with load(link_site, {}, tmp_path) as crawl:
        assert len(list(crawl.tab("all_inlinks"))) == 8
        assert len(list(crawl.tab("all_outlinks"))) == 8


# One code point, two UTF-16 units.
EMOJI = "\U0001F331"


@pytest.fixture
def header_and_length_site(native_project):
    site = Site(native_project)
    site.url("/header-self")
    site.url("/header-other", is_canonicalised=1)
    site.url("/both")
    site.url("/none")
    site.link("/header-self", "/header-self", 7)
    site.link("/header-other", "/header-self", 7)
    site.link("/both", "/both", 6)
    site.link("/both", "/header-self", 7)
    # 61 UTF-16 units in 60 code points, and 30 in 29
    site.url("/long", title_1="a" * 59 + EMOJI, h1_1="a" * 69 + EMOJI)
    site.url("/short-enough", title_1="a" * 28 + EMOJI, h1_1="a" * 70)
    site.url("/second", title_1="a" * 40, title_2="b" * 61, h1_1="x", h1_2="y" * 71)
    site.url("/next-by-header")
    site.url("/prev-by-header")
    site.link("/next-by-header", "/prev-by-header", 11)
    site.link("/prev-by-header", "/next-by-header", 9)
    return site.save()


@pytest.mark.parametrize("options", LOADS)
def test_http_header_canonicals_count(header_and_length_site, tmp_path, options):
    with load(header_and_length_site, options, tmp_path) as crawl:
        check(crawl, "Canonicals", "Contains Canonical", {"/header-self", "/header-other", "/both"})
        check(crawl, "Canonicals", "Self Referencing", {"/header-self", "/both"})
        check(crawl, "Canonicals", "Multiple", {"/both"})
        check(crawl, "Canonicals", "Multiple Conflicting", {"/both"})
        assert "/none" in paths(crawl.tab("Canonicals").filter(gui="Missing"))
        assert "/header-self" not in paths(crawl.tab("Canonicals").filter(gui="Missing"))
        rows = {r["Address"]: r for r in crawl.tab("canonicals_all")}
        # headers are not stored in this crawl: the link table holds the canonical
        assert rows[BASE + "/header-other"]["HTTP Canonical"] == BASE + "/header-self"
        assert rows[BASE + "/header-other"]["Occurrences"] == 1
        assert rows[BASE + "/both"]["Occurrences"] == 2


@pytest.mark.parametrize("options", LOADS)
def test_character_filters_count_utf16_units_of_both_values(
    header_and_length_site, tmp_path, options
):
    with load(header_and_length_site, options, tmp_path) as crawl:
        check(crawl, "Page Titles", "Over X Characters", {"/long", "/second"})
        check(crawl, "H1", "Over X Characters", {"/long", "/second"})
        short = paths(crawl.tab("Page Titles").filter(gui="Below X Characters"))
        assert "/short-enough" not in short
        rows = {r["Address"]: r for r in crawl.tab("page_titles_all")}
        assert rows[BASE + "/long"]["Title 1 Length"] == 61


@pytest.mark.parametrize("options", LOADS)
def test_pagination_reads_the_http_header(header_and_length_site, tmp_path, options):
    with load(header_and_length_site, options, tmp_path) as crawl:
        check(crawl, "Pagination", "Contains Pagination", {"/next-by-header", "/prev-by-header"})
        check(crawl, "Pagination", "First Page", {"/next-by-header"})
        check(crawl, "Pagination", "Paginated 2+ Pages", {"/prev-by-header"})


@pytest.fixture
def duplicate_rows_site(native_project):
    """SF 25 holds a value of a page once, SF 24 one row per occurrence."""
    site = Site(native_project)
    for table, column in (("duplicates_title", "title"), ("duplicates_h1", "h1"),
                          ("duplicates_h2", "h2")):
        for path, rows in (("/once", 1), ("/per-occurrence", 2)):
            address = BASE + path
            if address not in site.ids:
                same = f"Value of {path}"
                site.url(path, title_1=same, title_2=same, h1_1=same, h1_2=same,
                         h2_1=same, h2_2=same)
            for _ in range(rows):
                site.insert(table, duplicate_key=f"VALUE OF {path.upper()}", encoded_url=address)
    return site.save()


@pytest.mark.parametrize("options", LOADS)
def test_a_row_per_occurrence_does_not_make_a_page_its_own_duplicate(
    duplicate_rows_site, tmp_path, options
):
    with load(duplicate_rows_site, options, tmp_path) as crawl:
        for tab in ("Page Titles", "H1", "H2"):
            check(crawl, tab, "Duplicate", {"/once"})


@pytest.fixture
def title_meta_site(native_project):
    site = Site(native_project)
    described = dict(meta_name_1="description", meta_content_1="Text", title_1="Title")
    site.url("/complete", **described)
    site.url("/bare", title_1="")
    site.url("/bare-noindex", title_1="", meta_name_1="robots", meta_content_1="noindex")
    site.url("/bare-canonicalised", title_1="", is_canonicalised=1)
    site.url("/script.js", title_1="", content_type="application/javascript")
    site.url("/gone", title_1="", response_code=404)
    site.link("/complete", "/gone", 1, nofollow=1)
    return site.save()


MISSING_BOTH = [(BASE + "/bare", "Missing Title"), (BASE + "/bare", "Missing Meta Description")]


def issues(rows) -> list[tuple[str, str]]:
    return [(row["Address"], row["Issue"]) for row in rows]


@pytest.mark.parametrize("options", LOADS)
def test_title_meta_audit_follows_the_missing_filters(title_meta_site, tmp_path, options):
    with load(title_meta_site, options, tmp_path) as crawl:
        assert issues(crawl.title_meta_audit()) == MISSING_BOTH


@pytest.mark.parametrize("profile", ["portable", "full"])
def test_title_meta_audit_of_a_cache_without_its_source(title_meta_site, tmp_path, profile):
    target = tmp_path / "portable.duckdb"
    with load(title_meta_site, LOADS[1], tmp_path) as crawl:
        crawl.export_duckdb(str(target), profile=profile)
    with Crawl.from_duckdb(str(target)) as cached:
        assert issues(cached.title_meta_audit()) == MISSING_BOTH


def test_cache_without_issues_stores_an_empty_title_meta_audit(native_project, tmp_path):
    site = Site(native_project)
    site.url("/complete", title_1="Title", meta_name_1="description", meta_content_1="Text")
    target = tmp_path / "portable.duckdb"
    with load(site.save(), LOADS[1], tmp_path) as crawl:
        crawl.export_duckdb(str(target))
    with Crawl.from_duckdb(str(target)) as cached:
        assert cached.title_meta_audit() == []


@pytest.mark.parametrize("options", LOADS)
def test_source_reads_of_the_reports_do_not_depend_on_column_case(
    title_meta_site, tmp_path, options
):
    with load(title_meta_site, options, tmp_path) as crawl:
        summary = crawl.summary()
        assert summary["broken_pages"] == 1
        assert summary["broken_inlinks"] == 1
        assert summary["nofollow_inlinks"] == 1
        for report in (crawl.broken_inlinks_report(), crawl.nofollow_inlinks_report()):
            assert [row["Source"] for row in report] == [BASE + "/complete"]
        assert [(r["Address"], r["Inlinks"]) for r in crawl.broken_links_report()] == [
            (BASE + "/gone", 1)
        ]


# 2026-06-01, in milliseconds.
CRAWLED = 1_780_272_000_000


@pytest.fixture
def refresh_and_expiry_site(native_project):
    site = Site(native_project)

    def robots(path, content):
        site.url(path, timestamp=CRAWLED, meta_name_1="robots", meta_content_1=content)

    robots("/expired", "unavailable_after: 2020-01-01")
    robots("/expired-rfc850", "unavailable_after: Friday, 25-Jun-10 15:00:00 PST")
    robots("/later", "unavailable_after: 2040-01-01")
    robots("/unreadable", "unavailable_after: soon")
    site.url("/expired-header", timestamp=CRAWLED,
             x_robot_tag_1="unavailable_after: 25 Jun 2010 15:00:00 GMT")
    site.url("/other-meta", timestamp=CRAWLED, meta_name_1="note",
             meta_content_1="unavailable_after: 2020-01-01")
    site.url("/refresh-header", timestamp=CRAWLED, is_redirect=1)
    site.url("/refresh-header-self", timestamp=CRAWLED, is_redirect=1,
             is_self_ref_meta_refresh=1)
    return site.save()


@pytest.mark.parametrize("options", LOADS)
def test_past_unavailable_after_and_header_refresh_are_not_indexable(
    refresh_and_expiry_site, tmp_path, options
):
    expected = {
        "/expired": "Unavailable After",
        "/expired-rfc850": "Unavailable After",
        "/expired-header": "Unavailable After",
        "/refresh-header": "Redirected",
    }
    indexable = {"/later", "/unreadable", "/other-meta", "/refresh-header-self"}
    with load(refresh_and_expiry_site, options, tmp_path) as crawl:
        for tab in ("internal_all", "page_titles_all"):
            rows = {r["Address"].replace(BASE, ""): r for r in crawl.tab(tab)}
            assert {
                path: row["Indexability Status"]
                for path, row in rows.items() if row["Indexability"] == "Non-Indexable"
            } == expected, tab
            assert set(rows) == set(expected) | indexable
        check(crawl, "Meta Description", "Missing", indexable)


@pytest.fixture
def keyword_and_heading_site(native_project):
    site = Site(native_project)
    site.url("/upper", meta_name_1="keywords", meta_content_1="Alpha, Beta")
    site.url("/lower", meta_name_1="keywords", meta_content_1="alpha, beta")
    site.url("/second-h1", title_1="Same", h1_1="Other", h1_2="SAME")
    return site.save()


@pytest.mark.parametrize("options", LOADS)
def test_keyword_case_and_the_second_h1(keyword_and_heading_site, tmp_path, options):
    with load(keyword_and_heading_site, options, tmp_path) as crawl:
        check(crawl, "Meta Keywords", "Duplicate", {"/upper", "/lower"})
        check(crawl, "Page Titles", "Same as H1", {"/second-h1"})


@pytest.fixture
def no_response_site(native_project):
    site = Site(native_project)
    site.url("/page")
    site.url("/timeout", response_code=0, content_type="")
    site.url("/blocked", response_code=0, content_type="", blocked_by_robots_txt=1)
    for path, values in (
        ("/image.png", dict(content_type="image/png")),
        ("/moved.png", dict(response_code=301)),
        ("/gone.png", dict(response_code=404, content_type="image/png")),
    ):
        site.url(path, **values)
        site.link("/page", path, 4, alt_text="a" * 101)
    site.url("http://localhost:8000/dev", is_internal=0)
    site.link("/page", "http://localhost:8000/dev", 1)
    site.link("http://localhost:8000/dev", "http://localhost:8000/dev", 1)
    return site.save()


@pytest.mark.parametrize("options", LOADS)
def test_internal_no_response_report_and_link_populations(no_response_site, tmp_path, options):
    with load(no_response_site, options, tmp_path) as crawl:
        tab = crawl.tab("response_codes_internal_no_response")
        assert paths(tab) == {"/timeout"}
        assert tab.count() == 1
        assert edges(crawl.tab("images_with_alt_text_over_x_characters")) == {
            ("/page", "/image.png"), ("/page", "/moved.png")
        }
        assert edges(crawl.tab("outlinks_to_localhost")) == {
            ("/page", "http://localhost:8000/dev")
        }


def test_portable_cache_without_source_counts_internal_no_response(no_response_site, tmp_path):
    target = tmp_path / "portable.duckdb"
    with load(no_response_site, LOADS[1], tmp_path) as crawl:
        crawl.export_duckdb(str(target))
    name = "response_codes_internal_no_response"
    with Crawl.from_duckdb(str(target)) as cached:
        assert cached.tab(name).count() == 1
        assert cached.tab_counts([name]) == {name: 1}
        assert paths(cached._backend.tab_rows(name, 10)) == {"/timeout"}


@pytest.mark.parametrize("options", LOADS)
def test_standalone_none_survives_a_preview_directive(native_project, tmp_path, options):
    site = Site(native_project)
    site.url("/none-first", meta_name_1="robots", meta_content_1="none, max-image-preview:none")
    site.url("/none-last", meta_name_1="robots", meta_content_1="max-image-preview: none, NONE")
    site.url("/preview-only", meta_name_1="robots", meta_content_1="max-image-preview: none")
    site.url("/header", x_robot_tag_1="none, max-image-preview:none")
    site.url("/agent-header", x_robot_tag_1="googlebot: none")
    with load(site.save(), options, tmp_path) as crawl:
        rows = {r["Address"].replace(BASE, ""): r for r in crawl.tab("internal_all")}
        assert {path for path, row in rows.items() if row["Indexability"] == "Non-Indexable"} == {"/none-first", "/none-last", "/header", "/agent-header"}
        check(crawl, "Meta Description", "Missing", {"/preview-only"})


@pytest.mark.parametrize("options", LOADS)
def test_expiry_compares_each_pages_own_crawl_timestamp(native_project, tmp_path, options):
    from datetime import datetime, timezone
    site = Site(native_project)
    for prefix, directive in (("meta", {"meta_name_1": "robots", "meta_content_1": "unavailable_after: 2026-12-01"}),
                              ("header", {"x_robot_tag_1": "unavailable_after: 2026-12-01"})):
        for suffix, day in (("before", "2026-11-30"), ("same", "2026-12-01"), ("after", "2026-12-02")):
            stamp = int(datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp() * 1000)
            site.url(f"/{prefix}-{suffix}", timestamp=stamp, **directive)
    with load(site.save(), options, tmp_path) as crawl:
        rows = {r["Address"].replace(BASE, ""): r for r in crawl.tab("internal_all")}
        assert {path for path, row in rows.items() if row["Indexability Status"] == "Unavailable After"} == {"/meta-after", "/header-after"}
        check(crawl, "Meta Description", "Missing", {"/meta-before", "/meta-same", "/header-before", "/header-same"})
