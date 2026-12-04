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

    def link(self, source: str, target: str, link_type: int, **values) -> None:
        row = dict(src_id=self._id(source if "://" in source else BASE + source),
                   dst_id=self._id(target if "://" in target else BASE + target),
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
