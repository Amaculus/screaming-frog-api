"""The crawl settings that change what the Spider's filters list."""
from __future__ import annotations

import zipfile

from screamingfrog.db.crawl_config import CrawlSettings, read_crawl_settings


def _utf(text: str) -> bytes:
    return len(text).to_bytes(2, "big") + text.encode()


def _java_object(class_name: str, fields: list[tuple[str, str]], values: bytes) -> bytes:
    """TC_OBJECT of a serialisable class without superclass, as Java writes it."""
    descriptor = b"r" + _utf(class_name) + (1).to_bytes(8, "big") + b"\x02"
    descriptor += len(fields).to_bytes(2, "big")
    for kind, name in fields:
        descriptor += kind.encode() + _utf(name)
        if kind in "L[":
            descriptor += b"t" + _utf("Ljava/lang/String;")
    return b"s" + descriptor + b"xp" + values


def _java_config(ignore_non_indexable: bool, ignore_paginated: bool) -> bytes:
    # primitive values come first, in descriptor order: a long, then booleans
    crawl = _java_object(
        "seo.spider.config.SpiderCrawlConfig",
        [("J", "mAjaxTimeoutMillis"), ("Z", "mIgnoreNonIndexableUrlsForIssues"),
         ("Z", "mIgnorePaginatedUrlsForDuplicateFilters"), ("L", "mName")],
        (5000).to_bytes(8, "big") + bytes([ignore_non_indexable, ignore_paginated]),
    )
    structured = _java_object(
        "seo.spider.config.SpiderStructuredDataConfig",
        [("Z", "mExtractJsonLd"), ("Z", "mExtractMicrodata"), ("Z", "mExtractRdfa")],
        bytes([0, 0, 0]),
    )
    return b"\xac\xed\x00\x05" + crawl + structured


def _archive(tmp_path, name: str, data: bytes):
    path = tmp_path / "crawl.dbseospider"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(f"serialised_data/{name}", data)
    return path


def test_json_configuration(tmp_path) -> None:
    path = _archive(tmp_path, "spiderconfig.json", (
        b'{"crawlConfig": {"ignoreNonIndexableUrlsForIssues": false},'
        b' "spiderStructuredDataConfig": {"extractJsonLd": true,'
        b' "extractMicrodata": false, "extractRdfa": false}}'
    ))
    assert read_crawl_settings(path) == CrawlSettings(False, True, True)


def test_java_serialised_configuration(tmp_path) -> None:
    path = _archive(tmp_path, "spiderconfig", _java_config(False, True))
    assert read_crawl_settings(path) == CrawlSettings(False, True, False)
    path = _archive(tmp_path, "spiderconfig", _java_config(True, False))
    assert read_crawl_settings(path) == CrawlSettings(True, False, False)


def test_a_project_folder_and_its_database_find_the_configuration(tmp_path) -> None:
    (tmp_path / "serialised_data").mkdir()
    (tmp_path / "serialised_data" / "spiderconfig").write_bytes(_java_config(False, False))
    database = tmp_path / "results_x" / "sql"
    database.parent.mkdir()
    database.write_bytes(b"")
    for source in (tmp_path, database.parent, database):
        assert read_crawl_settings(source) == CrawlSettings(False, False, False)


def test_unreadable_configuration_keeps_the_defaults(tmp_path) -> None:
    assert read_crawl_settings(tmp_path / "missing.dbseospider") == CrawlSettings()
    for name, data in (("spiderconfig.json", b"{broken"), ("spiderconfig", b"\xac\xed")):
        assert read_crawl_settings(_archive(tmp_path, name, data)) == CrawlSettings()
