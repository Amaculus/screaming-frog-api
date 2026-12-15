"""The crawl settings that change what the Spider's filters list."""
from __future__ import annotations

import zipfile

import pytest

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


@pytest.mark.parametrize("document", [
    b"[]",
    b"[1]",
    b"null",
    b'"text"',
    b"7",
    b'{"crawlConfig": "no", "spiderStructuredDataConfig": [1]}',
    b'{"crawlConfig": [1], "spiderStructuredDataConfig": 3}',
    b'{"spiderStructuredDataConfig": {"extractJsonLd": "yes", "extractMicrodata": {},'
    b' "extractRdfa": 1}}',
    pytest.param(b"[" * 100_000 + b"]" * 100_000, id="deep-array"),
    pytest.param(b'{"a":' * 100_000 + b"1" + b"}" * 100_000, id="deep-object"),
])
def test_hostile_json_configuration_keeps_the_defaults(tmp_path, document) -> None:
    path = _archive(tmp_path, "spiderconfig.json", document)
    assert read_crawl_settings(path) == CrawlSettings()


@pytest.mark.parametrize("name", ["spiderconfig.json", "spiderconfig"])
def test_a_corrupt_compressed_member_keeps_the_defaults(tmp_path, name) -> None:
    path = tmp_path / "crawl.dbseospider"
    member = f"serialised_data/{name}"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member, b"x" * 4000)
    data = bytearray(path.read_bytes())
    start = 30 + len(member)  # the local file header, then the deflate stream
    data[start : start + 4] = b"\xff\xff\xff\xff"
    path.write_bytes(bytes(data))
    assert read_crawl_settings(path) == CrawlSettings()
