"""Read the few crawl settings that change which rows the Spider's filters list.

SEO Spider stores the configuration of a crawl beside its database, in
``serialised_data``: ``spiderconfig.json`` since SF 25, a Java-serialised
``spiderconfig`` before that. A setting that cannot be read keeps the Spider's
default.
"""
from __future__ import annotations

import json
import logging
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)

_JSON_NAME = "spiderconfig.json"
_JAVA_NAME = "spiderconfig"
_CRAWL_CLASS = "seo.spider.config.SpiderCrawlConfig"
_STRUCTURED_DATA_CLASS = "seo.spider.config.SpiderStructuredDataConfig"
_PRIMITIVE_SIZES = {"B": 1, "C": 2, "D": 8, "F": 4, "I": 4, "J": 8, "S": 2, "Z": 1}


@dataclass(frozen=True)
class CrawlSettings:
    # "Ignore Non-Indexable URLs for On-Page Filters"
    ignore_non_indexable: bool = True
    # "Ignore Paginated URLs for Duplicate Filters"
    ignore_paginated_duplicates: bool = True
    # False only when the configuration says no format was extracted.
    structured_data_extracted: Optional[bool] = None


def read_crawl_settings(source: Path | str) -> CrawlSettings:
    """Settings of the crawl at ``source`` (archive, project folder or database)."""
    try:
        found = _find_config(Path(source))
        if found is None:
            return CrawlSettings()
        name, data = found
        return _from_json(data) if name == _JSON_NAME else _from_java(data)
    # The settings are optional and the stored bytes are not ours: a damaged
    # archive or document must not make the crawl unreadable.
    except Exception:
        logger.warning("Crawl configuration unreadable; using SEO Spider defaults", exc_info=True)
        return CrawlSettings()


def _find_config(source: Path) -> Optional[tuple[str, bytes]]:
    if source.is_file() and zipfile.is_zipfile(source):
        with zipfile.ZipFile(source) as archive:
            members = {
                member.rsplit("/", 1)[-1]: member
                for member in archive.namelist()
                if member.rsplit("/", 2)[-2:-1] == ["serialised_data"]
            }
            for name in (_JSON_NAME, _JAVA_NAME):
                if name in members:
                    return name, archive.read(members[name])
        return None
    # A project folder, or a database folder or file inside one.
    for folder in [source, *source.parents][:4]:
        for name in (_JSON_NAME, _JAVA_NAME):
            path = folder / "serialised_data" / name
            if path.is_file():
                return name, path.read_bytes()
    return None


def _from_json(data: bytes) -> CrawlSettings:
    config = _section(json.loads(data.decode("utf-8")))
    crawl = _section(config.get("crawlConfig"))
    structured = _section(config.get("spiderStructuredDataConfig"))
    formats = [structured.get(key) for key in ("extractJsonLd", "extractMicrodata", "extractRdfa")]
    formats = [value if isinstance(value, bool) else None for value in formats]
    return CrawlSettings(
        ignore_non_indexable=crawl.get("ignoreNonIndexableUrlsForIssues") is not False,
        ignore_paginated_duplicates=crawl.get("ignorePaginatedUrlsForDuplicateFilters") is not False,
        structured_data_extracted=None if None in formats else any(formats),
    )


def _section(value: object) -> dict:
    return value if isinstance(value, dict) else {}


def _from_java(data: bytes) -> CrawlSettings:
    crawl = _java_booleans(data, _CRAWL_CLASS)
    structured = _java_booleans(data, _STRUCTURED_DATA_CLASS)
    formats = [structured.get(key) for key in ("mExtractJsonLd", "mExtractMicrodata", "mExtractRdfa")]
    return CrawlSettings(
        ignore_non_indexable=crawl.get("mIgnoreNonIndexableUrlsForIssues", True),
        ignore_paginated_duplicates=crawl.get("mIgnorePaginatedUrlsForDuplicateFilters", True),
        structured_data_extracted=None if None in formats else any(formats),
    )


def _java_booleans(data: bytes, class_name: str) -> dict[str, bool]:
    """Boolean fields of the first object of ``class_name`` in a Java stream.

    The first object of a class follows its class descriptor, and its primitive
    values come first, in descriptor order. Only a class without a serialised
    superclass or write annotation is read; anything else yields no fields.
    """
    name = class_name.encode("utf-8")
    start = data.find(b"r" + len(name).to_bytes(2, "big") + name)
    if start < 0:
        return {}
    position = start + 3 + len(name) + 8  # serialVersionUID
    flags = data[position]
    count = int.from_bytes(data[position + 1 : position + 3], "big")
    position += 3
    fields: list[tuple[str, str]] = []
    for _ in range(count):
        kind = chr(data[position])
        length = int.from_bytes(data[position + 1 : position + 3], "big")
        field = data[position + 3 : position + 3 + length].decode("utf-8")
        position += 3 + length
        if kind in "L[":  # followed by the type string, new or a back reference
            if data[position] == 0x74:
                position += 3 + int.from_bytes(data[position + 1 : position + 3], "big")
            elif data[position] == 0x71:
                position += 5
            else:
                return {}
        fields.append((kind, field))
    # SC_SERIALIZABLE only, end of annotation, null superclass.
    if flags != 0x02 or data[position : position + 2] != b"\x78\x70":
        return {}
    position += 2
    values: dict[str, bool] = {}
    for kind, field in fields:
        if kind not in _PRIMITIVE_SIZES:
            continue
        if kind == "Z":
            if data[position] not in (0, 1):
                return {}
            values[field] = bool(data[position])
        position += _PRIMITIVE_SIZES[kind]
    return values
