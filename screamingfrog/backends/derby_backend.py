from __future__ import annotations

import atexit
import gzip
import hashlib
import json
import logging
import os
import re
import shutil
import tempfile
import threading
import weakref
import zipfile
import zlib
from collections import defaultdict
from contextvars import ContextVar
from itertools import chain
from pathlib import Path
from typing import Any, Iterator, Optional, Sequence
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

from screamingfrog.backends.base import CrawlBackend
from screamingfrog.exceptions import PageSpeedAuditMissingError
from screamingfrog.backends.matching import filter_value_matches
from screamingfrog.db.derby import (
    ensure_java_home,
    extract_dbseospider,
    find_derby_db_root,
    resolve_derby_jars,
)
from screamingfrog.filters.hreflang import PAGE_FILTER_NAMES
from screamingfrog.filters.names import make_tab_filename, normalize_name
from screamingfrog.db.crawl_config import CrawlSettings, read_crawl_settings
from screamingfrog.filters.link_reports import LINK_REPORTS
from screamingfrog.filters.population import (
    MAPPING_EXPRESSIONS,
    TAB_POPULATIONS,
    indexable_sql,
    paginated_sql,
    population_sql,
)
from screamingfrog.filters.registry import get_filter
from screamingfrog.filters.unavailable import find_past_unavailable
from screamingfrog.models import InternalPage, Link

logger = logging.getLogger(__name__)
_LIVE_BACKENDS: "weakref.WeakSet[DerbyBackend]" = weakref.WeakSet()
_LIVE_BACKENDS_LOCK = threading.Lock()


def _close_all_live_backends() -> None:
    global _TK_ROOT
    with _LIVE_BACKENDS_LOCK:
        backends = list(_LIVE_BACKENDS)
    for backend in backends:
        try:
            backend.close()
        except Exception:
            continue
    root = globals().get("_TK_ROOT")
    if root is not None:
        try:
            root.destroy()
        except Exception:
            pass
        _TK_ROOT = None
        globals().get("_TK_FONT_CACHE", {}).clear()


atexit.register(_close_all_live_backends)


_INTERNAL_MAPPING_KEY = "internal_all.csv"
_CHAIN_TAB_KEYS = {
    "redirect_chains.csv",
    "redirect_and_canonical_chains.csv",
    "canonical_chains.csv",
    "redirects.csv",
}
_COOKIE_TAB_KEYS = {
    "all_cookies.csv",
    "cookie_summary.csv",
}
_HTTP_HEADER_TAB_KEYS = {
    "http_header_summary.csv",
}
_HREFLANG_MULTIMAP_TAB_KEYS = {
    "hreflang_missing_return_links.csv",
    "hreflang_inconsistent_language_return_links.csv",
    "hreflang_non_canonical_return_links.csv",
    "hreflang_no_index_return_links.csv",
}
# "HTML hreflang 1", "HTTP hreflang 2 URL", "Sitemap hreflang 1": one pair of
# columns per annotation, as many as the page with most of them needs.
_HREFLANG_SLOT_RE = re.compile(r"^(HTML|HTTP|Sitemap) hreflang (\d+)( URL)?$")
_HREFLANG_SLOT_KINDS = ("HTML", "HTTP", "Sitemap")
_HREFLANG_LINK_KINDS = {13: "HTML", 12: "HTTP"}
# Slots a tab always carries, whatever the crawl holds.
_HREFLANG_MIN_SLOTS = {"HTML": 2, "HTTP": 1, "Sitemap": 1}
_IMPLICIT_GUI_FILTER_BY_TAB_KEY = {
    "hreflang_multiple_entries.csv": ("Hreflang", "Multiple Entries"),
    "hreflang_not_using_canonical.csv": ("Hreflang", "Not Using Canonical"),
    "hreflang_noindex_return_links.csv": ("Hreflang", "Noindex Return Links"),
    "hreflang_inconsistent_language_region_return_links.csv": (
        "Hreflang",
        "Inconsistent Language & Region Return Links",
    ),
    "hreflang_missing_self_reference.csv": ("Hreflang", "Missing Self Reference"),
    "hreflang_missing_xdefault.csv": ("Hreflang", "Missing X-Default"),
    "hreflang_missing_x-default.csv": ("Hreflang", "Missing X-Default"),
    # A report named after a GUI filter lists what the filter lists. Only
    # filters established against Spider exports are here.
    "canonicals_canonicalised.csv": ("Canonicals", "Canonicalised"),
    "canonicals_contains_canonical.csv": ("Canonicals", "Contains Canonical"),
    "canonicals_missing.csv": ("Canonicals", "Missing"),
    "canonicals_multiple.csv": ("Canonicals", "Multiple"),
    "canonicals_multiple_conflicting.csv": ("Canonicals", "Multiple Conflicting"),
    "canonicals_nonindexable_canonical.csv": ("Canonicals", "Non-Indexable Canonical"),
    "canonicals_self_referencing.csv": ("Canonicals", "Self Referencing"),
    "page_titles_over_60_characters.csv": ("Page Titles", "Over X Characters"),
    "page_titles_below_30_characters.csv": ("Page Titles", "Below X Characters"),
    "meta_description_over_155_characters.csv": ("Meta Description", "Over X Characters"),
    "meta_description_below_70_characters.csv": ("Meta Description", "Below X Characters"),
    "h1_over_70_characters.csv": ("H1", "Over X Characters"),
    "h2_over_70_characters.csv": ("H2", "Over X Characters"),
    "pagination_contains_pagination.csv": ("Pagination", "Contains Pagination"),
    "pagination_first_page.csv": ("Pagination", "First Page"),
    "pagination_paginated_2_pages.csv": ("Pagination", "Paginated 2+ Pages"),
    "canonicals_contains_fragment_url.csv": ("Canonicals", "Contains Fragment URL"),
    "directives_follow.csv": ("Directives", "Follow"),
    "directives_index.csv": ("Directives", "Index"),
    "directives_maximagepreview.csv": ("Directives", "Max-Image-Preview"),
    "directives_maxsnippet.csv": ("Directives", "Max-Snippet"),
    "directives_maxvideopreview.csv": ("Directives", "Max-Video-Preview"),
    "directives_noarchive.csv": ("Directives", "NoArchive"),
    "directives_noimageindex.csv": ("Directives", "NoImageIndex"),
    "directives_noodp.csv": ("Directives", "NoODP"),
    "directives_nosnippet.csv": ("Directives", "NoSnippet"),
    "directives_notranslate.csv": ("Directives", "NoTranslate"),
    "directives_noydir.csv": ("Directives", "NoYDIR"),
    "directives_nofollow.csv": ("Directives", "Nofollow"),
    "directives_noindex.csv": ("Directives", "Noindex"),
    "directives_none.csv": ("Directives", "None"),
    "directives_refresh.csv": ("Directives", "Refresh"),
    "directives_unavailable_after.csv": ("Directives", "Unavailable_After"),
    "h1_alt_text_in_h1.csv": ("H1", "Alt Text in H1"),
    "h1_duplicate.csv": ("H1", "Duplicate"),
    "h1_missing.csv": ("H1", "Missing"),
    "h1_multiple.csv": ("H1", "Multiple"),
    "h1_nonsequential.csv": ("H1", "Non-Sequential"),
    "h2_duplicate.csv": ("H2", "Duplicate"),
    "h2_missing.csv": ("H2", "Missing"),
    "h2_multiple.csv": ("H2", "Multiple"),
    "h2_nonsequential.csv": ("H2", "Non-Sequential"),
    "hreflang_contains_hreflang.csv": ("Hreflang", "Contains hreflang"),
    "images_alt_text_over_100_characters.csv": ("Images", "Alt Text Over X Characters"),
    "images_missing_alt_attribute.csv": ("Images", "Missing Alt Attribute"),
    "images_missing_alt_text.csv": ("Images", "Missing Alt Text"),
    "images_missing_size_attributes.csv": ("Images", "Missing Size Attributes"),
    "images_over_100_kb.csv": ("Images", "Over X KB"),
    "meta_description_duplicate.csv": ("Meta Description", "Duplicate"),
    "meta_description_missing.csv": ("Meta Description", "Missing"),
    "meta_description_outside_head.csv": ("Meta Description", "Outside <head>"),
    "meta_keywords_missing.csv": ("Meta Keywords", "Missing"),
    "meta_keywords_multiple.csv": ("Meta Keywords", "Multiple"),
    "page_titles_duplicate.csv": ("Page Titles", "Duplicate"),
    "page_titles_missing.csv": ("Page Titles", "Missing"),
    "page_titles_multiple.csv": ("Page Titles", "Multiple"),
    "page_titles_outside_head.csv": ("Page Titles", "Outside <head>"),
    "page_titles_same_as_h1.csv": ("Page Titles", "Same as H1"),
    "response_codes_blocked_by_robots_txt.csv": ("Response Codes", "Blocked by Robots.txt"),
    "response_codes_client_error_(4xx).csv": ("Response Codes", "Client Error (4xx)"),
    "response_codes_external_blocked_by_robots_txt.csv": ("Response Codes", "External Blocked by Robots.txt"),
    "response_codes_external_client_error_(4xx).csv": ("Response Codes", "External Client Error (4xx)"),
    "response_codes_external_no_response.csv": ("Response Codes", "External No Response"),
    "response_codes_external_redirection_(3xx).csv": ("Response Codes", "External Redirection (3xx)"),
    "response_codes_external_server_error_(5xx).csv": ("Response Codes", "External Server Error (5xx)"),
    "response_codes_external_success_(2xx).csv": ("Response Codes", "External Success (2xx)"),
    "response_codes_internal_blocked_resource.csv": ("Response Codes", "Internal Blocked Resource"),
    "response_codes_internal_blocked_by_robots_txt.csv": ("Response Codes", "Internal Blocked by Robots.txt"),
    "response_codes_internal_client_error_(4xx).csv": ("Response Codes", "Internal Client Error (4xx)"),
    "response_codes_internal_no_response.csv": ("Response Codes", "Internal No Response"),
    "response_codes_internal_redirection_(3xx).csv": ("Response Codes", "Internal Redirection (3xx)"),
    "response_codes_internal_redirection_(meta_refresh).csv": ("Response Codes", "Internal Redirection (Meta Refresh)"),
    "response_codes_internal_server_error_(5xx).csv": ("Response Codes", "Internal Server Error (5xx)"),
    "response_codes_internal_success_(2xx).csv": ("Response Codes", "Internal Success (2xx)"),
    "response_codes_no_response.csv": ("Response Codes", "No Response"),
    "response_codes_redirection_(3xx).csv": ("Response Codes", "Redirection (3xx)"),
    "response_codes_redirection_(meta_refresh).csv": ("Response Codes", "Redirection (Meta Refresh)"),
    "response_codes_server_error_(5xx).csv": ("Response Codes", "Server Error (5xx)"),
    "response_codes_success_(2xx).csv": ("Response Codes", "Success (2xx)"),
}
_LANGUAGE_TAB_KEYS = {
    "spelling_and_grammar_errors.csv",
    "spelling_and_grammar_errors_report_summary.csv",
}
_STRUCTURED_DATA_TAB_KEYS = {
    "structured_data_all.csv",
    "structured_data_contains_structured_data.csv",
    "structured_data_jsonld_urls.csv",
    "structured_data_microdata_urls.csv",
    "structured_data_missing.csv",
    "structured_data_parse_errors.csv",
    "structured_data_rdfa_urls.csv",
    "structured_data_rich_result_feature_detected.csv",
    "structured_data_rich_result_validation_errors.csv",
    "structured_data_rich_result_validation_warnings.csv",
    "structured_data_validation_errors.csv",
    "structured_data_validation_warnings.csv",
    "structured_data_parse_error_report.csv",
    "contains_structured_data_detailed_report.csv",
    "jsonld_urls_detailed_report.csv",
    "microdata_urls_detailed_report.csv",
    "rdfa_urls_detailed_report.csv",
    "validation_errors_detailed_report.csv",
    "validation_warnings_detailed_report.csv",
}
_ACCESSIBILITY_TAB_KEYS = {
    "accessibility_violations_summary.csv",
    "all_incomplete.csv",
    "all_violations.csv",
    "best_practice_all_incomplete.csv",
    "best_practice_all_violations.csv",
    "wcag_2_0_a_all_incomplete.csv",
    "wcag_2_0_a_all_violations.csv",
    "wcag_2_0_aa_all_incomplete.csv",
    "wcag_2_0_aa_all_violations.csv",
    "wcag_2_0_aaa_all_incomplete.csv",
    "wcag_2_0_aaa_all_violations.csv",
    "wcag_2_1_aa_all_incomplete.csv",
    "wcag_2_1_aa_all_violations.csv",
    "wcag_2_2_aa_all_incomplete.csv",
    "wcag_2_2_aa_all_violations.csv",
}
# ---------------------------------------------------------------------------
# PageSpeed/Lighthouse audit-id mapping — PINNED TO SPIDER 22.2 (PSI payloads
# with Lighthouse <= 12 audit ids).
#
# Screaming Frog 23.0 ships Lighthouse 13, which RETIRED, RENAMED and
# CONSOLIDATED audits (e.g. the separate image audits merged into a single
# "Improve Image Delivery" insight). A renamed id used to fail SILENTLY here:
# audits.get(id) -> None -> empty tab, indistinguishable from a clean page.
# _iter_pagespeed_detail_rows/_iter_pagespeed_coverage_rows now raise a
# PageSpeedAuditMissingError when an expected id is absent from every crawled
# PSI payload (Lighthouse returns ALL audits, passing or not, so a missing id
# means rename/retire — not a healthy page).
#
# When upgrading the pinned Spider version: re-verify EVERY id below against a
# fresh crawl's APP.PAGE_SPEED_API payloads before changing the pin.
# ---------------------------------------------------------------------------
PAGESPEED_PINNED_SPIDER_VERSION = "22.2 (insight audits: 25.2)"
PAGESPEED_AUDIT_IDS: dict[str, str] = {
    "avoid_excessive_dom_size_report.csv": "dom-size",
    "avoid_large_layout_shifts_report.csv": "layout-shifts",
    "avoid_serving_legacy_javascript_to_modern_browsers_report.csv": "legacy-javascript",
    "reduce_javascript_execution_time_report.csv": "bootup-time",
    "serve_static_assets_with_an_efficient_cache_policy_report.csv": "uses-long-cache-ttl",
    "illegible_font_size_report.csv": "font-size",
    "image_elements_do_not_have_explicit_width_and_height_report.csv": "unsized-images",
    "defer_offscreen_images_report.csv": "offscreen-images",
    "use_video_formats_for_animated_content_report.csv": "efficient-animated-content",
    "css_coverage_summary.csv": "unused-css-rules",
    "js_coverage_summary.csv": "unused-javascript",
}

# The opportunities summary resolves FIFTEEN audits in one pass, keyed by the
# label Screaming Frog prints rather than by a tab name, so it needs its own
# pinned dict. Same contract as PAGESPEED_AUDIT_IDS above: re-verify every id
# against a fresh crawl's payloads before moving the pin.
#
# This tab fails worse than the others when an id goes stale. The detail tabs go
# empty, which at least looks like an absence; this one emits one zero-filled row
# per label, so a renamed audit produces a COMPLETE-LOOKING table of zeros that a
# consumer cannot tell apart from a fast site.
PAGESPEED_OPPORTUNITY_AUDIT_IDS: dict[str, str] = {
    "Reduce Unused JavaScript": "unused-javascript",
    "Reduce Unused CSS": "unused-css-rules",
    "Eliminate Render-Blocking Resources": "render-blocking-resources",
    "Properly Size Images": "uses-responsive-images",
    "Defer Offscreen Images": "offscreen-images",
    "Minify CSS": "unminified-css",
    "Minify JavaScript": "unminified-javascript",
    "Efficiently Encode Images": "uses-optimized-images",
    "Serve Images in Next-Gen Formats": "modern-image-formats",
    "Enable Text Compression": "uses-text-compression",
    "Preload Key Requests": "uses-rel-preload",
    "Use Video Formats for Animated Content": "efficient-animated-content",
    "Avoid Serving Legacy JavaScript to Modern Browsers": "legacy-javascript",
    "Preconnect to Required Origins": "uses-rel-preconnect",
    "Avoid Multiple Page Redirects": "redirects",
}


# Lighthouse 13 (SF 23 and later) replaced these audits with "insight" audits.
# A report reads the insight audit when a payload has no audit of the old id.
# Reports without an entry lost their audit and still raise.
PAGESPEED_INSIGHT_AUDIT_IDS: dict[str, str] = {
    "avoid_excessive_dom_size_report.csv": "dom-size-insight",
    "avoid_large_layout_shifts_report.csv": "cls-culprits-insight",
    "avoid_serving_legacy_javascript_to_modern_browsers_report.csv": "legacy-javascript-insight",
    "serve_static_assets_with_an_efficient_cache_policy_report.csv": "cache-insight",
}
# The opportunities summary of an insight crawl, with the Spider's labels:
# label -> (audit id, how affected pages and savings are read).
PAGESPEED_INSIGHT_OPPORTUNITIES: dict[str, tuple[str, str]] = {
    "Use Efficient Cache Lifetimes": ("cache-insight", "cache"),
    "Render Blocking Requests": ("render-blocking-insight", "blocking"),
    "Forced Reflow": ("forced-reflow-insight", "reflow"),
    "Reduce Unused JavaScript": ("unused-javascript", "savings"),
    "Improve Image Delivery": ("image-delivery-insight", "bytes"),
    "Reduce Unused CSS": ("unused-css-rules", "savings"),
    "Legacy JavaScript": ("legacy-javascript-insight", "bytes"),
    "Minify CSS": ("unminified-css", "savings"),
    "Minify JavaScript": ("unminified-javascript", "savings"),
    # No export has shown these with a value: zero when no page is affected,
    # otherwise unknown.
    "Font Display": ("font-display-insight", "unverified"),
    "Preconnect Candidates": ("network-dependency-tree-insight", "preconnect"),
    "Duplicated JavaScript": ("duplicated-javascript-insight", "unverified"),
}


# PageSpeedAuditMissingError is imported at the top from screamingfrog.exceptions
# so consumers can catch it without importing a backend. Importing it here keeps
# `from ...derby_backend import PageSpeedAuditMissingError` working for anyone
# already doing that.


def _check_pagespeed_audit_seen(tab_key: str, audit_id: str, payloads: int, seen: int) -> None:
    if payloads > 0 and seen == 0:
        raise PageSpeedAuditMissingError(
            f"Lighthouse audit id '{audit_id}' (tab '{tab_key}') was not present in any "
            f"of {payloads} PSI payload(s). The mapping is pinned to Spider "
            f"{PAGESPEED_PINNED_SPIDER_VERSION}; a newer Spider/Lighthouse likely renamed or "
            f"retired this audit (SF 23.0 / Lighthouse 13 did exactly that). "
            f"Update PAGESPEED_AUDIT_IDS in derby_backend.py after verifying the new id."
        )


def _check_pagespeed_audits_seen(
    tab_key: str, audit_ids: Sequence[str], payloads: int, seen: dict[str, int]
) -> None:
    """Aggregate form of the check, for tabs resolving several audits at once.

    Any missing pinned id is treated as stale mapping once PSI payloads exist.
    Lighthouse includes audits whether they pass or fail; the opportunities
    summary would otherwise emit a complete-looking table of zeros for renamed
    audits. Reports every missing id rather than the first: a consolidation
    retires a whole family at once, and one-at-a-time reporting turns a single
    upgrade into several round trips.
    """
    if payloads <= 0:
        return
    missing = sorted({aid for aid in audit_ids if not seen.get(aid)})
    if not missing:
        return

    detail = (
        f"{len(missing)} of {len(set(audit_ids))} Lighthouse audit id(s) (tab "
        f"'{tab_key}') were not present in any of {payloads} PSI payload(s): "
        f"{', '.join(missing)}. The mapping is pinned to Spider "
        f"{PAGESPEED_PINNED_SPIDER_VERSION}; a newer Spider/Lighthouse likely "
        f"renamed or retired them (SF 23.0 / Lighthouse 13 did exactly that). "
        f"Update PAGESPEED_OPPORTUNITY_AUDIT_IDS in derby_backend.py after "
        f"verifying the new ids."
    )
    raise PageSpeedAuditMissingError(detail)


_PAGESPEED_TAB_KEYS = {
    "pagespeed_opportunities_summary.csv",
    *PAGESPEED_AUDIT_IDS,
}
_RICH_RESULTS_TAB_KEYS = {
    "google_rich_results_features_report.csv",
    "google_rich_results_features_summary_report.csv",
}
_URL_INSPECTION_TAB_KEYS = {
    "url_inspection_rich_results.csv",
}
_SERP_PIXEL_PROFILES = {
    "title": {
        "family": "Tahoma",
        "size": 14,
        "weight": "normal",
        "scale": 1.0543,
        "fallback_avg": 10.4817,
    },
    "description": {
        "family": "Arial",
        "size": 11,
        "weight": "normal",
        "scale": 0.9756,
        "fallback_avg": 6.3229,
    },
}
_CARBON_RATING_THRESHOLDS_MG = [
    (95.0, "A+"),
    (186.0, "A"),
    (341.0, "B"),
    (493.0, "C"),
    (656.0, "D"),
    (846.0, "E"),
    (1095.0, "F"),
]
_TK_ROOT: Any | None = None
_TK_FONT_CACHE: dict[tuple[str, int, str], Any] = {}
_CHAIN_MAX_HOPS = 10
_FETCH_BATCH_SIZE = 10000
_BLOB_FETCH_BATCH_SIZE = 1
_JSON_BLOB_CACHE: ContextVar[dict[bytes, dict[str, Any]] | None] = ContextVar(
    "sf_json_blob_cache", default=None
)
_APP_URLS_ENCODED_URL_RE = re.compile(r"(?i)\bAPP\.URLS\.ENCODED_URL\b")
# SF records the redirect edge in APP.LINKS under this link type. It is the only
# reliable destination source: response headers are persisted only when the
# crawl enabled "Store HTTP Headers", which is off by default.
REDIRECT_LINK_TYPE = 15
# Alias the mapping uses to expose that edge to the ``redirect_url`` extract.
_REDIRECT_TARGET_ALIAS = "LINK_REDIRECT_TARGET"
_DERBY_BOOLEAN_SQL_COLUMNS = {
    "BLOCKED_BY_ROBOTS_TXT",
    "CANONICAL_CONTAINS_FRAGMENT_URL",
    "CANONICAL_CONTAINS_INVALID_ATTRIBUTE",
    "CANONICAL_OUTSIDE_HEAD",
    "HREFLANG_OUTSIDE_HEAD",
    "IS_CANONICALISED",
    "IS_INTERNAL",
    "IS_REDIRECT",
    "LOADED_AS_A_RESOURCE",
    "META_DESCRIPTION_OUTSIDE_HEAD",
    "META_ROBOTS_OUTSIDE_HEAD",
    "NON_SEQUENTIAL_H1",
    "NON_SEQUENTIAL_H2",
    "TITLE_OUTSIDE_HEAD",
}


class DerbyBackend(CrawlBackend):
    """Backend that queries the Apache Derby database inside .dbseospider crawls."""

    # Derby starts failing around ~4000 expressions in one SELECT list. Keep
    # the internal projection limit conservative to leave headroom for rewrites.
    _DERBY_SELECT_LIMIT = 1000
    _INTERNAL_OVERFLOW_BATCH_SIZE = 100

    def __init__(
        self,
        db_path: str,
        mapping_path: Optional[str] = None,
        derby_jar: Optional[str] = None,
        work_dir: Optional[str] = None,
    ):
        self.db_path = Path(db_path)
        if not self.db_path.exists():
            raise FileNotFoundError(f"Crawl file not found: {self.db_path}")

        self._work_dir = Path(work_dir) if work_dir else None
        self._owned_work_dir: Path | None = None
        self._db_root = self._resolve_db_root()
        self._mapping = _load_mapping(mapping_path)
        self._table, self._column_map = _resolve_internal_mapping(self._mapping)
        self._conn = self._open_connection(derby_jar)
        try:
            self._past_unavailable = self._find_past_unavailable()
            if self._past_unavailable:
                # Write this crawl's values into the Indexability expressions.
                self._mapping = _load_mapping(mapping_path, self._past_unavailable)
            self._internal_columns = _fetch_column_names(self._conn, self._table)
            self._internal_is_internal_col = _resolve_column_name(
                self._internal_columns, "IS_INTERNAL"
            )
            self._internal_alias_map = _resolve_internal_alias_map(
                self._mapping, self._table, self._internal_columns
            )
            self._internal_header_extract_map = _resolve_internal_header_extract_map(
                self._mapping, self._table
            )
            self._internal_derived_map = _resolve_internal_derived_map(
                self._mapping, self._table
            )
            all_internal_expr_selects = _resolve_internal_expression_selects(
                self._mapping, self._table
            )
            self._existing_tables: frozenset[str] = _fetch_existing_tables(self._conn)
            self._known_table_columns: dict[str, frozenset[str]] = _fetch_table_column_sets(
                self._conn, self._existing_tables
            )
            self._internal_missing_expr_names = {
                csv_col
                for _alias, csv_col, expr in all_internal_expr_selects
                if _expression_references_absent_table(expr, self._existing_tables)
                or _expression_references_absent_column(
                    expr,
                    getattr(self, "_known_table_columns", {}),
                    default_table=self._table,
                )
            }
            self._internal_unavailable_expr_keys = {
                _normalize_key(csv_col) for csv_col in self._internal_missing_expr_names
            }
            self._internal_expr_selects = [
                (alias, csv_col, expr)
                for alias, csv_col, expr in all_internal_expr_selects
                if csv_col not in self._internal_missing_expr_names
            ]
            with _LIVE_BACKENDS_LOCK:
                _LIVE_BACKENDS.add(self)
        except Exception:
            try:
                self.close()
            except Exception:
                pass
            raise

    def _open_connection(self, derby_jar: str | None):
        self._derby_jars = resolve_derby_jars(derby_jar)
        return _connect_derby(self._db_root, self._derby_jars)

    def get_internal(self, filters: Optional[dict[str, Any]] = None) -> Iterator[InternalPage]:
        table_alias = "sf_internal"
        where_parts: list[str] = []
        params: list[Any] = []
        internal_clause = self._internal_only_clause()
        if internal_clause:
            where_parts.append(internal_clause)
        post_filters: dict[str, Any] = {}
        if filters:
            alias_map = getattr(self, "_internal_alias_map", None) or getattr(
                self, "_column_map", {}
            )
            where, filter_params, post_filters = _compile_internal_filters(
                filters,
                alias_map,
                getattr(self, "_internal_expr_selects", []),
                getattr(self, "_internal_header_extract_map", {}),
                getattr(self, "_internal_unavailable_expr_keys", set()),
            )
            if where:
                where_parts.append(where)
            params.extend(filter_params)
        where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""

        overflow_exprs: list[tuple[str, str, str]] = []
        key_col = self._internal_row_key_column()
        if self._internal_expr_selects:
            max_exprs = max(0, self._DERBY_SELECT_LIMIT - len(self._internal_columns))
            first_batch = self._internal_expr_selects[:max_exprs]
            overflow_exprs = self._internal_expr_selects[max_exprs:]
            select_parts = [f"{table_alias}.*"]
            select_parts.extend(
                f"{self._rewrite_internal_expression(expr, table_alias)} AS {alias}"
                for alias, _csv_col, expr in first_batch
            )
            sql = (
                f"SELECT {', '.join(select_parts)} "
                f"FROM {self._table} {table_alias}{where_sql}"
            )
        else:
            sql = f"SELECT * FROM {self._table}{where_sql}"
        if overflow_exprs and not key_col:
            raise ValueError("Unable to resolve internal row key column for Derby batching")
        cursor = self._conn.cursor()
        cursor.execute(sql, params)
        description = cursor.description or []
        columns = [desc[0] for desc in description] if description else list(self._internal_columns)
        column_set = {str(col) for col in columns}
        active_expr_aliases = [
            (alias, csv_col)
            for alias, csv_col, _ in self._internal_expr_selects
            if alias in column_set
        ]
        if overflow_exprs:
            active_expr_aliases.extend(
                (alias, csv_col)
                for alias, csv_col, _ in overflow_exprs
            )
        active_aliases = [
            (csv_col, db_col)
            for csv_col, db_col in self._internal_alias_map.items()
            if db_col in column_set
        ]
        header_blob_columns: dict[str, str] = {}
        for extract in self._internal_header_extract_map.values():
            blob_col = _header_extract_column(extract)
            actual_col = _resolve_column_name(columns, blob_col)
            if actual_col:
                header_blob_columns[blob_col] = actual_col

        key_col_name = _resolve_column_name(columns, key_col or "") if overflow_exprs else None
        key_index = columns.index(key_col_name) if key_col_name else None

        def build_page(
            row: tuple[Any, ...], overflow_values: dict[Any, dict[str, Any]] | None = None
        ) -> InternalPage | None:
            data = {col: val for col, val in zip(columns, row)}
            if overflow_values and key_col_name:
                row_key = data.get(key_col_name)
                if row_key is not None:
                    data.update(overflow_values.get(row_key, {}))
            for alias, csv_col in active_expr_aliases:
                value = data.pop(alias, None)
                data.setdefault(csv_col, value)
            for csv_col in getattr(self, "_internal_missing_expr_names", set()):
                data.setdefault(csv_col, None)
            # Expose CSV-style aliases (e.g., "Status Code") for mapped direct columns.
            for csv_col, db_col in active_aliases:
                data.setdefault(csv_col, data.get(db_col))
            if self._internal_header_extract_map:
                parsed_headers: dict[str, dict[str, list[str]]] = {}
                parsed_links: dict[str, list[dict[str, Any]]] = {}
                for csv_col, extract in self._internal_header_extract_map.items():
                    if csv_col in data:
                        continue
                    blob_col = _header_extract_column(extract)
                    actual_col = header_blob_columns.get(blob_col)
                    headers: dict[str, list[str]] = {}
                    links: list[dict[str, Any]] = []
                    if actual_col:
                        if blob_col not in parsed_headers:
                            parsed_headers[blob_col] = _headers_from_blob(data.get(actual_col))
                            parsed_links[blob_col] = _parse_link_headers(
                                parsed_headers[blob_col].get("link", [])
                            ) if parsed_headers[blob_col] else []
                        headers = parsed_headers.get(blob_col, {})
                        links = parsed_links.get(blob_col, [])
                    data[csv_col] = _extract_header_value(extract, headers, links)
            if post_filters and not _row_matches_filters(data, post_filters):
                return None
            return InternalPage.from_data(data, copy_data=False)

        if not overflow_exprs:
            for row in _iter_cursor_rows(cursor):
                page = build_page(row)
                if page is not None:
                    yield page
            return

        if key_col_name is None or key_index is None:
            raise ValueError("Unable to resolve internal row key column in Derby result set")
        row_buffer: list[tuple[Any, ...]] = []
        for row in _iter_cursor_rows(cursor):
            row_buffer.append(row)
            if len(row_buffer) < self._INTERNAL_OVERFLOW_BATCH_SIZE:
                continue
            overflow_values = self._fetch_internal_overflow_values(
                overflow_exprs,
                table_alias,
                where_sql,
                params,
                key_col_name,
                [buffered_row[key_index] for buffered_row in row_buffer],
            )
            for buffered_row in row_buffer:
                page = build_page(buffered_row, overflow_values)
                if page is not None:
                    yield page
            row_buffer = []
        if row_buffer:
            overflow_values = self._fetch_internal_overflow_values(
                overflow_exprs,
                table_alias,
                where_sql,
                params,
                key_col_name,
                [buffered_row[key_index] for buffered_row in row_buffer],
            )
            for buffered_row in row_buffer:
                page = build_page(buffered_row, overflow_values)
                if page is not None:
                    yield page

    def get_inlinks(self, url: str) -> Iterator[Link]:
        url_id = self._resolve_unique_url_id(url)
        if url_id is None:
            return iter(())
        sql = _LINKS_BASE_SELECT + " WHERE l.DST_ID = ?"
        return self._iter_links(sql, [url_id])

    def get_outlinks(self, url: str) -> Iterator[Link]:
        url_id = self._resolve_unique_url_id(url)
        if url_id is None:
            return iter(())
        sql = _LINKS_BASE_SELECT + " WHERE l.SRC_ID = ?"
        return self._iter_links(sql, [url_id])

    def prefers_source_link_reads(self) -> bool:
        return True

    def iter_internal_projection(
        self,
        fields: Sequence[str],
        filters: Optional[dict[str, Any]] = None,
    ) -> Iterator[dict[str, Any]]:
        requested = tuple(dict.fromkeys(str(field) for field in fields if str(field).strip()))
        if not requested:
            return

        projected_fields = list(requested)
        for key in dict(filters or {}):
            if str(key).startswith("__"):
                continue
            if str(key) not in projected_fields:
                projected_fields.append(str(key))

        internal_db_lookup = {
            _normalize_key(str(column)): str(column)
            for column in getattr(self, "_internal_columns", [])
            if str(column).strip()
        }
        alias_lookup = {
            _normalize_key(str(csv_col)): str(db_col)
            for csv_col, db_col in dict(getattr(self, "_internal_alias_map", {}) or {}).items()
            if str(csv_col).strip() and str(db_col).strip()
        }
        expr_lookup = {
            _normalize_key(str(csv_col)): str(expr)
            for _alias, csv_col, expr in list(getattr(self, "_internal_expr_selects", []) or [])
            if str(csv_col).strip() and str(expr).strip()
        }
        unavailable_exprs = set(getattr(self, "_internal_unavailable_expr_keys", set()) or set())
        header_lookup = {
            _normalize_key(str(csv_col)): dict(extract)
            for csv_col, extract in dict(getattr(self, "_internal_header_extract_map", {}) or {}).items()
            if str(csv_col).strip()
        }
        # Derived columns ("Redirect URL", "Folder Depth", the pixel widths, ...)
        # are computed from their inputs. Without this the projection had no way
        # to produce them at all.
        derived_lookup = {
            _normalize_key(str(csv_col)): entry
            for csv_col, entry in dict(getattr(self, "_internal_derived_map", {}) or {}).items()
            if str(csv_col).strip()
        }

        table_alias = "sf_proj"
        select_parts: list[str] = []
        direct_aliases: dict[str, str] = {}
        output_specs: list[tuple[str, str, str | None, dict[str, Any] | None]] = []
        # output_specs index -> {extract input name: SELECT alias}
        derived_sources: dict[int, dict[str, str]] = {}

        def ensure_direct(column_name: str) -> str:
            actual = str(column_name)
            alias = direct_aliases.get(actual)
            if alias:
                return alias
            alias = f"SF_PROJ_{len(direct_aliases)}"
            select_parts.append(f'{table_alias}.{actual} AS {alias}')
            direct_aliases[actual] = alias
            return alias

        for field in projected_fields:
            norm_field = _normalize_key(field)
            selected_alias: str | None = None
            selected_extract: dict[str, Any] | None = None
            selected_mode = "null"

            direct_column = alias_lookup.get(norm_field) or internal_db_lookup.get(norm_field)
            if direct_column:
                selected_alias = ensure_direct(direct_column)
                selected_mode = "direct"
            elif norm_field in expr_lookup and norm_field not in unavailable_exprs:
                selected_alias = f"SF_EXPR_{len(output_specs)}"
                select_parts.append(
                    f"{self._rewrite_internal_expression(expr_lookup[norm_field], table_alias)} AS {selected_alias}"
                )
                selected_mode = "expr"
            elif norm_field in header_lookup:
                blob_col = _header_extract_column(header_lookup[norm_field])
                actual_blob_col = _resolve_column_name(self._internal_columns, blob_col)
                if actual_blob_col:
                    selected_alias = ensure_direct(actual_blob_col)
                    selected_extract = header_lookup[norm_field]
                    selected_mode = "header"
            elif norm_field in derived_lookup:
                entry = derived_lookup[norm_field]
                # Every input the extract reads is selected under its own name so
                # _extract_derived_value sees the same ``values`` dict shape the
                # tab path builds.
                source_map: dict[str, str] = {}
                for source_col in _derived_extract_columns(entry):
                    actual = _resolve_column_name(self._internal_columns, source_col)
                    if actual:
                        source_map[str(source_col)] = ensure_direct(actual)
                for expr_alias, expression in _derived_extract_expressions(entry).items():
                    if _is_null_expression(expression):
                        continue
                    sql_alias = f"SF_DERIV_{len(output_specs)}_{len(source_map)}"
                    select_parts.append(
                        f"{self._rewrite_internal_expression(expression, table_alias)} AS {sql_alias}"
                    )
                    source_map[expr_alias] = sql_alias
                if source_map:
                    selected_extract = entry["derived_extract"]
                    selected_mode = "derived"
                    derived_sources[len(output_specs)] = source_map

            output_specs.append((field, selected_mode, selected_alias, selected_extract))

        where_parts: list[str] = []
        params: list[Any] = []
        internal_clause = self._internal_only_clause()
        if internal_clause:
            where_parts.append(internal_clause)
        post_filters: dict[str, Any] = {}
        if filters:
            where, filter_params, post_filters = _compile_internal_filters(
                filters,
                getattr(self, "_internal_alias_map", None) or getattr(self, "_column_map", {}),
                getattr(self, "_internal_expr_selects", []),
                getattr(self, "_internal_header_extract_map", {}),
                getattr(self, "_internal_unavailable_expr_keys", set()),
            )
            if where:
                where_parts.append(where)
            params.extend(filter_params)
        where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""

        if not select_parts:
            return

        sql = (
            f"SELECT {', '.join(select_parts)} "
            f"FROM {self._table} {table_alias}{where_sql}"
        )
        cursor = self._conn.cursor()
        cursor.execute(sql, params)
        columns = [desc[0] for desc in cursor.description or []]
        norm_post_filters = _normalize_filters(post_filters)

        for row in _iter_cursor_rows(cursor):
            data = {col: val for col, val in zip(columns, row)}
            parsed_headers: dict[str, dict[str, list[str]]] = {}
            parsed_links: dict[str, list[dict[str, Any]]] = {}
            projected: dict[str, Any] = {}
            for spec_index, (field, mode, alias, extract) in enumerate(output_specs):
                value: Any = None
                if mode in {"direct", "expr"} and alias:
                    value = data.get(alias)
                elif mode == "derived" and extract:
                    value = _extract_derived_value(
                        extract,
                        {
                            source_name: data.get(sql_alias)
                            for source_name, sql_alias in derived_sources.get(
                                spec_index, {}
                            ).items()
                        },
                    )
                elif mode == "header" and alias and extract:
                    if alias not in parsed_headers:
                        parsed_headers[alias] = _headers_from_blob(data.get(alias))
                        parsed_links[alias] = (
                            _parse_link_headers(parsed_headers[alias].get("link", []))
                            if parsed_headers[alias]
                            else []
                        )
                    value = _extract_header_value(
                        extract,
                        parsed_headers.get(alias, {}),
                        parsed_links.get(alias, []),
                    )
                projected[field] = value
            if norm_post_filters and not _row_matches_filters(projected, norm_post_filters):
                continue
            yield {field: projected.get(field) for field in requested}

    def iter_link_projection(
        self,
        direction: str,
        fields: Sequence[str],
        filters: Optional[dict[str, Any]] = None,
    ) -> Iterator[dict[str, Any]]:
        requested = tuple(dict.fromkeys(str(field) for field in fields if str(field).strip()))
        if not requested:
            return
        norm_filters = _normalize_filters(filters or {})
        sql = _LINKS_BASE_SELECT
        where_parts: list[str] = []
        params: list[Any] = []
        pushed_keys: list[str] = []
        for keys, expression in (
            (("source",), "s.ENCODED_URL"),
            (("address", "destination"), "d.ENCODED_URL"),
        ):
            values = _filter_values(norm_filters, *keys)
            if not values or any(callable(value) for value in values):
                continue
            placeholders = ", ".join("?" for _ in values)
            where_parts.append(f"{expression} IN ({placeholders})")
            params.extend(values)
            pushed_keys.extend(keys)
        if where_parts:
            sql += " WHERE " + " AND ".join(where_parts)
        cursor = self._conn.cursor()
        cursor.execute(sql, params)
        post_filters = _without_filter_keys(norm_filters, *pushed_keys)
        for row in _iter_cursor_rows(cursor):
            data = _link_row_to_dict(row)
            data.setdefault("Address", data.get("Destination"))
            if post_filters and not _row_matches_filters(data, post_filters):
                continue
            yield {field: data.get(field) for field in requested}

    def close(self) -> None:
        conn = getattr(self, "_conn", None)
        if conn is not None:
            try:
                conn.close()
            except Exception as exc:
                logger.debug(
                    "Error closing Derby connection for %s: %s",
                    getattr(self, "db_path", "<unknown>"),
                    exc,
                )
            self._conn = None
        with _LIVE_BACKENDS_LOCK:
            _LIVE_BACKENDS.discard(self)
        owned_work_dir = getattr(self, "_owned_work_dir", None)
        if owned_work_dir is not None:
            try:
                shutil.rmtree(owned_work_dir)
            except FileNotFoundError:
                pass
            except Exception as exc:
                logger.debug("Error removing Derby work directory %s: %s", owned_work_dir, exc)
            self._owned_work_dir = None

    def _internal_row_key_column(self) -> str | None:
        return _resolve_column_name(self._internal_columns, "ID") or _resolve_column_name(
            self._internal_columns, "ENCODED_URL"
        )

    def _rewrite_internal_expression(self, expr: str, table_alias: str) -> str:
        return _APP_URLS_ENCODED_URL_RE.sub(f"{table_alias}.ENCODED_URL", expr)

    def _fetch_internal_overflow_values(
        self,
        overflow_exprs: Sequence[tuple[str, str, str]],
        table_alias: str,
        where_sql: str,
        params: Sequence[Any],
        key_col: str,
        row_keys: Sequence[Any],
    ) -> dict[Any, dict[str, Any]]:
        unique_keys = [key for key in dict.fromkeys(row_keys) if key is not None]
        if not unique_keys:
            return {}
        key_expr = f"{table_alias}.{key_col}"
        key_placeholders = ", ".join("?" for _ in unique_keys)
        scoped_where_sql = (
            f"{where_sql} AND {key_expr} IN ({key_placeholders})"
            if where_sql
            else f" WHERE {key_expr} IN ({key_placeholders})"
        )
        overflow_values: dict[Any, dict[str, Any]] = {}
        batch_size = max(1, self._DERBY_SELECT_LIMIT - 1)
        for batch_start in range(0, len(overflow_exprs), batch_size):
            batch = overflow_exprs[batch_start : batch_start + batch_size]
            select_parts = [key_expr]
            select_parts.extend(
                f"{self._rewrite_internal_expression(expr, table_alias)} AS {alias}"
                for alias, _csv_col, expr in batch
            )
            sql = (
                f"SELECT {', '.join(select_parts)} "
                f"FROM {self._table} {table_alias}{scoped_where_sql}"
            )
            cursor = self._conn.cursor()
            cursor.execute(sql, [*params, *unique_keys])
            columns = [desc[0] for desc in cursor.description or [key_col]]
            resolved_key_col = _resolve_column_name(columns, key_col) or key_col
            for row in _iter_cursor_rows(cursor):
                data = {col: val for col, val in zip(columns, row)}
                row_key = data.pop(resolved_key_col, None)
                if row_key is None:
                    continue
                overflow_values.setdefault(row_key, {}).update(data)
        return overflow_values

    def _resolve_unique_url_id(self, url: str) -> Optional[int]:
        cursor = self._conn.cursor()
        cursor.execute(
            "SELECT ID FROM APP.UNIQUE_URLS WHERE ENCODED_URL = ? FETCH FIRST 1 ROWS ONLY",
            [url],
        )
        row = cursor.fetchone()
        if not row:
            return None
        try:
            return int(row[0])
        except (TypeError, ValueError):
            return None

    def _iter_links(self, sql: str, params: list[Any]) -> Iterator[Link]:
        cursor = self._conn.cursor()
        cursor.execute(sql, params)
        for row in _iter_cursor_rows(cursor):
            yield Link.from_row(_link_row_to_dict(row))

    def count(self, table: str, filters: Optional[dict[str, Any]] = None) -> int:
        if table != "internal":
            raise NotImplementedError("Derby backend only supports 'internal' in Phase 1")
        sql = f"SELECT COUNT(*) FROM {self._table}"
        where_parts: list[str] = []
        params: list[Any] = []
        internal_clause = self._internal_only_clause()
        if internal_clause:
            where_parts.append(internal_clause)
        if filters:
            alias_map = getattr(self, "_internal_alias_map", None) or getattr(
                self, "_column_map", {}
            )
            where, filter_params, post_filters = _compile_internal_filters(
                filters,
                alias_map,
                getattr(self, "_internal_expr_selects", []),
                getattr(self, "_internal_header_extract_map", {}),
                getattr(self, "_internal_unavailable_expr_keys", set()),
            )
            if post_filters:
                return sum(1 for _ in self.get_internal(filters=filters))
            if where:
                where_parts.append(where)
            params.extend(filter_params)
        if where_parts:
            sql = f"{sql} WHERE {' AND '.join(where_parts)}"
        cursor = self._conn.cursor()
        cursor.execute(sql, params)
        return int(cursor.fetchone()[0])

    def aggregate(self, table: str, column: str, func: str) -> Any:
        if table != "internal":
            raise NotImplementedError("Derby backend only supports 'internal' in Phase 1")
        func = func.strip().upper()
        if func not in {"COUNT", "SUM", "AVG", "MIN", "MAX"}:
            raise ValueError(f"Unsupported aggregation: {func}")
        sql = f"SELECT {func}({column}) FROM {self._table}"
        internal_clause = self._internal_only_clause()
        if internal_clause:
            sql = f"{sql} WHERE {internal_clause}"
        cursor = self._conn.cursor()
        cursor.execute(sql)
        return cursor.fetchone()[0]

    def _internal_only_clause(self) -> str | None:
        column = getattr(self, "_internal_is_internal_col", None)
        if not column:
            column = _resolve_column_name(
                getattr(self, "_internal_columns", []), "IS_INTERNAL"
            )
        if not column:
            return None
        return f"{column} = TRUE"

    def list_tabs(self) -> list[str]:
        return sorted(_normalize_tab_name(name) for name in self._mapping.keys())

    def tab_columns(self, tab_name: str) -> list[str]:
        """Describe mapped columns without reading or materializing report rows."""
        key = _normalize_tab_name(tab_name)
        columns = _tab_columns(self._mapping, key)
        if not columns:
            columns = _tab_columns(self._mapping, f"{key.removesuffix('.csv')}_all.csv")
        if not any(_HREFLANG_SLOT_RE.match(column) for column in columns):
            return columns
        slots = [
            f"{kind} hreflang {slot + 1}{suffix}"
            for kind in _HREFLANG_SLOT_KINDS
            for slot in range(self._hreflang_annotations()[1][kind])
            for suffix in ("", " URL")
        ]
        others = [column for column in columns if not _HREFLANG_SLOT_RE.match(column)]
        trailing = [c for c in others if c in ("Indexability", "Indexability Status")]
        return [c for c in others if c not in trailing] + slots + trailing

    def get_tab(
        self, tab_name: str, filters: Optional[dict[str, Any]] = None
    ) -> Iterator[dict[str, Any]]:
        filters = dict(filters or {})
        gui_filter = filters.pop("__gui__", None)
        row_limit = filters.pop("__limit__", None)
        selected_columns = filters.pop("__columns__", None)
        without_slots = filters.pop("__without_hreflang_slots__", False)
        normalized = _normalize_tab_name(tab_name)
        if normalized in _CHAIN_TAB_KEYS:
            yield from _iter_with_limit(self._get_chain_tab(normalized, filters), row_limit)
            return
        if normalized in _COOKIE_TAB_KEYS:
            yield from _iter_with_limit(self._get_cookie_tab(normalized, filters), row_limit)
            return
        if normalized in _HTTP_HEADER_TAB_KEYS:
            yield from _iter_with_limit(self._get_http_header_tab(normalized, filters), row_limit)
            return
        if normalized in _HREFLANG_MULTIMAP_TAB_KEYS:
            yield from _iter_with_limit(self._get_hreflang_multimap_tab(normalized, filters), row_limit)
            return
        if normalized == "mobile_all.csv":
            yield from _iter_with_limit(self._get_mobile_all_tab(normalized, filters), row_limit)
            return
        if normalized in _LANGUAGE_TAB_KEYS:
            yield from _iter_with_limit(self._get_language_tab(normalized, filters), row_limit)
            return
        if normalized in _STRUCTURED_DATA_TAB_KEYS:
            yield from _iter_with_limit(self._get_structured_data_tab(normalized, filters), row_limit)
            return
        if normalized in _ACCESSIBILITY_TAB_KEYS:
            yield from _iter_with_limit(self._get_accessibility_tab(normalized, filters), row_limit)
            return
        if normalized in _PAGESPEED_TAB_KEYS:
            yield from _iter_with_limit(self._get_pagespeed_tab(normalized, filters), row_limit)
            return
        if normalized in _RICH_RESULTS_TAB_KEYS:
            yield from _iter_with_limit(self._get_rich_results_tab(normalized, filters), row_limit)
            return
        if normalized in _URL_INSPECTION_TAB_KEYS:
            yield from _iter_with_limit(self._get_url_inspection_tab(normalized, filters), row_limit)
            return
        table, entries, gui_defs, supplementary = _resolve_tab_entries(
            self._mapping, tab_name, gui_filter
        )
        existing_tables = getattr(self, "_existing_tables", frozenset())
        if _table_references_absent(table, existing_tables):
            return
        if not entries:
            raise ValueError(f"No columns mapped for tab: {tab_name}")
        if any(_HREFLANG_SLOT_RE.match(str(entry.get("csv_column"))) for entry in entries):
            if not without_slots:
                yield from self._get_hreflang_slot_tab(
                    tab_name, filters, gui_filter, row_limit, selected_columns
                )
                return
            entries = [
                entry for entry in entries
                if not _HREFLANG_SLOT_RE.match(str(entry.get("csv_column")))
            ]
        # Projection must happen before SQL/extraction work. Keep the full row
        # for filtered reports whose predicates may depend on unselected fields.
        if selected_columns is not None and not filters and not gui_defs:
            selected_names = set(selected_columns)
            entries = [entry for entry in entries if entry.get("csv_column") in selected_names]
            supplementary = [entry for entry in supplementary if entry.get("csv_column") in selected_names]
        select_items: list[str] = []
        csv_columns: list[str] = []
        entry_indexes: list[int | None] = []
        header_indexes: dict[str, int] = {}
        blob_extract_indexes: dict[str, int] = {}
        derived_extract_indexes: dict[str, int] = {}
        multi_row_extract_indexes: dict[str, int] = {}
        encoded_url_index: int | None = None
        blob_checks = _resolve_blob_checks(gui_defs)
        blob_indexes: dict[str, int] = {}
        known_columns = getattr(self, "_known_table_columns", {})

        if supplementary and _table_supports_encoded_url(table):
            select_items.append("ENCODED_URL")
            encoded_url_index = len(select_items) - 1

        for entry in entries:
            entry_table = entry.get("db_table") or table
            if entry.get("header_extract"):
                blob_col = _header_extract_column(entry["header_extract"])
                if _column_references_absent(entry_table, blob_col, known_columns):
                    entry_indexes.append(None)
                    csv_columns.append(entry["csv_column"])
                    continue
                if blob_col not in header_indexes:
                    select_items.append(blob_col)
                    header_indexes[blob_col] = len(select_items) - 1
                entry_indexes.append(None)
                csv_columns.append(entry["csv_column"])
                continue
            if entry.get("blob_extract"):
                blob_col = str(entry.get("db_column") or "")
                if _column_references_absent(entry_table, blob_col, known_columns):
                    entry_indexes.append(None)
                    csv_columns.append(entry["csv_column"])
                    continue
                if blob_col and blob_col not in blob_extract_indexes:
                    select_items.append(blob_col)
                    blob_extract_indexes[blob_col] = len(select_items) - 1
                entry_indexes.append(None)
                csv_columns.append(entry["csv_column"])
                continue
            if entry.get("derived_extract"):
                source_cols = _filter_known_columns(
                    _derived_extract_columns(entry),
                    entry_table,
                    known_columns,
                )
                if not source_cols:
                    entry_indexes.append(None)
                    csv_columns.append(entry["csv_column"])
                    continue
                for source_col in source_cols:
                    if source_col not in derived_extract_indexes:
                        try:
                            derived_extract_indexes[source_col] = select_items.index(source_col)
                        except ValueError:
                            select_items.append(source_col)
                            derived_extract_indexes[source_col] = len(select_items) - 1
                for alias, expression in _derived_extract_expressions(entry).items():
                    if alias in derived_extract_indexes:
                        continue
                    if (
                        _is_null_expression(expression)
                        or _expression_references_absent_table(expression, existing_tables)
                        or _expression_references_absent_column(
                            expression,
                            known_columns,
                            default_table=entry_table,
                        )
                    ):
                        continue
                    select_items.append(_normalize_select_expression(expression))
                    derived_extract_indexes[alias] = len(select_items) - 1
                entry_indexes.append(None)
                csv_columns.append(entry["csv_column"])
                continue
            if entry.get("multi_row_extract"):
                source_cols = _filter_known_columns(
                    _multi_row_extract_columns(entry),
                    entry_table,
                    known_columns,
                )
                if not source_cols:
                    entry_indexes.append(None)
                    csv_columns.append(entry["csv_column"])
                    continue
                for source_col in source_cols:
                    if source_col not in multi_row_extract_indexes:
                        try:
                            multi_row_extract_indexes[source_col] = select_items.index(source_col)
                        except ValueError:
                            select_items.append(source_col)
                            multi_row_extract_indexes[source_col] = len(select_items) - 1
                entry_indexes.append(None)
                csv_columns.append(entry["csv_column"])
                continue

            expr = entry.get("db_expression")
            if expr:
                if _is_null_expression(expr) or _expression_references_absent_table(
                    expr, existing_tables
                ) or _expression_references_absent_column(
                    expr,
                    known_columns,
                    default_table=entry_table,
                ):
                    entry_indexes.append(None)
                    csv_columns.append(entry["csv_column"])
                    continue
                select_items.append(_normalize_select_expression(expr))
            else:
                db_column = str(entry.get("db_column") or "")
                if _column_references_absent(entry_table, db_column, known_columns):
                    entry_indexes.append(None)
                    csv_columns.append(entry["csv_column"])
                    continue
                select_items.append(db_column)
            entry_indexes.append(len(select_items) - 1)
            csv_columns.append(entry["csv_column"])

        for blob_column, _ in blob_checks:
            if _column_references_absent(table, blob_column, known_columns):
                blob_indexes[blob_column] = -1
                continue
            if blob_column in blob_indexes:
                continue
            try:
                idx = select_items.index(blob_column)
            except ValueError:
                select_items.append(blob_column)
                idx = len(select_items) - 1
            blob_indexes[blob_column] = idx

        if not select_items:
            select_items.append("1")
        join_sql = ""
        where_parts: list[str] = []
        params: list[Any] = []

        join_table, join_on, join_type = _resolve_join(gui_defs)
        if join_table and _table_references_absent(join_table, existing_tables):
            return
        qualify_table: str | None = None
        if join_table and join_on:
            join_sql = f" {join_type} JOIN {join_table} j ON {join_on}"
            # The join brings a second table into the FROM list, and several
            # join targets (APP.DUPLICATES_*, APP.HTML_VALIDATION_DATA,
            # APP.URL_INSPECTION) carry their own ENCODED_URL. Qualify the
            # base-table columns so Derby does not reject the select list with
            # "Column name 'ENCODED_URL' is in more than one table in the FROM
            # list." Only bare identifiers are touched; expressions already
            # carry their own qualification.
            qualify_table = table
            select_items = [_qualify_bare_column(item, table) for item in select_items]

        select_cols = ", ".join(select_items)
        sql = f"SELECT {select_cols} FROM {table}{join_sql}"
        params: list[Any] = []
        post_filters: dict[str, Any] = {}
        if filters:
            where, params, post_filters = _build_where_from_entries(
                filters,
                entries,
                supplementary,
                existing_tables,
                known_columns,
                qualify_table=qualify_table,
            )
            if where:
                where_parts.append(where)

        where_parts.extend(self._gui_where_parts(gui_defs))
        where_parts.extend(_tab_population_parts(self._mapping, tab_name, gui_defs, table))
        link_parts, link_targets = self._link_report(tab_name, gui_defs, table)
        where_parts.extend(link_parts)
        if link_targets is not None:
            if not link_targets:
                return
            # after the mapped columns, so no output index moves
            select_cols = f"{select_cols}, {table}.DST_ID"
            sql = f"SELECT {select_cols} FROM {table}{join_sql}"

        if where_parts:
            sql = f"{sql} WHERE {' AND '.join(where_parts)}"
        bounded_limit: int | None = None
        if row_limit is not None:
            try:
                bounded_limit = max(0, int(row_limit))
            except (TypeError, ValueError):
                bounded_limit = 0
            if bounded_limit == 0:
                return
            if not post_filters and not blob_checks and link_targets is None:
                sql = f"{sql} FETCH FIRST {bounded_limit} ROWS ONLY"

        supplementary_specs = {
            table_name: specs
            for table_name, specs in _build_supplementary_specs(supplementary).items()
            if not _table_references_absent(table_name, existing_tables)
        }
        supplementary_cache: dict[tuple[str, str], dict[str, Any]] = {}
        supplementary_loaded_tables: set[str] = set()
        multi_row_cache: dict[tuple[str, str], dict[int, list[Any]]] = {}
        unique_url_cache: dict[Any, str | None] = {}

        def fetch_supplementary(table_name: str, encoded_url: str) -> dict[str, Any]:
            cache_key = (table_name, encoded_url)
            if cache_key in supplementary_cache:
                return supplementary_cache[cache_key]
            spec = supplementary_specs.get(table_name) or []
            db_columns: list[str] = []
            for entry in spec:
                db_col = str(entry.get("db_column") or "").strip()
                if db_col:
                    db_columns.append(db_col)
                for source_col in _derived_extract_columns(entry):
                    db_columns.append(str(source_col))
            db_columns = sorted(
                set(_filter_known_columns(db_columns, table_name, known_columns))
            )
            if not db_columns:
                supplementary_cache[cache_key] = {}
                return {}
            if table_name not in supplementary_loaded_tables:
                cursor_inner = self._conn.cursor()
                cursor_inner.execute(
                    f"SELECT ENCODED_URL, {', '.join(db_columns)} FROM {table_name}"
                )
                for row_inner in _iter_cursor_rows(cursor_inner):
                    if not row_inner or row_inner[0] in {None, ""}:
                        continue
                    supplementary_cache[(table_name, str(row_inner[0]))] = {
                        column: value for column, value in zip(db_columns, row_inner[1:])
                    }
                supplementary_loaded_tables.add(table_name)
            return supplementary_cache.get(cache_key, {})

        cursor = self._conn.cursor()
        cursor.execute(sql, params)
        yielded = 0
        for row in _iter_cursor_rows(cursor):
            if link_targets is not None and row[-1] not in link_targets:
                continue
            if blob_checks and not _row_matches_blob_patterns(row, blob_checks, blob_indexes):
                continue
            parsed_headers: dict[str, dict[str, list[str]]] = {}
            parsed_links: dict[str, list[dict[str, Any]]] = {}
            output: dict[str, Any] = {}
            for entry, idx, column in zip(entries, entry_indexes, csv_columns):
                if entry.get("header_extract"):
                    blob_col = _header_extract_column(entry["header_extract"])
                    if blob_col not in parsed_headers:
                        blob_idx = header_indexes.get(blob_col)
                        if blob_idx is None:
                            parsed_headers[blob_col] = {}
                            parsed_links[blob_col] = []
                        else:
                            parsed_headers[blob_col] = _headers_from_blob(row[blob_idx])
                            parsed_links[blob_col] = _parse_link_headers(
                                parsed_headers[blob_col].get("link", [])
                            ) if parsed_headers[blob_col] else []
                    output[column] = _extract_header_value(
                        entry["header_extract"],
                        parsed_headers.get(blob_col, {}),
                        parsed_links.get(blob_col, []),
                    )
                elif entry.get("blob_extract"):
                    blob_col = str(entry.get("db_column") or "")
                    blob_idx = blob_extract_indexes.get(blob_col)
                    output[column] = _extract_blob_value(
                        entry["blob_extract"],
                        row[blob_idx] if blob_idx is not None else None,
                    )
                elif entry.get("derived_extract"):
                    source_values = {
                        source_col: row[idx]
                        for source_col, idx in derived_extract_indexes.items()
                        if idx < len(row)
                    }
                    output[column] = _extract_derived_value(
                        entry["derived_extract"],
                        source_values,
                    )
                elif entry.get("multi_row_extract"):
                    source_values = {
                        source_col: row[idx]
                        for source_col, idx in multi_row_extract_indexes.items()
                        if idx < len(row)
                    }
                    output[column] = _extract_multi_row_value(
                        self._conn,
                        entry["multi_row_extract"],
                        source_values,
                        multi_row_cache,
                        unique_url_cache,
                    )
                else:
                    output[column] = row[idx] if idx is not None else None

            if supplementary_specs and encoded_url_index is not None:
                encoded_url = row[encoded_url_index]
                if encoded_url:
                    encoded_text = str(encoded_url)
                    for table_name, specs in supplementary_specs.items():
                        extra_data = fetch_supplementary(table_name, encoded_text)
                        for spec in specs:
                            csv_col = str(spec.get("csv_column") or "").strip()
                            if not csv_col or csv_col in output:
                                continue
                            if spec.get("derived_extract"):
                                output.setdefault(
                                    csv_col,
                                    _extract_derived_value(
                                        spec["derived_extract"],
                                        extra_data,
                                    ),
                                )
                                continue
                            db_col = str(spec.get("db_column") or "").strip()
                            output.setdefault(csv_col, extra_data.get(db_col))
                else:
                    for specs in supplementary_specs.values():
                        for spec in specs:
                            csv_col = str(spec.get("csv_column") or "").strip()
                            if csv_col:
                                output.setdefault(csv_col, None)
            if post_filters and not _row_matches_filters(output, post_filters):
                continue
            if any(
                filt.row_predicate is not None and not filt.row_predicate(output)
                for filt in gui_defs
            ):
                continue
            yield output
            yielded += 1
            if bounded_limit is not None and yielded >= bounded_limit:
                break

    def _get_hreflang_slot_tab(
        self,
        tab_name: str,
        filters: dict[str, Any],
        gui_filter: Any,
        row_limit: Any,
        selected_columns: Optional[Sequence[str]],
    ) -> Iterator[dict[str, Any]]:
        """A hreflang tab with every annotation of every page.

        The mapped columns come from the ordinary query; the slot columns are
        filled from one pass over the annotations, in stored (document) order.
        """
        slot_filters = {k: v for k, v in filters.items() if _is_hreflang_slot_key(k)}
        query: dict[str, Any] = {
            k: v for k, v in filters.items() if k not in slot_filters
        }
        query["__without_hreflang_slots__"] = True
        if gui_filter is not None:
            query["__gui__"] = gui_filter
        if row_limit is not None and not slot_filters:
            query["__limit__"] = row_limit
        base_rows = list(self.get_tab(tab_name, filters=query))
        if not base_rows:
            return
        annotations, tab_width = self._hreflang_annotations()
        width = dict(tab_width)
        for row in base_rows:
            for kind, pairs in annotations.get(str(row.get("Address")), {}).items():
                width[kind] = max(width[kind], len(pairs))

        def assemble() -> Iterator[dict[str, Any]]:
            for row in base_rows:
                page = annotations.get(str(row.get("Address")), {})
                output = {
                    k: v for k, v in row.items()
                    if k not in ("Indexability", "Indexability Status")
                }
                for kind in _HREFLANG_SLOT_KINDS:
                    pairs = page.get(kind, [])
                    for slot in range(width[kind]):
                        language, url = pairs[slot] if slot < len(pairs) else (None, None)
                        output[f"{kind} hreflang {slot + 1}"] = language
                        output[f"{kind} hreflang {slot + 1} URL"] = url
                for column in ("Indexability", "Indexability Status"):
                    if column in row:
                        output[column] = row[column]
                norm = _normalize_filters(slot_filters)
                if norm and not _row_matches_filters(output, norm):
                    continue
                if selected_columns is not None:
                    output = {k: v for k, v in output.items() if k in selected_columns}
                yield output

        yield from _iter_with_limit(assemble(), row_limit)

    def _hreflang_annotations(
        self,
    ) -> tuple[dict[str, dict[str, list[tuple[Any, Any]]]], dict[str, int]]:
        """Annotations per page and kind, and the slot count of the Hreflang tab."""
        cached = getattr(self, "_hreflang_annotation_cache", None)
        if cached is not None:
            return cached
        cursor = self._conn.cursor()
        # LINKS alone, so that no join order disturbs the stored link order.
        cursor.execute(
            "SELECT SRC_ID, DST_ID, LINK_TYPE, HREF_LANG FROM APP.LINKS "
            "WHERE LINK_TYPE IN (12, 13)"
        )
        links = list(_iter_cursor_rows(cursor))
        cursor = self._conn.cursor()
        cursor.execute(
            "SELECT ID, ENCODED_URL FROM APP.UNIQUE_URLS WHERE ID IN "
            "(SELECT SRC_ID FROM APP.LINKS WHERE LINK_TYPE IN (12, 13)) OR ID IN "
            "(SELECT DST_ID FROM APP.LINKS WHERE LINK_TYPE IN (12, 13))"
        )
        urls = {row[0]: str(row[1]) for row in _iter_cursor_rows(cursor)}
        annotations: dict[str, dict[str, list[tuple[Any, Any]]]] = {}

        def add(source: Any, kind: str, language: Any, url: Any) -> None:
            annotations.setdefault(str(source), {}).setdefault(kind, []).append((language, url))

        for source, target, link_type, language in links:
            if source in urls:
                add(urls[source], _HREFLANG_LINK_KINDS[int(link_type)], language, urls.get(target))
        existing_tables = getattr(self, "_existing_tables", frozenset())
        if not _table_references_absent("APP.SITEMAP_RESULTS", existing_tables):
            cursor = self._conn.cursor()
            cursor.execute("SELECT SRC, DST, HREF_LANG FROM APP.SITEMAP_RESULTS")
            for source, target, language in _iter_cursor_rows(cursor):
                add(source, "Sitemap", language, target)

        cursor = self._conn.cursor()
        cursor.execute(f"SELECT ENCODED_URL FROM APP.URLS WHERE {population_sql('html')}")
        width = dict(_HREFLANG_MIN_SLOTS)
        for row in _iter_cursor_rows(cursor):
            for kind, pairs in annotations.get(str(row[0]), {}).items():
                width[kind] = max(width[kind], len(pairs))
        self._hreflang_annotation_cache = (annotations, width)
        return self._hreflang_annotation_cache

    def _find_past_unavailable(self) -> tuple:
        try:
            columns = _fetch_column_names(self._conn, "APP.URLS")
            return find_past_unavailable(self._conn, columns)
        except Exception:
            logger.warning("unavailable_after dates unreadable", exc_info=True)
            return ()

    def _gui_where_parts(self, gui_defs: Sequence[Any]) -> list[str]:
        """The WHERE conditions of GUI filters: the URLs that take part, then the predicate."""
        parts: list[str] = []
        for filt in gui_defs:
            settings = self.crawl_settings
            indexable_only = filt.indexable_only and settings.ignore_non_indexable
            unpaginated = bool(filt.duplicate) and settings.ignore_paginated_duplicates

            def eligible(alias: str) -> str:
                conditions = [population_sql(filt.population, alias)] if filt.population else []
                if indexable_only:
                    conditions.append(indexable_sql(alias, self._past_unavailable))
                if unpaginated:
                    conditions.append(f"NOT {paginated_sql(alias)}")
                return " AND ".join(conditions) or "1 = 1"

            if filt.population or indexable_only or unpaginated:
                parts.append(f"({eligible('APP.URLS')})")
            if filt.duplicate:
                parts.append(f"({filt.duplicate(eligible)})")
            if filt.sql_where:
                parts.append(f"({_normalize_gui_where_sql(filt.sql_where)})")
            if filt.needs_structured_data and settings.structured_data_extracted is False:
                parts.append("(1 = 0)")
        return parts

    def _link_report(
        self, tab_name: str, gui_defs: Sequence[Any], table: str
    ) -> tuple[list[str], Optional[set]]:
        """The links of a bulk link report with an established population.

        Returns WHERE conditions on the link and, for a report defined by its
        targets, the ids a link must point at. The ids are looked up first: a
        nested subquery is evaluated per link row by Derby.
        """
        if gui_defs or str(table).upper() != "APP.LINKS":
            return [], None
        report = LINK_REPORTS.get(_normalize_tab_name(tab_name))
        if report is None:
            return [], None
        parts = [f"({report.where})"] if report.where else []
        conditions: list[str] = []
        join = ""
        if report.target_where:
            conditions.append(report.target_where)
        if report.target_filter:
            filt = get_filter(*report.target_filter)
            if filt.join_table:
                join = f" {filt.join_type} JOIN {filt.join_table} j ON {filt.join_on}"
            conditions.extend(self._gui_where_parts([filt]))
        if not conditions and not report.target_url_where:
            return parts, None
        cursor = self._conn.cursor()
        if report.target_url_where:
            cursor.execute(
                f"SELECT ID FROM APP.UNIQUE_URLS WHERE {report.target_url_where}"
            )
            return parts, {row[0] for row in _iter_cursor_rows(cursor)}
        cursor.execute(
            f"SELECT APP.URLS.ENCODED_URL FROM APP.URLS{join} "
            f"WHERE {' AND '.join(f'({condition})' for condition in conditions)}"
        )
        urls = {row[0] for row in _iter_cursor_rows(cursor)}
        if not urls:
            return parts, set()
        cursor = self._conn.cursor()
        cursor.execute("SELECT ID, ENCODED_URL FROM APP.UNIQUE_URLS")
        return parts, {row[0] for row in _iter_cursor_rows(cursor) if row[1] in urls}

    @property
    def crawl_settings(self) -> CrawlSettings:
        """The settings of the crawl that change what its filters list."""
        settings = getattr(self, "_crawl_settings", None)
        if settings is None:
            source = getattr(self, "db_path", None)
            settings = read_crawl_settings(source) if source else CrawlSettings()
            self._crawl_settings = settings
        return settings

    def tab_count(self, tab_name: str, filters: Optional[dict[str, Any]] = None) -> int:
        active_filters = dict(filters or {})
        gui_filter = active_filters.pop("__gui__", None)
        normalized = _normalize_tab_name(tab_name)

        if normalized in _HREFLANG_MULTIMAP_TAB_KEYS:
            norm_filters = _normalize_filters(active_filters)
            allowed_filter_keys = {
                "address",
                "url",
                "url_missing_return_link",
                "url_with_inconsistent_language_return_link",
            }
            if set(norm_filters).issubset(allowed_filter_keys):
                table_by_tab = {
                    "hreflang_missing_return_links.csv": "APP.MULTIMAP_HREF_LANG_MISSING_CONFIRMATION",
                    "hreflang_inconsistent_language_return_links.csv": "APP.MULTIMAP_HREF_LANG_INCONSISTENT_LANGUAGE_CONFIRMATION",
                    "hreflang_non_canonical_return_links.csv": "APP.MULTIMAP_HREF_LANG_CANONICAL_CONFIRMATION",
                    "hreflang_no_index_return_links.csv": "APP.MULTIMAP_HREF_LANG_NO_INDEX_CONFIRMATION",
                }
                table_name = table_by_tab.get(normalized)
                if not table_name or _table_references_absent(
                    table_name, getattr(self, "_existing_tables", frozenset())
                ):
                    return 0
                address_values = _filter_values(
                    norm_filters,
                    "address",
                    "url",
                    "url_missing_return_link",
                    "url_with_inconsistent_language_return_link",
                )
                cursor = self._conn.cursor()
                sql = f"SELECT COUNT(*) FROM {table_name} WHERE MULTIMAP_KEY IS NOT NULL"
                params: list[Any] = []
                if address_values:
                    placeholders = ", ".join(["?"] * len(address_values))
                    sql += f" AND MULTIMAP_KEY IN ({placeholders})"
                    params.extend(address_values)
                try:
                    cursor.execute(sql, params)
                    row = cursor.fetchone()
                    return int(row[0]) if row and row[0] is not None else 0
                finally:
                    close = getattr(cursor, "close", None)
                    if callable(close):
                        close()
            fallback_filters = dict(active_filters)
            if gui_filter is not None:
                fallback_filters["__gui__"] = gui_filter
            return sum(1 for _ in self.get_tab(tab_name, filters=fallback_filters))

        if normalized in (
            _CHAIN_TAB_KEYS
            | _COOKIE_TAB_KEYS
            | _HTTP_HEADER_TAB_KEYS
            | _LANGUAGE_TAB_KEYS
            | _STRUCTURED_DATA_TAB_KEYS
            | _ACCESSIBILITY_TAB_KEYS
            | _PAGESPEED_TAB_KEYS
            | _RICH_RESULTS_TAB_KEYS
            | _URL_INSPECTION_TAB_KEYS
            | {"mobile_all.csv"}
        ):
            fallback_filters = dict(active_filters)
            if gui_filter is not None:
                fallback_filters["__gui__"] = gui_filter
            return sum(1 for _ in self.get_tab(tab_name, filters=fallback_filters))

        table, entries, gui_defs, supplementary = _resolve_tab_entries(
            self._mapping, tab_name, gui_filter
        )
        existing_tables = getattr(self, "_existing_tables", frozenset())
        if _table_references_absent(table, existing_tables):
            return 0
        if not entries:
            raise ValueError(f"No columns mapped for tab: {tab_name}")
        if any(_is_hreflang_slot_key(key) for key in active_filters):
            fallback_filters = dict(active_filters)
            if gui_filter is not None:
                fallback_filters["__gui__"] = gui_filter
            return sum(1 for _ in self.get_tab(tab_name, filters=fallback_filters))

        known_columns = getattr(self, "_known_table_columns", {})
        where_parts: list[str] = []
        params: list[Any] = []

        # Resolve the join first: when one is present the entry-derived WHERE
        # columns need the same qualification the select list gets in get_tab,
        # otherwise a caller filter combined with a joined GUI filter is
        # ambiguous here too.
        join_table, join_on, join_type = _resolve_join(gui_defs)
        if join_table and _table_references_absent(join_table, existing_tables):
            return 0
        join_sql = ""
        qualify_table: str | None = None
        if join_table and join_on:
            join_sql = f" {join_type} JOIN {join_table} j ON {join_on}"
            qualify_table = table

        where, params, post_filters = _build_where_from_entries(
            active_filters,
            entries,
            supplementary,
            existing_tables,
            known_columns,
            qualify_table=qualify_table,
        )
        if where:
            where_parts.append(where)
        where_parts.extend(self._gui_where_parts(gui_defs))
        where_parts.extend(_tab_population_parts(self._mapping, tab_name, gui_defs, table))
        link_parts, link_targets = self._link_report(tab_name, gui_defs, table)
        where_parts.extend(link_parts)

        blob_checks = _resolve_blob_checks(gui_defs)
        if post_filters or blob_checks or any(filt.row_predicate for filt in gui_defs):
            fallback_filters = dict(active_filters)
            if gui_filter is not None:
                fallback_filters["__gui__"] = gui_filter
            return sum(1 for _ in self.get_tab(tab_name, filters=fallback_filters))

        counted = "COUNT(*)" if link_targets is None else f"{table}.DST_ID"
        sql = f"SELECT {counted} FROM {table}{join_sql}"
        if where_parts:
            sql = f"{sql} WHERE {' AND '.join(where_parts)}"
        cursor = self._conn.cursor()
        cursor.execute(sql, params)
        if link_targets is not None:
            return sum(1 for row in _iter_cursor_rows(cursor) if row[0] in link_targets)
        row = cursor.fetchone()
        return int(row[0]) if row and row[0] is not None else 0

    def tab_rows(
        self,
        tab_name: str,
        limit: int,
        filters: Optional[dict[str, Any]] = None,
    ) -> list[dict[str, Any]]:
        bounded_limit = max(0, int(limit))
        if bounded_limit <= 0:
            return []
        active_filters = dict(filters or {})
        gui_filter = active_filters.pop("__gui__", None)
        normalized = _normalize_tab_name(tab_name)
        special_tabs = (
            _CHAIN_TAB_KEYS
            | _COOKIE_TAB_KEYS
            | _HTTP_HEADER_TAB_KEYS
            | _HREFLANG_MULTIMAP_TAB_KEYS
            | _LANGUAGE_TAB_KEYS
            | _STRUCTURED_DATA_TAB_KEYS
            | _ACCESSIBILITY_TAB_KEYS
            | _PAGESPEED_TAB_KEYS
            | _RICH_RESULTS_TAB_KEYS
            | _URL_INSPECTION_TAB_KEYS
            | {"mobile_all.csv"}
        )
        if normalized in special_tabs:
            fallback_filters = dict(active_filters)
            if gui_filter is not None:
                fallback_filters["__gui__"] = gui_filter
            rows: list[dict[str, Any]] = []
            for row in self.get_tab(tab_name, filters=fallback_filters):
                rows.append(dict(row))
                if len(rows) >= bounded_limit:
                    break
            return rows

        query_filters = dict(active_filters)
        if gui_filter is not None:
            query_filters["__gui__"] = gui_filter
        query_filters["__limit__"] = bounded_limit
        return [dict(row) for row in self.get_tab(tab_name, filters=query_filters)]

    def tab_counts(
        self,
        tab_names: Sequence[str],
        filters: Optional[dict[str, Any]] = None,
    ) -> dict[str, int]:
        cache: dict[bytes, dict[str, Any]] = {}
        token = _JSON_BLOB_CACHE.set(cache)
        try:
            return {
                str(tab_name): self.tab_count(str(tab_name), filters=filters)
                for tab_name in tab_names
            }
        finally:
            _JSON_BLOB_CACHE.reset(token)

    def tab_select(
        self,
        tab_name: str,
        columns: Sequence[str],
        filters: Optional[dict[str, Any]] = None,
        limit: Optional[int] = None,
    ) -> Iterator[dict[str, Any]]:
        selected = tuple(str(column) for column in columns)
        active_filters = dict(filters or {})
        active_filters["__columns__"] = selected
        if limit is not None:
            active_filters["__limit__"] = max(0, int(limit))
        for row in self.get_tab(tab_name, filters=active_filters):
            yield {column: row.get(column) for column in selected}

    def raw(self, table: str) -> Iterator[dict[str, Any]]:
        cursor = self._conn.cursor()
        cursor.execute(f"SELECT * FROM {table}")
        columns = [desc[0] for desc in cursor.description or []]
        for row in _iter_cursor_rows(cursor):
            yield {col: val for col, val in zip(columns, row)}

    def sql(self, query: str, params: Optional[Sequence[Any]] = None) -> Iterator[dict[str, Any]]:
        cursor = self._conn.cursor()
        cursor.execute(query, list(params or []))
        columns = [desc[0] for desc in cursor.description or []]
        for row in _iter_cursor_rows(cursor):
            yield {col: val for col, val in zip(columns, row)}

    def _get_cookie_tab(
        self, tab_key: str, filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        columns = _tab_columns(self._mapping, tab_key)
        norm_filters = _normalize_filters(filters)
        address_values = _filter_values(norm_filters, "address")
        post_filters = _without_filter_keys(norm_filters, "address", "url")
        cursor = self._conn.cursor()
        sql = (
            "SELECT ENCODED_URL, COOKIE_COLLECTION FROM APP.URLS "
            "WHERE COOKIE_COLLECTION IS NOT NULL"
        )
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" AND ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        if tab_key == "all_cookies.csv":
            for encoded_url, cookie_blob in _iter_cursor_rows(cursor):
                for row in _iter_cookie_rows(encoded_url, cookie_blob):
                    if _row_matches_filters(row, post_filters):
                        yield {column: row.get(column) for column in columns}
            return

        summary_rows = _build_cookie_summary_rows(_iter_cursor_rows(cursor))
        for row in summary_rows:
            if _row_matches_filters(row, post_filters):
                yield {column: row.get(column) for column in columns}

    def _get_language_tab(
        self, tab_key: str, filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        columns = _tab_columns(self._mapping, tab_key)
        norm_filters = _normalize_filters(filters)
        detailed_rows = list(self._iter_language_error_rows(norm_filters))
        post_filters = _without_filter_keys(norm_filters, "address", "url")

        if tab_key == "spelling_and_grammar_errors.csv":
            for row in detailed_rows:
                if _row_matches_filters(row, post_filters):
                    yield {column: row.get(column) for column in columns}
            return

        summary_rows = _build_language_error_summary_rows(detailed_rows)
        for row in summary_rows:
            if _row_matches_filters(row, post_filters):
                yield {column: row.get(column) for column in columns}

    def _get_http_header_tab(
        self, tab_key: str, filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        columns = _tab_columns(self._mapping, tab_key)
        norm_filters = _normalize_filters(filters)
        address_values = _filter_values(norm_filters, "address", "url")
        post_filters = _without_filter_keys(norm_filters, "address", "url")
        cursor = self._conn.cursor()
        sql = (
            "SELECT ENCODED_URL, HTTP_REQUEST_HEADER_COLLECTION FROM APP.URLS "
            "WHERE HTTP_REQUEST_HEADER_COLLECTION IS NOT NULL"
        )
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" AND ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        if tab_key != "http_header_summary.csv":
            return

        header_names: set[str] = set()
        for _encoded_url, header_blob in _iter_cursor_rows(cursor):
            headers = _headers_from_blob(header_blob)
            header_names.update(headers.keys())

        for header_name in sorted(header_names):
            row = {"HTTP Request Headers": _display_header_name(header_name)}
            if _row_matches_filters(row, post_filters):
                yield {column: row.get(column) for column in columns}

    def _get_hreflang_multimap_tab(
        self, tab_key: str, filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        columns = _tab_columns(self._mapping, tab_key)
        norm_filters = _normalize_filters(filters)
        address_values = _filter_values(
            norm_filters,
            "address",
            "url",
            "url_missing_return_link",
            "url_with_inconsistent_language_return_link",
        )
        post_filters = _without_filter_keys(
            norm_filters,
            "address",
            "url",
            "url_missing_return_link",
            "url_with_inconsistent_language_return_link",
        )
        table_by_tab = {
            "hreflang_missing_return_links.csv": "APP.MULTIMAP_HREF_LANG_MISSING_CONFIRMATION",
            "hreflang_inconsistent_language_return_links.csv": "APP.MULTIMAP_HREF_LANG_INCONSISTENT_LANGUAGE_CONFIRMATION",
            "hreflang_non_canonical_return_links.csv": "APP.MULTIMAP_HREF_LANG_CANONICAL_CONFIRMATION",
            "hreflang_no_index_return_links.csv": "APP.MULTIMAP_HREF_LANG_NO_INDEX_CONFIRMATION",
        }
        table_name = table_by_tab[tab_key]
        cursor = self._conn.cursor()
        sql = f"SELECT MULTIMAP_KEY, MULTIMAP_VALUE FROM {table_name}"
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" WHERE MULTIMAP_KEY IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        multimap_rows = list(_iter_cursor_rows(cursor))
        url_meta_cache: dict[str, dict[str, Any]] = {}
        meta_cursor = self._conn.cursor()
        meta_cursor.execute(
            "SELECT ENCODED_URL, RESPONSE_CODE, HTTP_RESPONSE_HEADER_COLLECTION FROM APP.URLS"
        )
        for encoded_url, response_code, header_blob in _iter_cursor_rows(meta_cursor):
            url_meta_cache[str(encoded_url)] = {
                "response_code": response_code,
                "headers": _headers_from_blob(header_blob),
            }

        hreflang_cache: dict[tuple[str, str], dict[str, Any]] = {}
        return_edges: dict[str, list[dict[str, Any]]] = defaultdict(list)
        edge_cursor = self._conn.cursor()
        edge_cursor.execute(
            "SELECT s.ENCODED_URL, d.ENCODED_URL, l.HREF_LANG, l.LINK_TYPE "
            "FROM APP.LINKS l "
            "JOIN APP.UNIQUE_URLS s ON l.SRC_ID = s.ID "
            "JOIN APP.UNIQUE_URLS d ON l.DST_ID = d.ID "
            "WHERE l.LINK_TYPE IN (12, 13) "
            "ORDER BY s.ENCODED_URL, CASE WHEN l.LINK_TYPE = 13 THEN 0 ELSE 1 END, d.ENCODED_URL"
        )
        for src_url, dst_url, href_lang, link_type in _iter_cursor_rows(edge_cursor):
            source, destination = str(src_url), str(dst_url)
            edge = {"href_lang": _safe_text(href_lang), "link_type": link_type}
            hreflang_cache.setdefault((source, destination), edge)
            return_edges[source].append(
                {"return_url": _safe_text(dst_url), "actual_lang": _safe_text(href_lang)}
            )

        canonical_cache: dict[str, Optional[str]] = {}
        canonical_cursor = self._conn.cursor()
        canonical_cursor.execute(
            "SELECT s.ENCODED_URL, d.ENCODED_URL FROM APP.LINKS l "
            "JOIN APP.UNIQUE_URLS s ON l.SRC_ID = s.ID "
            "JOIN APP.UNIQUE_URLS d ON l.DST_ID = d.ID "
            "WHERE l.LINK_TYPE = 6 ORDER BY s.ENCODED_URL, d.ENCODED_URL"
        )
        for src_url, dst_url in _iter_cursor_rows(canonical_cursor):
            canonical_cache.setdefault(str(src_url), _safe_text(dst_url))

        def fetch_url_meta(encoded_url: str) -> dict[str, Any]:
            return url_meta_cache.get(encoded_url, {"response_code": None, "headers": {}})

        def fetch_hreflang_edge(src_url: str, dst_url: str) -> dict[str, Any]:
            return hreflang_cache.get(
                (src_url, dst_url), {"href_lang": None, "link_type": None}
            )

        def fetch_inconsistent_return(
            target_url: str, expected_url: str, expected_lang: str | None
        ) -> dict[str, Any]:
            edges = return_edges.get(target_url, [])
            fallback = edges[0] if edges else {"return_url": None, "actual_lang": None}
            return next(
                (
                    edge
                    for edge in edges
                    if edge["return_url"] != expected_url or edge["actual_lang"] != expected_lang
                ),
                fallback,
            )

        def fetch_canonical_target(encoded_url: str) -> Optional[str]:
            canonical = canonical_cache.get(encoded_url)
            if not canonical:
                meta = fetch_url_meta(encoded_url)
                links = _parse_link_headers(meta.get("headers", {}).get("link", []))
                canonical = _extract_link_rel(links, "canonical")
            canonical_cache[encoded_url] = canonical
            return canonical

        for multimap_key, multimap_value in multimap_rows:
            source_url = _safe_text(multimap_key)
            target_url = _safe_text(multimap_value)
            if not source_url or not target_url:
                continue
            row: dict[str, Any]
            if tab_key == "hreflang_missing_return_links.csv":
                source_edge = fetch_hreflang_edge(source_url, target_url)
                target_meta = fetch_url_meta(target_url)
                row = {
                    "URL Missing Return Link": source_url,
                    "URL Not Returning Link": target_url,
                    "Expected Link": source_url,
                    "Response Code": target_meta.get("response_code"),
                    "hreflang": source_edge.get("href_lang"),
                }
            elif tab_key == "hreflang_non_canonical_return_links.csv":
                row = {
                    "URL": source_url,
                    "Non Canonical Return Link URL": target_url,
                    "Canonical": fetch_canonical_target(target_url),
                }
            elif tab_key == "hreflang_no_index_return_links.csv":
                source_edge = fetch_hreflang_edge(source_url, target_url)
                row = {
                    "URL": source_url,
                    "Noindex URL": target_url,
                    "Language": source_edge.get("href_lang"),
                }
            else:
                source_edge = fetch_hreflang_edge(source_url, target_url)
                return_edge = fetch_inconsistent_return(
                    target_url, source_url, source_edge.get("href_lang")
                )
                row = {
                    "URL with Inconsistent Language Return Link": source_url,
                    "URL Target": target_url,
                    "URL Returning with Inconsistent Language": return_edge.get("return_url"),
                    "Expected Language": source_edge.get("href_lang"),
                    "Actual Language": return_edge.get("actual_lang"),
                }
            if _row_matches_filters(row, post_filters):
                yield {column: row.get(column) for column in columns}

    def _iter_language_error_rows(
        self, norm_filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        address_values = _filter_values(norm_filters, "url", "address")
        cursor = self._conn.cursor()
        sql = (
            "SELECT ENCODED_URL, LANGUAGE_CODE, SPELLING_ERRORS, GRAMMAR_ERRORS, "
            "LANGUAGE_ERROR_DATA FROM APP.LANGUAGE_ERROR"
        )
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" WHERE ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        for encoded_url, language_code, spelling_errors, grammar_errors, error_blob in _iter_cursor_rows(cursor):
            payload = _decode_gzip_json_blob(error_blob)
            if not payload:
                continue
            errors = payload.get("errors") or []
            if not isinstance(errors, list) or not errors:
                continue

            grouped: dict[tuple[Any, ...], dict[str, Any]] = {}
            counts: dict[tuple[Any, ...], int] = defaultdict(int)
            for raw_error in errors:
                if not isinstance(raw_error, dict):
                    continue
                signature = _language_error_signature(raw_error)
                grouped.setdefault(signature, raw_error)
                counts[signature] += 1

            lang = _safe_text(payload.get("langCode")) or _safe_text(language_code)
            spelling_total = payload.get("numSpellingErrors")
            grammar_total = payload.get("numGrammarErrors")
            spelling_total = spelling_errors if spelling_total is None else spelling_total
            grammar_total = grammar_errors if grammar_total is None else grammar_total

            for signature, raw_error in grouped.items():
                suggestions = raw_error.get("suggestions") or []
                if not isinstance(suggestions, list):
                    suggestions = [suggestions]
                row = {
                    "URL": encoded_url,
                    "Lang": lang,
                    "Spelling Errors": spelling_total,
                    "Grammar Errors": grammar_total,
                    "Error Type": _language_error_type(raw_error),
                    "Error Count": counts.get(signature, 0),
                    "Error": _safe_text(raw_error.get("ruleId"))
                    or _safe_text(raw_error.get("error")),
                    "Error with Context": None,
                    "Error Detail": _safe_text(raw_error.get("error")),
                    "Suggestions": ", ".join(
                        str(item) for item in suggestions if item not in {None, ""}
                    )
                    or None,
                    "Page Section": _language_page_section(raw_error.get("pageSection")),
                }
                yield row

    def _get_mobile_all_tab(
        self, tab_key: str, filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        if _table_references_absent("APP.PAGE_SPEED_API", getattr(self, "_existing_tables", frozenset())):
            return
        columns = _tab_columns(self._mapping, tab_key)
        norm_filters = _normalize_filters(filters)
        address_values = _filter_values(norm_filters, "address", "url", "source_page")
        known_columns = getattr(self, "_known_table_columns", {})

        def _select_col(column: str, null_expr: str) -> str:
            if _column_references_absent("APP.PAGE_SPEED_API", column, known_columns):
                return null_expr
            return f"p.{column}"

        cursor = self._conn.cursor()
        sql = (
            "SELECT p.ENCODED_URL, "
            f"{_select_col('SF_REQUEST_ERROR_KEY', 'CAST(NULL AS VARCHAR(1))')}, "
            f"{_select_col('VIEWPORT', 'CAST(NULL AS VARCHAR(1))')}, "
            f"{_select_col('TARGET_SIZE', 'CAST(NULL AS INTEGER)')}, "
            f"{_select_col('CONTENT_WIDTH', 'CAST(NULL AS INTEGER)')}, "
            f"{_select_col('FONT_DISPLAY_SIZE', 'CAST(NULL AS INTEGER)')}, "
            "u.ORIGINAL_CONTENT "
            "FROM APP.PAGE_SPEED_API p "
            "LEFT JOIN APP.URLS u ON u.ENCODED_URL = p.ENCODED_URL"
        )
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" WHERE p.ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        for (
            encoded_url,
            request_error,
            viewport,
            target_size,
            content_width,
            font_display_size,
            original_content,
        ) in _iter_cursor_rows(cursor):
            html = _clob_text(original_content)
            mobile_alt = _html_mobile_alternate_href(html)
            row = {
                "Address": encoded_url,
                "PSI Request Status": (
                    _safe_text(request_error) if _safe_text(request_error) else "Success"
                ),
                "Viewport": viewport,
                "Target Size": target_size,
                "Content Width": content_width,
                "Font Display Size": font_display_size,
                "Mobile Alternate Link": (
                    urljoin(_safe_text(encoded_url) or "", mobile_alt) if mobile_alt else None
                ),
            }
            if _row_matches_filters(row, norm_filters):
                yield {column: row.get(column) for column in columns}

    def _get_structured_data_tab(
        self, tab_key: str, filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        columns = _tab_columns(self._mapping, tab_key)
        norm_filters = _normalize_filters(filters)

        if tab_key in {
            "contains_structured_data_detailed_report.csv",
            "jsonld_urls_detailed_report.csv",
            "microdata_urls_detailed_report.csv",
            "rdfa_urls_detailed_report.csv",
            "validation_errors_detailed_report.csv",
            "validation_warnings_detailed_report.csv",
        }:
            for row in self._iter_structured_data_detailed_rows(tab_key, norm_filters):
                if _row_matches_filters(row, norm_filters):
                    yield {column: row.get(column) for column in columns}
            return

        for row in self._iter_structured_data_summary_rows(tab_key, norm_filters):
            if _row_matches_filters(row, norm_filters):
                yield {column: row.get(column) for column in columns}

    def _get_accessibility_tab(
        self, tab_key: str, filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        if _table_references_absent("APP.AXE_CORE_RESULTS", getattr(self, "_existing_tables", frozenset())):
            return
        columns = _tab_columns(self._mapping, tab_key)
        norm_filters = _normalize_filters(filters)
        post_filters = _without_filter_keys(norm_filters, "address", "url")
        if tab_key == "accessibility_violations_summary.csv":
            rows = self._iter_accessibility_summary_rows(norm_filters)
        else:
            rows = self._iter_accessibility_detail_rows(tab_key, norm_filters)
        for row in rows:
            if _row_matches_filters(row, post_filters):
                yield {column: row.get(column) for column in columns}

    def _iter_accessibility_detail_rows(
        self, tab_key: str, norm_filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        section, category = _accessibility_tab_mode(tab_key)
        address_values = _filter_values(norm_filters, "address", "url")
        cursor = self._conn.cursor()
        sql = "SELECT ENCODED_URL, COMPRESSED_JSON FROM APP.AXE_CORE_RESULTS"
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" WHERE ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        for encoded_url, axe_blob in _iter_cursor_rows(cursor):
            payload = _decode_gzip_json_blob(axe_blob)
            for issue in _iter_accessibility_issue_entries(payload, section, category):
                nodes = issue.get("nodes") or [{}]
                for node in nodes:
                    yield {
                        "Issue": _accessibility_issue_label(issue),
                        "Address": encoded_url,
                        "Location on Page": _accessibility_issue_location(node),
                        "Guidelines": _accessibility_guideline_label(issue),
                        "User Impact": _accessibility_user_impact(issue),
                        "Priority": _accessibility_priority(issue),
                        "Issue Description": _sentence_text(issue.get("help")),
                        "How To Fix": _sentence_text(issue.get("description")),
                        "Help URL": _safe_text(issue.get("helpUrl")),
                    }

    def _iter_accessibility_summary_rows(
        self, norm_filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        address_values = _filter_values(norm_filters, "address", "url")
        cursor = self._conn.cursor()
        sql = "SELECT ENCODED_URL, COMPRESSED_JSON FROM APP.AXE_CORE_RESULTS"
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" WHERE ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        total_urls = 0
        summary: dict[str, dict[str, Any]] = {}
        for encoded_url, axe_blob in _iter_cursor_rows(cursor):
            payload = _decode_gzip_json_blob(axe_blob)
            if not payload:
                continue
            total_urls += 1
            for section in ("violations", "incomplete"):
                for issue in _iter_accessibility_issue_entries(payload, section, None):
                    label = _accessibility_issue_label(issue)
                    if not label:
                        continue
                    row = summary.setdefault(
                        label,
                        {
                            "Issue": label,
                            "Guidelines": _accessibility_guideline_label(issue),
                            "User Impact": _accessibility_user_impact(issue),
                            "Priority": _accessibility_priority(issue),
                            "_urls": set(),
                            "Sample Affected URL": None,
                        },
                    )
                    row["_urls"].add(encoded_url)
                    if row["Sample Affected URL"] is None:
                        row["Sample Affected URL"] = encoded_url

        ordered = sorted(
            summary.values(),
            key=lambda row: (-len(row["_urls"]), str(row["Issue"])),
        )
        for row in ordered:
            affected = len(row["_urls"])
            pct = 0.0
            if total_urls:
                pct = round((affected * 100.0) / total_urls, 3)
            yield {
                "Issue": row["Issue"],
                "Guidelines": row["Guidelines"],
                "User Impact": row["User Impact"],
                "Priority": row["Priority"],
                "Total URLs Crawled": total_urls,
                "Number of URLs with Violations": affected,
                "% URLs in Violation": pct,
                "Sample Affected URL": row["Sample Affected URL"],
            }

    def _get_pagespeed_tab(
        self, tab_key: str, filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        if _table_references_absent("APP.PAGE_SPEED_API", getattr(self, "_existing_tables", frozenset())):
            return
        columns = _tab_columns(self._mapping, tab_key)
        norm_filters = _normalize_filters(filters)
        post_filters = _without_filter_keys(norm_filters, "address", "url")
        if tab_key == "pagespeed_opportunities_summary.csv":
            rows = self._iter_pagespeed_opportunity_rows(norm_filters)
        elif tab_key in ("css_coverage_summary.csv", "js_coverage_summary.csv"):
            rows = self._iter_pagespeed_coverage_rows(
                PAGESPEED_AUDIT_IDS[tab_key], norm_filters, tab_key=tab_key
            )
        else:
            rows = self._iter_pagespeed_detail_rows(tab_key, norm_filters)
        for row in rows:
            if _row_matches_filters(row, post_filters):
                yield {column: row.get(column) for column in columns}

    def _iter_pagespeed_detail_rows(
        self, tab_key: str, norm_filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        address_values = _filter_values(norm_filters, "address", "url", "source_page")
        cursor = self._conn.cursor()
        sql = "SELECT ENCODED_URL, JSON_RESPONSE FROM APP.PAGE_SPEED_API"
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" WHERE ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        audit_key = PAGESPEED_AUDIT_IDS.get(tab_key)
        if not audit_key:
            return

        payloads = 0
        seen = 0
        for encoded_url, json_blob in _iter_cursor_rows(cursor):
            payload = _decode_gzip_json_blob(json_blob)
            audits = payload.get("lighthouseResult", {}).get("audits", {})
            insight_key = PAGESPEED_INSIGHT_AUDIT_IDS.get(tab_key)
            insight = bool(insight_key) and audit_key not in audits and insight_key in audits
            if audits:
                payloads += 1
                if audit_key in audits or insight:
                    seen += 1
            if insight:
                yield from _iter_pagespeed_insight_rows(tab_key, encoded_url, audits[insight_key])
                continue
            details = (audits.get(audit_key) or {}).get("details") or {}
            yield from _iter_pagespeed_detail_rows_for_audit(tab_key, encoded_url, details)
        _check_pagespeed_audit_seen(tab_key, audit_key, payloads, seen)

    def _iter_pagespeed_coverage_rows(
        self, audit_key: str, norm_filters: dict[str, Any], *, tab_key: str = ""
    ) -> Iterator[dict[str, Any]]:
        address_values = _filter_values(norm_filters, "address", "url")
        cursor = self._conn.cursor()
        sql = "SELECT ENCODED_URL, JSON_RESPONSE FROM APP.PAGE_SPEED_API"
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" WHERE ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        resource_map: dict[str, list[tuple[float, float]]] = defaultdict(list)
        payloads = 0
        seen = 0
        for encoded_url, json_blob in _iter_cursor_rows(cursor):
            payload = _decode_gzip_json_blob(json_blob)
            audits = payload.get("lighthouseResult", {}).get("audits", {})
            if audits:
                payloads += 1
                if audit_key in audits:
                    seen += 1
            details = (audits.get(audit_key) or {}).get("details") or {}
            if not _pagespeed_details_are_affected(details):
                continue
            items = details.get("items") or []
            if not isinstance(items, list):
                continue
            for item in items:
                if not isinstance(item, dict):
                    continue
                resource = _safe_text(item.get("url"))
                total_bytes = _safe_float(item.get("totalBytes"))
                wasted_bytes = _safe_float(item.get("wastedBytes"))
                if not resource or total_bytes is None or wasted_bytes is None:
                    continue
                if wasted_bytes > 0:
                    resource_map[resource].append((total_bytes, wasted_bytes))

        _check_pagespeed_audit_seen(tab_key or audit_key, audit_key, payloads, seen)
        rows: list[dict[str, Any]] = []
        for resource, values in resource_map.items():
            total_bytes = int(sum(total for total, _ in values) / len(values))
            avg_unused_bytes = int(sum(wasted for _, wasted in values) / len(values))
            avg_unused_pct = round((avg_unused_bytes * 100.0 / total_bytes), 2) if total_bytes else 0.0
            rows.append(
                {
                    "Resource": resource,
                    "Total Bytes": total_bytes,
                    "Average Unused Bytes": avg_unused_bytes,
                    "Average Unused Percentage": avg_unused_pct,
                    "Affected URLs": len(values),
                    "Unused URLs": sum(
                        1 for total, wasted in values if total and wasted >= total
                    ),
                }
            )

        rows.sort(
            key=lambda row: (-( _safe_int(row.get("Affected URLs")) or 0), str(row["Resource"]))
        )
        yield from rows

    def _iter_pagespeed_opportunity_rows(
        self, norm_filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        address_values = _filter_values(norm_filters, "address", "url")
        cursor = self._conn.cursor()
        sql = "SELECT ENCODED_URL, JSON_RESPONSE FROM APP.PAGE_SPEED_API"
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" WHERE ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        # The first payload with audits tells which Lighthouse wrote the crawl.
        # Rows are streamed: payloads are large and there is one per page.
        def all_audits() -> Iterator[dict[str, Any]]:
            for _url, blob in _iter_cursor_rows(cursor):
                audits = _decode_gzip_json_blob(blob).get("lighthouseResult", {}).get("audits", {})
                if audits:
                    yield audits

        stream = all_audits()
        first = next(stream, None)
        if first is not None:
            stream = chain((first,), stream)
            if "cache-insight" in first:
                yield from _iter_pagespeed_insight_opportunities(stream)
                return

        specs = _pagespeed_opportunity_specs()
        totals: dict[str, dict[str, float]] = {
            label: {
                "Number of URLs Affected": 0.0,
                "Total Size Bytes": 0.0,
                "Total Savings ms": 0.0,
                "Total Savings Size Bytes": 0.0,
            }
            for label in specs
        }

        # Presence, NOT affectedness. The loop below skips an audit that reports
        # nothing to save, so counting there would read a fast site as a renamed
        # audit. Lighthouse returns every audit whether it passes or not, so
        # absence from the dict is the rename signal.
        payloads = 0
        seen: dict[str, int] = {}

        for audits in stream:
            if audits:
                payloads += 1
                for audit_key in specs.values():
                    if audit_key in audits:
                        seen[audit_key] = seen.get(audit_key, 0) + 1
            for label, audit_key in specs.items():
                details = (audits.get(audit_key) or {}).get("details") or {}
                savings_ms_value = _safe_float(details.get("overallSavingsMs"))
                savings_bytes_value = _safe_float(details.get("overallSavingsBytes"))
                savings_ms = savings_ms_value or 0.0
                savings_bytes = savings_bytes_value or 0.0
                items = details.get("items") or []
                total_size = 0.0
                detail_savings_bytes = 0.0
                if isinstance(items, list):
                    for item in items:
                        if not isinstance(item, dict):
                            continue
                        total_size += _safe_float(item.get("totalBytes")) or 0.0
                        detail_savings_bytes += _safe_float(item.get("wastedBytes")) or 0.0
                affected = (savings_ms_value is not None and savings_ms > 0) or (
                    savings_ms_value is None
                    and (savings_bytes > 0 or detail_savings_bytes > 0)
                )
                if not affected:
                    continue
                row = totals[label]
                row["Number of URLs Affected"] += 1
                row["Total Size Bytes"] += total_size
                row["Total Savings ms"] += savings_ms
                row["Total Savings Size Bytes"] += (
                    detail_savings_bytes if detail_savings_bytes > 0 else savings_bytes
                )

        _check_pagespeed_audits_seen(
            "pagespeed_opportunities_summary.csv", list(specs.values()), payloads, seen
        )

        for label in specs:
            row = totals[label]
            affected = int(row["Number of URLs Affected"])
            total_size = int(round(row["Total Size Bytes"]))
            total_ms = int(round(row["Total Savings ms"]))
            total_savings_size = int(round(row["Total Savings Size Bytes"]))
            avg_ms = int(total_ms / affected) if affected else 0
            avg_savings_size = int(total_savings_size / affected) if affected else 0
            yield {
                "Opportunity": label,
                "Number of URLs Affected": affected,
                "Total Size Bytes": total_size,
                "Total Savings ms": total_ms,
                "Total Savings Size Bytes": total_savings_size,
                "Average Savings ms": avg_ms,
                "Average Savings Size Bytes": avg_savings_size,
            }

    def _get_rich_results_tab(
        self, tab_key: str, filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        if _table_references_absent("APP.URL_INSPECTION", getattr(self, "_existing_tables", frozenset())):
            return
        columns = _tab_columns(self._mapping, tab_key)
        norm_filters = _normalize_filters(filters)
        if tab_key == "google_rich_results_features_summary_report.csv":
            rows = self._iter_rich_results_summary_rows(tab_key, norm_filters)
        else:
            rows = self._iter_rich_results_report_rows(tab_key, norm_filters)
        for row in rows:
            if _row_matches_filters(row, norm_filters):
                yield {column: row.get(column) for column in columns}

    def _get_url_inspection_tab(
        self, tab_key: str, filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        if _table_references_absent("APP.URL_INSPECTION", getattr(self, "_existing_tables", frozenset())):
            return
        columns = _tab_columns(self._mapping, tab_key)
        norm_filters = _normalize_filters(filters)
        rows = self._iter_url_inspection_rows(tab_key, norm_filters)
        for row in rows:
            if _row_matches_filters(row, norm_filters):
                yield {column: row.get(column) for column in columns}

    def _iter_url_inspection_rows(
        self, tab_key: str, norm_filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        address_values = _filter_values(norm_filters, "address", "url")
        idx_expr, idx_status_expr = self._indexability_expressions()
        idx_select = idx_expr or "CAST(NULL AS VARCHAR(1))"
        idx_status_select = idx_status_expr or "CAST(NULL AS VARCHAR(1))"
        cursor = self._conn.cursor()
        sql = (
            "SELECT i.ENCODED_URL, i.RICH_RESULTS_VERDICT, i.RICH_RESULTS_TYPES, "
            "i.RICH_RESULTS_TYPE_ERRORS, i.RICH_RESULTS_TYPE_WARNINGS, i.JSON, "
            f"{idx_select}, {idx_status_select} "
            "FROM APP.URL_INSPECTION i LEFT JOIN APP.URLS u ON u.ENCODED_URL = i.ENCODED_URL"
        )
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" WHERE i.ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        for values in _iter_cursor_rows(cursor):
            encoded_url, verdict, rich_types, rich_errors, rich_warnings, json_blob = values[:6]
            inspection = _rich_results_first_issue(json_blob)
            feature = inspection.get("feature") or _first_rich_result_feature(rich_types)
            if not feature and verdict in {None, ""}:
                continue

            severity = inspection.get("severity")
            if severity is None:
                error_count = _safe_int(rich_errors) or 0
                warning_count = _safe_int(rich_warnings) or 0
                if error_count > 0:
                    severity = "Error"
                elif warning_count > 0:
                    severity = "Warning"
                elif feature:
                    severity = "Pass"

            rich_results_value = _safe_text(verdict)
            if rich_results_value is None and feature:
                rich_results_value = "Detected"

            issue_type = inspection.get("message") or inspection.get("issue_type")
            item_name = inspection.get("item_name") or feature
            if len(values) >= 8:
                indexability, indexability_status = values[6:8]
            else:
                indexability, indexability_status = self._fetch_indexability_values(encoded_url)
            row = {
                "Address": encoded_url,
                "Indexability": indexability,
                "Indexability Status": indexability_status,
                "Rich Results": rich_results_value,
                "Rich Results Type": feature,
                "Severity": severity,
                "Item Name": item_name,
                "Rich Results Issue Type": issue_type,
            }
            yield row

    def _iter_rich_results_report_rows(
        self, tab_key: str, norm_filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        address_values = _filter_values(norm_filters, "address", "url")
        cursor = self._conn.cursor()
        sql = (
            "SELECT ENCODED_URL, RICH_RESULTS_TYPES, RICH_RESULTS_TYPE_ERRORS, "
            "RICH_RESULTS_TYPE_WARNINGS, JSON FROM APP.URL_INSPECTION"
        )
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" WHERE ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        feature_columns = [
            column for column in _tab_columns(self._mapping, tab_key) if column != "Address"
        ]
        for encoded_url, rich_types, rich_errors, rich_warnings, json_blob in _iter_cursor_rows(cursor):
            feature_map = _rich_results_feature_entries(
                json_blob,
                rich_types,
                feature_columns,
                rich_errors=rich_errors,
                rich_warnings=rich_warnings,
            )
            if not feature_map:
                continue
            row = {"Address": encoded_url}
            detected = False
            for feature in feature_columns:
                if feature in feature_map:
                    row[feature] = "detected"
                    detected = True
                else:
                    row[feature] = None
            if detected:
                yield row

    def _iter_rich_results_summary_rows(
        self, tab_key: str, norm_filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        address_values = _filter_values(norm_filters, "address", "url")
        cursor = self._conn.cursor()
        sql = (
            "SELECT ENCODED_URL, RICH_RESULTS_TYPES, RICH_RESULTS_TYPE_ERRORS, "
            "RICH_RESULTS_TYPE_WARNINGS, JSON FROM APP.URL_INSPECTION"
        )
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" WHERE ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        valid_features = {
            row
            for row in _tab_columns(self._mapping, "google_rich_results_features_report.csv")
            if row != "Address"
        }
        summary: dict[str, dict[str, Any]] = {}
        for encoded_url, rich_types, rich_errors, rich_warnings, json_blob in _iter_cursor_rows(cursor):
            feature_map = _rich_results_feature_entries(
                json_blob,
                rich_types,
                valid_features,
                rich_errors=rich_errors,
                rich_warnings=rich_warnings,
            )
            for feature, info in feature_map.items():
                row = summary.setdefault(
                    feature,
                    {
                        "Rich Results Feature": feature,
                        "_urls": set(),
                        "_eligible_urls": set(),
                        "_error_urls": set(),
                        "_warning_urls": set(),
                        "_unique_errors": set(),
                        "_unique_warnings": set(),
                        "Occurrences": 0,
                        "Total Errors": 0,
                        "Total Warnings": 0,
                        "Sample URL": None,
                    },
                )
                row["_urls"].add(encoded_url)
                row["Occurrences"] += info["occurrences"]
                row["Total Errors"] += info["error_count"]
                row["Total Warnings"] += info["warning_count"]
                row["_unique_errors"].update(info["error_messages"])
                row["_unique_warnings"].update(info["warning_messages"])
                if info["error_count"] > 0:
                    row["_error_urls"].add(encoded_url)
                if info["warning_count"] > 0:
                    row["_warning_urls"].add(encoded_url)
                if info["error_count"] == 0:
                    row["_eligible_urls"].add(encoded_url)
                if row["Sample URL"] is None:
                    row["Sample URL"] = encoded_url

        ordered = sorted(
            summary.values(),
            key=lambda row: (-len(row["_urls"]), str(row["Rich Results Feature"])),
        )
        for row in ordered:
            urls = len(row["_urls"])
            eligible_urls = len(row["_eligible_urls"])
            yield {
                "Rich Results Feature": row["Rich Results Feature"],
                "URLs": urls,
                "Occurrences": row["Occurrences"],
                "% Eligible": int(round((eligible_urls * 100.0) / urls)) if urls else 0,
                "Eligible URLs": eligible_urls,
                "Error URLs": len(row["_error_urls"]),
                "Warning URLs": len(row["_warning_urls"]),
                "Unique Errors": len(row["_unique_errors"]),
                "Unique Warnings": len(row["_unique_warnings"]),
                "Total Errors": row["Total Errors"],
                "Total Warnings": row["Total Warnings"],
                "Sample URL": row["Sample URL"],
            }

    def _iter_structured_data_summary_rows(
        self, tab_key: str, norm_filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        address_values = _filter_values(norm_filters, "address", "url")
        idx_expr, idx_status_expr = self._indexability_expressions()
        idx_select = idx_expr or "CAST(NULL AS VARCHAR(1))"
        idx_status_select = idx_status_expr or "CAST(NULL AS VARCHAR(1))"
        cursor = self._conn.cursor()
        sql = (
            "SELECT u.ENCODED_URL, u.SERIALISED_STRUCTURED_DATA, u.PARSE_ERROR_MSG, "
            "i.RICH_RESULTS_TYPES, i.RICH_RESULTS_TYPE_ERRORS, i.RICH_RESULTS_TYPE_WARNINGS, "
            f"{idx_select}, {idx_status_select} "
            "FROM APP.URLS u "
            "LEFT JOIN APP.URL_INSPECTION i ON i.ENCODED_URL = u.ENCODED_URL"
        )
        params: list[Any] = []
        where_parts: list[str] = []
        known_url_columns = getattr(self, "_known_table_columns", {}).get("APP.URLS", frozenset())
        # The tabs established against Spider exports list internal HTML pages.
        if tab_key in {
            "structured_data_all.csv",
            "structured_data_contains_structured_data.csv",
            "structured_data_jsonld_urls.csv",
            "structured_data_microdata_urls.csv",
            "structured_data_missing.csv",
        } and {"IS_INTERNAL", "CONTENT_TYPE", "RESPONSE_CODE"}.issubset(known_url_columns):
            where_parts.append(population_sql("html", "u"))
        if tab_key == "structured_data_missing.csv":
            settings = self.crawl_settings
            if settings.structured_data_extracted is False:
                return
            if settings.ignore_non_indexable and "IS_CANONICALISED" in known_url_columns:
                where_parts.append(indexable_sql("u", self._past_unavailable))
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            where_parts.append(f"u.ENCODED_URL IN ({placeholders})")
            params.extend(address_values)
        if where_parts:
            sql += f" WHERE {' AND '.join(where_parts)}"
        cursor.execute(sql, params)

        undecoded_urls = 0
        for values in _iter_cursor_rows(cursor):
            (
                encoded_url,
                data_blob,
                parse_error,
                rich_types,
                rich_errors,
                rich_warnings,
            ) = values[:6]
            if len(values) >= 8:
                indexability, indexability_status = values[6:8]
            else:
                indexability, indexability_status = self._fetch_indexability_values(encoded_url)
            blocks, decode_errors = _decode_structured_data_blob(data_blob)
            if decode_errors:
                undecoded_urls += 1
            formats = [block["format"] for block in blocks if block.get("format")]
            format_set = set(formats)
            type_occurrences: list[str] = []
            for block in blocks:
                type_occurrences.extend(_extract_structured_data_types(block.get("text")))
            unique_types = _ordered_unique(type_occurrences)
            features = _parse_rich_result_features(rich_types)
            if not features:
                features = _derive_rich_result_features(type_occurrences)
            rich_error_count = _safe_int(rich_errors) or 0
            rich_warning_count = _safe_int(rich_warnings) or 0
            parse_error_text = _safe_text(parse_error)
            row = {
                "Address": encoded_url,
                "Errors": rich_error_count,
                "Warnings": rich_warning_count,
                "Rich Result Errors": rich_error_count,
                "Rich Result Warnings": rich_warning_count,
                "Rich Result Features": len(features),
                "Total Types": len(type_occurrences),
                "Unique Types": len(unique_types),
                "Indexability": indexability,
                "Indexability Status": indexability_status,
                "Parse Error": parse_error_text,
                # Stored structured data this library could not decode. A
                # non-zero value means "Total Types" is a lower bound, not a
                # finding: the page may carry types that were not read.
                "Decode Errors": decode_errors,
            }
            for index in range(6):
                row[f"Feature-{index + 1}"] = features[index] if index < len(features) else None
            # Like the Spider: each type once, sorted. One column per occurrence
            # let repeated types push the others past the last column.
            listed_types = sorted(unique_types)
            for index in range(17):
                row[f"Type-{index + 1}"] = (
                    listed_types[index] if index < len(listed_types) else None
                )

            has_data = bool(blocks)
            include = False
            if tab_key in {"structured_data_all.csv", "structured_data_parse_error_report.csv"}:
                include = True
            elif tab_key == "structured_data_contains_structured_data.csv":
                include = has_data
            elif tab_key == "structured_data_jsonld_urls.csv":
                include = "JSONLD" in format_set
            elif tab_key == "structured_data_microdata_urls.csv":
                include = "MICRODATA" in format_set
            elif tab_key == "structured_data_rdfa_urls.csv":
                include = "RDFA" in format_set
            elif tab_key == "structured_data_missing.csv":
                # Stored data that could not be decoded is not "missing":
                # listing it would report a page as having no structured data
                # when the page does and this library could not read it.
                include = not has_data and not decode_errors
            elif tab_key == "structured_data_parse_errors.csv":
                include = bool(parse_error_text)
            elif tab_key == "structured_data_rich_result_feature_detected.csv":
                include = bool(features)
            elif tab_key in {
                "structured_data_rich_result_validation_errors.csv",
                "structured_data_validation_errors.csv",
            }:
                include = rich_error_count > 0
            elif tab_key in {
                "structured_data_rich_result_validation_warnings.csv",
                "structured_data_validation_warnings.csv",
            }:
                include = rich_warning_count > 0

            if not include:
                continue

            if tab_key == "structured_data_parse_error_report.csv":
                yield {
                    "Address": encoded_url,
                    "Parse Error": parse_error_text,
                }
                continue

            yield row

        if undecoded_urls:
            logger.warning(
                "Structured data on %d URL(s) could not be decoded; their "
                "type counts are incomplete (see the 'Decode Errors' column).",
                undecoded_urls,
            )

    def _iter_structured_data_detailed_rows(
        self, tab_key: str, norm_filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        address_values = _filter_values(norm_filters, "address", "url")
        cursor = self._conn.cursor()
        sql = (
            "SELECT u.ENCODED_URL, u.SERIALISED_STRUCTURED_DATA, "
            "i.RICH_RESULTS_TYPE_ERRORS, i.RICH_RESULTS_TYPE_WARNINGS, i.JSON "
            "FROM APP.URLS u "
            "LEFT JOIN APP.URL_INSPECTION i ON i.ENCODED_URL = u.ENCODED_URL "
            "WHERE u.SERIALISED_STRUCTURED_DATA IS NOT NULL"
        )
        params: list[Any] = []
        if address_values:
            placeholders = ", ".join(["?"] * len(address_values))
            sql += f" AND u.ENCODED_URL IN ({placeholders})"
            params.extend(address_values)
        cursor.execute(sql, params)

        format_filter = {
            "jsonld_urls_detailed_report.csv": {"JSON-LD"},
            "microdata_urls_detailed_report.csv": {"Microdata"},
            "rdfa_urls_detailed_report.csv": {"RDFa"},
        }.get(tab_key)
        require_errors = tab_key == "validation_errors_detailed_report.csv"
        require_warnings = tab_key == "validation_warnings_detailed_report.csv"

        undecoded_urls = 0
        for encoded_url, data_blob, rich_errors, rich_warnings, inspection_json in _iter_cursor_rows(cursor):
            blocks, decode_errors = _decode_structured_data_blob(data_blob)
            if decode_errors:
                undecoded_urls += 1
            if not blocks:
                continue
            issue_entries = _rich_results_issue_entries(inspection_json)
            error_count = _safe_int(rich_errors)
            warning_count = _safe_int(rich_warnings)
            if error_count is None:
                error_count = sum(
                    1
                    for issue in issue_entries
                    if str(issue.get("severity") or "").upper() == "ERROR"
                )
            if warning_count is None:
                warning_count = sum(
                    1
                    for issue in issue_entries
                    if str(issue.get("severity") or "").upper() == "WARNING"
                )
            if require_errors and error_count <= 0:
                continue
            if require_warnings and warning_count <= 0:
                continue
            selected_issues = issue_entries
            if require_errors:
                selected_issues = [
                    issue
                    for issue in issue_entries
                    if str(issue.get("severity") or "").upper() == "ERROR"
                ]
            elif require_warnings:
                selected_issues = [
                    issue
                    for issue in issue_entries
                    if str(issue.get("severity") or "").upper() == "WARNING"
                ]
            term_map: dict[str, str] = {}
            term_index = 0
            for block in blocks:
                format_label = _structured_data_format_label(block.get("format"))
                if format_filter and format_label not in format_filter:
                    continue
                text = block.get("text")
                if not text:
                    continue
                for subject, predicate, object_value in _iter_structured_data_triples(text):
                    if subject not in term_map:
                        term_map[subject] = f"subject{term_index}"
                        term_index += 1
                    if object_value.startswith("_:") or object_value.startswith("<"):
                        if object_value not in term_map:
                            term_map[object_value] = f"subject{term_index}"
                            term_index += 1
                    normalized_object = term_map.get(
                        object_value, _normalize_structured_object(object_value)
                    )
                    row = {
                        "URL": encoded_url,
                        "Subject": term_map[subject],
                        "Predicate": _normalize_structured_object(predicate),
                        "Object": normalized_object,
                        "Errors": error_count,
                        "Warnings": warning_count,
                    }
                    for index in range(10):
                        row[f"Validation Type {index + 1}"] = (
                            selected_issues[index].get("feature")
                            if index < len(selected_issues)
                            else None
                        )
                        row[f"Severity {index + 1}"] = (
                            selected_issues[index].get("severity")
                            if index < len(selected_issues)
                            else None
                        )
                        row[f"Issue {index + 1}"] = (
                            selected_issues[index].get("message")
                            or selected_issues[index].get("issue_type")
                            if index < len(selected_issues)
                            else None
                        )
                    yield row

        if undecoded_urls:
            logger.warning(
                "Structured data on %d URL(s) could not be decoded; the "
                "detailed report omits what could not be read.",
                undecoded_urls,
            )

    def _fetch_indexability_values(self, encoded_url: str) -> tuple[Any, Any]:
        idx_expr, idx_status_expr = self._indexability_expressions()
        if not idx_expr or not idx_status_expr:
            return None, None
        cursor = self._conn.cursor()
        try:
            cursor.execute(
                f"SELECT {idx_expr}, {idx_status_expr} FROM APP.URLS "
                "WHERE ENCODED_URL = ? FETCH FIRST 1 ROWS ONLY",
                [encoded_url],
            )
            row = cursor.fetchone()
            if not row:
                return None, None
            return row[0], row[1]
        finally:
            close = getattr(cursor, "close", None)
            if callable(close):
                close()

    def _indexability_expressions(self) -> tuple[Any, Any]:
        cached = getattr(self, "_indexability_expr_cache", None)
        if cached is not None:
            return cached
        idx_expr = None
        idx_status_expr = None
        for entry in self._mapping.get(_INTERNAL_MAPPING_KEY, []):
            if entry.get("csv_column") == "Indexability":
                idx_expr = entry.get("db_expression")
            elif entry.get("csv_column") == "Indexability Status":
                idx_status_expr = entry.get("db_expression")
        self._indexability_expr_cache = (idx_expr, idx_status_expr)
        return self._indexability_expr_cache

    def _get_chain_tab(
        self, tab_key: str, filters: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        entries = self._mapping.get(tab_key, [])
        if not entries:
            raise ValueError(f"No columns mapped for tab: {tab_key}")
        columns = [entry.get("csv_column") for entry in entries if entry.get("csv_column")]

        idx_expr, idx_status_expr = self._indexability_expressions()

        url_cache: dict[str, dict[str, Any]] = {}
        inlink_cache: dict[str, dict[str, Any]] = {}
        canonical_cache: dict[str, Optional[str]] = {}
        indexability_cache: dict[str, tuple[Any, Any]] = {}

        idx_select = idx_expr or "CAST(NULL AS VARCHAR(1))"
        idx_status_select = idx_status_expr or "CAST(NULL AS VARCHAR(1))"
        url_cursor = self._conn.cursor()
        url_cursor.execute(
            "SELECT ENCODED_URL, RESPONSE_CODE, RESPONSE_MSG, CONTENT_TYPE, NUM_METAREFRESH, "
            "META_FULL_URL_1, META_FULL_URL_2, HTTP_RESPONSE_HEADER_COLLECTION, "
            f"{idx_select}, {idx_status_select} FROM APP.URLS"
        )
        for row in _iter_cursor_rows(url_cursor):
            url = str(row[0])
            url_cache[url] = {
                "url": url,
                "response_code": row[1],
                "response_msg": row[2],
                "content_type": row[3],
                "num_metarefresh": row[4],
                "meta_url_1": row[5],
                "meta_url_2": row[6],
                "headers": _headers_from_blob(row[7]),
            }
            indexability_cache[url] = (row[8], row[9])

        inlink_cursor = self._conn.cursor()
        inlink_cursor.execute(
            "SELECT d.ENCODED_URL, s.ENCODED_URL, l.ALT_TEXT, l.LINK_TEXT, "
            "l.ELEMENT_PATH, l.ELEMENT_POSITION FROM APP.LINKS l "
            "JOIN APP.UNIQUE_URLS s ON l.SRC_ID = s.ID "
            "JOIN APP.UNIQUE_URLS d ON l.DST_ID = d.ID "
            "ORDER BY d.ENCODED_URL, CASE WHEN l.LINK_TYPE = 1 THEN 0 ELSE 1 END, s.ENCODED_URL"
        )
        for destination, source, alt, anchor, path, position in _iter_cursor_rows(inlink_cursor):
            inlink_cache.setdefault(
                str(destination),
                {
                    "Source": source,
                    "Alt Text": alt,
                    "Anchor Text": anchor,
                    "Link Path": path,
                    "Link Position": position,
                },
            )

        canonical_cursor = self._conn.cursor()
        canonical_cursor.execute(
            "SELECT s.ENCODED_URL, d.ENCODED_URL FROM APP.LINKS l "
            "JOIN APP.UNIQUE_URLS s ON l.SRC_ID = s.ID "
            "JOIN APP.UNIQUE_URLS d ON l.DST_ID = d.ID "
            "WHERE l.LINK_TYPE = 6 ORDER BY s.ENCODED_URL, d.ENCODED_URL"
        )
        for source, destination in _iter_cursor_rows(canonical_cursor):
            canonical_cache.setdefault(str(source), _safe_text(destination))

        def fetch_url_details(url: str) -> Optional[dict[str, Any]]:
            return url_cache.get(url)

        def fetch_inlink_details(url: str) -> dict[str, Any]:
            return inlink_cache.get(
                url,
                {"Source": None, "Alt Text": None, "Anchor Text": None, "Link Path": None, "Link Position": None},
            )

        def fetch_indexability(url: str) -> tuple[Any, Any]:
            return indexability_cache.get(url, (None, None))

        def fetch_canonical_target(url: str, headers: dict[str, list[str]]) -> Optional[str]:
            canonical = canonical_cache.get(url)
            if not canonical and headers:
                links = _parse_link_headers(headers.get("link", []))
                canonical = _extract_link_rel(links, "canonical")
            canonical_cache[url] = canonical
            return canonical

        def normalize_target(base: str, target: Optional[str]) -> Optional[str]:
            if not target:
                return None
            text = str(target).strip()
            if not text:
                return None
            url = urljoin(base, text)
            return _strip_default_port(url)

        def resolve_location(headers: dict[str, list[str]]) -> Optional[str]:
            if not headers:
                return None
            locations = headers.get("location", [])
            if not locations:
                return None
            return locations[0]

        def build_chain(start_url: str, mode: str) -> Optional[tuple[list[dict[str, Any]], list[str], list[str], bool, bool]]:
            steps: list[dict[str, Any]] = []
            hop_types: list[str] = []
            hop_targets: list[str] = []
            visited: set[str] = set()
            loop = False
            temp_redirect = False
            current = start_url

            while len(steps) < _CHAIN_MAX_HOPS:
                if current in visited:
                    loop = True
                    break
                visited.add(current)
                data = fetch_url_details(current)
                if not data:
                    break
                steps.append(data)
                next_url = None
                hop_type = None
                if mode in {"redirect", "redirect_and_canonical"}:
                    code = data.get("response_code")
                    if code is not None and 300 <= int(code) < 400:
                        next_url = resolve_location(data.get("headers") or {})
                        if next_url:
                            hop_type = "HTTP Redirect"
                            if int(code) in {302, 303, 307}:
                                temp_redirect = True
                    if not next_url and data.get("num_metarefresh"):
                        next_url = data.get("meta_url_1") or data.get("meta_url_2")
                        if next_url:
                            hop_type = "Meta Refresh"

                if next_url:
                    next_url = normalize_target(current, next_url)
                if not next_url or next_url == current:
                    break
                hop_types.append(hop_type or "HTTP Redirect")
                hop_targets.append(next_url)
                current = next_url

            if mode in {"canonical", "redirect_and_canonical"}:
                while len(steps) < _CHAIN_MAX_HOPS:
                    data = fetch_url_details(current)
                    if not data:
                        break
                    canonical = fetch_canonical_target(current, data.get("headers") or {})
                    canonical = normalize_target(current, canonical)
                    if not canonical or canonical == current:
                        break
                    if canonical in visited:
                        loop = True
                        break
                    hop_types.append("Canonical")
                    hop_targets.append(canonical)
                    current = canonical
                    visited.add(current)
                    next_data = fetch_url_details(current)
                    if not next_data:
                        steps.append(
                            {
                                "url": current,
                                "response_code": None,
                                "response_msg": None,
                                "content_type": None,
                                "num_metarefresh": 0,
                                "meta_url_1": None,
                                "meta_url_2": None,
                                "headers": {},
                            }
                        )
                        break
                    steps.append(next_data)

                if mode == "canonical" and not any(t == "Canonical" for t in hop_types):
                    return None

            if mode == "redirect" and not hop_types:
                return None

            return steps, hop_types, hop_targets, loop, temp_redirect

        def chain_type_for(tab: str, hop_types: list[str]) -> Optional[str]:
            has_redirect = any(t in {"HTTP Redirect", "Meta Refresh"} for t in hop_types)
            has_canonical = any(t == "Canonical" for t in hop_types)
            if tab == "canonical_chains.csv":
                return "Canonical" if has_canonical else None
            if tab == "redirect_and_canonical_chains.csv":
                if has_redirect and has_canonical:
                    return "Redirect & Canonical"
                if has_canonical:
                    return "Canonical"
            if has_redirect:
                return "HTTP Redirect" if any(t == "HTTP Redirect" for t in hop_types) else "Meta Refresh"
            return None

        def hop_count_for(tab: str, hop_types: list[str]) -> int:
            if tab == "canonical_chains.csv":
                return sum(1 for t in hop_types if t == "Canonical")
            if tab == "redirect_and_canonical_chains.csv":
                return len(hop_types)
            return sum(1 for t in hop_types if t in {"HTTP Redirect", "Meta Refresh"})

        def set_if(row: dict[str, Any], key: str, value: Any) -> None:
            if key in row:
                row[key] = value

        mode = "redirect"
        if tab_key == "canonical_chains.csv":
            mode = "canonical"
        elif tab_key == "redirect_and_canonical_chains.csv":
            mode = "redirect_and_canonical"

        start_urls: list[str] = []
        norm_filters = {_normalize_key(str(k)): v for k, v in filters.items()}
        post_filters = _without_filter_keys(norm_filters, "address", "url")
        address_filter = norm_filters.get("address")
        address_values: Optional[list[Any]] = None
        if isinstance(address_filter, (list, tuple, set)):
            address_values = list(address_filter)
        elif address_filter is not None:
            address_values = [address_filter]

        cursor = self._conn.cursor()
        if mode in {"redirect", "redirect_and_canonical"}:
            sql = (
                "SELECT ENCODED_URL FROM APP.URLS "
                "WHERE (RESPONSE_CODE BETWEEN 300 AND 399 OR NUM_METAREFRESH > 0)"
            )
            params: list[Any] = []
            if address_values:
                placeholders = ", ".join(["?"] * len(address_values))
                sql += f" AND ENCODED_URL IN ({placeholders})"
                params.extend(address_values)
            cursor.execute(sql, params)
            start_urls.extend([row[0] for row in cursor.fetchall() if row and row[0]])

        if mode in {"canonical", "redirect_and_canonical"}:
            sql = (
                "SELECT DISTINCT s.ENCODED_URL FROM APP.LINKS l "
                "JOIN APP.UNIQUE_URLS s ON l.SRC_ID = s.ID "
                "WHERE l.LINK_TYPE = 6"
            )
            params = []
            if address_values:
                placeholders = ", ".join(["?"] * len(address_values))
                sql += f" AND s.ENCODED_URL IN ({placeholders})"
                params.extend(address_values)
            cursor.execute(sql, params)
            start_urls.extend([row[0] for row in cursor.fetchall() if row and row[0]])

        seen: set[str] = set()
        for start_url in start_urls:
            if start_url in seen:
                continue
            seen.add(start_url)
            result = build_chain(start_url, mode)
            if not result:
                continue
            steps, hop_types, hop_targets, loop, temp_redirect = result
            chain_type = chain_type_for(tab_key, hop_types)
            hop_count = hop_count_for(tab_key, hop_types)
            if tab_key == "redirect_chains.csv" and hop_count < 2 and not loop:
                continue

            row: dict[str, Any] = {col: None for col in columns}
            inlink = fetch_inlink_details(start_url)
            set_if(row, "Chain Type", chain_type)
            redirect_count = sum(1 for t in hop_types if t in {"HTTP Redirect", "Meta Refresh"})
            canonical_count = sum(1 for t in hop_types if t == "Canonical")
            set_if(row, "Number of Redirects", redirect_count)
            set_if(row, "Number of Redirects/Canonicals", hop_count)
            set_if(row, "Number of Canonicals", canonical_count)
            set_if(row, "Loop", loop)
            set_if(row, "Temp Redirect in Chain", temp_redirect)
            set_if(row, "Source", inlink.get("Source"))
            set_if(row, "Alt Text", inlink.get("Alt Text"))
            set_if(row, "Anchor Text", inlink.get("Anchor Text"))
            set_if(row, "Link Path", inlink.get("Link Path"))
            set_if(row, "Link Position", inlink.get("Link Position"))
            set_if(row, "Address", start_url)

            final = steps[-1] if steps else None
            final_url = final.get("url") if final else None
            idx_val, idx_status_val = (None, None)
            if final_url:
                idx_val, idx_status_val = fetch_indexability(final_url)
            set_if(row, "Final Address", final_url)
            set_if(row, "Final Content", final.get("content_type") if final else None)
            set_if(row, "Final Status Code", final.get("response_code") if final else None)
            set_if(row, "Final Status", final.get("response_msg") if final else None)
            set_if(row, "Final Indexability", idx_val)
            set_if(row, "Final Indexability Status", idx_status_val)

            for i in range(1, _CHAIN_MAX_HOPS + 1):
                if i <= len(steps):
                    step = steps[i - 1]
                    set_if(row, f"Content {i}", step.get("content_type"))
                    set_if(row, f"Status Code {i}", step.get("response_code"))
                    set_if(row, f"Status {i}", step.get("response_msg"))
                if i <= len(hop_targets):
                    set_if(row, f"Redirect Type {i}", hop_types[i - 1])
                    set_if(row, f"Redirect URL {i}", hop_targets[i - 1])

            if _row_matches_filters(row, post_filters):
                yield row

    def _resolve_db_root(self) -> Path:
        if self.db_path.is_dir():
            if (self.db_path / "service.properties").exists():
                return self.db_path
            db_root = find_derby_db_root(self.db_path)
            if db_root is None:
                raise RuntimeError(
                    "Could not locate Derby database inside directory. "
                    "Provide a .dbseospider file or a Derby database root."
                )
            return db_root

        if self.db_path.suffix.lower() != ".dbseospider":
            raise ValueError(
                "Derby backend expects a .dbseospider crawl file or Derby database directory"
            )

        if zipfile_is_zip(self.db_path):
            extract_dir = self._work_dir or Path(tempfile.mkdtemp(prefix="sf_derby_"))
            if self._work_dir is None:
                self._owned_work_dir = extract_dir
            extract_dbseospider(self.db_path, extract_dir)
            db_root = find_derby_db_root(extract_dir)
            if db_root is None:
                raise RuntimeError("Could not locate Derby database inside .dbseospider")
            return db_root
        raise RuntimeError(".dbseospider file is not a valid zip archive")


def _load_mapping(mapping_path: Optional[str], past: tuple = ()) -> dict[str, Any]:
    candidates = []
    if mapping_path:
        candidates.append(Path(mapping_path))
    env_mapping = os.environ.get("SCREAMINGFROG_MAPPING")
    if env_mapping:
        candidates.append(Path(env_mapping))
    candidates.append(Path(__file__).resolve().parents[1] / "resources" / "mapping.json")
    candidates.append(Path(__file__).resolve().parents[2] / "schemas" / "mapping.json")

    for candidate in candidates:
        if candidate.exists():
            return _expand_expressions(json.loads(candidate.read_text(encoding="utf-8")), past)

    raise FileNotFoundError(
        "Mapping file not found. Provide mapping_path or set SCREAMINGFROG_MAPPING."
    )


def _expand_expressions(mapping: dict[str, Any], past: tuple = ()) -> dict[str, Any]:
    """Replace the shared-expression placeholders of mapping.json with their SQL."""
    expanded = {name: build(past) for name, build in MAPPING_EXPRESSIONS.items()}
    pattern = re.compile(r"\b(" + "|".join(MAPPING_EXPRESSIONS) + r")\b")
    for entries in mapping.values():
        for entry in entries:
            expression = entry.get("db_expression")
            if expression and "SF_" in expression:
                entry["db_expression"] = pattern.sub(lambda m: expanded[m.group(1)], expression)
    return mapping


def _resolve_internal_mapping(mapping: dict[str, Any]) -> tuple[str, dict[str, str]]:
    entries = mapping.get(_INTERNAL_MAPPING_KEY)
    if not entries:
        raise ValueError(f"Mapping does not contain {_INTERNAL_MAPPING_KEY}")

    table_counts: dict[str, int] = {}
    column_map: dict[str, str] = {}

    for entry in entries:
        table = entry.get("db_table")
        if not table:
            continue
        table_counts[table] = table_counts.get(table, 0) + 1
        csv_col = entry.get("csv_column", "").strip().lower()
        db_col = entry.get("db_column")
        if csv_col == "address" and db_col:
            column_map["address"] = db_col
        if csv_col == "status code" and db_col:
            column_map["status_code"] = db_col

    if not table_counts:
        raise ValueError("Mapping does not include db_table values for internal_all.csv")

    url_tables = [
        name
        for name in table_counts
        if name.upper().endswith(".URLS") or name.upper() == "URLS"
    ]
    if url_tables:
        table = sorted(
            ((name, table_counts[name]) for name in url_tables),
            key=lambda item: item[1],
            reverse=True,
        )[0][0]
    else:
        table = sorted(table_counts.items(), key=lambda item: item[1], reverse=True)[0][0]

    if "address" not in column_map:
        raise ValueError("Mapping missing Address -> db_column mapping")

    return table, column_map


_EXTRACT_KEYS: tuple[str, ...] = (
    "header_extract",
    "derived_extract",
    "blob_extract",
    "multi_row_extract",
)


def _entry_has_extract(entry: dict[str, Any]) -> bool:
    """True when the entry's value is computed, not read straight from a column."""
    return any(entry.get(key) for key in _EXTRACT_KEYS)


def _resolve_internal_alias_map(
    mapping: dict[str, Any], table: str, columns: Sequence[str]
) -> dict[str, str]:
    entries = mapping.get(_INTERNAL_MAPPING_KEY) or []
    db_lookup = {str(col).strip().lower(): str(col) for col in columns}
    aliases: dict[str, str] = {}
    seen_csv: set[str] = set()

    for entry in entries:
        if entry.get("db_table") != table:
            continue
        # On an extract entry, ``db_column`` is an INPUT to the extract, not the
        # value of the CSV column, so aliasing the two makes the column render
        # its own raw input: "Redirect URL" became ENCODED_URL (a self-redirect
        # on every 3xx row), "Title 1 Pixel Width" became the title text, and
        # "Folder Depth" became the URL. 908 internal columns were affected.
        if _entry_has_extract(entry):
            continue
        csv_col = str(entry.get("csv_column") or "").strip()
        db_col = str(entry.get("db_column") or "").strip()
        if not csv_col or not db_col:
            continue
        csv_key = csv_col.lower()
        if csv_key in seen_csv:
            continue
        resolved_db = db_lookup.get(db_col.lower())
        if not resolved_db:
            continue
        aliases[csv_col] = resolved_db
        seen_csv.add(csv_key)

    return aliases


def _resolve_internal_header_extract_map(
    mapping: dict[str, Any], table: str
) -> dict[str, dict[str, Any]]:
    entries = mapping.get(_INTERNAL_MAPPING_KEY) or []
    extracts: dict[str, dict[str, Any]] = {}
    seen_csv: set[str] = set()

    for entry in entries:
        if entry.get("db_table") != table:
            continue
        extract = entry.get("header_extract")
        if not extract:
            continue
        csv_col = str(entry.get("csv_column") or "").strip()
        if not csv_col:
            continue
        csv_key = csv_col.lower()
        if csv_key in seen_csv:
            continue
        extracts[csv_col] = dict(extract)
        seen_csv.add(csv_key)

    return extracts


def _resolve_internal_derived_map(mapping: dict[str, Any], table: str) -> dict[str, dict[str, Any]]:
    """CSV column -> the whole mapping entry, for internal derived-extract columns.

    The entry (not just its ``derived_extract``) is kept because
    ``_derived_extract_columns`` folds in the entry's ``db_column`` as the
    extract's primary input.
    """
    entries = mapping.get(_INTERNAL_MAPPING_KEY) or []
    derived: dict[str, dict[str, Any]] = {}
    seen_csv: set[str] = set()

    for entry in entries:
        if entry.get("db_table") != table:
            continue
        if not entry.get("derived_extract"):
            continue
        csv_col = str(entry.get("csv_column") or "").strip()
        if not csv_col:
            continue
        csv_key = csv_col.lower()
        if csv_key in seen_csv:
            continue
        derived[csv_col] = entry
        seen_csv.add(csv_key)

    return derived


def _resolve_internal_expression_selects(
    mapping: dict[str, Any], table: str
) -> list[tuple[str, str, str]]:
    entries = mapping.get(_INTERNAL_MAPPING_KEY) or []
    selects: list[tuple[str, str, str]] = []
    seen_csv: set[str] = set()
    index = 0

    for entry in entries:
        if entry.get("db_table") != table:
            continue
        expr = entry.get("db_expression")
        if not expr:
            continue
        csv_col = str(entry.get("csv_column") or "").strip()
        if not csv_col:
            continue
        csv_key = csv_col.lower()
        if csv_key in seen_csv:
            continue
        alias = f"SF_EXPR_{index}"
        expr_str = _normalize_select_expression(expr)
        selects.append((alias, csv_col, expr_str))
        seen_csv.add(csv_key)
        index += 1

    return selects


def _resolve_tab_entries(
    mapping: dict[str, Any], tab_name: str, gui_filter: Any
) -> tuple[str, list[dict[str, Any]], list[Any], list[dict[str, Any]]]:
    key = _normalize_tab_name(tab_name)
    resolved_tab_name, resolved_gui_filter = _implicit_gui_filter_for_tab_key(tab_name, gui_filter)
    gui_defs = _resolve_gui_defs(resolved_tab_name, resolved_gui_filter)
    entries = mapping.get(key)
    if not entries and is_hreflang_page_filter(resolved_tab_name, resolved_gui_filter):
        entries = mapping.get("hreflang_all.csv")
    if not entries and resolved_gui_filter:
        filename = make_tab_filename(resolved_tab_name, str(_first_gui_name(resolved_gui_filter)))
        entries = mapping.get(filename)
        if not entries and "-" in filename:
            entries = mapping.get(filename.replace("-", ""))
    if not entries:
        alt = f"{_normalize_tab_name(tab_name).removesuffix('.csv')}_all.csv"
        entries = mapping.get(alt)
    if not entries:
        raise ValueError(f"Mapping does not contain tab: {tab_name}")

    table_counts: dict[str, int] = {}
    for entry in entries:
        table = entry.get("db_table")
        if not table:
            continue
        table_counts[table] = table_counts.get(table, 0) + 1

    if not table_counts:
        raise ValueError(f"Mapping does not include db_table values for {key}")

    preferred = _preferred_tables(table_counts)
    table = preferred[0]

    selected = [
        entry
        for entry in entries
        if entry.get("db_table") == table
        and (
            entry.get("db_column")
            or entry.get("db_expression")
            or entry.get("header_extract")
            or entry.get("blob_extract")
            or entry.get("derived_extract")
            or entry.get("multi_row_extract")
        )
    ]
    selected_csv = {
        _normalize_key(str(entry.get("csv_column") or ""))
        for entry in selected
        if entry.get("csv_column")
    }
    supplementary: list[dict[str, Any]] = []
    for entry in entries:
        if entry.get("db_table") == table:
            continue
        if not entry.get("db_column"):
            continue
        if (
            entry.get("db_expression")
            or entry.get("header_extract")
            or entry.get("blob_extract")
            or entry.get("multi_row_extract")
        ):
            continue
        if entry.get("derived_extract") and not _derived_extract_columns(entry):
            continue
        csv_column = str(entry.get("csv_column") or "").strip()
        if not csv_column:
            continue
        csv_key = _normalize_key(csv_column)
        if csv_key in selected_csv:
            continue
        if not _can_lookup_tab_table_by_encoded_url(table, str(entry.get("db_table") or "")):
            continue
        supplementary.append(entry)
        selected_csv.add(csv_key)

    return table, selected, gui_defs, supplementary


def _can_lookup_tab_table_by_encoded_url(base_table: str, other_table: str) -> bool:
    return _table_supports_encoded_url(base_table) and _table_supports_encoded_url(other_table)


def _table_supports_encoded_url(table: str) -> bool:
    upper = str(table or "").strip().upper()
    return upper in {
        "APP.URLS",
        "URLS",
        "APP.PAGE_SPEED_API",
        "APP.LANGUAGE_ERROR",
        "APP.CHROME_CONSOLE_DATA",
    }


def _build_supplementary_map(
    entries: list[dict[str, Any]]
) -> dict[str, dict[str, str]]:
    mapping: dict[str, dict[str, str]] = {}
    for entry in entries:
        table = str(entry.get("db_table") or "").strip()
        csv_col = str(entry.get("csv_column") or "").strip()
        db_col = str(entry.get("db_column") or "").strip()
        if not table or not csv_col or not db_col:
            continue
        table_map = mapping.setdefault(table, {})
        table_map.setdefault(csv_col, db_col)
    return mapping


def _build_supplementary_specs(
    entries: list[dict[str, Any]]
) -> dict[str, list[dict[str, Any]]]:
    mapping: dict[str, list[dict[str, Any]]] = {}
    seen: dict[str, set[str]] = {}
    for entry in entries:
        table = str(entry.get("db_table") or "").strip()
        csv_col = str(entry.get("csv_column") or "").strip()
        if not table or not csv_col:
            continue
        seen_for_table = seen.setdefault(table, set())
        if csv_col in seen_for_table:
            continue
        seen_for_table.add(csv_col)
        mapping.setdefault(table, []).append(entry)
    return mapping


def _build_where(filters: dict[str, Any], column_map: dict[str, str]) -> tuple[str, list[Any]]:
    clauses = []
    params: list[Any] = []
    for key, expected in filters.items():
        lookup = _normalize_key(str(key))
        column = column_map.get(lookup, key)
        if isinstance(expected, (list, tuple, set)):
            placeholders = ", ".join(["?"] * len(expected))
            clauses.append(f"{column} IN ({placeholders})")
            params.extend(list(expected))
        elif expected is None:
            clauses.append(f"{column} IS NULL")
        else:
            clauses.append(f"{column} = ?")
            params.append(expected)
    return " AND ".join(clauses), params


def _append_filter_clause(
    clauses: list[str],
    params: list[Any],
    sql_expr: str,
    expected: Any,
    *,
    wrap_expr: bool = False,
) -> None:
    expr = f"({sql_expr})" if wrap_expr else sql_expr
    if callable(expected):
        raise TypeError("callable filters must be evaluated as post-filters")
    if isinstance(expected, (list, tuple, set)):
        values = list(expected)
        if not values:
            clauses.append("1=0")
            return
        placeholders = ", ".join(["?"] * len(values))
        clauses.append(f"{expr} IN ({placeholders})")
        params.extend(values)
    elif expected is None:
        clauses.append(f"({expr} IS NULL OR TRIM(CAST({expr} AS VARCHAR(32672))) = '')")
    else:
        clauses.append(f"{expr} = ?")
        params.append(expected)


def _compile_internal_filters(
    filters: dict[str, Any],
    alias_map: dict[str, str],
    expr_selects: Sequence[tuple[str, str, str]],
    header_extract_map: dict[str, dict[str, Any]],
    unavailable_expr_keys: Optional[set[str]] = None,
) -> tuple[str, list[Any], dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    post_filters: dict[str, Any] = {}
    direct_map = {_normalize_key(csv_col): db_col for csv_col, db_col in alias_map.items()}
    expr_map = {
        _normalize_key(csv_col): expr for _alias, csv_col, expr in expr_selects
    }
    post_map = {_normalize_key(csv_col) for csv_col in header_extract_map}
    unavailable_keys = set(unavailable_expr_keys or ())

    for key, expected in filters.items():
        lookup = _normalize_key(str(key))
        if callable(expected):
            post_filters[key] = expected
            continue
        expr = expr_map.get(lookup)
        if expr:
            _append_filter_clause(clauses, params, expr, expected, wrap_expr=True)
            continue
        column = direct_map.get(lookup)
        if column:
            _append_filter_clause(clauses, params, column, expected)
            continue
        if lookup in post_map or lookup in unavailable_keys:
            post_filters[key] = expected
            continue
        _append_filter_clause(clauses, params, str(key), expected)

    return " AND ".join(clauses), params, post_filters


_BARE_COLUMN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _qualify_bare_column(item: str, table: str) -> str:
    """Prefix a bare column name with its base table.

    Only plain identifiers are rewritten. Expressions, function calls,
    already-qualified names and literals are returned unchanged, so this is
    safe to map over a whole select list.
    """
    text = str(item).strip()
    if not _BARE_COLUMN_RE.fullmatch(text):
        return item
    return f"{table}.{text}"


def _build_where_from_entries(
    filters: dict[str, Any],
    entries: list[dict[str, Any]],
    supplementary: Optional[list[dict[str, Any]]] = None,
    existing_tables: Optional[frozenset[str]] = None,
    known_columns: Optional[dict[str, frozenset[str]]] = None,
    qualify_table: Optional[str] = None,
) -> tuple[str, list[Any], dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    post_filters: dict[str, Any] = {}
    field_map: dict[str, tuple[str, str | None]] = {}

    for entry in entries:
        csv_key = _normalize_key(entry.get("csv_column", ""))
        if not csv_key or csv_key in field_map:
            continue
        if (
            entry.get("header_extract")
            or entry.get("blob_extract")
            or entry.get("derived_extract")
            or entry.get("multi_row_extract")
            or _table_references_absent(entry.get("db_table"), existing_tables)
        ):
            field_map[csv_key] = ("post", None)
            continue
        expr = entry.get("db_expression")
        if expr:
            if _is_null_expression(expr) or _expression_references_absent_table(
                expr, existing_tables or frozenset()
            ) or _expression_references_absent_column(
                expr,
                known_columns or {},
                default_table=entry.get("db_table"),
            ):
                field_map[csv_key] = ("post", None)
                continue
            field_map[csv_key] = ("expr", _normalize_select_expression(expr))
            continue
        column = entry.get("db_column")
        if column:
            if _column_references_absent(entry.get("db_table"), column, known_columns or {}):
                field_map[csv_key] = ("post", None)
                continue
            column_sql = str(column)
            if qualify_table:
                column_sql = _qualify_bare_column(column_sql, qualify_table)
            field_map[csv_key] = ("column", column_sql)

    for entry in supplementary or []:
        csv_key = _normalize_key(entry.get("csv_column", ""))
        if csv_key and csv_key not in field_map:
            field_map[csv_key] = ("post", None)

    for key, expected in filters.items():
        lookup = _normalize_key(str(key))
        mode, sql_expr = field_map.get(lookup, ("raw", str(key)))
        if mode == "post" or callable(expected):
            post_filters[key] = expected
            continue
        _append_filter_clause(
            clauses,
            params,
            str(sql_expr or key),
            expected,
            wrap_expr=mode == "expr",
        )

    return " AND ".join(clauses), params, post_filters


def _normalize_select_expression(expr: Any) -> str:
    text = str(expr).strip()
    if text.upper() == "NULL":
        return "CAST(NULL AS VARCHAR(1))"

    def _replace_numeric_cast(match: re.Match[str]) -> str:
        token = match.group(1)
        if token.upper() == "NULL":
            return match.group(0)
        return f"TRIM(CHAR({token}))"

    text = re.sub(
        r"(?i)CAST\(\s*([A-Z_][A-Z0-9_\.]*)\s+AS\s+VARCHAR\s*\(\s*\d+\s*\)\s*\)",
        _replace_numeric_cast,
        text,
    )
    upper = text.upper()
    if "ELSE NULL END" in upper and (
        "VARCHAR" in upper or "CHAR(" in upper or "||" in text
    ):
        text = re.sub(
            r"(?i)ELSE\s+NULL\s+END",
            "ELSE CAST(NULL AS VARCHAR(1)) END",
            text,
        )

    # Derby rejects correlated outer-table references inside subquery JOIN ON clauses.
    # The mapping uses patterns like:
    #   FROM APP.URLS u JOIN APP.UNIQUE_URLS d ON d.ID = APP.LINKS.DST_ID
    #   WHERE u.ENCODED_URL = d.ENCODED_URL
    # which Derby raises: "Column 'APP.LINKS.DST_ID' is either not in any table in
    # the FROM list of the subquery".
    # Rewrite to a WHERE-only equivalent that moves the correlated reference out of
    # the JOIN ON clause — correlated references in WHERE are supported by Derby:
    #   FROM APP.URLS u
    #   WHERE u.ENCODED_URL = (SELECT uu.ENCODED_URL FROM APP.UNIQUE_URLS uu
    #                          WHERE uu.ID = APP.LINKS.DST_ID FETCH FIRST 1 ROWS ONLY)
    for col_ref, col_name in (("DST_ID", "DST_ID"), ("SRC_ID", "SRC_ID")):
        text = re.sub(
            rf"(?i)FROM\s+APP\.URLS\s+(\w+)"
            rf"\s+JOIN\s+APP\.UNIQUE_URLS\s+\w+"
            rf"\s+ON\s+\w+\.ID\s*=\s*APP\.LINKS\.{col_ref}"
            rf"\s+WHERE\s+\1\.ENCODED_URL\s*=\s*\w+\.ENCODED_URL",
            lambda m, cn=col_name: (
                f"FROM APP.URLS {m.group(1)} "
                f"WHERE {m.group(1)}.ENCODED_URL = ("
                f"SELECT uu.ENCODED_URL FROM APP.UNIQUE_URLS uu "
                f"WHERE uu.ID = APP.LINKS.{cn} FETCH FIRST 1 ROWS ONLY)"
            ),
            text,
        )

    return _unwrap_scalar_select_without_from(text)


def _unwrap_scalar_select_without_from(expr: str) -> str:
    candidate = _strip_wrapping_parentheses(expr)
    if not candidate[:6].upper() == "SELECT":
        return expr
    body = candidate[6:].strip()
    if not body:
        return expr
    top_level = _top_level_sql_text(body)
    if re.search(r"(?i)\b(?:FROM|ORDER|FETCH|OFFSET|GROUP|HAVING|UNION)\b", top_level):
        return expr
    return body


def _strip_wrapping_parentheses(text: str) -> str:
    stripped = text.strip()
    if not stripped.startswith("(") or not stripped.endswith(")"):
        return stripped
    depth = 0
    in_string = False
    i = 0
    while i < len(stripped):
        ch = stripped[i]
        if in_string:
            if ch == "'" and i + 1 < len(stripped) and stripped[i + 1] == "'":
                i += 2
                continue
            if ch == "'":
                in_string = False
            i += 1
            continue
        if ch == "'":
            in_string = True
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0 and i != len(stripped) - 1:
                return stripped
        i += 1
    if depth != 0:
        return stripped
    return stripped[1:-1].strip()


def _top_level_sql_text(text: str) -> str:
    pieces: list[str] = []
    depth = 0
    in_string = False
    i = 0
    while i < len(text):
        ch = text[i]
        if in_string:
            pieces.append(" ")
            if ch == "'" and i + 1 < len(text) and text[i + 1] == "'":
                pieces.append(" ")
                i += 2
                continue
            if ch == "'":
                in_string = False
            i += 1
            continue
        if ch == "'":
            in_string = True
            pieces.append(" ")
            i += 1
            continue
        if ch == "(":
            depth += 1
            pieces.append(" ")
            i += 1
            continue
        if ch == ")":
            depth = max(0, depth - 1)
            pieces.append(" ")
            i += 1
            continue
        pieces.append(ch if depth == 0 else " ")
        i += 1
    return "".join(pieces)


def _normalize_gui_where_sql(sql_where: Any) -> str:
    text = str(sql_where or "").strip()
    if not text:
        return ""
    for column in _DERBY_BOOLEAN_SQL_COLUMNS:
        pattern = re.compile(
            rf"(?<![A-Z0-9_])((?:[A-Z_][A-Z0-9_]*\.)?{re.escape(column)})\s*=\s*([01])\b"
        )

        def replacer(match: re.Match[str]) -> str:
            value = "TRUE" if match.group(2) == "1" else "FALSE"
            return f"{match.group(1)} = {value}"

        text = pattern.sub(replacer, text)
    return text


def _is_null_expression(expr: Any) -> bool:
    return str(expr).strip().upper() == "NULL"


def _normalize_key(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", value.strip().lower()).strip("_")


def _normalize_tab_name(name: str) -> str:
    name = name.strip()
    if not name:
        return name
    normalized = normalize_name(name)
    if not normalized.lower().endswith(".csv"):
        normalized = f"{normalized}.csv"
    return normalized


def _resolve_gui_defs(tab_name: str, gui_filter: Any) -> list[Any]:
    if not gui_filter:
        return []
    if isinstance(gui_filter, (list, tuple, set)):
        names = list(gui_filter)
    else:
        names = [gui_filter]
    defs = []
    for name in names:
        filt = get_filter(tab_name, str(name))
        if filt is None:
            raise ValueError(f"Unknown GUI filter {name!r} for tab {tab_name!r}")
        if not filt.is_executable:
            raise NotImplementedError(
                f"GUI filter {filt.name!r} for tab {tab_name!r} has no executable predicate"
            )
        defs.append(filt)
    return defs


def is_hreflang_page_filter(tab_name: str, gui_filter: Any) -> bool:
    """True for a Hreflang tab filter that must never resolve by report name.

    Looks the name up in the registry first, so every accepted spelling of a
    filter ("missing_return_links") routes the same way.
    """
    if not gui_filter or _normalize_tab_name(str(tab_name)) != "hreflang.csv":
        return False
    filt = get_filter(str(tab_name), _first_gui_name(gui_filter))
    return filt is not None and filt.name.lower() in PAGE_FILTER_NAMES


def _implicit_gui_filter_for_tab_key(tab_key: str, gui_filter: Any) -> tuple[str, Any]:
    if gui_filter:
        return tab_key, gui_filter
    implicit = _IMPLICIT_GUI_FILTER_BY_TAB_KEY.get(_normalize_tab_name(tab_key))
    if not implicit:
        return tab_key, gui_filter
    return implicit


def _tab_population_key(mapping: dict[str, Any], tab_name: str) -> str:
    """The mapping key a tab name reads: "H1" and "h1" mean "h1_all.csv"."""
    key = _normalize_tab_name(tab_name)
    return key if key in mapping else f"{key.removesuffix('.csv')}_all.csv"


def _tab_population_parts(
    mapping: dict[str, Any], tab_name: str, gui_defs: Sequence[Any], table: str
) -> list[str]:
    """The WHERE condition of an unfiltered tab that lists one population of URLs."""
    if gui_defs or str(table).upper() != "APP.URLS":
        return []
    population = TAB_POPULATIONS.get(_tab_population_key(mapping, tab_name))
    return [f"({population_sql(population)})"] if population else []


def _first_gui_name(gui_filter: Any) -> str:
    if isinstance(gui_filter, (list, tuple, set)):
        return str(list(gui_filter)[0])
    return str(gui_filter)


def _resolve_join(gui_defs: list[Any]) -> tuple[str | None, str | None, str]:
    if not gui_defs:
        return None, None, "LEFT"
    join_table = None
    join_on = None
    join_type = "LEFT"
    for filt in gui_defs:
        if filt.join_table and filt.join_on:
            if join_table and filt.join_table != join_table:
                raise ValueError(
                    "Multiple join tables in gui filters are not supported yet."
                )
            join_table = filt.join_table
            join_on = filt.join_on
            join_type = filt.join_type or "LEFT"
    return join_table, join_on, join_type


def _resolve_blob_checks(gui_defs: list[Any]) -> list[tuple[str, bytes]]:
    checks: list[tuple[str, bytes]] = []
    for filt in gui_defs:
        column = getattr(filt, "blob_column", None)
        pattern = getattr(filt, "blob_pattern", None)
        if not column or not pattern:
            continue
        if isinstance(pattern, bytes):
            checks.append((str(column), pattern))
        else:
            checks.append((str(column), str(pattern).encode("utf-8")))
    return checks


def _tab_columns(mapping: dict[str, Any], tab_key: str) -> list[str]:
    entries = mapping.get(tab_key)
    if entries is None:
        for candidate, candidate_entries in mapping.items():
            if _normalize_tab_name(candidate) == _normalize_tab_name(tab_key):
                entries = candidate_entries
                break
    return [
        entry.get("csv_column")
        for entry in (entries or [])
        if entry.get("csv_column")
    ]


def _is_hreflang_slot_key(key: Any) -> bool:
    return re.match(r"^(html|http|sitemap)_hreflang_\d+(_url)?$", _normalize_key(str(key))) is not None


def _normalize_filters(filters: dict[str, Any]) -> dict[str, Any]:
    return {_normalize_key(str(key)): value for key, value in filters.items()}


def _filter_values(norm_filters: dict[str, Any], *keys: str) -> list[Any]:
    values: list[Any] = []
    for key in keys:
        expected = norm_filters.get(_normalize_key(key))
        if expected is None:
            continue
        if isinstance(expected, (list, tuple, set)):
            values.extend(list(expected))
        else:
            values.append(expected)
    return values


def _row_matches_filters(row: dict[str, Any], norm_filters: dict[str, Any]) -> bool:
    if not norm_filters:
        return True
    row_lookup = {_normalize_key(str(key)): value for key, value in row.items()}
    for key, expected in norm_filters.items():
        actual = row_lookup.get(key)
        if not filter_value_matches(actual, expected):
            return False
    return True


def _without_filter_keys(norm_filters: dict[str, Any], *keys: str) -> dict[str, Any]:
    excluded = {_normalize_key(key) for key in keys}
    return {key: value for key, value in norm_filters.items() if key not in excluded}


def _iter_with_limit(rows: Iterator[dict[str, Any]], limit: Any) -> Iterator[dict[str, Any]]:
    if limit is None:
        yield from rows
        return
    try:
        bounded = max(0, int(limit))
    except (TypeError, ValueError):
        bounded = 0
    if bounded == 0:
        return
    emitted = 0
    for row in rows:
        yield row
        emitted += 1
        if emitted >= bounded:
            break


def _filter_value_matches(actual: Any, expected: Any) -> bool:
    return filter_value_matches(actual, expected)


def _preferred_tables(table_counts: dict[str, int]) -> list[str]:
    def score(item: tuple[str, int]) -> tuple[int, int]:
        name, count = item
        upper = name.upper()
        bonus = 0
        if upper.endswith(".URLS") or upper == "URLS":
            bonus = 2
        elif upper.endswith(".LINKS") or upper == "LINKS":
            bonus = 1
        return (bonus, count)

    return [name for name, _ in sorted(table_counts.items(), key=score, reverse=True)]


def _fetch_existing_tables(conn) -> frozenset[str]:
    """Return uppercase SCHEMA.TABLE names for every base table in the Derby database."""
    if hasattr(conn, "existing_tables"):
        return conn.existing_tables()
    try:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT UPPER(s.SCHEMANAME) || '.' || UPPER(t.TABLENAME) "
            "FROM SYS.SYSTABLES t "
            "JOIN SYS.SYSSCHEMAS s ON t.SCHEMAID = s.SCHEMAID "
            "WHERE t.TABLETYPE = 'T'"
        )
        tables: set[str] = set()
        try:
            for row in cursor.fetchall():
                if row and row[0]:
                    tables.add(str(row[0]).upper())
        finally:
            try:
                cursor.close()
            except Exception:
                pass
        return frozenset(tables)
    except Exception:
        return frozenset()


_TABLE_REFERENCE_RE = re.compile(
    r"\b(?:FROM|JOIN)\s+([A-Za-z_][A-Za-z0-9_.]*)\b", re.IGNORECASE
)
_TABLE_ALIAS_RE = re.compile(
    r"\b(?:FROM|JOIN)\s+([A-Za-z_][A-Za-z0-9_.]*)(?:\s+(?:AS\s+)?([A-Za-z_][A-Za-z0-9_]*))?\b",
    re.IGNORECASE,
)
_DOTTED_COLUMN_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\.(\w+)\b")
_IDENTIFIER_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\b")
_STRING_LITERAL_RE = re.compile(r"'(?:''|[^'])*'")
# SQL words the absent-column guard must not read as column names. A word
# missing here makes `_expression_references_absent_column` report a column
# the table lacks, and the whole expression is silently replaced by NULL:
# LONG (CAST ... AS LONG VARCHAR) emptied every custom extraction column,
# BOTH (TRIM(BOTH ...)) emptied the inlink/outlink "Rel", and OFFSET / ROW /
# NEXT / BY emptied the second hreflang slot. tests/test_expression_guard.py
# runs every mapped expression against a real SF schema.
_SQL_IDENTIFIERS_TO_IGNORE = {
    "ABS",
    "ALL",
    "AND",
    "ASC",
    "AS",
    "AVG",
    "BIGINT",
    "BETWEEN",
    "BOOLEAN",
    "CASE",
    "CAST",
    "CHAR",
    "COUNT",
    "CURRENT",
    "CURRENT_DATE",
    "CURRENT_TIMESTAMP",
    "COALESCE",
    "DATE",
    "DECIMAL",
    "DESC",
    "DISTINCT",
    "DOUBLE",
    "ELSE",
    "END",
    "EXISTS",
    "FETCH",
    "FIRST_VALUE",
    "FLOAT",
    "FIRST",
    "FROM",
    "GROUP",
    "HAVING",
    "INTEGER",
    "INT",
    "IN",
    "INNER",
    "IS",
    "JOIN",
    "LEFT",
    "LENGTH",
    "LIKE",
    "LOWER",
    "MAX",
    "MIN",
    "MOD",
    "NOT",
    "NULL",
    "ON",
    "ONLY",
    "ORDER",
    "OR",
    "OUTER",
    "OVER",
    "PARTITION",
    "RIGHT",
    "ROWS",
    "RTRIM",
    "SELECT",
    "SMALLINT",
    "SUBSTR",
    "SUM",
    "THEN",
    "TIMESTAMP",
    "TRIM",
    "UNION",
    "UPPER",
    "VARCHAR",
    "WHEN",
    "WHERE",
    "WITH",
    # Paging, ordering, literals and type words that appear in mapped expressions.
    "BOTH",
    "BY",
    "CHARACTER",
    "ESCAPE",
    "FALSE",
    "LEADING",
    "LIMIT",
    "LONG",
    "NEXT",
    "NULLIF",
    "OFFSET",
    "ROW",
    "TRAILING",
    "TRUE",
    "VALUES",
}


def _normalize_table_reference(table: Any) -> str:
    text = str(table or "").strip().upper()
    if not text:
        return text
    if "." not in text:
        return f"APP.{text}"
    return text


def _table_references_absent(table: Any, existing: frozenset[str]) -> bool:
    if not existing:
        return False
    table_ref = _normalize_table_reference(table)
    return bool(table_ref) and table_ref not in existing


def _column_references_absent(
    table: Any,
    column: Any,
    known_columns: dict[str, frozenset[str]] | None,
) -> bool:
    if not known_columns:
        return False
    table_ref = _normalize_table_reference(table)
    columns = known_columns.get(table_ref)
    if columns is None:
        return False
    column_name = str(column or "").strip().upper()
    return bool(column_name) and column_name not in columns


def _filter_known_columns(
    columns: Iterable[Any],
    table: Any,
    known_columns: dict[str, frozenset[str]] | None,
) -> list[str]:
    filtered: list[str] = []
    seen: set[str] = set()
    for column in columns:
        text = str(column or "").strip()
        if not text or text in seen:
            continue
        seen.add(text)
        if _column_references_absent(table, text, known_columns):
            continue
        filtered.append(text)
    return filtered


def _expression_references_absent_table(expr: str, existing: frozenset[str]) -> bool:
    """Return True when the SQL expression references a table not present in this crawl."""
    if not existing:
        return False
    for match in _TABLE_REFERENCE_RE.finditer(str(expr)):
        if _table_references_absent(match.group(1), existing):
            return True
    return False


def _fetch_table_column_sets(
    conn, tables: frozenset[str]
) -> dict[str, frozenset[str]]:
    result: dict[str, frozenset[str]] = {}
    for table in tables:
        try:
            columns = _fetch_column_names(conn, table)
        except Exception:
            continue
        result[_normalize_table_reference(table)] = frozenset(
            str(column).strip().upper()
            for column in columns
            if str(column).strip()
        )
    return result


def _expression_references_absent_column(
    expr: str,
    known_columns: dict[str, frozenset[str]],
    *,
    default_table: Any = None,
) -> bool:
    if not known_columns:
        return False
    text = _STRING_LITERAL_RE.sub(" ", str(expr))
    alias_to_table: dict[str, str] = {}
    for match in _TABLE_ALIAS_RE.finditer(text):
        table_ref = _normalize_table_reference(match.group(1))
        alias = str(match.group(2) or "").strip().upper()
        if alias in _SQL_IDENTIFIERS_TO_IGNORE:
            alias = ""
        if alias:
            alias_to_table[alias] = table_ref
    for match in _DOTTED_COLUMN_RE.finditer(text):
        alias = match.group(1).upper()
        column = match.group(2).upper()
        table_ref = alias_to_table.get(alias)
        if table_ref is None:
            normalized = _normalize_table_reference(alias)
            if normalized in known_columns:
                table_ref = normalized
        if table_ref is None:
            continue
        columns = known_columns.get(table_ref)
        if columns is not None and column not in columns:
            return True

    default_table_ref = _normalize_table_reference(default_table)
    default_columns = known_columns.get(default_table_ref)
    if not default_columns:
        return False

    table_tokens = {
        token
        for table_ref in list(alias_to_table.values()) + [default_table_ref]
        for token in table_ref.replace(".", " ").split()
        if token
    }
    scrubbed = _DOTTED_COLUMN_RE.sub(" ", text)
    for match in _IDENTIFIER_RE.finditer(scrubbed):
        token = match.group(1).upper()
        if (
            token in _SQL_IDENTIFIERS_TO_IGNORE
            or token in alias_to_table
            or token in table_tokens
        ):
            continue
        next_char = scrubbed[match.end() : match.end() + 1]
        if next_char == "(":
            continue
        if token not in default_columns:
            return True
    return False


def _connect_derby(db_root: Path, derby_jars: list[Path]):
    try:
        import jaydebeapi  # type: ignore
    except ImportError as exc:
        raise RuntimeError(
            "jaydebeapi is required for Derby support. Install with 'pip install -e .[derby]'."
        ) from exc

    ensure_java_home()
    jdbc_url = f"jdbc:derby:{db_root};create=false"
    return jaydebeapi.connect(
        "org.apache.derby.iapi.jdbc.AutoloadedDriver",
        jdbc_url,
        jars=[str(p) for p in derby_jars],
    )


def _fetch_column_names(conn, table: str) -> list[str]:
    cursor = conn.cursor()
    try:
        cursor.execute(f"SELECT * FROM {table} FETCH FIRST 1 ROWS ONLY")
        return [col[0] for col in cursor.description]
    finally:
        close = getattr(cursor, "close", None)
        if callable(close):
            close()


def _resolve_column_name(columns: Sequence[str], target: str) -> str | None:
    target_norm = str(target).strip().lower()
    for column in columns:
        if str(column).strip().lower() == target_norm:
            return str(column)
    return None


def _iter_cursor_rows(cursor, batch_size: int = _FETCH_BATCH_SIZE) -> Iterator[tuple[Any, ...]]:
    """Yield cursor rows in chunks to avoid loading full result sets into memory."""
    try:
        if batch_size > _BLOB_FETCH_BATCH_SIZE and _cursor_has_blob_columns(cursor):
            batch_size = _BLOB_FETCH_BATCH_SIZE
        fetchmany = getattr(cursor, "fetchmany", None)
        if not callable(fetchmany):
            yield from cursor.fetchall()
            return
        while True:
            rows = fetchmany(batch_size)
            if not rows:
                break
            yield from rows
    finally:
        close = getattr(cursor, "close", None)
        if callable(close):
            close()


def _cursor_has_blob_columns(cursor: Any) -> bool:
    description = getattr(cursor, "description", None) or []
    for desc in description:
        if not isinstance(desc, (list, tuple)) or len(desc) < 2:
            continue
        type_info = desc[1]
        type_text = str(type_info or "").upper()
        if any(
            token in type_text
            for token in (
                "BLOB",
                "BINARY",
                "VARBINARY",
                "LONGVARBINARY",
                "CLOB",
                "LONGVARCHAR",
            )
        ):
            return True
    return False


def zipfile_is_zip(path: Path) -> bool:
    try:
        return zipfile.is_zipfile(path)
    except OSError:
        return False


def _blob_bytes(blob: Any) -> bytes:
    if blob is None:
        return b""
    if isinstance(blob, (bytes, bytearray, memoryview)):
        return bytes(blob)
    try:
        length = int(blob.length())
    except Exception:
        return b""
    if length <= 0:
        return b""
    try:
        return bytes(blob.getBytes(1, length))
    except Exception:
        return b""


def _decode_gzip_json_blob(blob: Any) -> dict[str, Any]:
    raw = _blob_bytes(blob)
    if not raw:
        return {}
    cache = _JSON_BLOB_CACHE.get()
    cache_key = hashlib.blake2b(raw, digest_size=16).digest() if cache is not None else None
    if cache is not None and cache_key in cache:
        return cache[cache_key]
    try:
        payload = json.loads(gzip.decompress(raw).decode("utf-8", errors="replace"))
    except Exception:
        payload = {}
    if cache is not None and cache_key is not None:
        cache[cache_key] = payload
    return payload


def _clob_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    try:
        length = int(value.length())
    except Exception:
        return str(value)
    if length <= 0:
        return ""
    try:
        return str(value.getSubString(1, length))
    except Exception:
        return str(value)


def _headers_from_blob(blob: Any) -> dict[str, list[str]]:
    if not blob:
        return {}
    raw = _blob_bytes(blob)
    if not raw:
        return {}
    try:
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        text = raw.decode("utf-8", errors="replace")
        payload = json.loads(text)
    except Exception:
        return {}
    headers: dict[str, list[str]] = {}
    for header in payload.get("mHeaders", []):
        name = str(header.get("mName", "")).lower()
        values = header.get("mValue") or []
        if not name:
            continue
        for value in values:
            if value is None:
                continue
            headers.setdefault(name, []).append(str(value))
    return headers


def _display_header_name(name: Any) -> Optional[str]:
    text = _safe_text(name)
    if not text:
        return None
    return "-".join(part.capitalize() for part in text.split("-"))


def _row_matches_blob_patterns(
    row: tuple[Any, ...],
    checks: list[tuple[str, bytes]],
    indexes: dict[str, int],
) -> bool:
    for column, pattern in checks:
        idx = indexes.get(column)
        if idx is None or idx < 0:
            return False
        if not _blob_contains(row[idx], pattern):
            return False
    return True


def _blob_contains(blob: Any, pattern: bytes) -> bool:
    if blob is None:
        return False
    if not pattern:
        return False
    raw = _blob_bytes(blob)
    if not raw:
        return False
    return pattern.upper() in raw.upper()


_DEFAULT_PORTS = {"http": "80", "https": "443"}


def _strip_default_port(url: str) -> str:
    """Remove default port from URL (e.g. :443 for https, :80 for http)."""
    parsed = urlparse(url)
    default_port = _DEFAULT_PORTS.get(parsed.scheme.lower())
    if not default_port:
        return url

    netloc = parsed.netloc
    if not netloc:
        return url

    userinfo = ""
    hostport = netloc
    if "@" in hostport:
        userinfo, hostport = hostport.rsplit("@", 1)
        userinfo += "@"

    if hostport.startswith("["):
        end = hostport.find("]")
        if end < 0:
            return url
        host = hostport[: end + 1]
        remainder = hostport[end + 1 :]
        if not remainder.startswith(":"):
            return url
        port_text = remainder[1:]
        if not port_text.isdigit() or int(port_text) != int(default_port):
            return url
        new_netloc = f"{userinfo}{host}"
    else:
        if ":" not in hostport:
            return url
        host, sep, port_text = hostport.rpartition(":")
        if not sep or not host:
            return url
        if not port_text.isdigit() or int(port_text) != int(default_port):
            return url
        new_netloc = f"{userinfo}{host}"

    if new_netloc == netloc:
        return url
    new = parsed._replace(netloc=new_netloc)
    return urlunparse(new)


def _split_link_header(value: str) -> list[str]:
    segments: list[str] = []
    buf = ""
    in_quotes = False
    for ch in value:
        if ch == "\"":
            in_quotes = not in_quotes
        if ch == "," and not in_quotes:
            segments.append(buf)
            buf = ""
            continue
        buf += ch
    if buf:
        segments.append(buf)
    return segments


def _parse_link_headers(values: list[str]) -> list[dict[str, Any]]:
    links: list[dict[str, Any]] = []
    for value in values:
        for segment in _split_link_header(value):
            part = segment.strip()
            if not part or "<" not in part:
                continue
            url_end = part.find(">")
            if url_end == -1:
                continue
            url = part[1:url_end].strip()
            params_str = part[url_end + 1 :]
            params: dict[str, str] = {}
            for token in params_str.split(";"):
                token = token.strip()
                if not token:
                    continue
                if "=" in token:
                    key, val = token.split("=", 1)
                    params[key.strip().lower()] = val.strip().strip("\"")
                else:
                    params[token.lower()] = ""
            links.append({"url": url, "params": params})
    return links


def _extract_link_rel(links: list[dict[str, Any]], rel: str) -> Optional[str]:
    target = rel.lower()
    for link in links:
        rels = link.get("params", {}).get("rel", "")
        tokens = re.split(r"\s+", rels.strip()) if rels else []
        if target in [t.lower() for t in tokens]:
            return link.get("url")
    return None


def _extract_hreflang(links: list[dict[str, Any]]) -> tuple[Optional[str], Optional[str]]:
    for link in links:
        params = link.get("params", {})
        rels = params.get("rel", "")
        rel_tokens = re.split(r"\s+", rels.strip()) if rels else []
        hreflang = params.get("hreflang")
        if hreflang and ("alternate" in [t.lower() for t in rel_tokens] or not rel_tokens):
            return hreflang, link.get("url")
    return None, None


def _html_link_href(
    html: str,
    rel_target: str,
    *,
    media_pattern: str | None = None,
) -> Optional[str]:
    rel_norm = rel_target.strip().lower()
    if not html or not rel_norm:
        return None
    for match in re.finditer(r"<link\b[^>]*>", html, flags=re.IGNORECASE):
        tag = match.group(0)
        attrs: dict[str, str] = {}
        for attr_match in re.finditer(
            r"([^\s=<>'\"/]+)\s*=\s*(?:\"([^\"]*)\"|'([^']*)'|([^\s>]+))",
            tag,
            flags=re.IGNORECASE,
        ):
            name = attr_match.group(1).strip().lower()
            value = next(
                (
                    group
                    for group in attr_match.groups()[1:]
                    if group is not None
                ),
                "",
            )
            attrs[name] = value
        rel_tokens = re.split(r"\s+", attrs.get("rel", "").strip()) if attrs.get("rel") else []
        if rel_norm not in {token.lower() for token in rel_tokens if token}:
            continue
        if media_pattern:
            media = attrs.get("media") or ""
            if not media or not re.search(media_pattern, media, flags=re.IGNORECASE):
                continue
        href = attrs.get("href")
        if href:
            return href
    return None


def _html_mobile_alternate_href(html: str) -> Optional[str]:
    if not html:
        return None
    for match in re.finditer(r"<link\b[^>]*>", html, flags=re.IGNORECASE):
        tag = match.group(0)
        attrs: dict[str, str] = {}
        for attr_match in re.finditer(
            r"([^\s=<>'\"/]+)\s*=\s*(?:\"([^\"]*)\"|'([^']*)'|([^\s>]+))",
            tag,
            flags=re.IGNORECASE,
        ):
            name = attr_match.group(1).strip().lower()
            value = next(
                (
                    group
                    for group in attr_match.groups()[1:]
                    if group is not None
                ),
                "",
            )
            attrs[name] = value
        rel_tokens = re.split(r"\s+", attrs.get("rel", "").strip()) if attrs.get("rel") else []
        if "alternate" not in {token.lower() for token in rel_tokens if token}:
            continue
        media = attrs.get("media", "").strip().lower()
        if not media:
            continue
        if not any(token in media for token in ("only screen", "max-width", "handheld", "mobile")):
            continue
        href = attrs.get("href")
        if href:
            return href
    return None


def _extract_header_value(
    extract: dict[str, Any], headers: dict[str, list[str]], links: list[dict[str, Any]]
) -> Optional[str]:
    kind = extract.get("type")
    if kind == "header_name":
        name = str(extract.get("name", "")).strip().lower()
        if not name:
            return None
        values = headers.get(name) or []
        if not values:
            return None
        return ", ".join(str(value) for value in values if value is not None) or None
    if kind == "link_rel":
        rel = str(extract.get("rel", "")).lower()
        return _extract_link_rel(links, rel) if rel else None
    if kind == "hreflang_lang":
        return _extract_hreflang(links)[0]
    if kind == "hreflang_url":
        return _extract_hreflang(links)[1]
    return None


def _header_extract_column(extract: dict[str, Any]) -> str:
    return str(extract.get("column") or "HTTP_RESPONSE_HEADER_COLLECTION")


def _extract_blob_value(extract: dict[str, Any], blob: Any) -> Any:
    kind = str(extract.get("type") or "").strip().lower()
    if kind == "cookie_count":
        payload = _decode_gzip_json_blob(blob)
        cookies = payload.get("mCookies") or []
        return len(cookies) if isinstance(cookies, list) else None
    if kind == "pagespeed_main_thread_work":
        payload = _decode_gzip_json_blob(blob)
        items = (
            payload.get("lighthouseResult", {})
            .get("audits", {})
            .get("mainthread-work-breakdown", {})
            .get("details", {})
            .get("items", [])
        )
        if not isinstance(items, list):
            return None
        wanted = str(extract.get("key") or "").strip()
        if not wanted:
            return None
        total = 0.0
        matched = False
        for item in items:
            if not isinstance(item, dict):
                continue
            if str(item.get("group") or "").strip() != wanted:
                continue
            duration = _safe_float(item.get("duration"))
            if duration is None:
                duration = _safe_float(item.get("durationMs"))
            if duration is None:
                continue
            total += duration
            matched = True
        if not matched:
            return None
        rounded = round(total, 3)
        if abs(rounded - round(rounded)) < 1e-9:
            return int(round(rounded))
        return rounded
    return None


def _accessibility_tab_mode(tab_key: str) -> tuple[str, Optional[str]]:
    mapping = {
        "all_incomplete.csv": ("incomplete", None),
        "all_violations.csv": ("violations", None),
        "best_practice_all_incomplete.csv": ("incomplete", "best-practice"),
        "best_practice_all_violations.csv": ("violations", "best-practice"),
        "wcag_2_0_a_all_incomplete.csv": ("incomplete", "wcag2a"),
        "wcag_2_0_a_all_violations.csv": ("violations", "wcag2a"),
        "wcag_2_0_aa_all_incomplete.csv": ("incomplete", "wcag2aa"),
        "wcag_2_0_aa_all_violations.csv": ("violations", "wcag2aa"),
        "wcag_2_0_aaa_all_incomplete.csv": ("incomplete", "wcag2aaa"),
        "wcag_2_0_aaa_all_violations.csv": ("violations", "wcag2aaa"),
        "wcag_2_1_aa_all_incomplete.csv": ("incomplete", "wcag21aa"),
        "wcag_2_1_aa_all_violations.csv": ("violations", "wcag21aa"),
        "wcag_2_2_aa_all_incomplete.csv": ("incomplete", "wcag22aa"),
        "wcag_2_2_aa_all_violations.csv": ("violations", "wcag22aa"),
    }
    return mapping.get(tab_key, ("violations", None))


def _iter_accessibility_issue_entries(
    payload: dict[str, Any], section: str, category: Optional[str]
) -> Iterator[dict[str, Any]]:
    for issue in payload.get(section) or []:
        if not isinstance(issue, dict):
            continue
        tags = {str(tag).strip().lower() for tag in (issue.get("tags") or []) if tag}
        if category and category not in tags:
            continue
        yield issue


def _accessibility_issue_label(issue: dict[str, Any]) -> Optional[str]:
    issue_id = (_safe_text(issue.get("id")) or "").lower()
    if issue_id in _AXE_RULE_LABELS:
        return _AXE_RULE_LABELS[issue_id]
    return _safe_text(issue.get("help")) or _safe_text(issue.get("id"))


def _accessibility_issue_location(node: Any) -> Optional[str]:
    if not isinstance(node, dict):
        return None
    targets = node.get("target") or []
    if isinstance(targets, list):
        joined = " | ".join(str(item) for item in targets if item not in {None, ""})
        if joined:
            return joined
    return _safe_text(node.get("html")) or _safe_text(node.get("xpath"))


def _accessibility_guideline_label(issue: dict[str, Any]) -> Optional[str]:
    tags = {str(tag).strip().lower() for tag in (issue.get("tags") or []) if tag}
    for tag, label in (
        ("best-practice", "Best Practice"),
        ("wcag22aa", "WCAG 2.2 AA"),
        ("wcag21aa", "WCAG 2.1 AA"),
        ("wcag2aaa", "WCAG 2.0 AAA"),
        ("wcag2aa", "WCAG 2.0 AA"),
        ("wcag2a", "WCAG 2.0 A"),
    ):
        if tag in tags:
            return label
    return None


def _accessibility_user_impact(issue: dict[str, Any]) -> Optional[str]:
    impact = _safe_text(issue.get("impact"))
    return impact.capitalize() if impact else None


def _accessibility_priority(issue: dict[str, Any]) -> Optional[str]:
    impact = (_safe_text(issue.get("impact")) or "").lower()
    if impact in {"critical", "serious"}:
        return "High"
    if impact == "moderate":
        return "Medium"
    if impact == "minor":
        return "Low"
    return None


_AXE_RULE_LABELS = {
    "color-contrast": "Text Requires Higher Color Contrast to Background",
    "color-contrast-enhanced": "Text Requires Higher Color Contrast Ratio",
    "document-title": "Page Must Contain <title>",
    "frame-tested": "Frames Should Be Tested With axe-core",
    "html-has-lang": "HTML Element Requires Lang Attribute",
    "identical-links-same-purpose": "Links With Same Accessible Name",
    "image-alt": "Images Require Alternate Text",
    "landmark-one-main": "Page Requires One Main Landmark",
    "link-name": "Links Require Discernible Text",
    "list": "Lists Must Only Contain <li> Content Elements",
    "page-has-heading-one": "Page Must Contain <h1>",
    "region": "All Page Content Must Be Contained By Landmarks",
    "target-size": "Touch Targets Require Sufficient Size & Spacing",
}


def _sentence_text(value: Any) -> Optional[str]:
    text = _safe_text(value)
    if not text:
        return None
    return text if text.endswith(".") else f"{text}."


def _pagespeed_opportunity_specs() -> dict[str, str]:
    """Label -> Lighthouse audit id, from the pinned module-level mapping."""
    return dict(PAGESPEED_OPPORTUNITY_AUDIT_IDS)


def _pagespeed_insight_affected(audit: dict[str, Any]) -> bool:
    """Whether the Spider reports a page under an insight audit."""
    score = audit.get("score")
    return score is not None and score < 1


def _pagespeed_items(audit: dict[str, Any]) -> list[dict[str, Any]]:
    items = (audit.get("details") or {}).get("items") or []
    return [item for item in items if isinstance(item, dict)] if isinstance(items, list) else []


def _iter_pagespeed_insight_rows(
    tab_key: str, encoded_url: str, audit: dict[str, Any]
) -> Iterator[dict[str, Any]]:
    """Detail rows of an insight audit, as the Spider's report lists them."""
    # The DOM and layout shift insights score 1.0; "informative" marks the
    # pages the Spider reports.
    informative = audit.get("scoreDisplayMode") == "informative"
    items = _pagespeed_items(audit)
    if tab_key == "avoid_excessive_dom_size_report.csv":
        for item in items if informative else ():
            value = item.get("value")
            if isinstance(value, dict):
                value = value.get("value")
            node = _pagespeed_item_node(item)
            yield {
                "URL": encoded_url,
                "Statistic": _safe_text(item.get("statistic")),
                "Selector": _safe_text(node.get("selector")),
                "Snippet": _safe_text(node.get("snippet")),
                "Value": _safe_int(value),
            }
    elif tab_key == "avoid_large_layout_shifts_report.csv":
        # The first table lists the shifting elements; the "text" row is its total.
        shifts = items[0].get("items") if informative and items else None
        for item in shifts or ():
            node = _pagespeed_item_node(item)
            if node.get("type") != "node":
                continue
            yield {
                "Source Page": encoded_url,
                "Label": _safe_text(node.get("nodeLabel")),
                "Snippet": _safe_text(node.get("snippet")),
                "CLS Contribution": _safe_float(item.get("score")),
            }
    elif tab_key == "avoid_serving_legacy_javascript_to_modern_browsers_report.csv":
        for item in items if _pagespeed_insight_affected(audit) else ():
            yield {
                "Source Page": encoded_url,
                "URL": _safe_text(item.get("url")),
                "Size (Bytes)": _safe_int(item.get("totalBytes")),
                "Potential Savings (Bytes)": _safe_int(item.get("wastedBytes")),
            }
    elif tab_key == "serve_static_assets_with_an_efficient_cache_policy_report.csv":
        for item in items if _pagespeed_insight_affected(audit) else ():
            yield {
                "Source Page": encoded_url,
                "URL": _safe_text(item.get("url")),
                "Cache TTL (ms)": _safe_int(item.get("cacheLifetimeMs")),
                "Size (Bytes)": _safe_int(item.get("totalBytes")),
            }


def _iter_pagespeed_insight_opportunities(
    pages: Iterator[dict[str, Any]],
) -> Iterator[dict[str, Any]]:
    """The opportunities summary of a crawl with insight audits."""
    affected: dict[str, int] = defaultdict(int)
    size: dict[str, float] = defaultdict(float)
    milliseconds: dict[str, float] = defaultdict(float)
    savings: dict[str, float] = defaultdict(float)
    payloads = 0
    seen: dict[str, int] = {}
    for audits in pages:
        payloads += 1
        for label, (audit_id, kind) in PAGESPEED_INSIGHT_OPPORTUNITIES.items():
            if audit_id not in audits:
                continue
            seen[audit_id] = seen.get(audit_id, 0) + 1
            audit = audits[audit_id] or {}
            details = audit.get("details") or {}
            items = _pagespeed_items(audit)
            wasted = sum(_safe_float(item.get("wastedBytes")) or 0.0 for item in items)
            total = sum(_safe_float(item.get("totalBytes")) or 0.0 for item in items)
            if kind == "savings":
                saved_ms = _safe_float(details.get("overallSavingsMs")) or 0.0
                if saved_ms <= 0:
                    continue
                milliseconds[label] += saved_ms
                size[label] += total
                savings[label] += wasted
            elif kind == "preconnect":
                if not any(
                    item.get("title") == "Preconnect candidates"
                    and (item.get("value") or {}).get("type") == "table"
                    for item in items
                ):
                    continue
            elif not _pagespeed_insight_affected(audit):
                continue
            elif kind == "cache":
                size[label] += total
                debug = details.get("debugData") or {}
                savings[label] += int(_safe_float(debug.get("wastedBytes")) or 0.0)
            elif kind == "blocking":
                size[label] += total
                milliseconds[label] += sum(_safe_float(i.get("wastedMs")) or 0.0 for i in items)
            elif kind == "reflow":
                milliseconds[label] += sum(
                    _safe_float(entry.get("reflowTime")) or 0.0
                    for table in items
                    for entry in table.get("items") or ()
                )
            elif kind == "bytes":
                size[label] += total
                savings[label] += wasted
            affected[label] += 1

    _check_pagespeed_audits_seen(
        "pagespeed_opportunities_summary.csv",
        [audit_id for audit_id, _kind in PAGESPEED_INSIGHT_OPPORTUNITIES.values()],
        payloads,
        seen,
    )
    for label, (_audit_id, kind) in PAGESPEED_INSIGHT_OPPORTUNITIES.items():
        count = affected[label]
        row = {
            "Opportunity": label,
            "Number of URLs Affected": count,
            "Total Size Bytes": int(size[label]),
            "Total Savings ms": int(milliseconds[label]),
            "Total Savings Size Bytes": int(savings[label]),
            "Average Savings ms": int(milliseconds[label] / count) if count else 0,
            "Average Savings Size Bytes": int(savings[label] / count) if count else 0,
        }
        if kind in {"unverified", "preconnect"} and count:
            row = {key: value if key == "Opportunity" else None for key, value in row.items()}
        yield row


def _pagespeed_details_are_affected(details: dict[str, Any]) -> bool:
    savings_ms = _safe_float(details.get("overallSavingsMs"))
    if savings_ms is not None:
        return savings_ms > 0
    savings_bytes = _safe_float(details.get("overallSavingsBytes"))
    return bool((savings_bytes or 0) > 0)


def _iter_pagespeed_detail_rows_for_audit(
    tab_key: str, encoded_url: str, details: dict[str, Any]
) -> Iterator[dict[str, Any]]:
    items = details.get("items") or []
    if not isinstance(items, list):
        return

    if tab_key == "avoid_excessive_dom_size_report.csv":
        for item in items:
            if not isinstance(item, dict):
                continue
            row = {
                "URL": encoded_url,
                "Statistic": _safe_text(
                    item.get("statistic") or item.get("label") or item.get("name")
                ),
                "Selector": _pagespeed_item_selector(item),
                "Snippet": _pagespeed_item_snippet(item),
                "Value": _safe_int(item.get("value"))
                or _safe_int(item.get("numericValue"))
                or _safe_float(item.get("value"))
                or _safe_float(item.get("numericValue")),
            }
            if any(value not in {None, ""} for value in row.values()):
                yield row
        return

    if tab_key == "avoid_large_layout_shifts_report.csv":
        for item in items:
            if not isinstance(item, dict):
                continue
            row = {
                "Source Page": encoded_url,
                "Label": _pagespeed_item_label(item),
                "Snippet": _pagespeed_item_snippet(item),
                "CLS Contribution": _safe_float(
                    item.get("score")
                    or item.get("value")
                    or item.get("cumulativeLayoutShiftScore")
                ),
            }
            if any(value not in {None, ""} for value in row.values()):
                yield row
        return

    if tab_key == "avoid_serving_legacy_javascript_to_modern_browsers_report.csv":
        for item in items:
            if not isinstance(item, dict):
                continue
            row = {
                "Source Page": encoded_url,
                "URL": _safe_text(item.get("url")),
                "Size (Bytes)": _safe_int(item.get("totalBytes")),
                "Potential Savings (Bytes)": _safe_int(
                    item.get("wastedBytes") or item.get("overallSavingsBytes")
                ),
            }
            if any(value not in {None, ""} for value in row.values()):
                yield row
        return

    if tab_key == "reduce_javascript_execution_time_report.csv":
        for item in items:
            if not isinstance(item, dict):
                continue
            row = {
                "Source Page": encoded_url,
                "URL": _safe_text(item.get("url")),
                "Total CPU Time (ms)": _safe_float(
                    item.get("total") or item.get("totalMs")
                ),
                "Script Evaluation": _safe_float(
                    item.get("scripting") or item.get("scriptEvaluation")
                ),
                "Script Parse": _safe_float(
                    item.get("scriptParseCompile") or item.get("scriptParse")
                ),
            }
            if any(value not in {None, ""} for value in row.values()):
                yield row
        return

    if tab_key == "serve_static_assets_with_an_efficient_cache_policy_report.csv":
        for item in items:
            if not isinstance(item, dict):
                continue
            row = {
                "Source Page": encoded_url,
                "URL": _safe_text(item.get("url")),
                "Cache TTL (ms)": _safe_int(item.get("cacheLifetimeMs")),
                "Size (Bytes)": _safe_int(item.get("totalBytes")),
            }
            if any(value not in {None, ""} for value in row.values()):
                yield row
        return

    if tab_key == "illegible_font_size_report.csv":
        total_text = _safe_float(
            details.get("totalTextLength")
            or details.get("overallTextLength")
            or details.get("failingTextLength")
        )
        for item in items:
            if not isinstance(item, dict):
                continue
            text_length = _safe_float(item.get("textLength"))
            pct_value = None
            if total_text and text_length is not None:
                pct_value = round((text_length * 100.0) / total_text, 3)
            else:
                pct_value = _safe_float(item.get("percent")) or _safe_float(
                    item.get("coverage")
                )
            row = {
                "Source Page": encoded_url,
                "Font Size": _safe_float(item.get("fontSize") or item.get("fontSizePx")),
                "% of Page Text": pct_value,
                "Selector": _pagespeed_item_selector(item),
                "URL": _safe_text(item.get("url")) or encoded_url,
            }
            if any(value not in {None, ""} for value in row.values()):
                yield row
        return

    if tab_key == "image_elements_do_not_have_explicit_width_and_height_report.csv":
        for item in items:
            if not isinstance(item, dict):
                continue
            row = {
                "Source Page": encoded_url,
                "URL": _safe_text(item.get("url")),
                "Label": _pagespeed_item_label(item),
                "Snippet": _pagespeed_item_snippet(item),
            }
            if any(value not in {None, ""} for value in row.values()):
                yield row
        return

    if tab_key in {
        "defer_offscreen_images_report.csv",
        "use_video_formats_for_animated_content_report.csv",
    }:
        for item in items:
            if not isinstance(item, dict):
                continue
            row = {
                "Source Page": encoded_url,
                "Image URL": _safe_text(item.get("url")),
                "Size (Bytes)": _safe_int(item.get("totalBytes")),
                "Potential Savings (Bytes)": _safe_int(
                    item.get("wastedBytes") or item.get("overallSavingsBytes")
                ),
            }
            if any(value not in {None, ""} for value in row.values()):
                yield row


def _pagespeed_item_node(item: dict[str, Any]) -> dict[str, Any]:
    node = item.get("node")
    return node if isinstance(node, dict) else {}


def _pagespeed_item_selector(item: dict[str, Any]) -> Optional[str]:
    node = _pagespeed_item_node(item)
    return _safe_text(
        node.get("selector")
        or item.get("selector")
        or node.get("path")
        or item.get("path")
    )


def _pagespeed_item_snippet(item: dict[str, Any]) -> Optional[str]:
    node = _pagespeed_item_node(item)
    return _safe_text(node.get("snippet") or item.get("snippet"))


def _pagespeed_item_label(item: dict[str, Any]) -> Optional[str]:
    node = _pagespeed_item_node(item)
    return _safe_text(
        node.get("nodeLabel")
        or node.get("label")
        or item.get("nodeLabel")
        or item.get("label")
        or item.get("name")
    )


def _rich_results_feature_entries(
    json_blob: Any,
    rich_types: Any,
    valid_features: Iterable[str],
    *,
    rich_errors: Any = None,
    rich_warnings: Any = None,
) -> dict[str, dict[str, Any]]:
    valid_set = {str(feature) for feature in valid_features if feature}
    payload = _decode_gzip_json_blob(json_blob)
    inspection = payload.get("inspectionResult") or {}
    rich_result_root = inspection.get("richResultsResult") or payload.get("richResultsResult") or {}
    detected_items = rich_result_root.get("detectedItems") or []
    feature_map: dict[str, dict[str, Any]] = {}

    if isinstance(detected_items, list):
        for detected in detected_items:
            if not isinstance(detected, dict):
                continue
            feature = _coerce_rich_results_feature_label(
                detected.get("richResultType"), valid_set
            )
            if not feature:
                continue
            info = feature_map.setdefault(
                feature,
                {
                    "occurrences": 0,
                    "error_count": 0,
                    "warning_count": 0,
                    "error_messages": set(),
                    "warning_messages": set(),
                },
            )
            items = detected.get("items") or []
            if not isinstance(items, list) or not items:
                items = [{}]
            info["occurrences"] += max(len(items), 1)
            for item in items:
                if not isinstance(item, dict):
                    continue
                for issue in item.get("issues") or []:
                    if not isinstance(issue, dict):
                        continue
                    severity = (_safe_text(issue.get("severity")) or "").upper()
                    message = _safe_text(issue.get("issueMessage")) or _safe_text(
                        issue.get("message")
                    )
                    if severity == "ERROR":
                        info["error_count"] += 1
                        if message:
                            info["error_messages"].add(message)
                    elif severity == "WARNING":
                        info["warning_count"] += 1
                        if message:
                            info["warning_messages"].add(message)

    if feature_map:
        return feature_map

    fallback_features = [
        feature
        for feature in _parse_rich_result_features(rich_types)
        if feature in valid_set
    ]
    if not fallback_features:
        return {}
    return {
        feature: {
            "occurrences": 1,
            "error_count": 0,
            "warning_count": 0,
            "error_messages": set(),
            "warning_messages": set(),
        }
        for feature in fallback_features
    }


def _rich_results_issue_entries(json_blob: Any) -> list[dict[str, Optional[str]]]:
    payload = _decode_gzip_json_blob(json_blob)
    inspection = payload.get("inspectionResult") or {}
    rich_result_root = inspection.get("richResultsResult") or payload.get("richResultsResult") or {}
    detected_items = rich_result_root.get("detectedItems") or []
    if not isinstance(detected_items, list):
        return []

    issues: list[dict[str, Optional[str]]] = []
    for detected in detected_items:
        if not isinstance(detected, dict):
            continue
        feature = _safe_text(detected.get("richResultType"))
        items = detected.get("items") or []
        if not isinstance(items, list):
            continue
        for item in items:
            if not isinstance(item, dict):
                continue
            item_name = _safe_text(
                item.get("name") or item.get("itemName") or item.get("nodeName")
            )
            for issue in item.get("issues") or []:
                if not isinstance(issue, dict):
                    continue
                severity = _safe_text(issue.get("severity"))
                if severity:
                    severity = severity.upper()
                message = _safe_text(issue.get("issueMessage")) or _safe_text(
                    issue.get("message")
                )
                issue_type = _safe_text(issue.get("issueType") or issue.get("type"))
                issues.append(
                    {
                        "feature": feature,
                        "item_name": item_name or feature,
                        "severity": severity,
                        "message": message,
                        "issue_type": issue_type,
                    }
                )
    return issues


def _rich_results_first_issue(json_blob: Any) -> dict[str, Optional[str]]:
    entries = _rich_results_issue_entries(json_blob)
    if entries:
        first = entries[0]
        return {
            "feature": first.get("feature"),
            "severity": _safe_text(first.get("severity")).title()
            if first.get("severity")
            else None,
            "item_name": first.get("item_name"),
            "message": first.get("message"),
            "issue_type": first.get("issue_type"),
        }
    payload = _decode_gzip_json_blob(json_blob)
    inspection = payload.get("inspectionResult") or {}
    rich_result_root = inspection.get("richResultsResult") or payload.get("richResultsResult") or {}
    detected_items = rich_result_root.get("detectedItems") or []
    if not isinstance(detected_items, list):
        return {}
    for detected in detected_items:
        if not isinstance(detected, dict):
            continue
        feature = _safe_text(detected.get("richResultType"))
        if feature:
            return {"feature": feature, "item_name": feature}
    return {}


def _first_rich_result_feature(value: Any) -> Optional[str]:
    features = _parse_rich_result_features(value)
    return features[0] if features else None


def _coerce_rich_results_feature_label(
    raw_value: Any, valid_features: Iterable[str]
) -> Optional[str]:
    valid_list = [str(feature) for feature in valid_features if feature]
    valid_map = {_normalize_rich_results_feature_key(feature): feature for feature in valid_list}
    candidates = _parse_rich_result_features(raw_value)
    aliases = {
        "google merchant listings": "Google Product Merchant Listings",
        "google merchant listing": "Google Product Merchant Listings",
        "google product": "Google Product Snippet",
        "google product snippets": "Google Product Snippet",
        "google profile": "Google Profile Page",
        "google subscription and paywalled content": "Google Subscription and Paywalled Content",
    }
    for candidate in candidates:
        alias = aliases.get(candidate.lower(), candidate)
        if alias in valid_list:
            return alias
        normalized = _normalize_rich_results_feature_key(alias)
        if normalized in valid_map:
            return valid_map[normalized]
    return None


def _normalize_rich_results_feature_key(value: Any) -> str:
    text = str(value or "").strip().lower()
    text = text.replace("&", " and ")
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return " ".join(text.split())


def _derived_extract_columns(entry: dict[str, Any]) -> list[str]:
    extract = entry.get("derived_extract") or {}
    columns = list(extract.get("columns") or [])
    primary = entry.get("db_column")
    if primary:
        columns.insert(0, str(primary))
    deduped: list[str] = []
    seen: set[str] = set()
    for column in columns:
        text = str(column or "").strip()
        if text and text not in seen:
            deduped.append(text)
            seen.add(text)
    return deduped


def _derived_extract_expressions(entry: dict[str, Any]) -> dict[str, str]:
    """Return ``{alias: sql}`` extra SELECT items a derived extract needs.

    Unlike ``columns`` (plain column names on the entry's own table), these are
    arbitrary SQL expressions, typically a correlated subquery against another
    table. They are validated with the same guards as ``db_expression`` before
    being added to the SELECT list, and land in the extract's ``values`` dict
    under their alias.
    """
    extract = entry.get("derived_extract") or {}
    raw = extract.get("expressions") or {}
    if not isinstance(raw, dict):
        return {}
    out: dict[str, str] = {}
    for alias, expression in raw.items():
        alias_text = str(alias or "").strip()
        expr_text = str(expression or "").strip()
        if alias_text and expr_text:
            out[alias_text] = expr_text
    return out


def _multi_row_extract_columns(entry: dict[str, Any]) -> list[str]:
    extract = entry.get("multi_row_extract") or {}
    columns = list(extract.get("columns") or [])
    primary = entry.get("db_column")
    if primary:
        columns.insert(0, str(primary))
    deduped: list[str] = []
    seen: set[str] = set()
    for column in columns:
        text = str(column or "").strip()
        if text and text not in seen:
            deduped.append(text)
            seen.add(text)
    return deduped


def _extract_derived_value(extract: dict[str, Any], values: dict[str, Any]) -> Any:
    kind = str(extract.get("type") or "").strip().lower()
    if kind == "pixel_width":
        profile = str(extract.get("profile") or "title").strip().lower() or "title"
        columns = list(extract.get("columns") or [])
        if not columns:
            primary = extract.get("column") or "TITLE_1"
            columns = [str(primary)]
        text_value = None
        for column in columns:
            candidate = values.get(str(column))
            if candidate not in {None, ""}:
                text_value = candidate
                break
        return _estimate_pixel_width(text_value, profile)
    if kind == "meta_description_pixel_width":
        return _estimate_pixel_width(_extract_meta_description(values), "description")
    if kind == "carbon_rating":
        for column in extract.get("columns") or ["CO2"]:
            value = _safe_float(values.get(str(column)))
            if value is not None:
                return _carbon_rating(value)
        return None
    if kind == "folder_depth":
        address = _safe_text(values.get("ENCODED_URL"))
        if not address:
            return None
        path = urlparse(address).path.lstrip("/")
        return path.count("/") if path else 0
    if kind == "redirect_url":
        address = _safe_text(values.get("ENCODED_URL"))

        def _resolve(target: Any) -> Optional[str]:
            """Absolutise a redirect target, treating blank as "no target".

            The blank guard is load-bearing: ``urljoin(address, "")`` returns
            ``address`` verbatim, so a missing Location silently rendered every
            3xx row as a self-redirect (source == destination).
            """
            text = _safe_text(target)
            if not text:
                return None
            resolved = urljoin(address or "", text)
            return resolved or None

        num_meta = _safe_int(values.get("NUM_METAREFRESH"))
        meta_url = _safe_text(values.get("META_FULL_URL_1")) or _safe_text(
            values.get("META_FULL_URL_2")
        )
        if num_meta and meta_url:
            resolved = _resolve(meta_url)
            if resolved:
                return resolved

        code = _safe_int(values.get("RESPONSE_CODE"))
        is_redirect = code is not None and 300 <= code < 400
        headers_blob = values.get("HTTP_RESPONSE_HEADER_COLLECTION")
        if is_redirect and headers_blob is not None:
            headers = _headers_from_blob(headers_blob)
            locations = headers.get("location", [])
            if locations:
                resolved = _resolve(locations[0])
                if resolved:
                    return resolved

        # Response headers are only persisted when the crawl enabled SF's
        # "Store HTTP Headers" (off by default), so on most crawls the block
        # above finds nothing. The redirect edge itself is always recorded in
        # APP.LINKS under LINK_TYPE 15; the mapping surfaces it through the
        # derived extract's ``expressions`` so it can be used as the fallback.
        if is_redirect:
            return _resolve(values.get(_REDIRECT_TARGET_ALIAS))
        return None
    if kind == "ajax_url_variant":
        address = _safe_text(values.get("ENCODED_URL"))
        if not address:
            return None
        variant = str(extract.get("variant") or "").strip().lower() or "pretty"
        parsed = urlparse(address)
        raw_query = parsed.query or ""
        raw_items = raw_query.split("&") if raw_query else []
        escaped_raw = None
        kept_raw_items: list[str] = []
        for item in raw_items:
            if item.startswith("_escaped_fragment_=") and escaped_raw is None:
                escaped_raw = item.split("=", 1)[1]
            else:
                kept_raw_items.append(item)
        query_items = parse_qsl(parsed.query, keep_blank_values=True)
        kept_items: list[tuple[str, str]] = []
        for key, value in query_items:
            if key != "_escaped_fragment_":
                kept_items.append((key, value))

        if escaped_raw is not None:
            if variant == "ugly":
                return address
            fragment = f"!{escaped_raw}"
            return urlunparse(
                parsed._replace(query="&".join(kept_raw_items), fragment=fragment)
            )

        fragment = parsed.fragment or ""
        if fragment.startswith("!"):
            if variant == "pretty":
                return address
            ugly_items = list(query_items)
            ugly_items.append(("_escaped_fragment_", fragment[1:]))
            return urlunparse(
                parsed._replace(query=urlencode(ugly_items, doseq=True), fragment="")
            )

        return address
    if kind == "html_link_element":
        address = _safe_text(values.get("ENCODED_URL"))
        html = _clob_text(values.get("ORIGINAL_CONTENT"))
        href = _html_link_href(
            html,
            str(extract.get("rel") or ""),
            media_pattern=_safe_text(extract.get("media_pattern")),
        )
        if not href:
            return None
        return urljoin(address or "", href)
    if kind == "mobile_alternate_link":
        address = _safe_text(values.get("ENCODED_URL"))
        html = _clob_text(values.get("ORIGINAL_CONTENT"))
        href = _html_mobile_alternate_href(html)
        if not href:
            return None
        return urljoin(address or "", href)
    return None


def _extract_multi_row_value(
    conn: Any,
    extract: dict[str, Any],
    values: dict[str, Any],
    cache: dict[tuple[str, str], dict[int, list[Any]]],
    unique_url_cache: dict[Any, str | None],
) -> Any:
    kind = str(extract.get("type") or "").strip().lower()
    if kind not in {"custom_extraction_match", "custom_javascript_match"}:
        return None

    encoded_url = _resolve_multi_row_encoded_url(conn, extract, values, unique_url_cache)
    if not encoded_url:
        return None

    table = "APP.CUSTOM_EXTRACTION" if kind == "custom_extraction_match" else "APP.CUSTOM_JAVASCRIPT"
    cache_key = (table, encoded_url)
    grouped = cache.get(cache_key)
    if grouped is None:
        cursor = conn.cursor()
        cursor.execute(
            f"SELECT EXTRACTOR_IDX, CAST(MATCHED AS LONG VARCHAR) AS MATCHED "
            f"FROM {table} WHERE ENCODED_URL = ?",
            [encoded_url],
        )
        grouped = {}
        for extractor_idx, matched in _iter_cursor_rows(cursor):
            idx = _safe_int(extractor_idx)
            if idx is None:
                continue
            grouped.setdefault(idx, []).append(matched)
        cache[cache_key] = grouped

    extractor_idx = _safe_int(extract.get("extractor_idx"))
    match_index = _safe_int(extract.get("match_index"))
    if extractor_idx is None or match_index is None or match_index < 1:
        return None
    matches = grouped.get(extractor_idx) or []
    zero_index = match_index - 1
    if zero_index >= len(matches):
        return None
    return matches[zero_index]


def _estimate_pixel_width(value: Any, profile: str) -> int | None:
    text = _safe_text(value)
    if not text:
        return 0 if value == "" else None
    profile_spec = _SERP_PIXEL_PROFILES.get(profile) or _SERP_PIXEL_PROFILES["title"]
    measured = _measure_text_pixels_tk(
        text,
        family=str(profile_spec["family"]),
        size=int(profile_spec["size"]),
        weight=str(profile_spec["weight"]),
    )
    if measured is None:
        measured = len(text) * float(profile_spec["fallback_avg"])
    scaled = measured * float(profile_spec["scale"])
    return max(int(round(scaled)), 0)


def _measure_text_pixels_tk(text: str, *, family: str, size: int, weight: str) -> int | None:
    global _TK_ROOT
    if not text:
        return 0
    try:
        import threading

        if threading.current_thread() is not threading.main_thread():
            return None
    except Exception:
        return None
    try:
        import tkinter as tk
        import tkinter.font as tkfont
    except Exception:
        return None
    try:
        if _TK_ROOT is None:
            root = tk.Tk()
            root.withdraw()
            try:
                import ctypes
                import ctypes.util
                import platform

                if platform.system() == "Darwin":
                    objc = ctypes.cdll.LoadLibrary(
                        ctypes.util.find_library("objc") or "libobjc.A.dylib"
                    )
                    objc.objc_getClass.restype = ctypes.c_void_p
                    objc.objc_getClass.argtypes = [ctypes.c_char_p]
                    objc.sel_registerName.restype = ctypes.c_void_p
                    objc.sel_registerName.argtypes = [ctypes.c_char_p]
                    shared_fn = ctypes.CFUNCTYPE(
                        ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p
                    )
                    policy_fn = ctypes.CFUNCTYPE(
                        ctypes.c_bool, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_long
                    )
                    msg_send = ctypes.cast(objc.objc_msgSend, ctypes.c_void_p).value
                    ns_app_cls = objc.objc_getClass(b"NSApplication")
                    ns_app = shared_fn(msg_send)(
                        ns_app_cls, objc.sel_registerName(b"sharedApplication")
                    )
                    policy_fn(msg_send)(
                        ns_app,
                        objc.sel_registerName(b"setActivationPolicy:"),
                        ctypes.c_long(1),
                    )
            except Exception:
                pass
            _TK_ROOT = root
        key = (family, size, weight)
        font = _TK_FONT_CACHE.get(key)
        if font is None:
            font = tkfont.Font(root=_TK_ROOT, family=family, size=size, weight=weight)
            _TK_FONT_CACHE[key] = font
        return int(font.measure(text))
    except Exception:
        return None


def _carbon_rating(value: float) -> str:
    for threshold, rating in _CARBON_RATING_THRESHOLDS_MG:
        if value <= threshold:
            return rating
    return "G"


def _extract_meta_description(values: dict[str, Any]) -> str | None:
    for prefix in ("", "_JS"):
        for index in range(1, 21):
            name = (_safe_text(values.get(f"META_NAME{prefix}_{index}")) or "").lower()
            if name != "description":
                continue
            content = _safe_text(values.get(f"META_CONTENT{prefix}_{index}"))
            if content:
                return content
    return None


def _resolve_multi_row_encoded_url(
    conn: Any,
    extract: dict[str, Any],
    values: dict[str, Any],
    unique_url_cache: dict[Any, str | None],
) -> str | None:
    source = str(extract.get("source") or "").strip().lower()
    if source in {"", "encoded_url"}:
        return _safe_text(values.get("ENCODED_URL")) or None
    if source == "dst_id":
        dst_id = values.get("DST_ID")
        if dst_id in unique_url_cache:
            return unique_url_cache[dst_id]
        cursor = conn.cursor()
        cursor.execute(
            "SELECT ENCODED_URL FROM APP.UNIQUE_URLS WHERE ID = ? FETCH FIRST 1 ROWS ONLY",
            [dst_id],
        )
        row = cursor.fetchone()
        encoded_url = _safe_text(row[0]) if row else None
        unique_url_cache[dst_id] = encoded_url
        return encoded_url
    return None


def _iter_cookie_rows(encoded_url: Any, cookie_blob: Any) -> Iterator[dict[str, Any]]:
    payload = _decode_gzip_json_blob(cookie_blob)
    cookies = payload.get("mCookies") or []
    if not isinstance(cookies, list):
        return
    address = _safe_text(encoded_url)
    for cookie in cookies:
        if not isinstance(cookie, dict):
            continue
        yield {
            "Address": address,
            "Cookie Name": _safe_text(cookie.get("mName")),
            "Cookie Value": _safe_text(cookie.get("mValue")),
            "Domain": _safe_text(cookie.get("mDomain")),
            "Path": _safe_text(cookie.get("mPath")),
            "Expiration Time": _cookie_expiration_text(cookie.get("mExpirationTime")),
            "Secure": _normalize_bool(cookie.get("mIsSecure")),
            "HttpOnly": _normalize_bool(cookie.get("mIsHttpOnly")),
        }


def _build_cookie_summary_rows(
    source_rows: Iterator[tuple[Any, ...]],
) -> list[dict[str, Any]]:
    aggregates: dict[tuple[Any, ...], dict[str, Any]] = {}
    for encoded_url, cookie_blob in source_rows:
        for row in _iter_cookie_rows(encoded_url, cookie_blob):
            key = (
                row.get("Cookie Name"),
                row.get("Domain"),
                row.get("Path"),
                row.get("Expiration Time"),
                row.get("Secure"),
                row.get("HttpOnly"),
            )
            current = aggregates.get(key)
            if current is None:
                current = {
                    "Cookie Name": row.get("Cookie Name"),
                    "Domain": row.get("Domain"),
                    "Path": row.get("Path"),
                    "Expiration Time": row.get("Expiration Time"),
                    "Secure": row.get("Secure"),
                    "HttpOnly": row.get("HttpOnly"),
                    "Occurrences": 0,
                    "Sample URL": row.get("Address"),
                }
                aggregates[key] = current
            current["Occurrences"] = int(current.get("Occurrences") or 0) + 1
    return list(aggregates.values())


def _cookie_expiration_text(value: Any) -> Optional[str]:
    seconds = _safe_int(value)
    if seconds is None:
        return None
    if seconds < 0:
        return "Session"
    if seconds == 0:
        return "0 Seconds"
    units = (
        ("Day", 24 * 60 * 60),
        ("Hour", 60 * 60),
        ("Minute", 60),
        ("Second", 1),
    )
    for label, size in units:
        count = seconds // size
        if count >= 1:
            suffix = "" if count == 1 else "s"
            return f"{count} {label}{suffix}"
    return "0 Seconds"


def _language_error_signature(error: dict[str, Any]) -> tuple[Any, ...]:
    suggestions = error.get("suggestions") or []
    if not isinstance(suggestions, list):
        suggestions = [suggestions]
    return (
        _safe_text(error.get("ruleId")),
        _safe_text(error.get("errorType")),
        _safe_text(error.get("error")),
        tuple(str(item) for item in suggestions if item not in {None, ""}),
        _safe_text(error.get("pageSection")),
    )


def _language_error_type(error: dict[str, Any]) -> Optional[str]:
    raw = str(error.get("errorType") or "").strip().upper()
    if raw in {"TYPO", "SPELLING", "MISSPELLING"}:
        return "Spelling"
    if not raw:
        return None
    return "Grammar"


def _language_page_section(value: Any) -> Optional[str]:
    raw = str(value or "").strip().upper()
    mapping = {
        "CONTENT": "Page Body",
        "TITLE": "Title",
        "META_DESCRIPTION": "Meta Description",
        "META_KEYWORDS": "Meta Keywords",
        "HEADINGS": "Headings",
    }
    if raw in mapping:
        return mapping[raw]
    if not raw:
        return None
    return raw.replace("_", " ").title()


def _build_language_error_summary_rows(
    rows: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    total_urls = len({row.get("URL") for row in rows if row.get("URL")})
    aggregates: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        key = (
            row.get("Error"),
            row.get("Error Type"),
            row.get("Error Detail"),
        )
        current = aggregates.get(key)
        if current is None:
            current = {
                "Error": row.get("Error"),
                "Error Type": row.get("Error Type"),
                "Error Count": 0,
                "URLs Affected": 0,
                "Coverage %": 0.0,
                "Error Detail": row.get("Error Detail"),
                "Sample URL": row.get("URL"),
            }
            current["_urls"] = set()
            aggregates[key] = current
        current["Error Count"] = int(current.get("Error Count") or 0) + int(
            row.get("Error Count") or 0
        )
        if row.get("URL"):
            current["_urls"].add(row["URL"])
    for current in aggregates.values():
        urls_affected = len(current.pop("_urls", set()))
        current["URLs Affected"] = urls_affected
        current["Coverage %"] = round(
            (urls_affected / total_urls) * 100, 2
        ) if total_urls else 0.0
    return list(aggregates.values())


def _parse_structured_data_blocks(blob: Any) -> list[dict[str, Any]]:
    blocks, _failures = _decode_structured_data_blob(blob)
    return blocks


_JAVA_STREAM_MAGIC = b"\xac\xed\x00\x05"
_JAVA_BASE_HANDLE = 0x7E0000
_GZIP_MAGIC = b"\x1f\x8b\x08"


class _JavaStreamError(ValueError):
    """The blob is not a Java serialisation stream this reader understands."""


def _java_block_segments(raw: bytes) -> list[tuple[Optional[str], bytes]]:
    """Split SF's serialised structured data into (format, payload) segments.

    Screaming Frog stores ``SERIALISED_STRUCTURED_DATA`` as a Java
    ``ObjectOutputStream``: one ``NTriplesDocumentFormat`` enum per document
    (JSONLD, MICRODATA, RDFA), each followed by block-data records that carry a
    length and the gzipped N-Triples. Java cuts block data into records of at
    most 1024 bytes and writes a record header (``0x77`` + 1-byte length or
    ``0x7A`` + 4-byte length) between them, INSIDE the gzip bytes. The payload
    returned here is the block data with those headers removed, so a gzip
    stream that crosses a record boundary decodes whole.

    Only the grammar SF writes is supported: block data, enums, class
    descriptors, strings, references and null. Anything else raises
    ``_JavaStreamError`` so the caller can report the blob as undecoded.
    """
    if not raw.startswith(_JAVA_STREAM_MAGIC):
        raise _JavaStreamError("no Java stream header")
    handles: list[Any] = []
    pos = 4
    size = len(raw)

    def need(count: int) -> None:
        if pos + count > size:
            raise _JavaStreamError("truncated stream")

    def read_u8() -> int:
        nonlocal pos
        need(1)
        value = raw[pos]
        pos += 1
        return value

    def read_u16() -> int:
        nonlocal pos
        need(2)
        value = int.from_bytes(raw[pos : pos + 2], "big")
        pos += 2
        return value

    def read_u32() -> int:
        nonlocal pos
        need(4)
        value = int.from_bytes(raw[pos : pos + 4], "big")
        pos += 4
        return value

    def read_utf() -> str:
        nonlocal pos
        length = read_u16()
        need(length)
        value = raw[pos : pos + length].decode("utf-8", errors="replace")
        pos += length
        return value

    def read_reference() -> Any:
        handle = read_u32() - _JAVA_BASE_HANDLE
        if handle < 0 or handle >= len(handles):
            raise _JavaStreamError("dangling reference")
        return handles[handle]

    def read_string_like() -> str:
        tag = read_u8()
        if tag == 0x74:  # TC_STRING
            value = read_utf()
            handles.append(value)
            return value
        if tag == 0x71:  # TC_REFERENCE
            value = read_reference()
            if not isinstance(value, str):
                raise _JavaStreamError("reference is not a string")
            return value
        raise _JavaStreamError(f"expected a string, found 0x{tag:02x}")

    def skip_annotation() -> None:
        nonlocal pos
        while True:
            tag = read_u8()
            if tag == 0x78:  # TC_ENDBLOCKDATA
                return
            if tag == 0x77:
                length = read_u8()
                need(length)
                pos += length
            elif tag == 0x7A:
                length = read_u32()
                need(length)
                pos += length
            else:
                raise _JavaStreamError("object inside a class annotation")

    def read_class_desc() -> Any:
        nonlocal pos
        tag = read_u8()
        if tag == 0x70:  # TC_NULL
            return None
        if tag == 0x71:
            return read_reference()
        if tag != 0x72:  # TC_CLASSDESC
            raise _JavaStreamError(f"expected a class descriptor, found 0x{tag:02x}")
        name = read_utf()
        need(8)
        pos += 8  # serialVersionUID
        descriptor = {"class": name}
        handles.append(descriptor)
        read_u8()  # flags
        for _ in range(read_u16()):
            type_code = chr(read_u8())
            read_utf()
            if type_code in "L[":
                read_string_like()
        skip_annotation()
        read_class_desc()  # superclass
        return descriptor

    segments: list[tuple[Optional[str], bytes]] = []
    current_format: Optional[str] = None
    payload = bytearray()
    while pos < size:
        tag = read_u8()
        if tag == 0x77:  # TC_BLOCKDATA
            length = read_u8()
            need(length)
            payload += raw[pos : pos + length]
            pos += length
        elif tag == 0x7A:  # TC_BLOCKDATALONG
            length = read_u32()
            need(length)
            payload += raw[pos : pos + length]
            pos += length
        elif tag == 0x7E:  # TC_ENUM
            if payload:
                segments.append((current_format, bytes(payload)))
                payload = bytearray()
            read_class_desc()
            handles.append(None)  # the enum constant itself
            enum_handle = len(handles) - 1
            current_format = read_string_like().upper()
            handles[enum_handle] = current_format
        elif tag == 0x71:  # a repeated enum constant, written as a reference
            if payload:
                segments.append((current_format, bytes(payload)))
                payload = bytearray()
            value = read_reference()
            if not isinstance(value, str):
                raise _JavaStreamError("reference is not an enum constant")
            current_format = value
        elif tag == 0x70:  # TC_NULL
            continue
        else:
            raise _JavaStreamError(f"unsupported stream token 0x{tag:02x}")
    if payload:
        segments.append((current_format, bytes(payload)))
    return segments


def _gunzip_streams(data: bytes) -> tuple[list[tuple[int, str]], int]:
    """Decode every complete gzip stream in ``data``.

    Returns ``(streams, failures)``: each stream as ``(offset, text)``, and the
    count of gzip headers whose stream did not decode to its end. A stream only
    counts when zlib reports end-of-stream, so a cut-off stream is a failure
    rather than a silently truncated document.
    """
    streams: list[tuple[int, str]] = []
    failures = 0
    index = data.find(_GZIP_MAGIC)
    while index >= 0:
        inflater = zlib.decompressobj(16 + zlib.MAX_WBITS)
        try:
            text_bytes = inflater.decompress(data[index:])
        except zlib.error:
            failures += 1
            index = data.find(_GZIP_MAGIC, index + 1)
            continue
        if not inflater.eof:
            failures += 1
            index = data.find(_GZIP_MAGIC, index + 1)
            continue
        if text_bytes:
            streams.append((index, text_bytes.decode("utf-8", errors="replace")))
        consumed = len(data) - index - len(inflater.unused_data)
        index = data.find(_GZIP_MAGIC, index + max(consumed, 1))
    return streams, failures


def _decode_structured_data_blob(blob: Any) -> tuple[list[dict[str, Any]], int]:
    """Decode SF's structured-data blob into blocks, and count what failed.

    Returns ``(blocks, failures)``. ``failures`` counts gzip streams that did
    not decode, plus one when the blob is a Java stream this reader cannot
    walk. A caller must surface a non-zero count: a blob that decodes to
    nothing is NOT a page without structured data.
    """
    raw = _blob_bytes(blob)
    if not raw:
        return [], 0
    blocks: list[dict[str, Any]] = []
    seen: set[tuple[Any, ...]] = set()
    failures = 0

    def add(format_key: Optional[str], text: str) -> None:
        signature = (format_key, text[:256])
        if signature in seen:
            return
        seen.add(signature)
        blocks.append({"format": format_key, "text": text})

    if raw.startswith(_JAVA_STREAM_MAGIC):
        try:
            segments = _java_block_segments(raw)
        except _JavaStreamError as exc:
            logger.debug("Unreadable structured-data stream: %s", exc)
            return [], 1
        for format_key, payload in segments:
            streams, segment_failures = _gunzip_streams(payload)
            failures += segment_failures
            for _offset, text in streams:
                add(format_key, text)
        return blocks, failures

    # Not a Java stream: gzip data with the format token written before it.
    streams, failures = _gunzip_streams(raw)
    for offset, text in streams:
        add(_structured_data_format_from_context(raw, offset), text)
    return blocks, failures


def _structured_data_format_from_context(raw: bytes, index: int) -> Optional[str]:
    start = max(0, index - 96)
    context = raw[start:index].upper()
    for token in (b"JSONLD", b"MICRODATA", b"RDFA"):
        if token in context:
            return token.decode("ascii")
    return None


def _structured_data_format_label(value: Any) -> Optional[str]:
    raw = str(value or "").strip().upper()
    if raw == "JSONLD":
        return "JSON-LD"
    if raw == "MICRODATA":
        return "Microdata"
    if raw == "RDFA":
        return "RDFa"
    return _safe_text(value)


def _extract_structured_data_types(text: Any) -> list[str]:
    if not text:
        return []
    matches = re.findall(
        r"<http://www\.w3\.org/1999/02/22-rdf-syntax-ns#type>\s+<https?://schema\.org/([^>]+)>",
        str(text),
    )
    return [match.rsplit("/", 1)[-1] for match in matches if match]


def _ordered_unique(values: Sequence[str]) -> list[str]:
    output: list[str] = []
    seen: set[str] = set()
    for value in values:
        if value in seen:
            continue
        output.append(value)
        seen.add(value)
    return output


def _parse_rich_result_features(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        raw_values = list(value)
    else:
        text = str(value).strip()
        if not text:
            return []
        if text.startswith("[") and text.endswith("]"):
            try:
                decoded = json.loads(text)
                if isinstance(decoded, list):
                    raw_values = decoded
                else:
                    raw_values = [decoded]
            except Exception:
                raw_values = re.split(r"[,\n;|]+", text)
        else:
            raw_values = re.split(r"[,\n;|]+", text)
    features: list[str] = []
    for raw in raw_values:
        token = _safe_text(raw)
        if not token:
            continue
        if not token.lower().startswith("google "):
            token = f"Google {token}"
        if token not in features:
            features.append(token)
    return features


def _derive_rich_result_features(types: Sequence[str]) -> list[str]:
    mapping = {
        "FAQPage": "Google FAQ",
        "BreadcrumbList": "Google Breadcrumb",
        "Review": "Google Review Snippet",
        "AggregateRating": "Google Review Snippet",
        "SoftwareApplication": "Google Software App",
        "SportsEvent": "Google Event",
        "Event": "Google Event",
        "Person": "Google Profile Page",
        "ProfilePage": "Google Profile Page",
        "Recipe": "Google Recipe",
        "VideoObject": "Google Video",
        "JobPosting": "Google Job Posting",
        "HowTo": "Google How-To",
        "QAPage": "Google Q&A",
        "Product": "Google Product",
        "NewsArticle": "Google Article",
        "Article": "Google Article",
    }
    features: list[str] = []
    for item in types:
        feature = mapping.get(str(item))
        if feature and feature not in features:
            features.append(feature)
    return features


def _iter_structured_data_triples(text: str) -> Iterator[tuple[str, str, str]]:
    for line in str(text).splitlines():
        cleaned = line.strip()
        if not cleaned or not cleaned.endswith("."):
            continue
        match = re.match(r"^(\S+)\s+<([^>]+)>\s+(.+?)\s+\.$", cleaned)
        if not match:
            continue
        yield match.group(1), match.group(2), match.group(3)


def _normalize_structured_object(value: str) -> str:
    cleaned = value.strip()
    if cleaned.startswith("<") and cleaned.endswith(">"):
        cleaned = cleaned[1:-1]
    if cleaned.startswith("\"") and cleaned.endswith("\""):
        cleaned = cleaned[1:-1]
    return cleaned


def _safe_int(value: Any) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(float(text))
    except ValueError:
        return None


def _safe_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, bool):
        return float(int(value))
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


_LINKS_BASE_SELECT = (
    "SELECT s.ENCODED_URL AS SOURCE, "
    "d.ENCODED_URL AS DESTINATION, "
    "l.LINK_TEXT, l.ALT_TEXT, l.HREF_LANG, l.NOFOLLOW, l.UGC, l.SPONSORED, "
    "l.TARGET, l.NOOPENER, l.NOREFERRER, "
    "l.PATH_TYPE, l.ELEMENT_PATH, l.ELEMENT_POSITION, "
    "l.LINK_TYPE, l.SCOPE, l.ORIGIN, "
    "u.RESPONSE_CODE AS DEST_STATUS_CODE, u.RESPONSE_MSG AS DEST_STATUS "
    "FROM APP.LINKS l "
    "JOIN APP.UNIQUE_URLS s ON l.SRC_ID = s.ID "
    "JOIN APP.UNIQUE_URLS d ON l.DST_ID = d.ID "
    "LEFT JOIN APP.URLS u ON u.ENCODED_URL = d.ENCODED_URL"
)


def _link_row_to_dict(row: tuple[Any, ...]) -> dict[str, Any]:
    (
        source,
        destination,
        link_text,
        alt_text,
        hreflang,
        nofollow,
        ugc,
        sponsored,
        target,
        noopener,
        noreferrer,
        path_type,
        element_path,
        element_position,
        link_type,
        scope,
        origin,
        dest_status_code,
        dest_status,
    ) = row

    nofollow_bool = _normalize_bool(nofollow)
    ugc_bool = _normalize_bool(ugc)
    sponsored_bool = _normalize_bool(sponsored)
    noopener_bool = _normalize_bool(noopener)
    noreferrer_bool = _normalize_bool(noreferrer)
    follow = None if nofollow_bool is None else not nofollow_bool
    rel = _build_rel(nofollow_bool, ugc_bool, sponsored_bool, noopener_bool, noreferrer_bool)
    link_type_name = _link_type_name(link_type)
    if link_type_name is None and link_type is not None:
        link_type_name = str(link_type)

    return {
        "Type": link_type_name,
        "Source": _safe_text(source),
        "Destination": _safe_text(destination),
        "Alt Text": _safe_text(alt_text),
        "Anchor": _safe_text(link_text),
        "Status Code": dest_status_code,
        "Status": _safe_text(dest_status),
        "Follow": follow,
        "Target": _safe_text(target),
        "Rel": rel,
        "Path Type": path_type,
        "Link Path": _safe_text(element_path),
        "Link Position": element_position,
        "hreflang": _safe_text(hreflang),
        "Link Type": link_type,
        "Scope": scope,
        "Origin": origin,
        "NoFollow": nofollow_bool,
        "UGC": ugc_bool,
        "Sponsored": sponsored_bool,
        "Noopener": noopener_bool,
        "Noreferrer": noreferrer_bool,
    }


def _safe_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    return text if text else None


def _normalize_bool(value: Any) -> Optional[bool]:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y"}:
        return True
    if text in {"0", "false", "no", "n", ""}:
        return False
    return None


def _build_rel(
    nofollow: Optional[bool],
    ugc: Optional[bool],
    sponsored: Optional[bool],
    noopener: Optional[bool],
    noreferrer: Optional[bool],
) -> str:
    tokens: list[str] = []
    if nofollow:
        tokens.append("nofollow")
    if ugc:
        tokens.append("ugc")
    if sponsored:
        tokens.append("sponsored")
    if noopener:
        tokens.append("noopener")
    if noreferrer:
        tokens.append("noreferrer")
    return " ".join(tokens)


def _link_type_name(value: Any) -> Optional[str]:
    try:
        code = int(value)
    except (TypeError, ValueError):
        return None
    return _LINK_TYPE_NAMES.get(code)


_LINK_TYPE_NAMES = {
    1: "Hyperlink",
    6: "Canonical",
    8: "Rel Prev",
    10: "Rel Next",
    12: "Hreflang (HTTP)",
    13: "Hreflang",
}
