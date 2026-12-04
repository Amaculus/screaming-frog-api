"""PageSpeed report tabs on crawls with Lighthouse "insight" audits."""
from __future__ import annotations

import gzip
import json
import sqlite3

import pytest

from screamingfrog import Crawl
from screamingfrog.backends.derby_backend import PAGESPEED_INSIGHT_OPPORTUNITIES
from screamingfrog.exceptions import PageSpeedAuditMissingError
from test_native_sqlite import isolate_snapshot_cache, native_project  # noqa: F401

PAGE = "https://example.test/"
OTHER = "https://example.test/new"


def _audits(affected: bool) -> dict:
    audits = {audit_id: {"score": 1, "details": {"items": []}}
              for audit_id, _kind in PAGESPEED_INSIGHT_OPPORTUNITIES.values()}
    if not affected:
        return audits
    node = {"type": "node", "nodeLabel": "Card", "selector": "div.card", "snippet": "<div>"}
    audits["cache-insight"] = {"score": 0, "details": {
        "debugData": {"wastedBytes": 90.9},
        "items": [{"url": PAGE + "a.js", "cacheLifetimeMs": 1000, "totalBytes": 200,
                   "wastedBytes": 90.9}],
    }}
    audits["forced-reflow-insight"] = {"score": 0, "details": {"items": [
        {"items": [{"reflowTime": 10.4}, {"reflowTime": 10.4}]}]}}
    audits["dom-size-insight"] = {"score": 1, "scoreDisplayMode": "informative", "details": {
        "items": [{"statistic": "Total elements", "value": {"value": 900.0}, "node": node}]}}
    audits["cls-culprits-insight"] = {"score": 1, "scoreDisplayMode": "informative", "details": {
        "items": [
            {"items": [{"node": {"type": "text"}, "score": 0.1}, {"node": node, "score": 0.1}]},
            {"items": [{"node": node, "score": 0.01}]},
        ]}}
    audits["legacy-javascript-insight"] = {"score": 0.5, "details": {
        "items": [{"url": PAGE + "old.js", "wastedBytes": 30.0}]}}
    return audits


@pytest.fixture
def psi_project(native_project):
    conn = sqlite3.connect(native_project / "results_test/sql")
    columns = [row[1] for row in conn.execute("PRAGMA table_info(page_speed_api)")]
    if not columns:
        conn.execute("CREATE TABLE page_speed_api (encoded_url TEXT, json_response BLOB)")
    for url, affected in ((PAGE, True), (OTHER, False)):
        payload = {"lighthouseResult": {"audits": _audits(affected)}}
        conn.execute(
            "INSERT INTO page_speed_api (encoded_url, json_response) VALUES (?, ?)",
            (url, gzip.compress(json.dumps(payload).encode())),
        )
    conn.commit()
    conn.close()
    return native_project


def _load(project):
    return Crawl.load(str(project), dbseospider_backend="sqlite", csv_fallback=False)


def test_report_tabs_read_the_insight_audits(psi_project) -> None:
    with _load(psi_project) as crawl:
        assert list(crawl.tab("avoid_excessive_dom_size_report")) == [
            {"URL": PAGE, "Statistic": "Total elements", "Selector": "div.card",
             "Snippet": "<div>", "Value": 900}
        ]
        assert [(r["Label"], r["CLS Contribution"]) for r in
                crawl.tab("avoid_large_layout_shifts_report")] == [("Card", 0.1)]
        assert [r["Potential Savings (Bytes)"] for r in crawl.tab(
            "avoid_serving_legacy_javascript_to_modern_browsers_report")] == [30]
        assert [(r["Cache TTL (ms)"], r["Size (Bytes)"]) for r in crawl.tab(
            "serve_static_assets_with_an_efficient_cache_policy_report")] == [(1000, 200)]


def test_opportunities_summary_uses_the_spider_labels(psi_project) -> None:
    with _load(psi_project) as crawl:
        rows = {r["Opportunity"]: r for r in crawl.tab("pagespeed_opportunities_summary")}
    assert list(rows) == list(PAGESPEED_INSIGHT_OPPORTUNITIES)
    cache = rows["Use Efficient Cache Lifetimes"]
    assert (cache["Number of URLs Affected"], cache["Total Size Bytes"],
            cache["Total Savings Size Bytes"]) == (1, 200, 90)
    assert rows["Forced Reflow"]["Total Savings ms"] == 20
    assert rows["Legacy JavaScript"]["Total Size Bytes"] == 0
    assert rows["Font Display"]["Number of URLs Affected"] == 0


def test_an_audit_with_no_successor_still_raises(psi_project) -> None:
    with _load(psi_project) as crawl:
        with pytest.raises(PageSpeedAuditMissingError):
            list(crawl.tab("defer_offscreen_images_report"))
