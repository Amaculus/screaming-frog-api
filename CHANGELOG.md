# Changelog

## Unreleased
- Fixed slow DuckDB materialization without pyarrow. Batches fell back to `executemany`, which writes row by row; on a server disk a crawl of a few thousand pages did not finish within ten minutes. With pandas installed, batches are now inserted as frames (about 10x faster on a 2,700 URL crawl, identical contents).
- Fixed the `Type-N` columns of the structured data tabs, which held one entry per occurrence of a type. A page with repeated types filled all 17 columns with duplicates and lost the rest (one real page: 8 of its 15 types listed). The columns now hold each type once, sorted, as in the Spider's export.
- Fixed three `Hreflang` GUI filters against SEO Spider 25.2 exports, on Derby and SQLite. `Non-200 hreflang URLs` raised an SQL error on every crawl. `Missing Return Links` returned the rows of the link report, which carry no `Address`, from a crawl analysis table that did not match the GUI. `Multiple Entries` listed every page with two or more annotations; it now lists pages that give one code more than once (case-insensitive, HTML and HTTP header). All three list pages, also on the DuckDB path and for the underscore spellings; the `hreflang_multiple_entries` tab applies the same condition. `Missing Return Links` and `Multiple Entries` no longer depend on crawl analysis.
- Kept link order on SQLite crawls. The analysis indexes of the snapshot cache ended in a URL id, so queries that take the first or second link of a page (hreflang slots) could return a different one than the same query on the original file. The indexes now hold their key columns only (snapshot cache version 2). The `ORDER BY l.DST_ID` that the hreflang slot expressions briefly carried is removed: it sorted by URL id, not by document order.
- Fixed native SQLite crawls being readable only from the thread that first opened them. A consumer that serialised reads behind its own lock and ran them from a worker pool got `sqlite3.ProgrammingError` on every tab, filter and raw read. The read-only connection no longer enforces thread affinity, and the first-use DuckDB materialization of a deferred backend is guarded by a lock.
- Fixed the SQLite dialect translation for `TRIM(BOTH|LEADING|TRAILING c FROM x)`, `OFFSET n ROWS FETCH NEXT m ROWS ONLY`, `FETCH FIRST ROW ONLY` and `CAST(x AS CHAR(n))`. The mapping uses the first two; they were hidden while the absent-column guard dropped those expressions, and become syntax errors once it no longer does (`Rel` of `all_inlinks` / `all_outlinks`, the second HTML hreflang slot).
- A snapshot cache location that cannot be written (read-only home, full disk, SQLite write error) now falls back to a temporary extraction instead of failing the load.
- Fixed the Derby absent-column guard dropping valid expressions. It reads bare identifiers as columns and skips a fixed set of SQL words; `LONG`, `BOTH`, `OFFSET`, `ROW`, `NEXT` and `BY` were not in that set, so every expression using them was treated as naming a missing column and returned NULL on every crawl. That emptied all 100 custom extraction columns (`CAST(... AS LONG VARCHAR)`), the `Rel` column of `all_inlinks` / `all_outlinks` (`TRIM(BOTH ...)`, which is where nofollow lives), `% of Total`, and the second hreflang slot (`ORDER BY ... OFFSET 1 ROW FETCH NEXT 1 ROW ONLY`). A new test runs every mapped expression's bare words against the SQL word list and checks the dropped columns survive the real SF 24.3 schema (`tests/fixtures/sf_24_3_derby_columns.json`, table and column names only).
- Fixed the mapped `Indexability` / `Indexability Status` expressions (732 entries) so every non-2xx response is `Non-Indexable`, with the status `Redirected` (3xx), `Client Error` (4xx), `Server Error` (5xx) or `No Response` (no status), as Screaming Frog itself reports them. The expression tested only robots.txt and noindex, so a 301 or a 404 read as `Indexable`, and any consumer that filtered on Indexable pages counted redirects and broken URLs as pages (on one real crawl: 227 redirects and 205 4xx URLs). Canonicalised pages are not yet covered. `DUCKDB_HELPER_SCHEMA_VERSION` is now 4, so cached helper relations rebuild.
- Fixed structured-data decoding for JSON-LD and Microdata whose gzip stream crosses a Java block-data record. SF stores `SERIALISED_STRUCTURED_DATA` as a Java `ObjectOutputStream`, which cuts block data into records of at most 1024 bytes and writes a record header inside the gzip bytes; the parser inflated the raw bytes, so any document over roughly 1 KB compressed failed and was dropped without a trace. A typical Yoast or RankMath `@graph` is larger than that: on one real crawl, 845 of 930 pages read as having no JSON-LD and the homepage reported `Total Types = 0` while it carried Organization, WebSite and BreadcrumbList. The blob is now walked as a Java stream (enums name each document's format, block records are joined before decoding), and a stream only counts when zlib reaches its end. `structured_data_all` and `structured_data_missing` carry a new `Decode Errors` column counting what could not be decoded, `structured_data_missing` no longer lists a page whose stored data failed to decode, and each tab read logs a warning with the number of affected URLs. `DUCKDB_EXPORT_SCHEMA_VERSION` is now 3, so cached structured-data tabs rebuild.
- Fixed `Hreflang` GUI filters listing external pages and non-HTML files. `Contains hreflang`, `Non-200 hreflang URLs`, `Missing Return Links`, `Multiple Entries`, `Missing Self Reference` and `Missing X-Default` now list internal HTML pages with a 2xx response, as the Spider does (on one crawl `Contains hreflang` returned 229 rows for the Spider's 35). `Contains hreflang`, `Missing Self Reference` and `Missing X-Default` also read HTTP header annotations. `Hreflang: Missing` and `Unlinked hreflang URLs` are unchanged: no export shows what the Spider lists. `DUCKDB_EXPORT_SCHEMA_VERSION` is now 4, so cached tabs rebuild.
- The hreflang tabs carry every annotation of a page: `HTML hreflang N`, `HTTP hreflang N` and `Sitemap hreflang N` (each with its `URL` column), as many as the page with most of them needs, in document order, as in the Spider's export. Before, two HTML, one HTTP and one sitemap slot were exposed; on one crawl pages carry up to 14. At least two HTML, one HTTP and one sitemap slot are always present, and `Indexability` / `Indexability Status` now follow the slots.
- `Indexability` / `Indexability Status` now follow the Spider for canonicalised pages (`Canonicalised`, `Canonicalised,noindex`), pages that meta refresh to another URL (`Redirected`) and the `none` robots directive (`noindex`); these read as `Indexable` before. The blocked status is spelled `Blocked by robots.txt`, as the Spider spells it. In `mapping.json` the two expressions are now placeholders filled from one definition (`filters/population.py`). `Directives: None` no longer matches `max-image-preview:none`. `Canonicals: Non-Indexable Canonical` uses the same definition of non-indexable (it missed redirected, missing and canonicalised targets) and no longer lists a page whose canonical is itself. `DUCKDB_HELPER_SCHEMA_VERSION` is now 5.
- Tabs list the URLs the Spider's tabs list. The `*_all` tabs of page titles, meta description, meta keywords, H1, H2, hreflang, links, pagination, JavaScript, structured data, accessibility and custom extraction hold internal HTML pages with a 2xx response; canonicals, content and custom search add PDFs; directives, AI and custom JavaScript hold internal URLs with a 2xx response; images holds 2xx images, internal and external; internal, security, URL and validation hold internal URLs; external holds external ones. Before, nearly every tab returned every URL of the crawl.
- GUI filters no longer list external pages and resources (on one crawl `H1: Missing` returned 353 rows for the Spider's 9). The on-page filters of page titles, meta description, meta keywords, H1 and H2, `Canonicals: Missing` and `Structured Data: Missing` skip non-indexable pages, and duplicate filters skip paginated pages, when the configuration stored with the crawl says so (the Spider's default). A value given twice on one page counts as duplicate for titles, headings and descriptions. `Structured Data: Missing` lists nothing when the crawl extracted no structured data. `Response Codes: No Response` leaves out URLs blocked by robots.txt. `Page Titles: Same as H1` ignores letter case. `Directives: Index` no longer matches `noimageindex`. The image alt and size filters keep redirected image URLs and drop other non-images.
- A tab named after a GUI filter (`h1_missing`, `directives_noindex`, `response_codes_client_error_(4xx)` and so on) returned every URL; the ones established against Spider exports now apply their filter. This also corrects `issue_counts()` and `report_counts()` entries built on them.
- On native SQLite crawls the DuckDB path lost the status code in its internal helper, so `.count()` of the internal response code tabs raised or returned 0.
- PageSpeed report tabs read the Lighthouse "insight" audits of SF 23 and later, which replaced the ids the mapping was pinned to. `avoid_excessive_dom_size_report`, `avoid_large_layout_shifts_report`, `avoid_serving_legacy_javascript_to_modern_browsers_report` and `serve_static_assets_with_an_efficient_cache_policy_report` raised `PageSpeedAuditMissingError`; their rows now match the Spider's reports. `pagespeed_opportunities_summary` raised too; for insight crawls it now has the Spider's twelve opportunities and labels (older crawls keep the old labels). Values of `Font Display`, `Preconnect Candidates` and `Duplicated JavaScript` are empty when a page is affected, because no export has shown one. The unsized-images, offscreen-images and animated-content reports have no successor audit and still raise.
- Sixty-one bulk link reports that returned every link now return the links the Spider's export of the same name holds: the response code and directive `*_inlinks` reports, the canonical ones, the image ones (`all_image_inlinks`, `images_missing_alt_attribute_inlinks`, `images_over_x_kb_inlinks`, `missing_size_attributes`, alt text over the limit), `all_anchor_text`, `http_urls_inlinks`, `https_urls_inlinks`, the four path type reports, `external_links`, `outlinks_to_localhost`, `unsafe_crossorigin_links`, `internal_nofollow_outlinks` and `internal_outlinks_with_no_anchor_text`. `all_inlinks` and `all_outlinks` are unchanged, and so is every report no export could confirm.
- HTTP header annotations count. `Canonicals` filters (`Contains Canonical` missed pages that give their canonical in the `Link` header), the `Occurrences` column and the canonical link reports read header canonicals; `HTTP Canonical`, `HTTP rel="next" 1` and `HTTP rel="prev" 1` now also come from crawls that stored no response headers. `Pagination` `Contains Pagination`, `First Page` and `Paginated 2+ Pages` read header `rel="next"` / `rel="prev"`, and `Paginated 2+ Pages` lists the pages that name a previous page instead of every paginated page.
- Character counts follow the Spider for characters outside the BMP (emoji count as two): on native SQLite crawls `LENGTH` now counts UTF-16 units, as Derby does, in the `Over` / `Below X Characters` filters and the length columns. The character filters of titles, meta descriptions, H1 and H2 also check the second value, not only the first.
- `issue_counts()`, `report_counts()`, `broken_links_report()`, `title_meta_audit()` and, on direct reads, `summary()` change with the tabs they read. On direct reads `broken_links_report()` now lists internal pages only, as the DuckDB path already did.
- `H1` / `H2` / `Page Titles: Duplicate` no longer list a page only because it gives a value twice when the crawl's duplicate table holds a row per occurrence, as SF 24.3 Derby crawls do (on one crawl `H1: Duplicate` returned 1255 rows for the Spider's 46).
- `title_meta_audit()` on the DuckDB path answers from the same `Missing` filters as a direct read, so it follows the population and indexability rules there too. Exports store its rows (new `title_meta_issues` helper), so a portable cache reopened without its source answers the same.
- `summary()`, `broken_inlinks_report()` and `nofollow_inlinks_report()` on the DuckDB path read the source's SQL columns in any letter case. Derby and SQLite report them in upper case: broken page, broken inlink, nofollow and orphan counts read 0, and every field of the inlink report rows was empty. `broken_links_report()` now reads the source there too, instead of falling back to the cached relations. The issue counts of `summary()` on that path still count only the tabs already in the cache.
- A damaged or unexpected stored crawl configuration (wrong JSON types, very deep nesting, a corrupt archive member) now gives the Spider's defaults instead of raising.
- A page whose `unavailable_after` date had passed when it was crawled is `Non-Indexable` with the status `Unavailable After`, and a page that redirects by an HTTP `Refresh` header is `Redirected`. ISO 8601, RFC 822 and RFC 850 dates are read.
- `Meta Keywords: Duplicate` ignores letter case, and `Page Titles: Same as H1` also compares the second H1.
- `response_codes_internal_no_response` applies the `Internal No Response` filter (it listed every URL). Its DuckDB count and bounded samples also answer on a portable cache reopened without its source, and leave out URLs blocked by robots.txt there too.
- `images_with_alt_text_over_x_characters` holds links to images with a 2xx response and to redirected image URLs only, and `outlinks_to_localhost` leaves out a page's link to itself.

## 0.3.0 (2026-12-01)
- Added native SEO Spider 25.1 SQLite crawl support across `.dbseospider` archives, raw SQLite files, project/results directories, DB IDs and CLI-converted `.seospider` sources.
- Added `Crawl.from_sqlite()` and `SQLiteBackend`, reusing the existing mapped analyses, filters, serialized-field decoders and lazy/eager DuckDB export paths without requiring Java for SQLite reads.
- Preserved older Derby archives and legacy CSV-shaped SQLite stores. Native sources are selected by contents rather than extension.
- Added read-only SQLite access, WAL-aware cache fingerprints, reusable indexed archive snapshots and SQL dialect adaptation for shared mappings.
- Added deferred SQLite reads for new DuckDB caches, native SQLite scanner exports with offline fallback, cached SQL translation and native text casts.
- Added WAL-safe, atomic SQLite archive packaging; relative snapshot-cache paths and failed deferred initialization are covered by regression tests.
- Avoided unused Derby report extraction and metadata materialization for projected queries.

- Fixed Derby select-list qualification when a GUI filter adds a join, so filters joining a table that also carries `ENCODED_URL` (`APP.DUPLICATES_TITLE`, `APP.DUPLICATES_META_DESCRIPTION`, `APP.HTML_VALIDATION_DATA`, `APP.URL_INSPECTION`) no longer raise `SQLSyntaxErrorException: Column name 'ENCODED_URL' is in more than one table in the FROM list`. Affects Page Titles / Meta Description `Duplicate` and `Outside <head>`, Canonicals `Outside <head>` / `Contains Fragment URL` / `Invalid Attribute In Annotation`, Hreflang `Outside <head>`, and the Structured Data Rich Result / Validation filters. `tab_count()` applies the same qualification to entry-derived `WHERE` columns, so `.count()` and `.collect()` agree for joined GUI filters.
- Fixed redirect destinations on crawls where response headers were not stored by resolving HTTP redirect targets from `APP.LINKS` `LINK_TYPE = 15`, preventing ordinary 3xx rows from being reported as self-redirects. Also fixed extract-backed internal projections so fields such as `Redirect URL`, `Folder Depth`, pixel widths, and custom extraction columns do not leak their raw input columns.
- Exposed `PageSpeedAuditMissingError` from the package root and from a new backend-free `screamingfrog.exceptions` module, so a consumer can catch a stale-audit-mapping failure without importing `screamingfrog.backends.derby_backend` (which pulls in the Derby/JPype stack) and without matching on `type(exc).__name__`. The class is unchanged and the existing import path still works.
- Extended the pinned PageSpeed audit-id mapping to the opportunities summary tab, which resolved fifteen audits through its own unpinned dict (`_pagespeed_opportunity_specs`): ten of those ids were outside `PAGESPEED_AUDIT_IDS` entirely, including the three image audits Lighthouse 13 consolidated into "Improve Image Delivery". This tab degraded worse than the per-audit tabs, which go empty: it emits one row per label regardless, so a renamed id produced a complete-looking table of zeros indistinguishable from a fast site. New `PAGESPEED_OPPORTUNITY_AUDIT_IDS` holds the label mapping under the same re-verify-on-upgrade contract, and `_check_pagespeed_audits_seen` raises `PageSpeedAuditMissingError` for any missing pinned id once PSI payloads exist. Presence is counted rather than affectedness, so a passing audit on a fast site is never mistaken for a rename.
- Added DuckDB tab export schema versioning. Existing sidecar `.duckdb` files with old materialized tab exports may rebuild those tab relations once after upgrade; standalone caches without the original crawl source should be regenerated if stale tab values are needed.

## 0.2.6 (2026-05-22)
- Added fast tab primitives: `crawl.tab_count(...)`, `crawl.tab_counts(...)`, `crawl.tab_rows(...)`, and backend-level count/sample/projection hooks.
- Added `crawl.tab(...).select(...)` for generic tab projections, with backend pushdown where available.
- Added DuckDB helper-backed lazy paths for common counts, bounded samples, and projections over `internal_basic`, `internal_common`, and `links_core`, reducing full-tab materialization for broad page/link/report workflows.
- Added helper-cache schema versioning so stale DuckDB helper relations are rebuilt automatically after helper semantics change.
- Changed source-of-truth link reads to use an explicit backend capability instead of backend class-name checks.
- Changed `crawl.issue_counts()` and `crawl.report_counts()` to batch tab counts when supported by the backend.
- Added `crawl.issue_counts()` and `crawl.report_counts()` for dashboard-style rollups.
- Added `scripts/benchmark_core.py` and documented lazy DuckDB helper-cache policy in `docs/lazy-duckdb-cache-policy.md`.

## 0.2.5 (2026-04-23)
- Added a safe Derby SYSCS bulk-export fast path for DuckDB raw-table materialization that restores real column names, validates imported row counts, and falls back per table to the existing row-by-row export when bulk import is not trustworthy.

## 0.2.4 (2026-04-08)
- Fixed Derby scalar select-expression normalization so mapped expressions like hreflang `Occurrences` and similar no-FROM wrappers are unwrapped into valid Derby select-list expressions instead of raising `SQLSyntaxErrorException`.

## 0.2.3 (2026-04-07)
- Added backend/resource cleanup support via `close()` and `with Crawl.load(...) as crawl:` context-manager usage.
- Added a narrow DuckDB export fast path for `response_codes_all`, preserving the mapped tab shape without forcing universal raw-table export or changing `internal_all` semantics.
- Added lazy DuckDB chain helper relations (`chain_url_info`, `redirect_edges`, `canonical_edges`, `chain_inlinks`) so chain traversal can stay off raw-table export and repeated per-row Derby queries.
- Changed explicit `crawl.export_duckdb()` exports to default to a portable helper-cache profile, with `profile="full"` now opt-in for raw `APP.*` tables plus the default materialized tabs.
- Fixed standalone helper-only DuckDB files so `pages()`, `links()`, `broken_links_report()`, `orphan_pages_report()`, `summary()`, and other high-value helper workflows keep working without materialized tabs or raw relations.
- Fixed helper-cache export so internal helper relations prefer true internal-page iteration over raw `APP.URLS` fallback, which avoids leaking non-internal URLs into portable DuckDB exports when the source backend lacks `IS_INTERNAL`.
- Hardened Derby lifecycle cleanup so failed initialization and process exit both release live JDBC connections more reliably.
- Increased non-BLOB Derby fetch batch size, added macOS Tk Dock-icon suppression after Tk init, validated DuckDB relation names before interpolated SQL, and made malformed CSV internals fail loudly when core headers are missing.
- Updated packaging metadata to avoid current setuptools license deprecation warnings during build.

## 0.2.2 (2026-03-25)
- Fixed Derby optional-column handling for older crawl schemas so missing `APP.PAGE_SPEED_API` columns now resolve to `NULL`/post-filters instead of crashing generic tabs, filters, or `mobile_all`, and added an off-main-thread Tk fallback for macOS pixel-width measurement.

## 0.2.1 (2026-03-24)
- Added multi-crawl DuckDB namespaces:
  - `crawl.export_duckdb(..., namespace="client-a")`
  - `Crawl.from_duckdb(..., namespace="client-a")`
  - `Crawl.duckdb_namespaces(path)` to inspect available crawl namespaces in a shared `.duckdb` file
- Threaded DuckDB namespaces through `.dbseospider`, `.seospider`, and DB crawl-ID loader paths via `duckdb_namespace=...`.
- Fixed namespace-aware DuckDB relation resolution for tabs, raw tables, helper relations, and counts.
- Changed projected page/link views on lean DuckDB caches to prefer one-shot source-backed projections before writing helper relations, which cuts the first-use penalty for lightweight reads.
- Changed cold-cache `compare()` to use source-backed projected internal rows for its wider diff field set too, which avoids falling back to full `crawl.internal` scans.
- Added `crawl.links().select(...)` / `ProjectedLinkView` for narrow sitewide link projections, with DuckDB-first `links_core` helper caching so lightweight link queries avoid materializing `all_inlinks` / `all_outlinks`.
- Added `crawl.pages().select(...)` / `ProjectedPageView` for narrow page projections, with DuckDB-first `internal_common` helper caching and source-backed fallback so lightweight page workflows do not force `internal_all` materialization.
- Moved DuckDB-first `title_meta_audit()`, `indexability_audit()`, and the DuckDB diff projection path onto the new projected-page flow, so they can stay lean on cold caches too.
- Fixed DuckDB export so `tables=()` truly disables raw-table materialization instead of silently falling back to `APP.URLS` / `APP.LINKS` / `APP.UNIQUE_URLS`.
- Changed DB-backed DuckDB loads to initialize an empty cache by default, then prewarm the Derby source backend without exporting tabs or raw tables up front.
- Added a lightweight cache-initialization path for empty DuckDB sidecars so default DB-backed loads no longer pay a Derby export cost before returning.
- `crawl.pages()` now uses the internal page model directly instead of routing through `tab("internal_all")`, so `pages().count()` and page iteration stay fast on cold DuckDB caches.
- Added cold-cache source-backed fast paths for `broken_links_report()`, `broken_inlinks_report()`, `nofollow_inlinks_report()`, and `summary()`, so they avoid materializing wide tabs before the first result.
- Generic `crawl.tab(...)` / `crawl.tab_columns(...)` now fall back to the source backend when a tab is not cached yet, which removes the first-use export hit for long-tail tab access.
- DuckDB now materializes narrow helper relations (`internal_basic`, `links_core`) when it needs cached page/link subsets instead of forcing full `internal_all` / `all_inlinks` exports.
- `summary()` now keeps expensive issue-family and chain totals as `None` until those tab families are actually materialized, so cold-cache summaries stay cheap instead of traversing long-tail reports on first call.
- Fixed Derby GUI filter SQL normalization for boolean columns so source-backed filtered tab access does not emit invalid `BOOLEAN = 1` comparisons.
- Fixed `ensure_duckdb_cache(..., if_exists=\"auto\")` so it can reuse an existing read-only DuckDB cache without failing when another crawl object already has that file open.
- Repeated DB-backed loads in the same process now reuse cached Derby source backends keyed by crawl fingerprint, which removes repeated Derby/JVM startup cost for already-open crawls.

## 0.2.0 (2026-03-23)
- Implemented Derby-backed `Hreflang > Unlinked hreflang URLs` GUI filter support using `APP.LINKS` + `APP.INLINK_COUNTS`.
- Fixed Derby optional-table handling so missing crawl-analysis tables like `APP.PAGE_SPEED_API`, `APP.URL_INSPECTION`, and `APP.AXE_CORE_RESULTS` now resolve to empty/`NULL` results instead of crashing `crawl.internal`, generic tab access, filters, or DuckDB export.
- Improved the DuckDB backend to resolve GUI-filtered tabs and `_all` base tabs like the Derby/CSV backends, and open `.duckdb` caches read-only.
- Changed DB-backed loaders to default to DuckDB-backed analysis (`.dbseospider`, `.seospider`, and DB crawl IDs), with Derby kept as the source-of-truth and DuckDB caches re-used automatically when the source has not changed.
- Moved key link-graph reports (`broken_inlinks_report`, `nofollow_inlinks_report`, `orphan_pages_report`) to DuckDB-first execution paths over raw `APP.LINKS`/`APP.UNIQUE_URLS`, so they no longer depend on materialized `all_inlinks` tabs in DuckDB caches.
- Added DuckDB-first execution for `broken_links_report()` and `summary()`, so lean DuckDB caches can still produce broken-page sampling and crawl-level rollups directly from raw relations plus `internal_all`.
- Added a DuckDB-first `compare()` path that projects only the internal fields required for diffing instead of loading full `internal_all` rows on both sides.
- Added a DuckDB-first `title_meta_audit()` path against `internal_all`, so missing title/meta checks no longer rely on materialized issue tabs in DuckDB caches.
- Made DuckDB `inlinks(url)` / `outlinks(url)` fall back to raw `APP.LINKS` / `APP.UNIQUE_URLS` / `APP.URLS` when `all_inlinks` / `all_outlinks` are not materialized.
- Moved issue-family helpers (`security_issues_report`, `canonical_issues_report`, `hreflang_issues_report`, `redirect_issues_report`) onto direct DuckDB issue-tab relation reads when a DuckDB cache is loaded.
- Added raw-DuckDB chain traversal for `redirect_chains()`, `canonical_chains()`, and `redirect_and_canonical_chains()` when chain tabs are not materialized, including redirect/meta-refresh/canonical hop resolution and loop detection.

## 0.2.0a1 (2026-03-21)
- Added DuckDB analytics-cache support:
  - `Crawl.from_duckdb(...)`
  - `crawl.export_duckdb(...)`
  - top-level `export_duckdb_from_derby(...)` / `export_duckdb_from_db_id(...)`
  - new `DuckDBBackend` for fast `pages()`, `links()`, `raw()`, `sql()`, `query()`, and chain-report workflows once a cache exists.
  - `tabs="all"` support to materialize every currently available mapped tab into the DuckDB cache.
  - direct loader/export flows for `.seospider` and DB crawl IDs via `backend="duckdb"` / `db_id_backend="duckdb"`.
- Added thin audit/report helpers on `Crawl`: `broken_links_report()`, `title_meta_audit()`, `indexability_audit()`, and `redirect_chain_report()`.
- Added graph-first audit helpers on `Crawl`: `broken_inlinks_report()`, `nofollow_inlinks_report()`, and `orphan_pages_report()`.
- Added issue-tab rollup helpers on `Crawl`: `security_issues_report()` and `canonical_issues_report()`.
- Added issue-tab rollup helpers on `Crawl`: `hreflang_issues_report()` and `redirect_issues_report()`.
- Added `crawl.summary()` for compact crawl-level monitoring counts across pages, links, issue rollups, and chains.
- Added ergonomic sitewide views: `crawl.pages()`, `crawl.links(direction=...)`, and `crawl.section(prefix)` for page/link workflows without remembering tab names.
- Added `crawl.search(...)`, per-view `search(...)`, and `CrawlSection.tab(...)` for page/link/tab text search and scoped generic-tab workflows.
- Added `collect()`, `first()`, `to_pandas()`, and `to_polars()` helpers on `InternalView` / `TabView`, plus dataframe exports on `QueryView` and `CrawlDiff`.
- Added `CrawlDiff.summary()` and `CrawlDiff.to_rows()` for flatter diff reporting and export workflows.
- Derby tab projection now skips literal `NULL` mapping columns at query time, which fixes oversized mapped tabs like `all_inlinks` / `all_outlinks` while still returning those fields as `None`.
- Derby `crawl.internal` now materializes expression-backed internal fields, including `Indexability` and `Indexability Status`.
- Derby filter compilation now supports mapped `db_expression` fields and post-filters mapped header/supplementary fields for `crawl.internal` and `crawl.tab(...)`.
- SQLite `crawl.internal` now follows the `internal_all` projection so mapped fields like `Indexability` / `Indexability Status` stay aligned with `crawl.tab("internal_all")`.
- Added a live smoke harness for multi-row custom extraction materialization behind `SCREAMINGFROG_RUN_LIVE_SMOKE=1`.
- Added Derby-backed special tab support for cookies, spelling/grammar, and structured-data summary/detail exports.
- Expanded mapping coverage and refreshed `schemas/mapping_nulls.md` / `schemas/inlinks_mapping_nulls.md`.
- Added direct Derby mappings for content language tabs, image alt-text length, and ten PageSpeed report savings columns.
- Added direct Derby mappings for `preload_key_requests_report`, `properly_size_images_report`, and mobile `PSI Request Status` fields.
- Added direct Derby mappings for content/internal readability metrics, near-duplicate fields, language/hash fields, and `mobile_all` PSI request status.
- Added direct Derby mappings for internal/url encoded-address, timestamp, response-time, and last-modified fields.
- Added derived Derby mappings for `Readability` across content and internal tabs using Screaming Frog's documented Flesch score groups.
- Added direct Derby mappings for URL-family `Length`, `ai_all` crawl timestamps, and form action link destination URLs.
- Added Derby mappings for JavaScript diff tabs (title, H1, meta description, robots, word-count deltas), lorem ipsum occurrences, and viewport content.
- Added Derby mappings for semantic similarity and low-relevance content fields via `APP.COSINE_SIMILARITY` and `APP.LOW_RELEVANCE`.
- Added direct Derby mappings for JS outlink counts, hreflang link labels in non-200/unlinked reports, and webfont-load PageSpeed savings.
- Added bulk Derby mappings for custom filter counts (`Filter 1`-`Filter 100`) and first-match custom extractor columns across internal/custom-extraction tabs plus `all_inlinks`.
- Added `multi_row_extract` mapping support in the Derby backend and used it to map the remaining custom-extractor match columns (`2..10`) across `custom_extraction_all`, `internal_all`, `internal_html`, and `all_inlinks`.
- Added exact current-state carryover mappings for `change_detection_*` tabs plus `Crawl Timestamp` where the value exists in a single Derby crawl.
- Added `pagespeed_main_thread_work` blob extraction support and mapped `minimize_main_thread_work_report.csv` from `APP.PAGE_SPEED_API.JSON_RESPONSE`.
- Added exact `Occurrences` mappings for directive filter tabs using meta-robots, JS meta-robots, X-Robots-Tag, and `NUM_METAREFRESH`.
- Added bulk Derby mappings for internal performance, CrUX, semantic-similarity, text-ratio, link-score, and transfer/CO2 fields across internal, links, and validation tabs.
- Added internal redirect/blocked-resource carryover mappings for `Redirect URL` / `Redirect Type`, aligned redirect labels to `HTTP Redirect`, and filled internal PageSpeed issue summary text plus pending-link `Unlinked` flags.
- Added backend-derived redirect URL materialization from meta-refresh targets and HTTP `Location` headers, plus generic blob-derived cookie counts and folder-depth derivation for internal tabs.
- Added exact-safe hreflang multimap tab support for missing return links, inconsistent-language return links, non-canonical return links, and noindex return links.
- Added derived AJAX pretty/ugly URL mapping for JavaScript tabs and exact-safe `amphtml Link Element` extraction from stored original HTML.
- Added exact-safe mobile alternate extraction from stored original HTML and aligned `mobile_all` with the same derived mapping path as internal/mobile tabs.
- Mapped `Unlinked` on `all_inlinks` and hreflang non-200/unlinked URL reports from `APP.INLINK_COUNTS`.
- Added a generic supplementary-derived lookup path so tab fields can be derived from related encoded-URL tables without forcing CSV fallback.
- Mapped `orphan_pages.csv -> URL` to the inlink destination URL.
- Added CLOB-aware Derby row streaming and HTML-link extraction helpers to support exact derived fields from `APP.URLS.ORIGINAL_CONTENT`.
- Fixed Derby `crawl.internal` select-list overflow correctly by batching expression overflow queries per streamed chunk instead of preloading full-crawl overflow data into memory.
- Fixed SQLite and DuckDB row iteration paths to stream via `fetchmany()` instead of materializing full result sets with `fetchall()`, and fixed SQLite empty-sequence filters to compile to `1=0` instead of invalid `IN ()`.
- Tightened `schemas/mapping_nulls.md` / `schemas/inlinks_mapping_nulls.md` so they only report true unresolved `NULL` placeholders, not runtime/derived/blob-backed fields.
- Expanded the `use cases/` corpus with packaged workflow docs for agencies, ecommerce, publishing, migrations, multi-location, QA/governance, product ideas, data science, analytics joins, and operations integrations.
- Added persona/workflow indexes plus new packaged workflow notes for affiliate, directory/marketplace, newsroom, docs/API, franchise, regulated, education, and exec-scorecard use cases.
- Added regression tests for Derby internal streaming/materialized expressions and special-tab parsing.

## 0.1.1 (2026-03-16)
- Added chainable SQL query builder via `crawl.query(...)` with `select`, `where`, `group_by`, `having`, `order_by`, and `limit`.
- Implemented Derby GUI filter SQL for:
  - `Response Codes > Internal Redirect Chain`
  - `Hreflang > Not Using Canonical`
- Added behavioral Derby filter tests using an in-memory Derby-like fixture.

## 0.1.0
- Core loaders for CSV, SQLite, Derby `.dbseospider`, and `.seospider` via CLI.
- Generic tab access with GUI filter support (Derby + CSV fallback).
- Derby inlinks/outlinks and expanded link mappings.
- Crawl diff (`compare`) and raw SQL escape hatches (`raw`, `sql`).
