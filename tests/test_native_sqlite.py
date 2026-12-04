from __future__ import annotations

import gzip
import base64
import hashlib
import json
import sqlite3
import zipfile
from pathlib import Path

import pytest

from screamingfrog import Crawl
from screamingfrog.backends import SQLiteBackend, DuckDBBackend
from screamingfrog.db.sqlite import is_native_sqlite_source, translate_sql
from screamingfrog.db.duckdb import _source_fingerprint


@pytest.fixture(autouse=True)
def isolate_snapshot_cache(tmp_path, monkeypatch):
    monkeypatch.setenv("SCREAMINGFROG_SQLITE_CACHE_DIR", str(tmp_path / "snapshots"))


@pytest.fixture
def native_project(tmp_path):
    project = tmp_path / "projects" / "12345678-1234-1234-1234-123456789012"
    db = project / "results_test" / "sql"
    db.parent.mkdir(parents=True)
    (project / "DbSeoSpiderFileKey").write_text("fixture")
    conn = sqlite3.connect(db)
    conn.executescript((Path(__file__).parent / "fixtures/sqlite_v25_schema.sql").read_text())
    for i, (url, status, title) in enumerate([
        ("https://example.test/", 200, "Home"),
        ("https://example.test/old", 301, "Old"),
        ("https://example.test/new", 200, "New"),
    ], 1):
        headers = [{"mName": "Content-Type", "mValue": ["text/html"]}]
        if status == 301:
            headers.append({"mName": "Location", "mValue": ["https://example.test/new"]})
        blob = gzip.compress(json.dumps({"mHeaders": headers}).encode())
        conn.execute("INSERT INTO unique_urls(id,encoded_url) VALUES (?,?)", (i, url))
        values = {r[1]: 0 for r in conn.execute("PRAGMA table_info(urls)") if r[3]}
        values.update(encoded_url=url, response_code=status, response_msg="Moved" if status == 301 else "OK",
                      is_internal=1, content_type="text/html", title_1=title, num_titles=1, h1_1=title,
                      num_h1=1, response_time_ms=1250, http_response_header_collection=blob,
                      http_request_header_collection=blob,
                      num_meta=1, meta_name_1="description", meta_content_1="A description",
                      original_content="<html>stored content</html>", word_count=12,
                      is_redirect=int(status == 301), is_canonicalised=0, blocked_by_robots_txt=0)
        conn.execute(f"INSERT INTO urls({','.join(values)}) VALUES ({','.join('?' for _ in values)})", list(values.values()))
    conn.executemany("INSERT INTO links(src_id,dst_id,link_type,scope,origin,link_text,nofollow) VALUES (?,?,?,1,0,?,0)",
                     [(1, 2, 1, "Old page"), (2, 3, 2, "Redirect"), (3, 3, 6, "Canonical")])
    conn.commit()
    conn.close()
    return project


@pytest.fixture
def archive(native_project, tmp_path):
    path = tmp_path / "crawl.dbseospider"
    with zipfile.ZipFile(path, "w") as z:
        for file in native_project.rglob("*"):
            if file.is_file():
                z.write(file, file.relative_to(native_project))
    return path


@pytest.mark.parametrize("source_kind", ["archive", "project", "results", "file"])
def test_native_loaders_and_mapped_values(native_project, archive, source_kind):
    source = {"archive": archive, "project": native_project,
              "results": native_project / "results_test", "file": native_project / "results_test/sql"}[source_kind]
    with Crawl.load(str(source), dbseospider_backend="sqlite", csv_fallback=False) as crawl:
        assert isinstance(crawl._backend, SQLiteBackend)
        pages = list(crawl.internal)
        assert len(pages) == 3
        assert {p.status_code for p in pages} == {200, 301}
        assert {p.address for p in pages} == {"https://example.test/", "https://example.test/old", "https://example.test/new"}
        rows = list(crawl._backend.iter_internal_projection(["Address", "Title 1", "Response Time"]))
        assert rows[0]["Title 1"] == "Home"
        assert float(rows[0]["Response Time"]) == pytest.approx(1250)
        assert len(list(crawl._backend.get_outlinks("https://example.test/"))) == 1
        assert list(crawl.sql("SELECT COUNT(*) AS N FROM APP.URLS"))[0]["N"] == 3
        assert list(crawl.sql("SELECT COUNT(*) AS N FROM urls"))[0]["N"] == 3
        assert crawl.tab_count("internal_all", filters={"Status Code": 301}) == 1


def test_archive_is_read_only_and_extraction_is_cleaned(archive, monkeypatch):
    monkeypatch.setenv("SF_SQLITE_ARCHIVE_CACHE", "0")
    before = hashlib.sha256(archive.read_bytes()).hexdigest()
    crawl = Crawl.from_sqlite(str(archive), backend="sqlite", csv_fallback=False)
    work = crawl._backend._owned_work_dir
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        list(crawl.sql("DELETE FROM urls"))
    crawl.close()
    assert not work.exists()
    assert hashlib.sha256(archive.read_bytes()).hexdigest() == before


def test_legacy_from_database_detects_native(archive):
    with Crawl.from_database(str(archive)) as crawl:
        assert isinstance(crawl._backend, SQLiteBackend)
        assert len(list(crawl.internal)) == 3


def test_lazy_duckdb_and_database_id(native_project, archive, tmp_path):
    cache = tmp_path / "cache.duckdb"
    with Crawl.load(str(archive), duckdb_path=str(cache), csv_fallback=False) as crawl:
        assert isinstance(crawl._backend, DuckDBBackend)
        assert len(list(crawl.internal)) == 3
        assert len(list(crawl._backend.get_outlinks("https://example.test/"))) == 1
        # the 301 page is not in the Page Titles tab
        assert len(list(crawl._backend.get_tab("page_titles_all"))) == 2
    with Crawl.from_db_id(native_project.name, project_root=str(native_project.parent), backend="sqlite", csv_fallback=False) as crawl:
        assert len(list(crawl.internal)) == 3


def test_wal_source_reads_committed_rows_and_invalidates_cache(native_project):
    db = native_project / "results_test/sql"
    writer = sqlite3.connect(db)
    writer.execute("PRAGMA journal_mode=WAL")
    before = _source_fingerprint(db)
    writer.execute("UPDATE urls SET title_1='Updated' WHERE encoded_url='https://example.test/'")
    writer.commit()
    assert _source_fingerprint(db) != before
    try:
        with Crawl.from_database(str(db)) as crawl:
            row = next(crawl.sql("SELECT title_1 FROM urls WHERE encoded_url=?", ["https://example.test/"]))
            assert row["TITLE_1"] == "Updated"
    finally:
        writer.close()


def test_dialect_preserves_literals_and_fractional_values(native_project):
    query = "SELECT 'APP.URLS FETCH FIRST 1 ROWS ONLY CHAR(65)' AS TEXT FROM APP.URLS FETCH FIRST 1 ROWS ONLY"
    assert "'APP.URLS FETCH FIRST 1 ROWS ONLY CHAR(65)'" in translate_sql(query)
    with Crawl.from_database(str(native_project / "results_test/sql")) as crawl:
        row = next(crawl.sql("SELECT TRIM(CHAR(301)) AS CODE, CAST(1250 AS DECIMAL(10,2))/1000 AS TIME FROM APP.URLS FETCH FIRST 1 ROWS ONLY"))
        assert row == {"CODE": "301", "TIME": 1.25}


def test_rejects_ambiguous_projects(native_project):
    second = native_project / "results_second/sql"
    second.parent.mkdir()
    second.write_bytes((native_project / "results_test/sql").read_bytes())
    with pytest.raises(ValueError, match="Multiple SQLite"):
        is_native_sqlite_source(native_project)


def test_eager_duckdb_export_and_headers(archive, tmp_path, monkeypatch):
    import screamingfrog.backends.derby_backend as derby
    def no_java(*args, **kwargs):
        raise AssertionError("SQLite must not resolve Java/Derby")
    monkeypatch.setattr(derby, "resolve_derby_jars", no_java)
    with Crawl.from_sqlite(str(archive), backend="sqlite", csv_fallback=False) as source:
        headers = list(source._backend.get_tab("http_header_summary"))
        assert headers
        chains = list(source._backend.get_tab("redirects"))
        assert chains
    with Crawl.load(str(archive), duckdb_path=str(tmp_path / "eager.duckdb"),
                    duckdb_tables=("APP.URLS", "APP.LINKS", "APP.UNIQUE_URLS"),
                    duckdb_tabs=("internal_all", "all_outlinks"), csv_fallback=False) as crawl:
        assert len(list(crawl.internal)) == 3
        assert len(list(crawl.raw("APP.URLS"))) == 3
        assert len(list(crawl._backend.get_tab("all_outlinks"))) == 3


def test_archive_keeps_wal_commits(native_project, tmp_path):
    db = native_project / "results_test/sql"
    writer = sqlite3.connect(db)
    writer.execute("PRAGMA journal_mode=WAL")
    writer.execute("UPDATE urls SET title_1='From WAL'")
    writer.commit()
    path = tmp_path / "wal.dbseospider"
    try:
        with zipfile.ZipFile(path, "w") as z:
            for file in db.parent.iterdir():
                if file.is_file():
                    z.write(file, "results_test/" + file.name)
        with Crawl.from_database(str(path)) as crawl:
            assert next(crawl.sql("SELECT title_1 FROM urls LIMIT 1"))["TITLE_1"] == "From WAL"
    finally:
        writer.close()


def test_pack_live_sqlite_uses_consistent_backup(native_project, tmp_path):
    from screamingfrog import pack_dbseospider
    writer = sqlite3.connect(native_project / "results_test/sql")
    writer.execute("PRAGMA journal_mode=WAL")
    writer.execute("UPDATE urls SET title_1='Committed snapshot'")
    writer.commit()
    (native_project / "sf_project_lock").write_bytes(b"")
    (native_project / "sf_project_lock_holder.json").write_text('{"pid":123}')
    try:
        path = pack_dbseospider(native_project, tmp_path / "snapshot.dbseospider")
        with zipfile.ZipFile(path) as z:
            assert not any(n.endswith(("-wal", "-shm")) for n in z.namelist())
            assert "sf_project_lock" not in z.namelist()
            assert "sf_project_lock_holder.json" not in z.namelist()
        with Crawl.from_database(str(path)) as crawl:
            assert next(crawl.sql("PRAGMA integrity_check"))["INTEGRITY_CHECK"] == "ok"
            assert next(crawl.sql("SELECT title_1 FROM urls LIMIT 1"))["TITLE_1"] == "Committed snapshot"
    finally:
        writer.close()


def test_real_v25_serialized_fields(native_project):
    # Captured from our controlled localhost crawl, never user/client data.
    blobs = json.loads((Path(__file__).parent / "fixtures/sqlite_v25_blobs.json").read_text())
    db = native_project / "results_test/sql"
    conn = sqlite3.connect(db)
    conn.execute("UPDATE urls SET " + ",".join(f"{name}=?" for name in blobs),
                 [base64.b64decode(value) for value in blobs.values()])
    conn.commit()
    conn.close()
    with Crawl.from_database(str(db)) as crawl:
        cookies = list(crawl._backend.get_tab("all_cookies"))
        assert len(cookies) == 3
        assert cookies[0]["Cookie Name"] == "fixture"
        assert cookies[0]["Cookie Value"] == "sqlite"
        structured = list(crawl._backend.get_tab("structured_data_all"))
        assert structured[0]["Type-1"] == "Organization"
        assert structured[0]["Unique Types"] == 1


def test_public_sqlite_exporter(native_project, tmp_path):
    from screamingfrog import export_duckdb_from_sqlite
    target = export_duckdb_from_sqlite(str(native_project), tmp_path / "raw.duckdb",
                                      tables=("APP.URLS",), tabs=(), helpers=())
    with Crawl.from_duckdb(str(target)) as crawl:
        assert len(list(crawl.raw("APP.URLS"))) == 3


def test_failed_archive_open_cleans_temporary_files(tmp_path):
    bad = tmp_path / "bad.dbseospider"
    with zipfile.ZipFile(bad, "w") as z:
        z.writestr("results_test/sql", b"SQLite format 3\0" + b"corrupt")
    work = tmp_path / "work"
    with pytest.raises(sqlite3.DatabaseError):
        SQLiteBackend(str(bad), work_dir=str(work))
    assert list(work.iterdir()) == []


def test_pack_failure_preserves_previous_archive(native_project, tmp_path, monkeypatch):
    from screamingfrog import pack_dbseospider
    output = tmp_path / "previous.dbseospider"
    output.write_bytes(b"previous archive")
    def fail(*args, **kwargs):
        raise PermissionError("locked source")
    monkeypatch.setattr(zipfile.ZipFile, "write", fail)
    with pytest.raises(PermissionError):
        pack_dbseospider(native_project, output)
    assert output.read_bytes() == b"previous archive"
    assert not list(tmp_path.glob("sf_pack_*"))


def test_all_existing_mapped_tabs_execute(archive):
    with Crawl.from_sqlite(str(archive), backend="sqlite", csv_fallback=False) as crawl:
        errors = {}
        for name in crawl._backend.list_tabs():
            try:
                list(crawl._backend.get_tab(name, {"__limit__": 1}))
            except Exception as exc:
                errors[name] = str(exc)
        # This empty legacy mapping is not implemented by either source backend.
        assert errors == {"segments_overview_report_issues.csv": "Mapping does not contain tab: segments_overview_report_issues.csv"}


def test_native_casts_and_translation_cache(native_project):
    translate_sql.cache_clear()
    query = "SELECT CHAR(CHAR(123)) AS N, CHAR(NULL) AS Z, CHAR('a)b') AS S /* CHAR(9) */"
    with Crawl.from_database(str(native_project / "results_test/sql")) as crawl:
        assert next(crawl.sql(query)) == {"N": "123", "Z": None, "S": "a)b"}
        assert next(crawl.sql(query))["N"] == "123"
    assert translate_sql.cache_info().hits >= 1


def test_snapshot_reuse_indexes_and_invalidation(archive, monkeypatch):
    from screamingfrog.db.sqlite_cache import archive_snapshot
    before = archive.read_bytes()
    first = archive_snapshot(archive)
    assert first == archive_snapshot(archive)
    with sqlite3.connect(first) as conn:
        plan = str(conn.execute("EXPLAIN QUERY PLAN SELECT response_code, count(*) FROM urls GROUP BY response_code").fetchall())
        assert "COVERING INDEX sf_analysis_urls_response_code" in plan
    assert archive.read_bytes() == before
    with zipfile.ZipFile(archive, "a") as z:
        z.writestr("new-metadata", "changed")
    assert archive_snapshot(archive) != first


def test_small_reads_defer_duckdb_then_materialize(archive, tmp_path):
    cache = tmp_path / "deferred.duckdb"
    with Crawl.load(str(archive), duckdb_path=str(cache), csv_fallback=False) as crawl:
        assert crawl.internal.count() == 3
        assert crawl.tab_count("internal_all") == 3
        assert crawl.tab("internal_all").first()["Address"]
        assert not cache.exists()
        assert list(crawl.sql("SELECT COUNT(*) AS n FROM APP.URLS"))[0]["n"] == 3
        assert cache.exists()
        assert crawl.internal.count() == 3
    unused = tmp_path / "unused.duckdb"
    Crawl.load(str(archive), duckdb_path=str(unused), csv_fallback=False).close()
    assert not unused.exists()


def test_scanner_matches_portable_rows(native_project, tmp_path):
    import duckdb
    from screamingfrog.db.duckdb import _try_sqlite_fast_export_raw_tables
    conn = duckdb.connect()
    installed = conn.execute("SELECT installed FROM duckdb_extensions() WHERE extension_name='sqlite_scanner'").fetchone()
    if not installed or not installed[0]:
        pytest.skip("Optional installed SQLite scanner required")
    conn.execute("CREATE SCHEMA app")
    with Crawl.from_database(str(native_project)) as crawl:
        tables = ["APP.URLS", "APP.LINKS", "APP.UNIQUE_URLS"]
        exports = _try_sqlite_fast_export_raw_tables(conn, crawl._backend, tables)
        assert len(exports) == 3
        for table in tables:
            cursor = conn.execute("SELECT * FROM " + table)
            actual = [dict(zip([c[0] for c in cursor.description], row)) for row in cursor.fetchall()]
            expected = list(crawl.raw(table))
            assert sorted(actual, key=repr) == sorted(expected, key=repr)
    conn.close()


def test_all_mappings_match_indexed_and_original(archive, monkeypatch):
    from collections import Counter
    monkeypatch.setenv("SF_SQLITE_ARCHIVE_CACHE", "0")
    original = SQLiteBackend(str(archive))
    monkeypatch.setenv("SF_SQLITE_ARCHIVE_CACHE", "1")
    indexed = SQLiteBackend(str(archive))
    try:
        for name in original.list_tabs():
            if name == "segments_overview_report_issues.csv":
                continue
            left = Counter(repr(sorted(row.items())) for row in original.get_tab(name))
            right = Counter(repr(sorted(row.items())) for row in indexed.get_tab(name))
            assert left == right, name
    finally:
        original.close()
        indexed.close()


def test_scanner_falls_back_for_mixed_sqlite_types(native_project, tmp_path):
    from screamingfrog import export_duckdb_from_sqlite
    db = native_project / "results_test/sql"
    with sqlite3.connect(db) as conn:
        conn.execute("ALTER TABLE urls ADD COLUMN mixed INTEGER")
        conn.execute("UPDATE urls SET mixed=CASE WHEN response_code=301 THEN 'text' ELSE 17 END")
    target = export_duckdb_from_sqlite(str(native_project), tmp_path / "mixed.duckdb",
                                      tables=("APP.URLS",), tabs=(), helpers=())
    with Crawl.from_duckdb(str(target)) as crawl:
        assert {str(row["MIXED"]) for row in crawl.raw("APP.URLS")} == {"text", "17"}


def test_deferred_namespace_projections_and_warm_cache(archive, tmp_path):
    with Crawl.load(str(archive), duckdb_path=str(tmp_path / "named.duckdb"),
                    duckdb_namespace="crawl_a", csv_fallback=False) as crawl:
        assert crawl.tab_counts(["internal_all", "page_titles_all"]) == {"internal_all": 3, "page_titles_all": 2}
        assert crawl.tab("internal_all").select("Address").first()["Address"]
        assert crawl.internal.filter(status_code=301).count() == 1
        crawl.warm_cache(tabs=["page_titles_all"])
        assert crawl.tab_count("page_titles_all") == 2
        assert crawl._backend.namespace == "crawl_a"


def test_concurrent_snapshots_are_complete(archive):
    from concurrent.futures import ThreadPoolExecutor
    from screamingfrog.db.sqlite_cache import archive_snapshot
    with ThreadPoolExecutor(max_workers=2) as pool:
        paths = list(pool.map(archive_snapshot, [archive, archive]))
    assert paths[0] == paths[1]
    with sqlite3.connect(paths[0]) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("SELECT COUNT(*) FROM urls").fetchone()[0] == 3
    assert not list(paths[0].parent.glob("build-*"))


def test_relative_snapshot_cache_path(archive, tmp_path, monkeypatch):
    from screamingfrog.db.sqlite_cache import archive_snapshot
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("SCREAMINGFROG_SQLITE_CACHE_DIR", "relative-cache")
    snapshot = archive_snapshot(archive)
    assert snapshot.is_absolute()
    assert snapshot.parent == tmp_path / "relative-cache"
    with sqlite3.connect(snapshot) as conn:
        assert conn.execute("SELECT COUNT(*) FROM urls").fetchone()[0] == 3


def test_deferred_initialization_failure_closes_connection(archive, tmp_path, monkeypatch):
    from screamingfrog.backends.duckdb_backend import DuckDBBackend
    crawl = Crawl.load(str(archive), duckdb_path=str(tmp_path / "retry.duckdb"), csv_fallback=False)
    backend = crawl._backend
    source = backend._lazy_source_backend
    class Connection:
        closed = False
        def close(self):
            self.closed = True
    connection = Connection()
    original = DuckDBBackend.__init__
    def fail(self, *args, **kwargs):
        self.conn = connection
        raise RuntimeError("initialization failed")
    monkeypatch.setattr(DuckDBBackend, "__init__", fail)
    with pytest.raises(RuntimeError, match="initialization failed"):
        _ = backend.conn
    assert connection.closed
    assert backend._connection is None
    assert backend._lazy_source_backend is source
    monkeypatch.setattr(DuckDBBackend, "__init__", original)
    assert next(crawl.sql("SELECT COUNT(*) AS n FROM APP.URLS"))["n"] == 3
    crawl.close()
