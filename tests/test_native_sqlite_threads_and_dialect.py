from __future__ import annotations

import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from screamingfrog import Crawl
from screamingfrog.db.sqlite import translate_sql
from test_native_sqlite import archive, isolate_snapshot_cache, native_project  # noqa: F401


@pytest.mark.parametrize("options", [{}, {"dbseospider_backend": "sqlite", "csv_fallback": False}])
def test_crawl_opened_on_one_thread_reads_from_workers(archive, options):
    lock = threading.Lock()
    with Crawl.load(str(archive), **options) as crawl:
        def read(_):
            with lock:
                return (len(list(crawl.internal)), len(list(crawl.tab("page_titles_all"))),
                        len(list(crawl.raw("APP.URLS"))))

        expected = read(0)
        with ThreadPoolExecutor(max_workers=6) as pool:
            assert set(pool.map(read, range(12))) == {expected}


def test_concurrent_first_use_materializes_once(archive):
    with Crawl.load(str(archive)) as crawl:
        with ThreadPoolExecutor(max_workers=6) as pool:
            connections = set(map(id, pool.map(lambda _: crawl._backend.conn, range(12))))
        assert len(connections) == 1


@pytest.mark.parametrize("derby, expected", [
    ("SELECT n FROM t ORDER BY n OFFSET 1 ROW FETCH NEXT 1 ROW ONLY", [(2,)]),
    ("SELECT n FROM t ORDER BY n OFFSET 1 ROWS", [(2,), (3,)]),
    ("SELECT n FROM t ORDER BY n FETCH FIRST ROW ONLY", [(1,)]),
    ("SELECT n FROM t ORDER BY n FETCH NEXT 2 ROWS ONLY", [(1,), (2,)]),
    ("SELECT TRIM(BOTH ' ' FROM '  a) ')", [("a)",)]),
    ("SELECT TRIM(LEADING 'x' FROM TRIM(TRAILING 'y' FROM 'xxayy'))", [("a",)]),
    ("SELECT CAST(n AS CHAR(10)) FROM t ORDER BY n FETCH FIRST ROW ONLY", [("1",)]),
])
def test_derby_forms_run_on_sqlite(derby, expected):
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t(n INTEGER)")
    conn.executemany("INSERT INTO t VALUES (?)", [(1,), (2,), (3,)])
    assert conn.execute(translate_sql(derby)).fetchall() == expected


def test_unwritable_snapshot_cache_still_loads(archive, tmp_path, monkeypatch):
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("x")
    monkeypatch.setenv("SCREAMINGFROG_SQLITE_CACHE_DIR", str(blocker / "cache"))
    with Crawl.load(str(archive), dbseospider_backend="sqlite", csv_fallback=False) as crawl:
        assert len(list(crawl.internal)) == 3


def test_snapshot_indexes_keep_the_stored_link_order(native_project, tmp_path):
    from screamingfrog.db.sqlite_cache import add_analysis_indexes

    conn = sqlite3.connect(native_project / "results_test/sql")
    conn.executemany(
        "INSERT INTO links(src_id,dst_id,link_type,scope,origin,link_text,nofollow) VALUES (1,?,13,1,0,'',0)",
        [(3,), (2,)],
    )
    add_analysis_indexes(conn)
    rows = conn.execute("SELECT dst_id FROM links WHERE src_id=1 AND link_type=13").fetchall()
    assert rows == [(3,), (2,)]
    conn.close()


def test_snapshot_write_error_falls_back(archive, monkeypatch):
    import screamingfrog.backends.sqlite_backend as backend

    def full(*args, **kwargs):
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(backend, "archive_snapshot", full)
    with Crawl.load(str(archive), dbseospider_backend="sqlite", csv_fallback=False) as crawl:
        assert len(list(crawl.internal)) == 3


def test_cast_target_type_survives_odd_spacing():
    assert "AS TEXT)" not in translate_sql("SELECT CAST(a AS  \n CHAR(10)) FROM t")
