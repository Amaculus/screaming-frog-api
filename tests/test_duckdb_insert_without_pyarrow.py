from __future__ import annotations

import sys

import pytest

from screamingfrog.db import duckdb as sf_duckdb

duckdb = pytest.importorskip("duckdb")

ROWS = [
    {"A": "x", "B": 1, "C": 1.5, "D": True, "E": b"\\x00y"},
    {"A": None, "B": None, "C": None, "D": None, "E": None},
    {"A": "", "B": 2**40, "C": 0.0, "D": False, "E": b""},
]
TYPES = {"A": "VARCHAR", "B": "BIGINT", "C": "DOUBLE", "D": "BOOLEAN", "E": "BLOB"}


class _NoExecutemany:
    def __init__(self, conn):
        self._conn = conn

    def __getattr__(self, name):
        if name == "executemany":
            raise AssertionError("row by row insert was used")
        return getattr(self._conn, name)


def test_batches_without_pyarrow_do_not_insert_row_by_row(monkeypatch):
    pytest.importorskip("pandas")
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    columns = list(TYPES)
    conn = duckdb.connect()
    sf_duckdb._create_relation(conn, "t", columns, TYPES)
    sf_duckdb._insert_row_batch(_NoExecutemany(conn), "t", columns, ROWS)
    stored = conn.execute("SELECT * FROM t").fetchall()
    assert stored == [tuple(sf_duckdb._convert_duckdb_value(r[c]) for c in columns) for r in ROWS]


def test_batches_without_pyarrow_and_pandas_still_insert(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    monkeypatch.setitem(sys.modules, "pandas", None)
    columns = list(TYPES)
    conn = duckdb.connect()
    sf_duckdb._create_relation(conn, "t", columns, TYPES)
    sf_duckdb._insert_row_batch(conn, "t", columns, ROWS)
    assert conn.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 3
