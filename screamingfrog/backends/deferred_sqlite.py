"""Keep small SQLite reads local until DuckDB analytics are actually requested."""
import threading
from pathlib import Path

from .duckdb_backend import DuckDBBackend
from screamingfrog.db.duckdb import ensure_duckdb_cache, _source_fingerprint


class DeferredSQLiteBackend(DuckDBBackend):
    def __init__(self, target, source, *, source_label, namespace=None, if_exists="auto", available_tabs=()):
        self.db_path = Path(target)
        self.namespace = namespace
        self._source_path = source.db_path
        self._initial_fingerprint = _source_fingerprint(self._source_path)
        self._cache_mode = if_exists
        self._connection = None
        self._closed = False
        self._initializing = False
        self._init_lock = threading.RLock()
        self._internal_relation = None
        self._internal_columns = []
        self._internal_column_map = {}
        self.configure_lazy_source(source, source_label=source_label, available_tabs=available_tabs)

    @property
    def conn(self):
        with self._init_lock:
            if self._closed:
                raise RuntimeError("Crawl is closed")
            # The lock is re-entrant, so the initialising thread sees its own
            # half-built connection while every other thread waits.
            if self._connection is None and not self._initializing:
                self._materialize()
            return self._connection

    def _materialize(self):
        source = self._lazy_source_backend
        label, tabs = self._lazy_source_label, self._available_tabs
        if _source_fingerprint(self._source_path) != self._initial_fingerprint:
            raise RuntimeError("Crawl source changed; reopen it before materializing analytics")
        ensure_duckdb_cache(self.db_path, source_label=label,
                            source_fingerprint=self._initial_fingerprint,
                            namespace=self.namespace, if_exists=self._cache_mode)
        self._initializing = True
        try:
            super().__init__(str(self.db_path), namespace=self.namespace)
        except Exception:
            if self._connection is not None:
                self._connection.close()
                self._connection = None
            raise
        finally:
            self.configure_lazy_source(source, source_label=label, available_tabs=tabs)
            self._initializing = False

    @conn.setter
    def conn(self, value):
        self._connection = value

    def tab_count(self, tab_name, filters=None):
        # Under the lock: during materialization the source is briefly detached.
        with self._init_lock:
            if self._connection is None and not self._closed:
                return self._lazy_source_backend.tab_count(tab_name, filters=filters)
        return super().tab_count(tab_name, filters=filters)

    def tab_rows(self, tab_name, limit, filters=None):
        # Under the lock: during materialization the source is briefly detached.
        with self._init_lock:
            if self._connection is None and not self._closed:
                return self._lazy_source_backend.tab_rows(tab_name, limit, filters=filters)
        return super().tab_rows(tab_name, limit, filters=filters)

    def tab_select(self, tab_name, columns, filters=None, limit=None):
        # Under the lock: during materialization the source is briefly detached.
        with self._init_lock:
            if self._connection is None and not self._closed:
                return self._lazy_source_backend.tab_select(tab_name, columns, filters=filters, limit=limit)
        return super().tab_select(tab_name, columns, filters=filters, limit=limit)

    def tab_counts(self, tab_names, filters=None):
        # Under the lock: during materialization the source is briefly detached.
        with self._init_lock:
            if self._connection is None and not self._closed:
                return self._lazy_source_backend.tab_counts(tab_names, filters=filters)
        return super().tab_counts(tab_names, filters=filters)

    def close(self):
        if self._connection is not None:
            self._connection.close()
            self._connection = None
        if self._lazy_source_backend is not None:
            self._lazy_source_backend.close()
            self._lazy_source_backend = None
        self._closed = True
