from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, Optional, Sequence
from urllib.parse import urljoin

from screamingfrog.backends.derby_backend import is_hreflang_page_filter
from screamingfrog.backends.base import CrawlBackend
from screamingfrog.backends.matching import filter_value_matches
from screamingfrog.db.duckdb import (
    _drop_relation,
    _ensure_metadata_tables,
    _helper_relation_name,
    _helper_relation_ready,
    _relation_exists,
    _store_helper_metadata,
    _write_relation,
    export_duckdb_from_backend,
    iter_cursor_rows,
    iter_relation_rows,
    list_duckdb_namespaces,
    list_exported_tabs_for_namespace,
    resolve_relation_name,
)
from screamingfrog.filters.names import make_tab_filename, normalize_name
from screamingfrog.models import InternalPage, Link

_INTERNAL_COMMON_FIELD_CANDIDATES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("Address", ("Address", "ENCODED_URL")),
    ("Status Code", ("Status Code", "RESPONSE_CODE")),
    ("Status", ("Status", "RESPONSE_MSG")),
    ("Title 1", ("Title 1", "TITLE_1")),
    ("Title", ("Title", "Title 1", "TITLE_1")),
    ("Meta Description 1", ("Meta Description 1", "META_DESCRIPTION_1")),
    ("Meta Description", ("Meta Description", "Meta Description 1", "META_DESCRIPTION_1")),
    ("Meta Keywords 1", ("Meta Keywords 1", "META_KEYWORDS_1")),
    ("Meta Keywords", ("Meta Keywords", "Meta Keywords 1", "META_KEYWORDS_1")),
    ("Meta Refresh 1", ("Meta Refresh 1", "META_REFRESH_1", "META_FULL_URL_1")),
    ("Meta Refresh", ("Meta Refresh", "Meta Refresh 1", "META_REFRESH_1", "META_FULL_URL_1")),
    (
        "Canonical Link Element 1",
        ("Canonical Link Element 1", "Canonical Link Element", "Canonical", "CANONICAL_LINK_1"),
    ),
    (
        "Canonical Link Element",
        ("Canonical Link Element", "Canonical Link Element 1", "Canonical", "CANONICAL_LINK_1"),
    ),
    ("Canonical", ("Canonical", "Canonical Link Element 1", "Canonical Link Element", "CANONICAL_LINK_1")),
    ("Indexability", ("Indexability", "INDEXABILITY")),
    ("Indexability Status", ("Indexability Status", "INDEXABILITY_STATUS")),
    ("Meta Robots 1", ("Meta Robots 1", "Meta Robots", "META_ROBOTS_1")),
    ("Meta Robots", ("Meta Robots", "Meta Robots 1", "META_ROBOTS_1")),
    ("X-Robots-Tag 1", ("X-Robots-Tag 1", "X-Robots-Tag", "X_ROBOTS_TAG_1")),
    ("X-Robots-Tag", ("X-Robots-Tag", "X-Robots-Tag 1", "X_ROBOTS_TAG_1")),
    ("H1-1", ("H1-1", "H1 1", "H1", "H1_1")),
    ("H1 1", ("H1 1", "H1-1", "H1", "H1_1")),
    ("H1", ("H1", "H1-1", "H1 1", "H1_1")),
    ("H2-1", ("H2-1", "H2 1", "H2", "H2_1")),
    ("H2 1", ("H2 1", "H2-1", "H2", "H2_1")),
    ("H2", ("H2", "H2-1", "H2 1", "H2_1")),
    ("H3-1", ("H3-1", "H3 1", "H3", "H3_1")),
    ("H3 1", ("H3 1", "H3-1", "H3", "H3_1")),
    ("H3", ("H3", "H3-1", "H3 1", "H3_1")),
    ("Word Count", ("Word Count", "WORD_COUNT")),
    ("Redirect URL", ("Redirect URL", "Redirect URI", "Redirect Destination")),
    ("Redirect URI", ("Redirect URI", "Redirect URL", "Redirect Destination")),
    ("Redirect Destination", ("Redirect Destination", "Redirect URL", "Redirect URI")),
    ("Redirect Type", ("Redirect Type",)),
    ("HTTP Canonical", ("HTTP Canonical", "HTTP_CANONICAL")),
    ("HTTP_CANONICAL", ("HTTP_CANONICAL", "HTTP Canonical")),
    (
        "HTTP_RESPONSE_HEADER_COLLECTION",
        ("HTTP_RESPONSE_HEADER_COLLECTION", "http_response_header_collection"),
    ),
    ("Response Time", ("Response Time", "RESPONSE_TIME_MS")),
    ("Last Modified", ("Last Modified", "LAST_MODIFIED_DATE")),
    ("URL Encoded Address", ("URL Encoded Address", "Encoded URL", "ENCODED_URL")),
    ("Encoded URL", ("Encoded URL", "URL Encoded Address", "ENCODED_URL")),
    ("Crawl Timestamp", ("Crawl Timestamp", "TIMESTAMP")),
)
_INTERNAL_COMMON_FIELD_NAMES = {
    field_name for field_name, _ in _INTERNAL_COMMON_FIELD_CANDIDATES
}
_LINKS_CORE_TAB_NAMES = {"all_inlinks.csv", "all_outlinks.csv"}
_NO_RESPONSE_TAB = "response_codes_internal_no_response.csv"
_NO_RESPONSE_PREDICATE = (
    '(TRY_CAST("Status Code" AS INTEGER) IS NULL OR TRY_CAST("Status Code" AS INTEGER) = 0) '
    """AND LOWER(COALESCE("Indexability Status", '')) <> 'blocked by robots.txt'"""
)


class DuckDBBackend(CrawlBackend):
    """Backend that reads exported crawl data from a DuckDB analytics cache."""

    def __init__(self, db_path: str, namespace: str | None = None):
        self.db_path = Path(db_path)
        if not self.db_path.exists():
            raise FileNotFoundError(f"DuckDB database not found: {self.db_path}")
        self._duckdb = _import_duckdb()
        self.namespace = self._resolve_namespace(namespace)
        self._lazy_source_backend: Any | None = None
        self._lazy_source_backend_factory: Callable[[], Any] | None = None
        self._lazy_source_label: str | None = None
        self._available_tabs: tuple[str, ...] | None = None
        self._open_connection()
        internal_relation = _resolve_tab_relation(self.conn, "internal_all", None, namespace=self.namespace)
        self._internal_relation = internal_relation
        self._internal_columns = self._get_relation_columns(self._internal_relation) if internal_relation else []
        self._internal_column_map = {col.lower(): col for col in self._internal_columns}

    def configure_lazy_source(
        self,
        source_backend: Any | None = None,
        *,
        source_backend_factory: Callable[[], Any] | None = None,
        source_label: str | None = None,
        available_tabs: Sequence[str] | None = None,
    ) -> None:
        self._lazy_source_backend = source_backend
        self._lazy_source_backend_factory = source_backend_factory
        self._lazy_source_label = source_label
        if available_tabs is not None:
            self._available_tabs = tuple(str(name) for name in available_tabs if str(name).strip())

    def get_internal(self, filters: Optional[dict[str, Any]] = None) -> Iterator[InternalPage]:
        if not self._internal_relation:
            source_backend = self.get_lazy_source_backend()
            if source_backend is not None:
                yield from source_backend.get_internal(filters=filters)
                return
            common_relation = self.ensure_helper_relation("internal_common")
            if common_relation:
                for row in self._iter_relation(common_relation, filters=filters):
                    yield InternalPage.from_data(row, copy_data=False)
                return
            basic_relation = self.ensure_helper_relation("internal_basic")
            if basic_relation:
                for row in self._iter_relation(basic_relation, filters=filters):
                    yield InternalPage.from_data(row, copy_data=False)
                return
            if not self.ensure_internal():
                raise NotImplementedError(
                    "DuckDB cache does not include internal_all and no lazy source is configured."
                )
        for row in self._iter_relation(self._internal_relation, filters=filters):
            yield InternalPage.from_data(row, copy_data=False)

    def get_inlinks(self, url: str) -> Iterator[Link]:
        source_backend = self.get_lazy_source_backend()
        if self._prefer_source_link_reads(source_backend):
            try:
                yield from source_backend.get_inlinks(url)
                return
            except Exception:
                pass
        relation = self.ensure_helper_relation("links_core")
        if relation:
            for row in self._iter_relation(relation, filters={"Destination": url}):
                yield Link.from_row(row)
            return
        relation = resolve_relation_name(self.conn, "tab", "all_inlinks", namespace=self.namespace)
        if not relation and self.ensure_tab("all_inlinks"):
            relation = resolve_relation_name(self.conn, "tab", "all_inlinks", namespace=self.namespace)
        if relation:
            for row in self._iter_relation(relation, filters={"Address": url}):
                data = dict(row)
                data.setdefault("Destination", row.get("Destination") or row.get("Address"))
                yield Link.from_row(data)
            return
        for row in self._iter_raw_links("in", url):
            yield Link.from_row(row)

    def get_outlinks(self, url: str) -> Iterator[Link]:
        source_backend = self.get_lazy_source_backend()
        if self._prefer_source_link_reads(source_backend):
            try:
                yield from source_backend.get_outlinks(url)
                return
            except Exception:
                pass
        relation = self.ensure_helper_relation("links_core")
        if relation:
            for row in self._iter_relation(relation, filters={"Source": url}):
                yield Link.from_row(row)
            return
        relation = resolve_relation_name(self.conn, "tab", "all_outlinks", namespace=self.namespace)
        if not relation and self.ensure_tab("all_outlinks"):
            relation = resolve_relation_name(self.conn, "tab", "all_outlinks", namespace=self.namespace)
        if relation:
            for row in self._iter_relation(relation, filters={"Source": url}):
                yield Link.from_row(row)
            return
        for row in self._iter_raw_links("out", url):
            yield Link.from_row(row)

    def count(self, table: str, filters: Optional[dict[str, Any]] = None) -> int:
        if table != "internal":
            raise NotImplementedError("DuckDB backend currently supports count() for internal only")
        if not self._internal_relation:
            source_backend = self.get_lazy_source_backend()
            if source_backend is not None:
                return source_backend.count(table, filters=filters)
        basic_relation = self._basic_internal_relation(filters)
        if basic_relation:
            basic_columns = self._get_relation_columns(basic_relation)
            sql, params, post_filters = _build_relation_query(
                basic_relation,
                basic_columns,
                filters,
            )
            if post_filters:
                return sum(1 for _ in self.get_internal(filters=filters))
            row = self.conn.execute(f"SELECT COUNT(*) FROM ({sql}) AS sf_count", params).fetchone()
            return int(row[0]) if row else 0
        if not self.ensure_internal():
            raise NotImplementedError(
                "DuckDB cache does not include internal_all and no lazy source is configured."
            )
        sql, params, post_filters = _build_relation_query(
            self._internal_relation,
            self._internal_columns,
            filters,
        )
        if post_filters:
            return sum(1 for _ in self.get_internal(filters=filters))
        row = self.conn.execute(f"SELECT COUNT(*) FROM ({sql}) AS sf_count", params).fetchone()
        return int(row[0]) if row else 0

    def aggregate(self, table: str, column: str, func: str) -> Any:
        if table != "internal":
            raise NotImplementedError("DuckDB backend currently supports aggregate() for internal only")
        if not self._internal_relation:
            source_backend = self.get_lazy_source_backend()
            if source_backend is not None:
                return source_backend.aggregate(table, column, func)
        basic_relation = self._basic_internal_relation_for_column(column)
        if basic_relation:
            func_name = func.strip().upper()
            if func_name not in {"COUNT", "SUM", "AVG", "MIN", "MAX"}:
                raise ValueError(f"Unsupported aggregation: {func}")
            cursor = self.conn.execute(
                f"SELECT {func_name}({_quote_identifier(column)}) FROM {basic_relation}"
            )
            row = cursor.fetchone()
            return row[0] if row else None
        if not self.ensure_internal():
            raise NotImplementedError(
                "DuckDB cache does not include internal_all and no lazy source is configured."
            )
        func_name = func.strip().upper()
        if func_name not in {"COUNT", "SUM", "AVG", "MIN", "MAX"}:
            raise ValueError(f"Unsupported aggregation: {func}")
        cursor = self.conn.execute(
            f"SELECT {func_name}({_quote_identifier(column)}) FROM {self._internal_relation}"
        )
        row = cursor.fetchone()
        return row[0] if row else None

    def list_tabs(self) -> list[str]:
        exported = list_exported_tabs_for_namespace(self.conn, namespace=self.namespace)
        if not self._available_tabs:
            return exported
        seen: set[str] = set()
        ordered: list[str] = []
        for name in [*exported, *self._available_tabs]:
            normalized = str(name).strip()
            if not normalized:
                continue
            lowered = normalized.lower()
            if lowered in seen:
                continue
            seen.add(lowered)
            ordered.append(normalized)
        return ordered

    def get_tab(
        self, tab_name: str, filters: Optional[dict[str, Any]] = None
    ) -> Iterator[dict[str, Any]]:
        filters = dict(filters or {})
        gui_filter = filters.pop("__gui__", None)
        page_source = self._page_filter_source(tab_name, gui_filter)
        if page_source is not None:
            return page_source.get_tab(tab_name, filters={**filters, "__gui__": gui_filter})
        if self._is_links_core_tab(tab_name, gui_filter):
            source_backend = self.get_lazy_source_backend()
            if self._prefer_source_link_reads(source_backend):
                source_filters = dict(filters)
                if gui_filter is not None:
                    source_filters["__gui__"] = gui_filter
                try:
                    return source_backend.get_tab(tab_name, filters=source_filters)
                except (AttributeError, NotImplementedError, ValueError):
                    pass
        relation = self._link_core_relation_for_tab(tab_name, gui_filter)
        if not relation:
            relation = _resolve_tab_relation(self.conn, tab_name, gui_filter, namespace=self.namespace)
        if not relation:
            source_backend = self.get_lazy_source_backend()
            if source_backend is not None:
                source_filters = dict(filters)
                if gui_filter is not None:
                    source_filters["__gui__"] = gui_filter
                try:
                    return source_backend.get_tab(tab_name, filters=source_filters)
                except (AttributeError, NotImplementedError, ValueError):
                    pass
            self.ensure_tab(tab_name, gui_filter=gui_filter)
            relation = _resolve_tab_relation(self.conn, tab_name, gui_filter, namespace=self.namespace)
        if not relation:
            if gui_filter:
                raise NotImplementedError(
                    f"Tab not available in DuckDB cache: {make_tab_filename(str(tab_name), str(gui_filter))}"
                )
            raise NotImplementedError(f"Tab not available in DuckDB cache: {tab_name}")
        return self._iter_relation(relation, filters=filters)

    def _page_filter_source(self, tab_name: str, gui_filter: Any):
        """The source backend for a filter the cache cannot answer by name.

        A cached relation of the same name is the link report, not the page
        list, so without a source this raises instead of returning those rows.
        """
        if not is_hreflang_page_filter(tab_name, gui_filter):
            return None
        source = self.get_lazy_source_backend()
        if source is None:
            raise NotImplementedError(
                f"GUI filter {gui_filter!r} needs the crawl source; this DuckDB cache has none"
            )
        return source

    def tab_count(self, tab_name: str, filters: Optional[dict[str, Any]] = None) -> int:
        filters = dict(filters or {})
        gui_filter = filters.pop("__gui__", None)
        page_source = self._page_filter_source(tab_name, gui_filter)
        if page_source is not None:
            return int(page_source.tab_count(tab_name, filters={**filters, "__gui__": gui_filter}))
        if self._is_links_core_tab(tab_name, gui_filter):
            source_backend = self.get_lazy_source_backend()
            if self._prefer_source_link_reads(source_backend) and hasattr(source_backend, "tab_count"):
                try:
                    source_filters = dict(filters)
                    if gui_filter is not None:
                        source_filters["__gui__"] = gui_filter
                    return int(source_backend.tab_count(tab_name, filters=source_filters))
                except (AttributeError, NotImplementedError, ValueError):
                    pass
        relation = self._link_core_relation_for_tab(tab_name, gui_filter)
        if not relation:
            relation = _resolve_tab_relation(self.conn, tab_name, gui_filter, namespace=self.namespace)
        if not relation:
            fast_count = self._internal_basic_count_for_response_tab(tab_name, gui_filter, filters)
            if fast_count is not None:
                return fast_count
        if not relation:
            relation = self._internal_basic_relation_for_tab_count(tab_name, gui_filter, filters)
        if not relation:
            relation = self._link_core_relation_for_tab(tab_name, gui_filter)
        if not relation:
            source_backend = self.get_lazy_source_backend()
            if source_backend is not None and hasattr(source_backend, "tab_count"):
                try:
                    source_filters = dict(filters)
                    if gui_filter is not None:
                        source_filters["__gui__"] = gui_filter
                    return int(source_backend.tab_count(tab_name, filters=source_filters))
                except (AttributeError, NotImplementedError, ValueError):
                    pass
            self.ensure_tab(tab_name, gui_filter=gui_filter)
            relation = _resolve_tab_relation(self.conn, tab_name, gui_filter, namespace=self.namespace)
        if not relation:
            if gui_filter:
                raise NotImplementedError(
                    f"Tab not available in DuckDB cache: {make_tab_filename(str(tab_name), str(gui_filter))}"
                )
            raise NotImplementedError(f"Tab not available in DuckDB cache: {tab_name}")
        columns = self._get_relation_columns(relation)
        sql, params, post_filters = _build_relation_query(relation, columns, filters)
        if post_filters:
            return sum(1 for _ in self._iter_relation(relation, filters=filters))
        row = self.conn.execute(f"SELECT COUNT(*) FROM ({sql}) AS sf_count", params).fetchone()
        return int(row[0]) if row else 0

    def tab_counts(
        self,
        tab_names: Sequence[str],
        filters: Optional[dict[str, Any]] = None,
    ) -> dict[str, int]:
        requested = [str(tab_name) for tab_name in tab_names]
        results: dict[str, int] = {}
        batch_parts: list[str] = []
        batch_params: list[Any] = []
        batch_names: list[str] = []

        for tab_name in requested:
            query = self._tab_count_query(tab_name, filters=filters)
            if query is None:
                results[tab_name] = self.tab_count(tab_name, filters=filters)
                continue
            sql, params = query
            batch_parts.append(f"SELECT ? AS tab_name, COUNT(*) AS row_count FROM ({sql}) AS sf_count_{len(batch_parts)}")
            batch_params.append(tab_name)
            batch_params.extend(params)
            batch_names.append(tab_name)

        if batch_parts:
            cursor = self.conn.execute(" UNION ALL ".join(batch_parts), batch_params)
            for row in cursor.fetchall():
                results[str(row[0])] = int(row[1] or 0)

        return {tab_name: results[tab_name] for tab_name in requested}

    def tab_rows(
        self,
        tab_name: str,
        limit: int,
        filters: Optional[dict[str, Any]] = None,
    ) -> list[dict[str, Any]]:
        bounded_limit = max(0, int(limit))
        if bounded_limit <= 0:
            return []
        filters = dict(filters or {})
        gui_filter = filters.pop("__gui__", None)
        page_source = self._page_filter_source(tab_name, gui_filter)
        if page_source is not None:
            return page_source.tab_rows(tab_name, bounded_limit, filters={**filters, "__gui__": gui_filter})
        if self._is_links_core_tab(tab_name, gui_filter):
            source_backend = self.get_lazy_source_backend()
            if self._prefer_source_link_reads(source_backend) and hasattr(source_backend, "tab_rows"):
                try:
                    source_filters = dict(filters)
                    if gui_filter is not None:
                        source_filters["__gui__"] = gui_filter
                    return list(source_backend.tab_rows(tab_name, bounded_limit, filters=source_filters))
                except (AttributeError, NotImplementedError, ValueError):
                    pass
        relation = self._link_core_relation_for_tab(tab_name, gui_filter)
        if not relation:
            relation = _resolve_tab_relation(self.conn, tab_name, gui_filter, namespace=self.namespace)
        if not relation:
            response_rows = self._response_code_tab_rows(
                tab_name,
                gui_filter,
                filters,
                limit=bounded_limit,
            )
            if response_rows is not None:
                return response_rows
        if not relation:
            relation = self._link_core_relation_for_tab(tab_name, gui_filter)
        if not relation:
            source_backend = self.get_lazy_source_backend()
            if source_backend is not None and hasattr(source_backend, "tab_rows"):
                try:
                    source_filters = dict(filters)
                    if gui_filter is not None:
                        source_filters["__gui__"] = gui_filter
                    return list(source_backend.tab_rows(tab_name, bounded_limit, filters=source_filters))
                except (AttributeError, NotImplementedError, ValueError):
                    pass
            self.ensure_tab(tab_name, gui_filter=gui_filter)
            relation = _resolve_tab_relation(self.conn, tab_name, gui_filter, namespace=self.namespace)
        if not relation:
            if gui_filter:
                raise NotImplementedError(
                    f"Tab not available in DuckDB cache: {make_tab_filename(str(tab_name), str(gui_filter))}"
                )
            raise NotImplementedError(f"Tab not available in DuckDB cache: {tab_name}")
        columns = self._get_relation_columns(relation)
        sql, params, post_filters = _build_relation_query(relation, columns, filters)
        if post_filters:
            rows: list[dict[str, Any]] = []
            for row in self._iter_relation(relation, filters=filters):
                rows.append(dict(row))
                if len(rows) >= bounded_limit:
                    break
            return rows
        cursor = self.conn.execute(f"SELECT * FROM ({sql}) AS sf_rows LIMIT ?", [*params, bounded_limit])
        result_columns = [desc[0] for desc in cursor.description or []]
        return [
            {col: val for col, val in zip(result_columns, row)}
            for row in iter_cursor_rows(cursor)
        ]

    def tab_select(
        self,
        tab_name: str,
        columns: Sequence[str],
        filters: Optional[dict[str, Any]] = None,
        limit: Optional[int] = None,
    ) -> Iterator[dict[str, Any]]:
        selected = tuple(dict.fromkeys(str(column) for column in columns if str(column).strip()))
        if not selected:
            return iter(())
        bounded_limit = None if limit is None else max(0, int(limit))
        if bounded_limit == 0:
            return iter(())

        active_filters = dict(filters or {})
        gui_filter = active_filters.pop("__gui__", None)
        page_source = self._page_filter_source(tab_name, gui_filter)
        if page_source is not None:
            return page_source.tab_select(tab_name, selected, filters={**active_filters, "__gui__": gui_filter}, limit=bounded_limit)
        if self._is_links_core_tab(tab_name, gui_filter):
            source_backend = self.get_lazy_source_backend()
            if self._prefer_source_link_reads(source_backend) and hasattr(source_backend, "tab_select"):
                try:
                    source_filters = dict(active_filters)
                    if gui_filter is not None:
                        source_filters["__gui__"] = gui_filter
                    return source_backend.tab_select(tab_name, selected, filters=source_filters, limit=bounded_limit)
                except (AttributeError, NotImplementedError, ValueError):
                    pass
        relation = self._link_core_relation_for_tab(tab_name, gui_filter)
        if not relation:
            relation = _resolve_tab_relation(self.conn, tab_name, gui_filter, namespace=self.namespace)
        if not relation:
            response_rows = self._response_code_tab_rows(
                tab_name,
                gui_filter,
                active_filters,
                limit=bounded_limit,
                columns=selected,
            )
            if response_rows is not None:
                return iter(response_rows)
        if not relation:
            relation = self._link_core_relation_for_tab(tab_name, gui_filter)
        if relation:
            relation_columns = self._get_relation_columns(relation)
            column_map = {_normalize_key(column): column for column in relation_columns}
            resolved_columns = [column_map.get(_normalize_key(column)) for column in selected]
            if all(resolved_columns):
                sql, params, post_filters = _build_relation_query(relation, relation_columns, active_filters)
                if not post_filters:
                    select_sql = ", ".join(
                        f"{_quote_identifier(resolved)} AS {_quote_identifier(requested)}"
                        for requested, resolved in zip(selected, resolved_columns)
                        if resolved is not None
                    )
                    sql = f"SELECT {select_sql} FROM ({sql}) AS sf_projected_tab"
                    if bounded_limit is not None:
                        sql = f"{sql} LIMIT ?"
                        params = [*params, bounded_limit]
                    cursor = self.conn.execute(sql, params)
                    result_columns = [desc[0] for desc in cursor.description or []]
                    return (
                        {col: val for col, val in zip(result_columns, row)}
                        for row in iter_cursor_rows(cursor)
                    )

        source_backend = self.get_lazy_source_backend()
        if source_backend is not None and hasattr(source_backend, "tab_select"):
            try:
                source_filters = dict(active_filters)
                if gui_filter is not None:
                    source_filters["__gui__"] = gui_filter
                return source_backend.tab_select(tab_name, selected, filters=source_filters, limit=bounded_limit)
            except (AttributeError, NotImplementedError, ValueError):
                pass

        fallback_filters = dict(active_filters)
        if gui_filter is not None:
            fallback_filters["__gui__"] = gui_filter
        rows = self.tab_rows(tab_name, bounded_limit or 50, filters=fallback_filters) if bounded_limit is not None else self.get_tab(tab_name, filters=fallback_filters)
        return ({column: row.get(column) for column in selected} for row in rows)

    def raw(self, table: str) -> Iterator[dict[str, Any]]:
        relation = resolve_relation_name(self.conn, "raw", table, namespace=self.namespace)
        if not relation:
            self.ensure_raw_tables((table,))
            relation = resolve_relation_name(self.conn, "raw", table, namespace=self.namespace)
        if not relation:
            raise NotImplementedError(f"Raw table not available in DuckDB cache: {table}")
        return iter_relation_rows(self.conn, relation)

    def sql(self, query: str, params: Optional[Sequence[Any]] = None) -> Iterator[dict[str, Any]]:
        self._ensure_sql_relations(query)
        rewritten = self._rewrite_sql_relations(query)
        cursor = self.conn.execute(rewritten, list(params or []))
        columns = [desc[0] for desc in cursor.description or []]
        for row in iter_cursor_rows(cursor):
            yield {col: val for col, val in zip(columns, row)}

    def tab_columns(self, tab_name: str) -> list[str]:
        if self._is_links_core_tab(tab_name, None):
            source_backend = self.get_lazy_source_backend()
            if source_backend is not None and hasattr(source_backend, "tab_columns"):
                try:
                    return list(source_backend.tab_columns(tab_name))
                except (AttributeError, NotImplementedError, ValueError):
                    pass
        relation = self._link_core_relation_for_tab(tab_name, None)
        if not relation:
            relation = _resolve_tab_relation(self.conn, tab_name, None, namespace=self.namespace)
        if not relation:
            source_backend = self.get_lazy_source_backend()
            if source_backend is not None and hasattr(source_backend, "tab_columns"):
                try:
                    return list(source_backend.tab_columns(tab_name))
                except (AttributeError, NotImplementedError, ValueError):
                    pass
            self.ensure_tab(tab_name)
            relation = _resolve_tab_relation(self.conn, tab_name, None, namespace=self.namespace)
        if not relation:
            return []
        return self._get_relation_columns(relation)

    def ensure_internal(self) -> bool:
        if self._internal_relation:
            return True
        if not self.ensure_tab("internal_all"):
            return False
        relation = _resolve_tab_relation(self.conn, "internal_all", None, namespace=self.namespace)
        if not relation:
            return False
        self._internal_relation = relation
        self._internal_columns = self._get_relation_columns(relation)
        self._internal_column_map = {col.lower(): col for col in self._internal_columns}
        return True

    def ensure_helper_relation(self, helper_name: str) -> str | None:
        relation = _helper_relation_name(helper_name, namespace=self.namespace)
        if _helper_relation_ready(self.conn, helper_name, namespace=self.namespace):
            return relation
        rows = self._helper_rows(helper_name)
        if rows is None:
            return None
        conn = self.conn.cursor()
        try:
            _ensure_metadata_tables(conn)
            if _relation_exists(conn, relation):
                _drop_relation(conn, relation)
            if not _write_relation(conn, relation, rows):
                if str(helper_name).strip().lower() != "title_meta_issues":
                    return None
                _create_empty_helper_relation(conn, relation, _TITLE_META_SCHEMA)
            _store_helper_metadata(conn, helper_name, relation, namespace=self.namespace)
        finally:
            conn.close()
        return relation if _relation_exists(self.conn, relation) else None

    def ensure_raw_tables(self, tables: Sequence[str]) -> bool:
        requested = tuple(str(table).strip().upper() for table in tables if str(table).strip())
        if not requested:
            return True
        missing = [
            name
            for name in requested
            if not resolve_relation_name(self.conn, "raw", name, namespace=self.namespace)
        ]
        if not missing:
            return True
        return self._materialize_exports(tables=missing)

    def ensure_chain_helpers(self) -> bool:
        helper_names = (
            "chain_url_info",
            "redirect_edges",
            "canonical_edges",
            "chain_inlinks",
        )
        if all(
            _helper_relation_ready(self.conn, name, namespace=self.namespace)
            for name in helper_names
        ):
            return True

        source_backend = self.get_lazy_source_backend()
        if source_backend is None:
            return False

        try:
            helper_rows = _build_chain_helper_bundle_from_source(source_backend)
        except Exception:
            return False

        conn = self.conn.cursor()
        try:
            _ensure_metadata_tables(conn)
            for helper_name in helper_names:
                relation = _helper_relation_name(helper_name, namespace=self.namespace)
                if _helper_relation_ready(conn, helper_name, namespace=self.namespace):
                    continue
                if _relation_exists(conn, relation):
                    _drop_relation(conn, relation)
                rows = helper_rows.get(helper_name, [])
                if rows:
                    _write_relation(conn, relation, rows)
                else:
                    _create_empty_helper_relation(conn, relation, _CHAIN_HELPER_SCHEMAS[helper_name])
                _store_helper_metadata(conn, helper_name, relation, namespace=self.namespace)
        finally:
            conn.close()

        return all(
            _helper_relation_ready(self.conn, name, namespace=self.namespace)
            for name in helper_names
        )

    def ensure_tab(self, tab_name: str, *, gui_filter: Any = None) -> bool:
        candidates = _tab_export_candidates(tab_name, gui_filter)
        if any(resolve_relation_name(self.conn, "tab", candidate, namespace=self.namespace) for candidate in candidates):
            return True
        for candidate in candidates:
            if self._materialize_exports(tabs=(candidate,)):
                if resolve_relation_name(self.conn, "tab", candidate, namespace=self.namespace):
                    return True
        return False

    def _iter_relation(
        self,
        relation_name: str,
        filters: Optional[dict[str, Any]] = None,
    ) -> Iterator[dict[str, Any]]:
        relation_columns = self._get_relation_columns(relation_name)
        sql, params, post_filters = _build_relation_query(relation_name, relation_columns, filters)
        cursor = self.conn.execute(sql, params)
        columns = [desc[0] for desc in cursor.description or relation_columns]
        for row in iter_cursor_rows(cursor):
            record = {col: val for col, val in zip(columns, row)}
            if post_filters and not _row_matches(record, post_filters):
                continue
            yield record

    def _iter_raw_links(self, direction: str, url: str) -> Iterator[dict[str, Any]]:
        self.ensure_raw_tables(("APP.URLS", "APP.LINKS", "APP.UNIQUE_URLS"))
        urls_relation = resolve_relation_name(self.conn, "raw", "APP.URLS", namespace=self.namespace)
        links_relation = resolve_relation_name(self.conn, "raw", "APP.LINKS", namespace=self.namespace)
        unique_urls_relation = resolve_relation_name(self.conn, "raw", "APP.UNIQUE_URLS", namespace=self.namespace)
        if not urls_relation or not links_relation or not unique_urls_relation:
            raise NotImplementedError("DuckDB cache does not include the raw link relations.")

        if direction == "in":
            where_clause = "d.ENCODED_URL = ?"
            select_address = "d.ENCODED_URL AS destination_url"
        else:
            where_clause = "s.ENCODED_URL = ?"
            select_address = "d.ENCODED_URL AS destination_url"
        sql = f"""
            SELECT
                s.ENCODED_URL AS source_url,
                {select_address},
                l.ALT_TEXT AS alt_text,
                l.LINK_TEXT AS anchor_text,
                u.RESPONSE_CODE AS destination_status_code,
                u.RESPONSE_MSG AS destination_status,
                l.NOFOLLOW AS nofollow,
                l.UGC AS ugc,
                l.SPONSORED AS sponsored,
                l.NOOPENER AS noopener,
                l.NOREFERRER AS noreferrer,
                l.TARGET AS target_value,
                l.PATH_TYPE AS path_type,
                l.ELEMENT_PATH AS element_path,
                l.ELEMENT_POSITION AS element_position,
                l.HREF_LANG AS href_lang,
                l.LINK_TYPE AS link_type,
                l.SCOPE AS scope_value,
                l.ORIGIN AS origin_value
            FROM {links_relation} l
            JOIN {unique_urls_relation} s ON l.SRC_ID = s.ID
            JOIN {unique_urls_relation} d ON l.DST_ID = d.ID
            LEFT JOIN {urls_relation} u ON u.ENCODED_URL = d.ENCODED_URL
            WHERE {where_clause}
            ORDER BY s.ENCODED_URL, d.ENCODED_URL, l.LINK_TEXT
        """
        cursor = self.conn.execute(sql, [url])
        columns = [desc[0] for desc in cursor.description or []]
        for row in iter_cursor_rows(cursor):
            yield _shape_raw_link_row({col: val for col, val in zip(columns, row)})

    def _get_relation_columns(self, relation_name: str) -> list[str]:
        schema_name, _, table_name = relation_name.partition(".")
        if not table_name:
            schema_name, table_name = "main", schema_name
        cursor = self.conn.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE lower(table_schema) = lower(?)
              AND lower(table_name) = lower(?)
            ORDER BY ordinal_position
            """,
            [schema_name, table_name],
        )
        return [str(row[0]) for row in cursor.fetchall()]

    def _link_core_relation_for_tab(self, tab_name: str, gui_filter: Any = None) -> Optional[str]:
        if not self._is_links_core_tab(tab_name, gui_filter):
            return None
        return self.ensure_helper_relation("links_core")

    def _is_links_core_tab(self, tab_name: str, gui_filter: Any = None) -> bool:
        if gui_filter is not None:
            return False
        normalized = normalize_name(tab_name)
        if normalized and not normalized.endswith(".csv"):
            normalized = f"{normalized}.csv"
        return normalized in _LINKS_CORE_TAB_NAMES

    def _prefer_source_link_reads(self, source_backend: Any) -> bool:
        if source_backend is None:
            return False
        preference = getattr(source_backend, "prefers_source_link_reads", None)
        if callable(preference):
            return bool(preference())
        return bool(preference)

    def _tab_count_query(
        self,
        tab_name: str,
        filters: Optional[dict[str, Any]] = None,
    ) -> Optional[tuple[str, list[Any]]]:
        active_filters = dict(filters or {})
        gui_filter = active_filters.pop("__gui__", None)
        if is_hreflang_page_filter(tab_name, gui_filter):
            return None  # tab_count routes this to pages, not a cached link report.
        relation = _resolve_tab_relation(self.conn, tab_name, gui_filter, namespace=self.namespace)
        if not relation:
            relation = self._internal_basic_relation_for_tab_count(tab_name, gui_filter, active_filters)
        if not relation:
            relation = self._link_core_relation_for_tab(tab_name, gui_filter)
        if not relation:
            return None
        columns = self._get_relation_columns(relation)
        sql, params, post_filters = _build_relation_query(relation, columns, active_filters)
        if post_filters:
            return None
        return sql, params

    def _internal_basic_relation_for_tab_count(
        self,
        tab_name: str,
        gui_filter: Any,
        filters: Optional[dict[str, Any]],
    ) -> Optional[str]:
        if gui_filter is not None:
            return None
        normalized = normalize_name(tab_name)
        if normalized and not normalized.endswith(".csv"):
            normalized = f"{normalized}.csv"
        if normalized != "internal_all.csv":
            return None
        return self._basic_internal_relation(filters)

    def _internal_basic_count_for_response_tab(
        self,
        tab_name: str,
        gui_filter: Any,
        filters: Optional[dict[str, Any]],
    ) -> Optional[int]:
        if gui_filter is not None:
            return None
        normalized = normalize_name(tab_name)
        if normalized and not normalized.endswith(".csv"):
            normalized = f"{normalized}.csv"
        status_predicate = {
            "response_codes_internal_all.csv": None,
            "response_codes_internal_success_(2xx).csv": 'TRY_CAST("Status Code" AS INTEGER) BETWEEN 200 AND 299',
            "response_codes_internal_redirection_(3xx).csv": 'TRY_CAST("Status Code" AS INTEGER) BETWEEN 300 AND 399',
            "response_codes_internal_client_error_(4xx).csv": 'TRY_CAST("Status Code" AS INTEGER) BETWEEN 400 AND 499',
            "response_codes_internal_server_error_(5xx).csv": 'TRY_CAST("Status Code" AS INTEGER) BETWEEN 500 AND 599',
            _NO_RESPONSE_TAB: _NO_RESPONSE_PREDICATE,
        }.get(normalized)
        if normalized not in {
            "response_codes_internal_all.csv",
            "response_codes_internal_success_(2xx).csv",
            "response_codes_internal_redirection_(3xx).csv",
            "response_codes_internal_client_error_(4xx).csv",
            "response_codes_internal_server_error_(5xx).csv",
            _NO_RESPONSE_TAB,
        }:
            return None
        # Only "internal_common" says which URLs robots.txt blocked.
        relation = (
            self.ensure_helper_relation("internal_common")
            if normalized == _NO_RESPONSE_TAB
            else self._basic_internal_relation(filters)
        )
        if not relation:
            return None
        columns = self._get_relation_columns(relation)
        sql, params, post_filters = _build_relation_query(relation, columns, filters)
        if post_filters:
            return None
        if status_predicate:
            sql = f"SELECT * FROM ({sql}) AS sf_response_tab WHERE {status_predicate}"
        row = self.conn.execute(f"SELECT COUNT(*) FROM ({sql}) AS sf_count", params).fetchone()
        return int(row[0]) if row else 0

    def _response_code_tab_rows(
        self,
        tab_name: str,
        gui_filter: Any,
        filters: Optional[dict[str, Any]],
        *,
        limit: Optional[int] = None,
        columns: Optional[Sequence[str]] = None,
    ) -> Optional[list[dict[str, Any]]]:
        if gui_filter is not None:
            return None
        normalized = normalize_name(tab_name)
        if normalized and not normalized.endswith(".csv"):
            normalized = f"{normalized}.csv"
        status_predicate = {
            "response_codes_internal_all.csv": None,
            "response_codes_internal_success_(2xx).csv": 'TRY_CAST("Status Code" AS INTEGER) BETWEEN 200 AND 299',
            "response_codes_internal_redirection_(3xx).csv": 'TRY_CAST("Status Code" AS INTEGER) BETWEEN 300 AND 399',
            "response_codes_internal_client_error_(4xx).csv": 'TRY_CAST("Status Code" AS INTEGER) BETWEEN 400 AND 499',
            "response_codes_internal_server_error_(5xx).csv": 'TRY_CAST("Status Code" AS INTEGER) BETWEEN 500 AND 599',
            _NO_RESPONSE_TAB: _NO_RESPONSE_PREDICATE,
        }.get(normalized)
        if normalized not in {
            "response_codes_internal_all.csv",
            "response_codes_internal_success_(2xx).csv",
            "response_codes_internal_redirection_(3xx).csv",
            "response_codes_internal_client_error_(4xx).csv",
            "response_codes_internal_server_error_(5xx).csv",
            _NO_RESPONSE_TAB,
        }:
            return None
        relation = self.ensure_helper_relation("internal_common")
        if not relation:
            return None
        relation_columns = self._get_relation_columns(relation)
        sql, params, post_filters = _build_relation_query(relation, relation_columns, filters)
        if post_filters:
            return None
        if status_predicate:
            sql = f"SELECT * FROM ({sql}) AS sf_response_tab WHERE {status_predicate}"
        selected_columns = list(columns) if columns is not None else [
            "Address",
            "Status Code",
            "Indexability",
            "Indexability Status",
            "Redirect URL",
            "Redirect Type",
        ]
        available = [column for column in selected_columns if column in relation_columns]
        if not available:
            return []
        select_sql = ", ".join(_quote_identifier(column) for column in available)
        sql = f"SELECT {select_sql} FROM ({sql}) AS sf_response_rows"
        if limit is not None:
            sql = f"{sql} LIMIT ?"
            params = [*params, max(0, int(limit))]
        cursor = self.conn.execute(sql, params)
        result_columns = [desc[0] for desc in cursor.description or []]
        return [
            {col: val for col, val in zip(result_columns, row)}
            for row in iter_cursor_rows(cursor)
        ]

    def _basic_internal_relation(self, filters: Optional[dict[str, Any]]) -> str | None:
        if self._internal_relation:
            return None
        filter_keys = {
            _normalize_key(str(key))
            for key in dict(filters or {}).keys()
            if not str(key).startswith("__")
        }
        if filter_keys - {"address", "status_code"}:
            return None
        return self.ensure_helper_relation("internal_basic")

    def _basic_internal_relation_for_column(self, column: str) -> str | None:
        if self._internal_relation:
            return None
        if _normalize_key(column) not in {"address", "status_code"}:
            return None
        return self.ensure_helper_relation("internal_basic")

    def _helper_rows(self, helper_name: str) -> Iterator[dict[str, Any]] | None:
        source_backend = self.get_lazy_source_backend()
        if source_backend is None:
            return None
        normalized = str(helper_name).strip().lower()
        if normalized == "internal_basic":
            return _iter_internal_basic_rows_from_source(source_backend)
        if normalized == "internal_common":
            return _iter_internal_common_rows_from_source(source_backend)
        if normalized == "links_core":
            return _iter_links_core_rows_from_source(source_backend)
        if normalized == "title_meta_issues":
            from screamingfrog.crawl import _follows_filter_rules

            if not _follows_filter_rules(source_backend):
                return None
            return _iter_title_meta_rows_from_source(source_backend)
        if normalized in _CHAIN_HELPER_SCHEMAS:
            bundle = _build_chain_helper_bundle_from_source(source_backend)
            return iter(bundle.get(normalized, ()))
        return None

    def _materialize_exports(
        self,
        *,
        tables: Sequence[str] = (),
        tabs: Sequence[str] = (),
    ) -> bool:
        source_backend = self.get_lazy_source_backend()
        if source_backend is None:
            return False
        requested_tables = tuple(str(name).strip().upper() for name in tables if str(name).strip())
        requested_tabs = tuple(str(name).strip() for name in tabs if str(name).strip())
        if not requested_tables and not requested_tabs:
            return True
        conn = self.conn.cursor()
        try:
            for tab_name in requested_tabs or ():
                try:
                    export_duckdb_from_backend(
                        source_backend,
                        self.db_path,
                        tables=(),
                        tabs=(tab_name,),
                        if_exists="auto",
                        source_label=self._lazy_source_label,
                        namespace=self.namespace,
                        _connection=conn,
                    )
                except (FileNotFoundError, NotImplementedError, ValueError):
                    continue
            if requested_tables:
                export_duckdb_from_backend(
                    source_backend,
                    self.db_path,
                    tables=requested_tables,
                    tabs=(),
                    if_exists="auto",
                    source_label=self._lazy_source_label,
                    namespace=self.namespace,
                    _connection=conn,
                )
        finally:
            conn.close()
        return True

    def get_lazy_source_backend(self) -> Any | None:
        if self._lazy_source_backend is not None:
            return self._lazy_source_backend
        if self._lazy_source_backend_factory is None:
            return None
        self._lazy_source_backend = self._lazy_source_backend_factory()
        return self._lazy_source_backend

    def _open_connection(self) -> None:
        # Lazy exports write through child cursors on this connection.  Keeping
        # the parent alive means an iterator already reading another relation
        # is not invalidated when a missing tab/helper is materialized.
        self.conn = self._duckdb.connect(str(self.db_path))

    def close(self) -> None:
        conn = getattr(self, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        self.conn = None
        source = getattr(self, "_lazy_source_backend", None)
        close_source = getattr(source, "close", None)
        if callable(close_source):
            close_source()
        self._lazy_source_backend = None

    def _resolve_namespace(self, namespace: str | None) -> str:
        requested = str(namespace or "").strip().lower()
        namespaces = list_duckdb_namespaces(self.db_path)
        if requested:
            if namespaces and requested not in namespaces:
                raise ValueError(
                    f"DuckDB namespace not found: {requested}. Available namespaces: {', '.join(namespaces)}"
                )
            return requested
        if len(namespaces) <= 1:
            return namespaces[0] if namespaces else ""
        available = ", ".join(namespace or "<default>" for namespace in namespaces)
        raise ValueError(
            f"DuckDB file contains multiple crawl namespaces ({available}). Pass namespace=... to select one."
        )

    def _ensure_sql_relations(self, query: str) -> None:
        raw_tables = {
            f"APP.{table_name.upper()}"
            for table_name in re.findall(
                r"(?i)\bAPP\s*\.\s*([A-Za-z_][\w$]*)\b", str(query)
            )
        }
        if raw_tables:
            self.ensure_raw_tables(sorted(raw_tables))

    def _rewrite_sql_relations(self, query: str) -> str:
        def replace(match: re.Match[str]) -> str:
            table = f"APP.{match.group(1).upper()}"
            relation = resolve_relation_name(self.conn, "raw", table, namespace=self.namespace)
            return relation or match.group(0)

        return re.sub(r"(?i)\bAPP\s*\.\s*([A-Za-z_][\w$]*)\b", replace, str(query))


def _build_relation_query(
    relation_name: str,
    columns: Sequence[str],
    filters: Optional[dict[str, Any]],
) -> tuple[str, list[Any], dict[str, Any]]:
    sql = f"SELECT * FROM {relation_name}"
    if not filters:
        return sql, [], {}

    column_map = {_normalize_key(column): column for column in columns}
    where_parts: list[str] = []
    params: list[Any] = []
    post_filters: dict[str, Any] = {}
    for key, expected in dict(filters).items():
        if str(key).startswith("__"):
            continue
        column = column_map.get(_normalize_key(str(key)))
        if not column or callable(expected):
            post_filters[_normalize_key(str(key))] = expected
            continue
        quoted = _quote_identifier(column)
        if isinstance(expected, (list, tuple, set)):
            values = list(expected)
            if not values:
                where_parts.append("1=0")
                continue
            where_parts.append(f"{quoted} IN ({', '.join('?' for _ in values)})")
            params.extend(values)
            continue
        if expected is None:
            where_parts.append(f"({quoted} IS NULL OR TRIM(CAST({quoted} AS VARCHAR)) = '')")
            continue
        where_parts.append(f"{quoted} = ?")
        params.append(expected)
    if where_parts:
        sql = f"{sql} WHERE {' AND '.join(where_parts)}"
    return sql, params, post_filters


def _row_matches(row: dict[str, Any], filters: dict[str, Any]) -> bool:
    lookup = {_normalize_key(key): value for key, value in row.items()}
    for key, expected in filters.items():
        actual = lookup.get(key)
        if not filter_value_matches(actual, expected):
            return False
    return True


def _shape_raw_link_row(row: dict[str, Any]) -> dict[str, Any]:
    nofollow = _to_bool(_row_value(row, "nofollow"))
    ugc = _to_bool(_row_value(row, "ugc"))
    sponsored = _to_bool(_row_value(row, "sponsored"))
    noopener = _to_bool(_row_value(row, "noopener"))
    noreferrer = _to_bool(_row_value(row, "noreferrer"))
    follow = None if nofollow is None else not nofollow
    destination = _row_value(row, "destination_url")
    return {
        "Type": _link_type_name(_row_value(row, "link_type")),
        "Source": _row_value(row, "source_url"),
        "Address": destination,
        "Destination": destination,
        "Alt Text": _row_value(row, "alt_text"),
        "Anchor": _row_value(row, "anchor_text"),
        "Status Code": _row_value(row, "destination_status_code"),
        "Status": _row_value(row, "destination_status"),
        "Follow": follow,
        "Target": _row_value(row, "target_value"),
        "Rel": _rel_value(nofollow, ugc, sponsored, noopener, noreferrer),
        "Path Type": _row_value(row, "path_type"),
        "Link Path": _row_value(row, "element_path"),
        "Link Position": _row_value(row, "element_position"),
        "hreflang": _row_value(row, "href_lang"),
        "Link Type": _row_value(row, "link_type"),
        "Scope": _row_value(row, "scope_value"),
        "Origin": _row_value(row, "origin_value"),
        "NoFollow": nofollow,
        "UGC": ugc,
        "Sponsored": sponsored,
        "Noopener": noopener,
        "Noreferrer": noreferrer,
    }


def _iter_internal_basic_rows_from_source(source_backend: Any) -> Iterator[dict[str, Any]]:
    sql = """
        SELECT
            ENCODED_URL AS "Address",
            RESPONSE_CODE AS "Status Code"
        FROM APP.URLS
        WHERE IS_INTERNAL = TRUE
        ORDER BY ENCODED_URL
    """
    if hasattr(source_backend, "sql"):
        try:
            for result in source_backend.sql(sql):
                # Native SQLite reads report column names in upper case.
                row = {str(key).upper(): value for key, value in result.items()}
                yield {
                    "Address": row.get("ADDRESS") or row.get("ENCODED_URL"),
                    "Status Code": row.get("STATUS CODE")
                    if "STATUS CODE" in row
                    else row.get("STATUS_CODE", row.get("RESPONSE_CODE")),
                }
            return
        except Exception:
            pass
    if hasattr(source_backend, "get_internal"):
        try:
            for page in source_backend.get_internal():
                address = getattr(page, "address", None)
                if not address:
                    continue
                yield {
                    "Address": address,
                    "Status Code": getattr(page, "status_code", None),
                }
            return
        except Exception:
            pass
    if not hasattr(source_backend, "raw"):
        return
    for row in source_backend.raw("APP.URLS"):
        is_internal = row.get("IS_INTERNAL")
        if is_internal is False or is_internal == 0:
            continue
        address = row.get("ENCODED_URL") or row.get("Address")
        if not address:
            continue
        yield {
            "Address": address,
            "Status Code": row.get("RESPONSE_CODE", row.get("Status Code")),
        }


def _first_internal_value(data: dict[str, Any], candidates: Sequence[str]) -> Any:
    for candidate in candidates:
        if candidate in data:
            value = data.get(candidate)
            if value is not None:
                return value
        lowered = str(candidate).lower()
        if lowered in data:
            value = data.get(lowered)
            if value is not None:
                return value
    return None


def _iter_internal_common_rows_from_source(source_backend: Any) -> Iterator[dict[str, Any]]:
    projected_internal = getattr(source_backend, "iter_internal_projection", None)
    if callable(projected_internal):
        try:
            yield from projected_internal(
                [field_name for field_name, _candidates in _INTERNAL_COMMON_FIELD_CANDIDATES]
            )
            return
        except Exception:
            pass

    if (
        hasattr(source_backend, "_conn")
        and hasattr(source_backend, "_table")
        and hasattr(source_backend, "_internal_alias_map")
        and hasattr(source_backend, "_internal_expr_selects")
    ):
        try:
            yield from _iter_internal_common_rows_from_derby_source(source_backend)
            return
        except Exception:
            pass

    for page in source_backend.get_internal():
        data = dict(getattr(page, "data", {}) or {})
        address = getattr(page, "address", None) or _first_internal_value(
            data, ("Address", "ENCODED_URL")
        )
        if not address:
            continue
        row: dict[str, Any] = {"Address": address}
        status_code = getattr(page, "status_code", None)
        if status_code is None:
            status_code = _first_internal_value(data, ("Status Code", "RESPONSE_CODE"))
        row["Status Code"] = status_code
        for field_name, candidates in _INTERNAL_COMMON_FIELD_CANDIDATES:
            if field_name == "Address":
                continue
            if field_name == "Status Code":
                continue
            row[field_name] = _first_internal_value(data, candidates)
        yield row


def _iter_internal_common_rows_from_derby_source(source_backend: Any) -> Iterator[dict[str, Any]]:
    from screamingfrog.backends.derby_backend import (
        _extract_header_value,
        _header_extract_column,
        _headers_from_blob,
        _parse_link_headers,
        _resolve_column_name,
    )

    table_alias = "sf_internal_common"
    internal_columns = list(getattr(source_backend, "_internal_columns", []) or [])
    internal_db_lookup = {
        normalize_name(str(column)): str(column) for column in internal_columns if str(column).strip()
    }
    alias_lookup = {
        normalize_name(str(csv_col)): str(db_col)
        for csv_col, db_col in dict(getattr(source_backend, "_internal_alias_map", {}) or {}).items()
        if str(csv_col).strip() and str(db_col).strip()
    }
    expr_lookup = {
        normalize_name(str(csv_col)): str(expr)
        for _alias, csv_col, expr in list(getattr(source_backend, "_internal_expr_selects", []) or [])
        if str(csv_col).strip() and str(expr).strip()
    }
    unavailable_exprs = set(getattr(source_backend, "_internal_unavailable_expr_keys", set()) or set())
    header_lookup = {
        normalize_name(str(csv_col)): dict(extract)
        for csv_col, extract in dict(getattr(source_backend, "_internal_header_extract_map", {}) or {}).items()
        if str(csv_col).strip()
    }

    select_parts: list[str] = []
    output_specs: list[tuple[str, str, str | None, dict[str, Any] | None]] = []
    direct_aliases: dict[str, str] = {}

    def ensure_direct(column_name: str) -> str:
        actual = str(column_name)
        alias = direct_aliases.get(actual)
        if alias:
            return alias
        alias = f"SF_DIRECT_{len(direct_aliases)}"
        select_parts.append(f'{table_alias}."{actual}" AS {alias}')
        direct_aliases[actual] = alias
        return alias

    for field_name, candidates in _INTERNAL_COMMON_FIELD_CANDIDATES:
        selected_alias: str | None = None
        selected_extract: dict[str, Any] | None = None
        selected_mode = "null"

        for candidate in candidates:
            candidate_key = normalize_name(candidate)
            direct_column = alias_lookup.get(candidate_key) or internal_db_lookup.get(candidate_key)
            if direct_column:
                selected_alias = ensure_direct(direct_column)
                selected_mode = "direct"
                break
            if candidate_key in expr_lookup and candidate_key not in unavailable_exprs:
                selected_alias = f"SF_EXPR_{len(output_specs)}"
                select_parts.append(
                    f"{source_backend._rewrite_internal_expression(expr_lookup[candidate_key], table_alias)} AS {selected_alias}"
                )
                selected_mode = "expr"
                break
            extract = header_lookup.get(candidate_key)
            if extract:
                blob_col = _header_extract_column(extract)
                actual_blob_col = _resolve_column_name(internal_columns, blob_col)
                if not actual_blob_col:
                    continue
                selected_alias = ensure_direct(actual_blob_col)
                selected_extract = extract
                selected_mode = "header"
                break

        output_specs.append((field_name, selected_mode, selected_alias, selected_extract))

    if not select_parts:
        return

    where_sql = ""
    internal_clause = getattr(source_backend, "_internal_only_clause", lambda: None)()
    if internal_clause:
        where_sql = f" WHERE {internal_clause}"
    sql = (
        f"SELECT {', '.join(select_parts)} "
        f"FROM {source_backend._table} {table_alias}{where_sql} "
        f"ORDER BY {table_alias}.ENCODED_URL"
    )
    cursor = source_backend._conn.cursor()
    cursor.execute(sql)
    columns = [desc[0] for desc in cursor.description or []]

    for row in iter_cursor_rows(cursor):
        data = {col: val for col, val in zip(columns, row)}
        parsed_headers: dict[str, dict[str, list[str]]] = {}
        parsed_links: dict[str, list[dict[str, Any]]] = {}
        projected: dict[str, Any] = {}
        for field_name, mode, alias, extract in output_specs:
            if mode in {"direct", "expr"} and alias:
                projected[field_name] = data.get(alias)
                continue
            if mode == "header" and alias and extract:
                if alias not in parsed_headers:
                    parsed_headers[alias] = _headers_from_blob(data.get(alias))
                    parsed_links[alias] = (
                        _parse_link_headers(parsed_headers[alias].get("link", []))
                        if parsed_headers[alias]
                        else []
                    )
                projected[field_name] = _extract_header_value(
                    extract,
                    parsed_headers.get(alias, {}),
                    parsed_links.get(alias, []),
                )
                continue
            projected[field_name] = None
        if projected.get("Address"):
            yield projected


def _iter_links_core_rows_from_source(source_backend: Any) -> Iterator[dict[str, Any]]:
    sql = """
        SELECT
            s.ENCODED_URL AS source_url,
            d.ENCODED_URL AS destination_url,
            l.ALT_TEXT AS alt_text,
            l.LINK_TEXT AS anchor_text,
            u.RESPONSE_CODE AS destination_status_code,
            u.RESPONSE_MSG AS destination_status,
            l.NOFOLLOW AS nofollow,
            l.UGC AS ugc,
            l.SPONSORED AS sponsored,
            l.NOOPENER AS noopener,
            l.NOREFERRER AS noreferrer,
            l.TARGET AS target_value,
            l.PATH_TYPE AS path_type,
            l.ELEMENT_PATH AS element_path,
            l.ELEMENT_POSITION AS element_position,
            l.HREF_LANG AS href_lang,
            l.LINK_TYPE AS link_type,
            l.SCOPE AS scope_value,
            l.ORIGIN AS origin_value
        FROM APP.LINKS l
        JOIN APP.UNIQUE_URLS s ON l.SRC_ID = s.ID
        JOIN APP.UNIQUE_URLS d ON l.DST_ID = d.ID
        LEFT JOIN APP.URLS u ON u.ENCODED_URL = d.ENCODED_URL
    """
    if hasattr(source_backend, "sql"):
        try:
            for row in source_backend.sql(sql):
                yield _shape_raw_link_row(dict(row))
            return
        except Exception:
            pass
    if not hasattr(source_backend, "raw"):
        return
    urls = {
        str(row.get("ENCODED_URL")): row for row in source_backend.raw("APP.URLS") if row.get("ENCODED_URL")
    }
    unique_urls: dict[Any, str] = {}
    for row in source_backend.raw("APP.UNIQUE_URLS"):
        if row.get("ID") is None or row.get("ENCODED_URL") is None:
            continue
        unique_urls[row.get("ID")] = str(row.get("ENCODED_URL"))
    for row in source_backend.raw("APP.LINKS"):
        source_url = unique_urls.get(row.get("SRC_ID"))
        destination_url = unique_urls.get(row.get("DST_ID"))
        if not source_url or not destination_url:
            continue
        destination_data = urls.get(destination_url, {})
        yield _shape_raw_link_row(
            {
                "source_url": source_url,
                "destination_url": destination_url,
                "alt_text": row.get("ALT_TEXT"),
                "anchor_text": row.get("LINK_TEXT"),
                "destination_status_code": destination_data.get("RESPONSE_CODE"),
                "destination_status": destination_data.get("RESPONSE_MSG"),
                "nofollow": row.get("NOFOLLOW"),
                "ugc": row.get("UGC"),
                "sponsored": row.get("SPONSORED"),
                "noopener": row.get("NOOPENER"),
                "noreferrer": row.get("NOREFERRER"),
                "target_value": row.get("TARGET"),
                "path_type": row.get("PATH_TYPE"),
                "element_path": row.get("ELEMENT_PATH"),
                "element_position": row.get("ELEMENT_POSITION"),
                "href_lang": row.get("HREF_LANG"),
                "link_type": row.get("LINK_TYPE"),
                "scope_value": row.get("SCOPE"),
                "origin_value": row.get("ORIGIN"),
            }
        )


_TITLE_META_SCHEMA: tuple[tuple[str, str], ...] = (("Address", "VARCHAR"), ("Issue", "VARCHAR"))


def _iter_title_meta_rows_from_source(source_backend: Any) -> Iterator[dict[str, Any]]:
    """What ``title_meta_audit()`` answers on the source, for a cache without one."""
    from screamingfrog.crawl import Crawl

    yield from Crawl(source_backend).title_meta_audit()


_CHAIN_HELPER_SCHEMAS: dict[str, tuple[tuple[str, str], ...]] = {
    "chain_url_info": (
        ("url", "VARCHAR"),
        ("response_code", "BIGINT"),
        ("response_msg", "VARCHAR"),
        ("content_type", "VARCHAR"),
    ),
    "redirect_edges": (
        ("source_url", "VARCHAR"),
        ("target_url", "VARCHAR"),
        ("redirect_type", "VARCHAR"),
        ("temp_redirect", "BOOLEAN"),
    ),
    "canonical_edges": (
        ("source_url", "VARCHAR"),
        ("target_url", "VARCHAR"),
    ),
    "chain_inlinks": (
        ("destination_url", "VARCHAR"),
        ("source_url", "VARCHAR"),
        ("alt_text", "VARCHAR"),
        ("anchor_text", "VARCHAR"),
        ("element_path", "VARCHAR"),
        ("element_position", "BIGINT"),
    ),
}


def _create_empty_helper_relation(
    conn: Any,
    relation_name: str,
    columns: Sequence[tuple[str, str]],
) -> None:
    conn.execute(f"DROP TABLE IF EXISTS {relation_name}")
    column_sql = ", ".join(f'{_quote_identifier(name)} {dtype}' for name, dtype in columns)
    conn.execute(f"CREATE TABLE {relation_name} ({column_sql})")


def _build_chain_helper_bundle_from_source(source_backend: Any) -> dict[str, list[dict[str, Any]]]:
    try:
        from screamingfrog.backends.derby_backend import (  # type: ignore
            REDIRECT_LINK_TYPE,
            _extract_link_rel,
            _headers_from_blob,
            _parse_link_headers,
            _strip_default_port,
        )
    except Exception:
        return {name: [] for name in _CHAIN_HELPER_SCHEMAS}

    def normalize_target(base: str, target: Any) -> str | None:
        if target is None:
            return None
        text = str(target).strip()
        if not text:
            return None
        return _strip_default_port(urljoin(base, text))

    url_rows = list(_iter_chain_source_url_rows(source_backend))
    link_rows = list(_iter_chain_source_link_rows(source_backend))

    # SF persists response headers only when the crawl enabled "Store HTTP
    # Headers" (off by default), so the Location-based lookup below finds
    # nothing on a normal crawl and every redirect silently lost its
    # destination. The edge itself is always recorded in APP.LINKS under
    # REDIRECT_LINK_TYPE, and link_rows is already loaded, so this costs no I/O.
    link_redirect_targets: dict[str, str] = {}
    for row in link_rows:
        if _to_int(row.get("link_type")) != REDIRECT_LINK_TYPE:
            continue
        source_url = str(row.get("source_url") or "").strip()
        destination_url = str(row.get("destination_url") or "").strip()
        if source_url and destination_url:
            link_redirect_targets.setdefault(source_url, destination_url)

    chain_url_info: list[dict[str, Any]] = []
    redirect_edges: list[dict[str, Any]] = []
    header_canonicals: dict[str, str] = {}

    for row in url_rows:
        url = str(row.get("url") or "").strip()
        if not url:
            continue
        chain_url_info.append(
            {
                "url": url,
                "response_code": row.get("response_code"),
                "response_msg": row.get("response_msg"),
                "content_type": row.get("content_type"),
            }
        )
        headers = _headers_from_blob(row.get("headers_blob")) or {}
        code = _to_int(row.get("response_code"))
        target_url: str | None = None
        redirect_type: str | None = None
        temp_redirect = False
        if code is not None and 300 <= code < 400:
            locations = headers.get("location", [])
            if locations:
                target_url = normalize_target(url, locations[0])
            if not target_url:
                target_url = normalize_target(url, link_redirect_targets.get(url))
            if target_url:
                redirect_type = "HTTP Redirect"
                temp_redirect = code in {302, 303, 307}
        if not target_url and _to_int(row.get("num_metarefresh")):
            target_url = normalize_target(url, row.get("meta_url_1") or row.get("meta_url_2"))
            if target_url:
                redirect_type = "Meta Refresh"
        if target_url and target_url != url:
            redirect_edges.append(
                {
                    "source_url": url,
                    "target_url": target_url,
                    "redirect_type": redirect_type,
                    "temp_redirect": temp_redirect,
                }
            )

        parsed_links = _parse_link_headers(headers.get("link", [])) if headers else []
        canonical = normalize_target(url, _extract_link_rel(parsed_links, "canonical"))
        if canonical and canonical != url:
            header_canonicals[url] = canonical

    canonical_candidates: dict[str, str] = {}
    first_inlinks: dict[str, dict[str, Any]] = {}
    for row in link_rows:
        source_url = str(row.get("source_url") or "").strip()
        destination_url = str(row.get("destination_url") or "").strip()
        if not source_url or not destination_url:
            continue
        if _to_int(row.get("link_type")) == 6:
            existing = canonical_candidates.get(source_url)
            if existing is None or destination_url < existing:
                canonical_candidates[source_url] = destination_url
        current = first_inlinks.get(destination_url)
        candidate = {
            "destination_url": destination_url,
            "source_url": source_url,
            "alt_text": row.get("alt_text"),
            "anchor_text": row.get("anchor_text"),
            "element_path": row.get("element_path"),
            "element_position": row.get("element_position"),
        }
        if current is None or _chain_inlink_sort_key(candidate) < _chain_inlink_sort_key(current):
            first_inlinks[destination_url] = candidate

    canonical_edges = [
        {"source_url": source_url, "target_url": target_url}
        for source_url, target_url in sorted(canonical_candidates.items())
    ]
    for source_url, target_url in sorted(header_canonicals.items()):
        if source_url in canonical_candidates:
            continue
        canonical_edges.append({"source_url": source_url, "target_url": target_url})

    return {
        "chain_url_info": sorted(chain_url_info, key=lambda row: str(row.get("url") or "")),
        "redirect_edges": sorted(redirect_edges, key=lambda row: str(row.get("source_url") or "")),
        "canonical_edges": canonical_edges,
        "chain_inlinks": sorted(first_inlinks.values(), key=lambda row: str(row.get("destination_url") or "")),
    }


def _iter_chain_source_url_rows(source_backend: Any) -> Iterator[dict[str, Any]]:
    sql = """
        SELECT
            ENCODED_URL AS url,
            RESPONSE_CODE AS response_code,
            RESPONSE_MSG AS response_msg,
            CONTENT_TYPE AS content_type,
            NUM_METAREFRESH AS num_metarefresh,
            META_FULL_URL_1 AS meta_url_1,
            META_FULL_URL_2 AS meta_url_2,
            HTTP_RESPONSE_HEADER_COLLECTION AS headers_blob
        FROM APP.URLS
    """
    if hasattr(source_backend, "sql"):
        try:
            for row in source_backend.sql(sql):
                yield _normalize_row_keys(dict(row))
            return
        except Exception:
            pass
    if not hasattr(source_backend, "raw"):
        return
    for row in source_backend.raw("APP.URLS"):
        url = row.get("ENCODED_URL")
        if not url:
            continue
        yield {
            "url": url,
            "response_code": row.get("RESPONSE_CODE"),
            "response_msg": row.get("RESPONSE_MSG"),
            "content_type": row.get("CONTENT_TYPE"),
            "num_metarefresh": row.get("NUM_METAREFRESH"),
            "meta_url_1": row.get("META_FULL_URL_1"),
            "meta_url_2": row.get("META_FULL_URL_2"),
            "headers_blob": row.get("HTTP_RESPONSE_HEADER_COLLECTION"),
        }


def _iter_chain_source_link_rows(source_backend: Any) -> Iterator[dict[str, Any]]:
    sql = """
        SELECT
            s.ENCODED_URL AS source_url,
            d.ENCODED_URL AS destination_url,
            l.ALT_TEXT AS alt_text,
            l.LINK_TEXT AS anchor_text,
            l.ELEMENT_PATH AS element_path,
            l.ELEMENT_POSITION AS element_position,
            l.LINK_TYPE AS link_type
        FROM APP.LINKS l
        JOIN APP.UNIQUE_URLS s ON l.SRC_ID = s.ID
        JOIN APP.UNIQUE_URLS d ON l.DST_ID = d.ID
    """
    if hasattr(source_backend, "sql"):
        try:
            for row in source_backend.sql(sql):
                yield _normalize_row_keys(dict(row))
            return
        except Exception:
            pass
    if not hasattr(source_backend, "raw"):
        return
    unique_urls: dict[Any, str] = {}
    for row in source_backend.raw("APP.UNIQUE_URLS"):
        if row.get("ID") is None or row.get("ENCODED_URL") is None:
            continue
        unique_urls[row.get("ID")] = str(row.get("ENCODED_URL"))
    for row in source_backend.raw("APP.LINKS"):
        source_url = unique_urls.get(row.get("SRC_ID"))
        destination_url = unique_urls.get(row.get("DST_ID"))
        if not source_url or not destination_url:
            continue
        yield {
            "source_url": source_url,
            "destination_url": destination_url,
            "alt_text": row.get("ALT_TEXT"),
            "anchor_text": row.get("LINK_TEXT"),
            "element_path": row.get("ELEMENT_PATH"),
            "element_position": row.get("ELEMENT_POSITION"),
            "link_type": row.get("LINK_TYPE"),
        }


def _chain_inlink_sort_key(row: Mapping[str, Any]) -> tuple[str, int, str]:
    position = _to_int(row.get("element_position"))
    return (
        str(row.get("source_url") or ""),
        position if position is not None else 10**9,
        str(row.get("anchor_text") or ""),
    )


def _rel_value(
    nofollow: bool | None,
    ugc: bool | None,
    sponsored: bool | None,
    noopener: bool | None,
    noreferrer: bool | None,
) -> str | None:
    rel_tokens: list[str] = []
    if nofollow:
        rel_tokens.append("nofollow")
    if ugc:
        rel_tokens.append("ugc")
    if sponsored:
        rel_tokens.append("sponsored")
    if noopener:
        rel_tokens.append("noopener")
    if noreferrer:
        rel_tokens.append("noreferrer")
    if not rel_tokens:
        return None
    return " ".join(rel_tokens)


def _link_type_name(value: Any) -> str | None:
    code = _to_int(value)
    if code is None:
        return None if value in (None, "") else str(value)
    return {
        1: "Hyperlink",
        6: "Canonical",
        8: "Rel Prev",
        10: "Rel Next",
        12: "Hreflang (HTTP)",
        13: "Hreflang",
    }.get(code, str(code))


def _to_bool(value: Any) -> Optional[bool]:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y"}:
        return True
    if text in {"0", "false", "no", "n"}:
        return False
    return None


def _to_int(value: Any) -> Optional[int]:
    if value is None:
        return None
    try:
        if isinstance(value, str) and value.strip() == "":
            return None
        return int(value)
    except (TypeError, ValueError):
        return None


def _normalize_key(value: str) -> str:
    return str(value).strip().lower().replace(" ", "_")


def _normalize_row_keys(row: Mapping[str, Any]) -> dict[str, Any]:
    normalized: dict[str, Any] = {}
    for key, value in row.items():
        text = str(key)
        normalized[text] = value
        normalized.setdefault(text.lower(), value)
        normalized.setdefault(_normalize_key(text), value)
    return normalized


def _row_value(row: Mapping[str, Any], key: str) -> Any:
    if key in row:
        return row.get(key)
    lowered = key.lower()
    if lowered in row:
        return row.get(lowered)
    normalized = _normalize_key(key)
    if normalized in row:
        return row.get(normalized)
    upper = key.upper()
    if upper in row:
        return row.get(upper)
    return None


def _resolve_tab_relation(
    conn: Any, tab_name: str, gui_filter: Any, *, namespace: str | None = None
) -> str | None:
    candidates = _tab_export_candidates(tab_name, gui_filter)
    for candidate in candidates:
        relation = resolve_relation_name(conn, "tab", candidate, namespace=namespace)
        if relation:
            return relation
    return None


def _tab_export_candidates(tab_name: str, gui_filter: Any) -> list[str]:
    if isinstance(gui_filter, (list, tuple, set)):
        if len(gui_filter) != 1:
            raise ValueError("DuckDB backend supports only a single gui filter")
        gui_filter = list(gui_filter)[0]

    name = str(tab_name).strip()
    if not name:
        raise ValueError("tab_name cannot be empty")

    if gui_filter:
        return [make_tab_filename(name, str(gui_filter))]

    candidates: list[str] = []
    if not name.lower().endswith(".csv"):
        candidates.append(f"{name}.csv")
    candidates.append(name)

    normalized = normalize_name(name)
    if normalized and not normalized.lower().endswith(".csv"):
        normalized = f"{normalized}.csv"
    if normalized:
        candidates.append(normalized)

    extra: list[str] = []
    for candidate in candidates:
        lower = candidate.lower()
        if lower.endswith("_all.csv") or not lower.endswith(".csv"):
            continue
        extra.append(candidate[:-4] + "_all.csv")
    candidates.extend(extra)

    seen: set[str] = set()
    ordered: list[str] = []
    for candidate in candidates:
        lowered = candidate.lower()
        if lowered in seen:
            continue
        seen.add(lowered)
        ordered.append(candidate)
    return ordered


def _quote_identifier(value: str) -> str:
    return '"' + str(value).replace('"', '""') + '"'


def _import_duckdb():
    try:
        import duckdb
    except ModuleNotFoundError as exc:  # pragma: no cover - dependency error path
        raise ImportError("duckdb is required for DuckDB backend support.") from exc
    return duckdb
