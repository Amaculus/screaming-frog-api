from __future__ import annotations

import json
import logging
import os
import re
import shutil
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Optional, Sequence

from screamingfrog.db.packaging import find_project_dir

logger = logging.getLogger(__name__)


DEFAULT_DUCKDB_TABLES: tuple[str, ...] = ("APP.URLS", "APP.LINKS", "APP.UNIQUE_URLS")
DEFAULT_DUCKDB_TABS: tuple[str, ...] = (
    "internal_all",
    "all_inlinks",
    "all_outlinks",
    "redirect_chains",
    "canonical_chains",
    "redirect_and_canonical_chains",
)
DEFAULT_DUCKDB_HELPERS: tuple[str, ...] = (
    "internal_basic",
    "internal_common",
    "links_core",
    "chain_url_info",
    "redirect_edges",
    "canonical_edges",
    "chain_inlinks",
    "title_meta_issues",
)
# Bump when the SHAPE or the VALUES a helper produces change, so cached
# sidecars rebuild instead of serving stale rows.
#   3: redirect_edges now falls back to the APP.LINKS redirect edge when the
#      crawl stored no response headers (previously every such crawl produced
#      zero redirect edges).
#   4: "Indexability" is Non-Indexable for every non-2xx response, with the
#      status "Redirected", "Client Error", "Server Error" or "No Response".
#      Before this, a 301 or a 404 read as Indexable.
#   5: canonicalised, meta-refreshed and "none" pages are Non-Indexable too, and
#      the blocked status reads "Blocked by robots.txt".
DUCKDB_HELPER_SCHEMA_VERSION = 5
DUCKDB_HELPER_SCHEMA_VERSIONS: dict[str, int] = {
    "internal_basic": DUCKDB_HELPER_SCHEMA_VERSION,
    "internal_common": DUCKDB_HELPER_SCHEMA_VERSION,
    "links_core": DUCKDB_HELPER_SCHEMA_VERSION,
    "chain_url_info": DUCKDB_HELPER_SCHEMA_VERSION,
    "redirect_edges": DUCKDB_HELPER_SCHEMA_VERSION,
    "canonical_edges": DUCKDB_HELPER_SCHEMA_VERSION,
    "chain_inlinks": DUCKDB_HELPER_SCHEMA_VERSION,
    "title_meta_issues": DUCKDB_HELPER_SCHEMA_VERSION,
}
# Cached TAB relations (sf_tab_*) carry their own version. Helper versioning
# alone is not enough: a mapping change alters the values extracted into a
# cached tab, and without this a poisoned tab is served forever.
#   1: baseline (tabs written before versioning existed report 0 and rebuild).
#   2: "Redirect URL" now resolves via the APP.LINKS redirect edge, so every
#      3xx row previously cached as a self-redirect is wrong.
#   3: structured-data tabs decode JSON-LD whose gzip stream crosses a Java
#      block-data record, and carry a "Decode Errors" column. Before this, most
#      JSON-LD read as absent, so a cached "Total Types" of 0 is wrong.
#      The same version covers "Indexability" now reading Non-Indexable for
#      every non-2xx response (see DUCKDB_HELPER_SCHEMA_VERSION 4), and the
#      columns the absent-column guard used to drop (custom extractions, link
#      "Rel", hreflang slot 2), which were cached as NULL.
#   4: tabs and filters list the URLs the Spider's tabs list, and the hreflang
#      tabs carry every annotation slot.
DUCKDB_EXPORT_SCHEMA_VERSION = 4
_LINKS_CORE_TABS: frozenset[str] = frozenset({"all_inlinks.csv", "all_outlinks.csv"})
_CHAIN_TABS: frozenset[str] = frozenset(
    {"redirect_chains.csv", "canonical_chains.csv", "redirect_and_canonical_chains.csv"}
)
_FETCH_BATCH_SIZE = 1000
_DEFAULT_SYSCS_CSV_SAMPLE_SIZE = 20480
_DEFAULT_INSERT_BATCH_SIZE = 10000
_RESPONSE_CODES_FAST_FIELDS: tuple[str, ...] = (
    "Address",
    "Content Type",
    "Status Code",
    "Status",
    "Indexability",
    "Indexability Status",
    "Inlinks",
    "Response Time",
    "Redirect URL",
    "Redirect Type",
)
_SAFE_IDENT_RE = re.compile(r"^[A-Z_][A-Z0-9_]*$")


def _assert_safe_ident(name: str, context: str = "identifier") -> str:
    text = str(name or "")
    normalized = text.upper()
    if not _SAFE_IDENT_RE.match(normalized):
        raise ValueError(f"Unsafe {context}: {name!r}")
    return normalized


def _assert_safe_relation(name: str) -> str:
    text = str(name or "")
    parts = text.split(".")
    if not parts or any(not part for part in parts):
        raise ValueError(f"Unsafe relation name: {name!r}")
    for part in parts:
        _assert_safe_ident(part, "relation part")
    return text


def export_duckdb_from_derby(
    db_path: str,
    duckdb_path: str | Path,
    *,
    tables: Sequence[str] | None = None,
    tabs: Sequence[str] | str | None = None,
    helpers: Sequence[str] | None = None,
    if_exists: str = "auto",
    source_label: str | None = None,
    namespace: str | None = None,
    mapping_path: str | None = None,
    derby_jar: str | None = None,
) -> Path:
    from screamingfrog.backends.derby_backend import DerbyBackend

    from screamingfrog.backends.sqlite_backend import SQLiteBackend
    from screamingfrog.db.sqlite import is_native_sqlite_source

    source_class = SQLiteBackend if is_native_sqlite_source(Path(db_path)) else DerbyBackend
    backend = source_class(db_path, mapping_path=mapping_path, derby_jar=derby_jar)
    label = source_label or str(Path(db_path).resolve())
    try:
        return export_duckdb_from_backend(
            backend,
            duckdb_path,
            tables=tables,
            tabs=tabs,
            helpers=helpers,
            if_exists=if_exists,
            source_label=label,
            source_fingerprint=_source_fingerprint(Path(db_path)),
            namespace=namespace,
        )
    finally:
        backend.close()


def export_duckdb_from_sqlite(db_path: str, duckdb_path: str | Path, **kwargs: Any) -> Path:
    """Export a native SQLite crawl using the same options as the Derby exporter."""
    from screamingfrog.db.sqlite import is_native_sqlite_source

    if not is_native_sqlite_source(Path(db_path)):
        raise ValueError("Expected a native SEO Spider SQLite crawl")
    return export_duckdb_from_derby(db_path, duckdb_path, **kwargs)


def export_duckdb_from_db_id(
    db_id: str,
    duckdb_path: str | Path,
    *,
    tables: Sequence[str] | None = None,
    tabs: Sequence[str] | str | None = None,
    helpers: Sequence[str] | None = None,
    if_exists: str = "auto",
    project_root: str | Path | None = None,
    namespace: str | None = None,
    mapping_path: str | None = None,
    derby_jar: str | None = None,
) -> Path:
    project_dir = find_project_dir(db_id, project_root=project_root)
    return export_duckdb_from_derby(
        str(project_dir),
        duckdb_path,
        tables=tables,
        tabs=tabs,
        helpers=helpers,
        if_exists=if_exists,
        source_label=db_id,
        namespace=namespace,
        mapping_path=mapping_path,
        derby_jar=derby_jar,
    )


def _syscs_fast_export_enabled() -> bool:
    return os.environ.get("SF_DUCKDB_SYSCS_FAST_EXPORT", "1") != "0"


def _positive_int_from_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        parsed = int(raw)
    except ValueError:
        return default
    return parsed if parsed > 0 else default


def _is_derby_backend(backend: Any) -> bool:
    cls = type(backend)
    return cls.__name__ == "DerbyBackend" and cls.__module__ == "screamingfrog.backends.derby_backend"


def _fetch_derby_column_names(derby_conn: Any, qualified_name: str) -> list[str]:
    _assert_safe_relation(qualified_name)
    cursor = derby_conn.cursor()
    try:
        cursor.execute(f"SELECT * FROM {qualified_name} WHERE 1 = 0")
        return [str(desc[0]) for desc in (cursor.description or []) if desc and desc[0]]
    finally:
        try:
            cursor.close()
        except Exception:
            pass


def _count_derby_rows(derby_conn: Any, qualified_name: str) -> int:
    _assert_safe_relation(qualified_name)
    cursor = derby_conn.cursor()
    try:
        cursor.execute(f"SELECT COUNT(*) FROM {qualified_name}")
        row = cursor.fetchone()
        return int(row[0]) if row and row[0] is not None else 0
    finally:
        try:
            cursor.close()
        except Exception:
            pass


def _syscs_export_tables(
    derby_conn: Any,
    tables: Sequence[str],
    export_dir: Path,
) -> dict[str, dict[str, Any]]:
    exported: dict[str, dict[str, Any]] = {}
    cursor = derby_conn.cursor()
    try:
        for qualified_name in tables:
            normalized_name = _assert_safe_relation(str(qualified_name).upper())
            parts = normalized_name.split(".", 1)
            schema_name, table_name = (parts[0], parts[1]) if len(parts) == 2 else ("APP", parts[0])
            csv_path = export_dir / f"{schema_name}_{table_name}.csv"
            try:
                columns = _fetch_derby_column_names(derby_conn, normalized_name)
                expected_rows = _count_derby_rows(derby_conn, normalized_name)
                cursor.execute(
                    "CALL SYSCS_UTIL.SYSCS_EXPORT_TABLE(?, ?, ?, ?, ?, ?)",
                    [schema_name, table_name, str(csv_path), None, None, "UTF-8"],
                )
                if not csv_path.exists() or csv_path.stat().st_size <= 0:
                    continue
                exported[normalized_name] = {
                    "path": csv_path,
                    "columns": columns,
                    "row_count": expected_rows,
                }
            except Exception:
                continue
    finally:
        try:
            cursor.close()
        except Exception:
            pass
    return exported


def _rename_loaded_columns(
    duckdb_conn: Any,
    relation_name: str,
    expected_columns: Sequence[str],
) -> None:
    actual_columns = _table_columns(duckdb_conn, *relation_name.split(".", 1))
    if len(actual_columns) != len(expected_columns):
        raise ValueError(
            f"Column count mismatch for {relation_name}: imported {len(actual_columns)} vs expected {len(expected_columns)}"
        )
    for actual, expected in zip(actual_columns, expected_columns):
        if str(actual).casefold() == str(expected).casefold():
            continue
        duckdb_conn.execute(
            f"ALTER TABLE {relation_name} RENAME COLUMN {_quote_identifier(actual)} TO {_quote_identifier(expected)}"
        )


def _bulk_load_syscs_csvs_to_duckdb(
    duckdb_conn: Any,
    csv_map: Mapping[str, Mapping[str, Any]],
    *,
    namespace: str = "",
) -> list[tuple[str, str, str]]:
    duckdb_conn.execute("CREATE SCHEMA IF NOT EXISTS app")
    objects: list[tuple[str, str, str]] = []
    for qualified_name, spec in csv_map.items():
        export_name = _normalize_export_name("raw", qualified_name)
        relation_name = _raw_relation_name(export_name, namespace=namespace)
        csv_path = Path(spec["path"])
        columns = [str(column) for column in spec.get("columns", ())]
        expected_rows = int(spec.get("row_count", -1))
        _drop_relation(duckdb_conn, relation_name)
        _assert_safe_relation(relation_name)
        escaped_path = str(csv_path).replace("'", "''")
        sample_size = _positive_int_from_env(
            "SF_DUCKDB_SYSCS_CSV_SAMPLE_SIZE",
            _DEFAULT_SYSCS_CSV_SAMPLE_SIZE,
        )
        try:
            duckdb_conn.execute(
                f"CREATE TABLE {relation_name} AS "
                f"SELECT * FROM read_csv_auto("
                f"'{escaped_path}', header=false, sample_size={sample_size}, "
                "encoding='utf-8', allow_quoted_nulls=false, ignore_errors=false)"
            )
            if columns:
                _rename_loaded_columns(duckdb_conn, relation_name, columns)
            count_row = duckdb_conn.execute(f"SELECT COUNT(*) FROM {relation_name}").fetchone()
            row_count = int(count_row[0]) if count_row and count_row[0] is not None else 0
            if expected_rows >= 0 and row_count != expected_rows:
                raise ValueError(
                    f"Row count mismatch for {qualified_name}: imported {row_count} vs expected {expected_rows}"
                )
        except Exception as exc:
            _drop_relation(duckdb_conn, relation_name)
            logger.warning(
                "SYSCS fast import failed for %s; falling back to row-by-row: %s",
                qualified_name,
                exc,
            )
            continue
        objects.append((export_name, "raw", relation_name))
    return objects


def _try_syscs_fast_export_raw_tables(
    conn: Any,
    backend: Any,
    relation_tables: Sequence[str],
    *,
    namespace: str = "",
) -> list[tuple[str, str, str]]:
    if not relation_tables or not _syscs_fast_export_enabled() or not _is_derby_backend(backend):
        return []
    derby_conn = getattr(backend, "_conn", None)
    if derby_conn is None:
        return []
    export_dir = Path(tempfile.mkdtemp(prefix="sf_syscs_"))
    try:
        csv_map = _syscs_export_tables(
            derby_conn,
            tuple(_normalize_export_name("raw", raw_name) for raw_name in relation_tables),
            export_dir,
        )
        if not csv_map:
            return []
        return _bulk_load_syscs_csvs_to_duckdb(conn, csv_map, namespace=namespace)
    finally:
        shutil.rmtree(export_dir, ignore_errors=True)


def ensure_duckdb_cache(
    duckdb_path: str | Path,
    *,
    source_label: str,
    source_fingerprint: str | None,
    namespace: str | None = None,
    if_exists: str = "auto",
) -> Path:
    mode = str(if_exists).strip().lower()
    if mode not in {"replace", "skip", "auto"}:
        raise ValueError("if_exists must be 'replace', 'skip', or 'auto'")

    target = Path(duckdb_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    normalized_namespace = _normalize_namespace(namespace)

    duckdb = _import_duckdb()
    if target.exists():
        try:
            read_only_conn = duckdb.connect(str(target), read_only=True)
        except Exception:
            read_only_conn = None
        else:
            try:
                existing = _get_import_metadata(read_only_conn, namespace=normalized_namespace)
                same_source = bool(
                    existing
                    and existing.get("source_label") == source_label
                    and (
                        source_fingerprint is None
                        or existing.get("source_fingerprint") == source_fingerprint
                    )
                )
                if existing and mode == "skip":
                    return target
                if same_source and mode == "auto":
                    return target
            except Exception:
                pass
            finally:
                read_only_conn.close()

    conn = duckdb.connect(str(target))
    try:
        _ensure_metadata_tables(conn)
        existing = _get_import_metadata(conn, namespace=normalized_namespace)
        same_source = bool(
            existing
            and existing.get("source_label") == source_label
            and (
                source_fingerprint is None
                or existing.get("source_fingerprint") == source_fingerprint
            )
        )
        if existing and mode == "skip":
            return target
        if same_source and mode == "auto":
            return target
        if existing and (mode == "replace" or not same_source):
            _drop_exported_objects(conn, namespace=normalized_namespace)
        _store_export_metadata(
            conn,
            source_label=source_label,
            source_fingerprint=source_fingerprint,
            objects=[],
            namespace=normalized_namespace,
        )
        return target
    finally:
        conn.close()


def export_duckdb_from_backend(
    backend: Any,
    duckdb_path: str | Path,
    *,
    tables: Sequence[str] | None = None,
    tabs: Sequence[str] | str | None = None,
    helpers: Sequence[str] | None = None,
    if_exists: str = "replace",
    source_label: str | None = None,
    source_fingerprint: str | None = None,
    namespace: str | None = None,
    _connection: Any | None = None,
) -> Path:
    mode = str(if_exists).strip().lower()
    if mode not in {"replace", "skip", "auto"}:
        raise ValueError("if_exists must be 'replace', 'skip', or 'auto'")

    explicit_exports = tables is not None or tabs is not None or helpers is not None
    if explicit_exports:
        relation_tables = tuple(tables or ())
        materialized_tabs = _resolve_export_tabs(backend, tabs) if tabs is not None else ()
        helper_names = tuple(str(name).strip().lower() for name in (helpers or ()) if str(name).strip())
    else:
        relation_tables = DEFAULT_DUCKDB_TABLES
        materialized_tabs = _resolve_export_tabs(backend, None)
        helper_names = ()
    target = Path(duckdb_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    normalized_namespace = _normalize_namespace(namespace)

    owns_connection = _connection is None
    if owns_connection:
        duckdb = _import_duckdb()
        conn = duckdb.connect(str(target))
    else:
        conn = _connection
    try:
        _ensure_metadata_tables(conn)
        # Before reading what is cached, evict tab relations extracted by an
        # older mapping so they are re-materialised rather than carried forward.
        _drop_stale_tab_exports(conn, namespace=normalized_namespace)
        existing = _get_import_metadata(conn, namespace=normalized_namespace)
        existing_objects = _get_export_objects(conn, namespace=normalized_namespace)
        label = source_label or getattr(getattr(backend, "db_path", None), "name", None) or "crawl"
        fingerprint = source_fingerprint or _infer_source_fingerprint_from_backend(backend)

        same_source = bool(
            existing
            and existing.get("source_label") == label
            and (fingerprint is None or existing.get("source_fingerprint") == fingerprint)
        )
        requested_keys = {
            ("raw", _normalize_export_name("raw", raw_name)) for raw_name in relation_tables
        }
        requested_keys.update(
            ("tab", _normalize_export_name("tab", tab_name)) for tab_name in materialized_tabs
        )
        requested_helpers = tuple(dict.fromkeys(helper_names))
        if "title_meta_issues" in requested_helpers:
            from screamingfrog.crawl import _follows_filter_rules

            if not _follows_filter_rules(backend):
                # Another source cannot say which pages the filters list.
                requested_helpers = tuple(
                    name for name in requested_helpers if name != "title_meta_issues"
                )
        materialization_helpers = _helpers_needed_for_tab_exports(materialized_tabs, requested_helpers)
        if existing and mode == "skip":
            return target
        if same_source and mode == "auto":
            if not explicit_exports:
                return target
            available_keys = {(kind, export_name) for export_name, kind, _ in existing_objects}
            helper_relations_ready = all(
                _helper_relation_ready(conn, helper_name, namespace=normalized_namespace)
                for helper_name in requested_helpers
            )
            if requested_keys.issubset(available_keys) and helper_relations_ready:
                return target

        if existing and (mode == "replace" or (mode == "auto" and not same_source)):
            _drop_exported_objects(conn, namespace=normalized_namespace)
            existing_objects = []

        conn.execute("CREATE SCHEMA IF NOT EXISTS app")

        exported_objects: list[tuple[str, str, str]] = list(existing_objects)
        exported_keys = {(kind, export_name) for export_name, kind, _ in exported_objects}

        fast_raw_objects = _try_syscs_fast_export_raw_tables(
            conn,
            backend,
            relation_tables,
            namespace=normalized_namespace,
        )
        fast_raw_objects += _try_sqlite_fast_export_raw_tables(
            conn, backend, relation_tables, namespace=normalized_namespace,
        )
        for export_name, kind, relation_name in fast_raw_objects:
            if (kind, export_name) in exported_keys:
                continue
            exported_objects.append((export_name, kind, relation_name))
            exported_keys.add((kind, export_name))

        for raw_name in relation_tables:
            export_name = _normalize_export_name("raw", raw_name)
            if ("raw", export_name) in exported_keys:
                continue
            relation_name = _raw_relation_name(export_name, namespace=normalized_namespace)
            rows = backend.raw(raw_name)
            if _write_relation(conn, relation_name, rows):
                exported_objects.append((export_name, "raw", relation_name))
                exported_keys.add(("raw", export_name))

        if materialization_helpers:
            _write_helper_relations_from_backend(
                conn,
                backend,
                materialization_helpers,
                namespace=normalized_namespace,
            )

        for tab_name in materialized_tabs:
            normalized = _normalize_export_name("tab", tab_name)
            if ("tab", normalized) in exported_keys:
                continue
            relation_name = _tab_relation_name(normalized, namespace=normalized_namespace)
            helper_relation = _fast_tab_relation_from_helper_relations(
                conn, normalized, namespace=normalized_namespace
            )
            if helper_relation is not None:
                _drop_relation(conn, relation_name)
                conn.execute(f"CREATE TABLE {relation_name} AS SELECT * FROM {helper_relation}")
                exported_objects.append((normalized, "tab", relation_name))
                exported_keys.add(("tab", normalized))
                continue
            rows = _fast_tab_rows_from_helper_relations(conn, normalized, namespace=normalized_namespace)
            if rows is None:
                rows = _fast_tab_rows_from_backend(backend, normalized)
            if rows is None:
                rows = backend.get_tab(normalized)
            if _write_relation(conn, relation_name, rows):
                exported_objects.append((normalized, "tab", relation_name))
                exported_keys.add(("tab", normalized))

        _store_export_metadata(
            conn,
            source_label=str(label),
            source_fingerprint=fingerprint,
            objects=exported_objects,
            namespace=normalized_namespace,
        )
        return target
    finally:
        if owns_connection:
            conn.close()


def iter_relation_rows(conn: Any, relation_name: str) -> Iterator[dict[str, Any]]:
    _assert_safe_relation(relation_name)
    cursor = conn.execute(f"SELECT * FROM {relation_name}")
    columns = [desc[0] for desc in cursor.description or []]
    for row in iter_cursor_rows(cursor):
        yield {col: val for col, val in zip(columns, row)}


def _fast_tab_rows_from_backend(backend: Any, normalized_tab_name: str) -> Iterator[dict[str, Any]] | None:
    tab_name = _normalize_tab_name(normalized_tab_name)
    if tab_name == "internal_all.csv":
        projected_internal = getattr(backend, "iter_internal_projection", None)
        tab_columns = getattr(backend, "tab_columns", None)
        if not callable(projected_internal) or not callable(tab_columns):
            return None
        try:
            columns = tuple(str(column) for column in tab_columns("internal_all") if str(column).strip())
            if not columns:
                return None
            iterator = iter(projected_internal(columns))
            first_row = next(iterator)
        except StopIteration:
            return iter(())
        except Exception:
            return None
        return _iter_buffered_projected_rows(columns, first_row, iterator)
    if tab_name == "response_codes_internal_all.csv":
        projected_internal = getattr(backend, "iter_internal_projection", None)
        if not callable(projected_internal):
            return None
        try:
            iterator = iter(projected_internal(_RESPONSE_CODES_FAST_FIELDS))
            first_row = next(iterator)
        except StopIteration:
            return iter(())
        except Exception:
            return None
        return _iter_buffered_fast_rows(first_row, iterator)
    return None


def _fast_tab_rows_from_helper_relations(
    conn: Any,
    normalized_tab_name: str,
    *,
    namespace: str | None = None,
) -> Iterator[dict[str, Any]] | None:
    tab_name = _normalize_tab_name(normalized_tab_name)
    if tab_name in _LINKS_CORE_TABS:
        relation = _helper_relation_name("links_core", namespace=namespace)
        if not _relation_exists(conn, relation):
            return None
        return iter_relation_rows(conn, relation)
    if tab_name in _CHAIN_TABS:
        rows = _chain_tab_rows_from_helper_relations(conn, tab_name, namespace=namespace)
        return iter(rows) if rows is not None else None
    return None


def _fast_tab_relation_from_helper_relations(
    conn: Any,
    normalized_tab_name: str,
    *,
    namespace: str | None = None,
) -> str | None:
    """Return an identity helper relation suitable for a direct CTAS copy."""
    tab_name = _normalize_tab_name(normalized_tab_name)
    if tab_name not in _LINKS_CORE_TABS:
        return None
    relation = _helper_relation_name("links_core", namespace=namespace)
    return relation if _relation_exists(conn, relation) else None


def _chain_tab_rows_from_helper_relations(
    conn: Any,
    tab_name: str,
    *,
    namespace: str | None = None,
) -> Iterator[dict[str, Any]] | None:
    if tab_name == "canonical_chains.csv":
        mode = "canonical"
    elif tab_name == "redirect_and_canonical_chains.csv":
        mode = "redirect_and_canonical"
    elif tab_name == "redirect_chains.csv":
        mode = "redirect"
    else:
        return None

    helper_relations = {
        "chain_url_info": _helper_relation_name("chain_url_info", namespace=namespace),
        "redirect_edges": _helper_relation_name("redirect_edges", namespace=namespace),
        "canonical_edges": _helper_relation_name("canonical_edges", namespace=namespace),
        "chain_inlinks": _helper_relation_name("chain_inlinks", namespace=namespace),
    }
    required = ["chain_url_info"]
    if mode in {"redirect", "redirect_and_canonical"}:
        required.append("redirect_edges")
    if mode in {"canonical", "redirect_and_canonical"}:
        required.append("canonical_edges")
    if any(not _relation_exists(conn, helper_relations[name]) for name in required):
        return None

    url_info = {
        str(row.get("url") or ""): dict(row)
        for row in iter_relation_rows(conn, helper_relations["chain_url_info"])
        if str(row.get("url") or "").strip()
    }
    if not url_info:
        return []
    redirect_edges = {
        str(row.get("source_url") or ""): dict(row)
        for row in iter_relation_rows(conn, helper_relations["redirect_edges"])
        if str(row.get("source_url") or "").strip()
    }
    canonical_edges = {
        str(row.get("source_url") or ""): str(row.get("target_url") or "").strip()
        for row in iter_relation_rows(conn, helper_relations["canonical_edges"])
        if str(row.get("source_url") or "").strip()
    }
    if mode == "redirect" and not redirect_edges:
        return None
    if mode == "canonical" and not canonical_edges:
        return None
    if mode == "redirect_and_canonical" and not redirect_edges and not canonical_edges:
        return None
    inlink_rows = (
        {
            str(row.get("destination_url") or ""): dict(row)
            for row in iter_relation_rows(conn, helper_relations["chain_inlinks"])
            if str(row.get("destination_url") or "").strip()
        }
        if _relation_exists(conn, helper_relations["chain_inlinks"])
        else {}
    )
    indexability = _chain_indexability_map(conn, namespace=namespace)

    def to_bool(value: Any) -> bool | None:
        if value is None:
            return None
        if isinstance(value, bool):
            return value
        text = str(value).strip().lower()
        if text in {"1", "true", "yes", "y"}:
            return True
        if text in {"0", "false", "no", "n"}:
            return False
        return None

    def build_chain(start_url: str) -> tuple[list[dict[str, Any]], list[str], list[str], bool, bool] | None:
        steps: list[dict[str, Any]] = []
        hop_types: list[str] = []
        hop_targets: list[str] = []
        visited: set[str] = set()
        loop = False
        temp_redirect = False
        current = start_url
        max_hops = 10
        while len(steps) < max_hops:
            if current in visited:
                loop = True
                break
            visited.add(current)
            data = url_info.get(current)
            if not data:
                break
            steps.append(data)
            if mode not in {"redirect", "redirect_and_canonical"}:
                break
            edge = redirect_edges.get(current)
            if not edge:
                break
            next_url = str(edge.get("target_url") or "").strip()
            if not next_url or next_url == current:
                break
            hop_types.append(str(edge.get("redirect_type") or "HTTP Redirect"))
            hop_targets.append(next_url)
            temp_redirect = temp_redirect or bool(to_bool(edge.get("temp_redirect")))
            current = next_url
        if mode in {"canonical", "redirect_and_canonical"}:
            while len(steps) < max_hops:
                next_url = canonical_edges.get(current)
                if not next_url or next_url == current:
                    break
                if next_url in visited:
                    loop = True
                    break
                hop_types.append("Canonical")
                hop_targets.append(next_url)
                current = next_url
                visited.add(current)
                steps.append(url_info.get(current) or {"url": current})
            if mode == "canonical" and not any(hop == "Canonical" for hop in hop_types):
                return None
        if mode == "redirect" and not hop_types:
            return None
        return steps, hop_types, hop_targets, loop, temp_redirect

    def chain_type_for(hop_types: list[str]) -> str | None:
        has_redirect = any(t in {"HTTP Redirect", "Meta Refresh"} for t in hop_types)
        has_canonical = any(t == "Canonical" for t in hop_types)
        if mode == "canonical":
            return "Canonical" if has_canonical else None
        if mode == "redirect_and_canonical":
            if has_redirect and has_canonical:
                return "Redirect & Canonical"
            if has_canonical:
                return "Canonical"
        if has_redirect:
            return "HTTP Redirect" if any(t == "HTTP Redirect" for t in hop_types) else "Meta Refresh"
        return None

    start_urls: list[str] = []
    if mode in {"redirect", "redirect_and_canonical"}:
        start_urls.extend(sorted(redirect_edges.keys()))
    if mode in {"canonical", "redirect_and_canonical"}:
        start_urls.extend(sorted(canonical_edges.keys()))

    def iter_rows() -> Iterator[dict[str, Any]]:
        seen: set[str] = set()
        for start_url in start_urls:
            if not start_url or start_url in seen:
                continue
            seen.add(start_url)
            result = build_chain(start_url)
            if not result:
                continue
            steps, hop_types, hop_targets, loop, temp_redirect = result
            if mode == "canonical":
                hop_count = sum(1 for hop in hop_types if hop == "Canonical")
            elif mode == "redirect_and_canonical":
                hop_count = len(hop_types)
            else:
                hop_count = sum(
                    1 for hop in hop_types if hop in {"HTTP Redirect", "Meta Refresh"}
                )
            if tab_name == "redirect_chains.csv" and hop_count < 2 and not loop:
                continue
            redirect_count = sum(
                1 for hop in hop_types if hop in {"HTTP Redirect", "Meta Refresh"}
            )
            canonical_count = sum(1 for hop in hop_types if hop == "Canonical")
            final = steps[-1] if steps else {}
            final_url = str(final.get("url") or "").strip()
            final_indexability, final_indexability_status = indexability.get(
                final_url, (None, None)
            )
            inlink = inlink_rows.get(start_url, {})
            row: dict[str, Any] = {
                "Chain Type": chain_type_for(hop_types),
                "Number of Redirects": redirect_count,
                "Number of Redirects/Canonicals": hop_count,
                "Number of Canonicals": canonical_count,
                "Loop": loop,
                "Temp Redirect in Chain": temp_redirect,
                "Address": start_url,
                "Source": inlink.get("source_url"),
                "Alt Text": inlink.get("alt_text"),
                "Anchor Text": inlink.get("anchor_text"),
                "Link Path": inlink.get("element_path"),
                "Link Position": inlink.get("element_position"),
                "Final Address": final_url or None,
                "Final Content": final.get("content_type"),
                "Final Status Code": final.get("response_code"),
                "Final Status": final.get("response_msg"),
                "Final Indexability": final_indexability,
                "Final Indexability Status": final_indexability_status,
            }
            for index in range(1, 11):
                step = steps[index - 1] if index <= len(steps) else {}
                row[f"Content {index}"] = step.get("content_type")
                row[f"Status Code {index}"] = step.get("response_code")
                row[f"Status {index}"] = step.get("response_msg")
                row[f"Redirect Type {index}"] = (
                    hop_types[index - 1] if index <= len(hop_targets) else None
                )
                row[f"Redirect URL {index}"] = (
                    hop_targets[index - 1] if index <= len(hop_targets) else None
                )
            yield row

    return iter_rows()


def _chain_indexability_map(conn: Any, *, namespace: str | None = None) -> dict[str, tuple[Any, Any]]:
    relation = resolve_relation_name(conn, "tab", "internal_all.csv", namespace=namespace)
    if not relation:
        return {}
    columns = set(_relation_columns(conn, relation))
    if "Address" not in columns:
        return {}
    indexability = '"Indexability"' if "Indexability" in columns else "NULL"
    indexability_status = '"Indexability Status"' if "Indexability Status" in columns else "NULL"
    cursor = conn.execute(
        f'SELECT "Address" AS address, {indexability} AS indexability, '
        f'{indexability_status} AS indexability_status FROM {relation}'
    )
    return {
        str(row[0] or ""): (row[1], row[2])
        for row in cursor.fetchall()
        if str(row[0] or "").strip()
    }


def _iter_buffered_fast_rows(
    first_row: Mapping[str, Any],
    remaining_rows: Iterator[Mapping[str, Any]],
) -> Iterator[dict[str, Any]]:
    yield {field: first_row.get(field) for field in _RESPONSE_CODES_FAST_FIELDS}
    for row in remaining_rows:
        yield {field: row.get(field) for field in _RESPONSE_CODES_FAST_FIELDS}


def _iter_buffered_projected_rows(
    columns: Sequence[str],
    first_row: Mapping[str, Any],
    remaining_rows: Iterator[Mapping[str, Any]],
) -> Iterator[dict[str, Any]]:
    yield {column: first_row.get(column) for column in columns}
    for row in remaining_rows:
        yield {column: row.get(column) for column in columns}


def _helpers_needed_for_tab_exports(
    materialized_tabs: Sequence[str],
    explicit_helpers: Sequence[str],
) -> tuple[str, ...]:
    helper_names = [str(name).strip().lower() for name in explicit_helpers if str(name).strip()]
    normalized_tabs = {_normalize_export_name("tab", tab_name) for tab_name in materialized_tabs}
    if normalized_tabs & _LINKS_CORE_TABS:
        helper_names.append("links_core")
    if normalized_tabs & _CHAIN_TABS:
        helper_names.extend(("chain_url_info", "redirect_edges", "canonical_edges", "chain_inlinks"))
    return tuple(dict.fromkeys(helper_names))


def list_exported_tabs(conn: Any) -> list[str]:
    return list_exported_tabs_for_namespace(conn, namespace="")


def list_exported_tabs_for_namespace(conn: Any, namespace: str | None = None) -> list[str]:
    normalized_namespace = _normalize_namespace(namespace)
    if _table_has_column(conn, "main", "sf_alpha_exports", "namespace"):
        cursor = conn.execute(
            """
            SELECT export_name
            FROM sf_alpha_exports
            WHERE kind = 'tab' AND COALESCE(namespace, '') = ?
            ORDER BY export_name
            """,
            [normalized_namespace],
        )
    else:
        if normalized_namespace:
            return []
        cursor = conn.execute(
            "SELECT export_name FROM sf_alpha_exports WHERE kind = 'tab' ORDER BY export_name"
        )
    return [str(row[0]) for row in cursor.fetchall()]


def list_duckdb_namespaces(path: str | Path) -> list[str]:
    duckdb = _import_duckdb()
    # DuckDB requires every in-process connection to a database to use the
    # same configuration. Backends keep a writable connection open so lazy
    # relations can be added without invalidating active readers.
    try:
        conn = duckdb.connect(str(path))
    except Exception as exc:
        # A caller may already hold a read-only connection. DuckDB rejects a
        # second connection with different configuration, so retry with the
        # matching mode while preserving all other connection errors.
        if "different configuration" not in str(exc).lower():
            raise
        conn = duckdb.connect(str(path), read_only=True)
    try:
        return _list_namespaces(conn)
    finally:
        conn.close()


def resolve_relation_name(
    conn: Any, kind: str, export_name: str, *, namespace: str | None = None
) -> str | None:
    normalized_namespace = _normalize_namespace(namespace)
    normalized = export_name if kind == "raw" else _normalize_tab_name(export_name)
    has_version = _table_has_column(conn, "main", "sf_alpha_exports", "schema_version")
    version_select = ", schema_version" if has_version else ""
    if _table_has_column(conn, "main", "sf_alpha_exports", "namespace"):
        cursor = conn.execute(
            f"""
            SELECT relation_name{version_select}
            FROM sf_alpha_exports
            WHERE kind = ? AND export_name = ? AND COALESCE(namespace, '') = ?
            LIMIT 1
            """,
            [kind, normalized.upper() if kind == "raw" else normalized, normalized_namespace],
        )
    else:
        if normalized_namespace:
            return None
        cursor = conn.execute(
            f"SELECT relation_name{version_select} FROM sf_alpha_exports "
            "WHERE kind = ? AND export_name = ? LIMIT 1",
            [kind, normalized.upper() if kind == "raw" else normalized],
        )
    row = cursor.fetchone()
    if row and not _export_version_current(kind, row[1] if has_version else None):
        # Stale extraction: the mapping that produced this relation no longer
        # yields the same values. Report it as absent so the caller re-derives
        # from the source crawl instead of serving wrong rows forever.
        return None
    if row:
        return str(row[0])
    if kind == "raw":
        candidate = _raw_relation_name(export_name, namespace=normalized_namespace)
        return candidate if _relation_exists(conn, candidate) else None
    candidate = _tab_relation_name(normalized, namespace=normalized_namespace)
    return candidate if _relation_exists(conn, candidate) else None


def _write_relation(conn: Any, relation_name: str, rows: Iterable[Mapping[str, Any]]) -> bool:
    iterator = (_normalize_export_row(row) for row in rows)
    buffered: list[Mapping[str, Any]] = []
    for _ in range(200):
        try:
            buffered.append(next(iterator))
        except StopIteration:
            break
    if not buffered:
        return False

    columns = _ordered_columns(buffered)
    type_map = _infer_duckdb_types(buffered, columns)
    _drop_relation(conn, relation_name)
    _create_relation(conn, relation_name, columns, type_map)
    _insert_rows(conn, relation_name, columns, buffered)
    _insert_rows_evolving(conn, relation_name, columns, type_map, iterator)
    return True


def _write_helper_relations_from_backend(
    conn: Any,
    backend: Any,
    helper_names: Sequence[str],
    *,
    namespace: str | None = None,
) -> None:
    if not helper_names:
        return

    from screamingfrog.backends.duckdb_backend import (
        _CHAIN_HELPER_SCHEMAS,
        _TITLE_META_SCHEMA,
        _build_chain_helper_bundle_from_source,
        _create_empty_helper_relation,
        _iter_internal_basic_rows_from_source,
        _iter_internal_common_rows_from_source,
        _iter_links_core_rows_from_source,
        _iter_title_meta_rows_from_source,
    )

    normalized = tuple(dict.fromkeys(str(name).strip().lower() for name in helper_names if str(name).strip()))
    chain_requested = any(name in _CHAIN_HELPER_SCHEMAS for name in normalized)
    chain_bundle: dict[str, list[dict[str, Any]]] | None = None
    raw_relation_source = _raw_relation_source_backend(conn, namespace=namespace)
    if chain_requested:
        chain_bundle = _build_chain_helper_bundle_from_source(raw_relation_source or backend)

    basic_schema = (("Address", "VARCHAR"), ("Status Code", "BIGINT"))
    common_schema = tuple(
        (field_name, "BIGINT" if field_name in {"Status Code", "Word Count", "Response Time"} else "VARCHAR")
        for field_name in (
            "Address",
            "Status Code",
            "Status",
            "Title 1",
            "Title",
            "Meta Description 1",
            "Meta Description",
            "Meta Keywords 1",
            "Meta Keywords",
            "Meta Refresh 1",
            "Meta Refresh",
            "Canonical Link Element 1",
            "Canonical Link Element",
            "Canonical",
            "Indexability",
            "Indexability Status",
            "Meta Robots 1",
            "Meta Robots",
            "X-Robots-Tag 1",
            "X-Robots-Tag",
            "H1-1",
            "H1 1",
            "H1",
            "H2-1",
            "H2 1",
            "H2",
            "H3-1",
            "H3 1",
            "H3",
            "Word Count",
            "Redirect URL",
            "Redirect URI",
            "Redirect Destination",
            "Redirect Type",
            "HTTP Canonical",
            "HTTP_CANONICAL",
            "HTTP_RESPONSE_HEADER_COLLECTION",
            "Response Time",
            "Last Modified",
            "URL Encoded Address",
            "Encoded URL",
            "Crawl Timestamp",
        )
    )
    links_core_schema = (
        ("Type", "VARCHAR"),
        ("Source", "VARCHAR"),
        ("Address", "VARCHAR"),
        ("Destination", "VARCHAR"),
        ("Alt Text", "VARCHAR"),
        ("Anchor", "VARCHAR"),
        ("Status Code", "BIGINT"),
        ("Status", "VARCHAR"),
        ("Follow", "BOOLEAN"),
        ("Target", "VARCHAR"),
        ("Rel", "VARCHAR"),
        ("Path Type", "VARCHAR"),
        ("Link Path", "VARCHAR"),
        ("Link Position", "BIGINT"),
        ("hreflang", "VARCHAR"),
        ("Link Type", "BIGINT"),
        ("Scope", "VARCHAR"),
        ("Origin", "VARCHAR"),
        ("NoFollow", "BOOLEAN"),
        ("UGC", "BOOLEAN"),
        ("Sponsored", "BOOLEAN"),
        ("Noopener", "BOOLEAN"),
        ("Noreferrer", "BOOLEAN"),
    )

    for helper_name in normalized:
        relation_name = _helper_relation_name(helper_name, namespace=namespace)
        if _helper_relation_ready(conn, helper_name, namespace=namespace):
            continue
        if _relation_exists(conn, relation_name):
            _drop_relation(conn, relation_name)
        if helper_name == "internal_basic":
            rows = _iter_internal_basic_rows_from_source(backend)
            if not _write_relation(conn, relation_name, rows):
                _create_empty_helper_relation(conn, relation_name, basic_schema)
            _store_helper_metadata(conn, helper_name, relation_name, namespace=namespace)
            continue
        if helper_name == "internal_common":
            rows = _iter_internal_common_rows_from_source(backend)
            if not _write_relation(conn, relation_name, rows):
                _create_empty_helper_relation(conn, relation_name, common_schema)
            _store_helper_metadata(conn, helper_name, relation_name, namespace=namespace)
            continue
        if helper_name == "links_core":
            if _write_links_core_relation_from_raw(conn, relation_name, namespace=namespace):
                _store_helper_metadata(conn, helper_name, relation_name, namespace=namespace)
                continue
            rows = _iter_links_core_rows_from_source(backend)
            if not _write_relation(conn, relation_name, rows):
                _create_empty_helper_relation(conn, relation_name, links_core_schema)
            _store_helper_metadata(conn, helper_name, relation_name, namespace=namespace)
            continue
        if helper_name == "title_meta_issues":
            rows = _iter_title_meta_rows_from_source(backend)
            if not _write_relation(conn, relation_name, rows):
                _create_empty_helper_relation(conn, relation_name, _TITLE_META_SCHEMA)
            _store_helper_metadata(conn, helper_name, relation_name, namespace=namespace)
            continue
        if helper_name in _CHAIN_HELPER_SCHEMAS:
            rows = iter((chain_bundle or {}).get(helper_name, ()))
            if not _write_relation(conn, relation_name, rows):
                _create_empty_helper_relation(conn, relation_name, _CHAIN_HELPER_SCHEMAS[helper_name])
            _store_helper_metadata(conn, helper_name, relation_name, namespace=namespace)


def _write_links_core_relation_from_raw(
    conn: Any,
    relation_name: str,
    *,
    namespace: str | None = None,
) -> bool:
    links_relation = resolve_relation_name(conn, "raw", "APP.LINKS", namespace=namespace)
    urls_relation = resolve_relation_name(conn, "raw", "APP.URLS", namespace=namespace)
    unique_urls_relation = resolve_relation_name(conn, "raw", "APP.UNIQUE_URLS", namespace=namespace)
    if not links_relation or not urls_relation or not unique_urls_relation:
        return False
    links_columns = {column.upper() for column in _relation_columns(conn, links_relation)}
    urls_columns = {column.upper() for column in _relation_columns(conn, urls_relation)}
    unique_url_columns = {column.upper() for column in _relation_columns(conn, unique_urls_relation)}
    required_links = {
        "SRC_ID",
        "DST_ID",
        "ALT_TEXT",
        "LINK_TEXT",
        "NOFOLLOW",
        "UGC",
        "SPONSORED",
        "NOOPENER",
        "NOREFERRER",
        "TARGET",
        "PATH_TYPE",
        "ELEMENT_PATH",
        "ELEMENT_POSITION",
        "HREF_LANG",
        "LINK_TYPE",
        "SCOPE",
        "ORIGIN",
    }
    if not required_links.issubset(links_columns):
        return False
    if not {"ENCODED_URL", "RESPONSE_CODE", "RESPONSE_MSG"}.issubset(urls_columns):
        return False
    if not {"ID", "ENCODED_URL"}.issubset(unique_url_columns):
        return False

    def bool_expr(expr: str) -> str:
        lowered = f"LOWER(CAST({expr} AS VARCHAR))"
        return (
            f"CASE "
            f"WHEN {expr} IS NULL THEN NULL "
            f"WHEN {lowered} IN ('true', '1', 'yes', 'y') THEN TRUE "
            f"WHEN {lowered} IN ('false', '0', 'no', 'n') THEN FALSE "
            f"ELSE NULL END"
        )

    _assert_safe_relation(relation_name)
    _drop_relation(conn, relation_name)
    nofollow_expr = bool_expr("l.NOFOLLOW")
    ugc_expr = bool_expr("l.UGC")
    sponsored_expr = bool_expr("l.SPONSORED")
    noopener_expr = bool_expr("l.NOOPENER")
    noreferrer_expr = bool_expr("l.NOREFERRER")
    conn.execute(
        f"""
        CREATE TABLE {relation_name} AS
        WITH shaped AS (
            SELECT
                CASE TRY_CAST(l.LINK_TYPE AS BIGINT)
                    WHEN 1 THEN 'Hyperlink'
                    WHEN 6 THEN 'Canonical'
                    WHEN 8 THEN 'Rel Prev'
                    WHEN 10 THEN 'Rel Next'
                    WHEN 12 THEN 'Hreflang (HTTP)'
                    WHEN 13 THEN 'Hreflang'
                    ELSE CAST(l.LINK_TYPE AS VARCHAR)
                END AS "Type",
                s.ENCODED_URL AS "Source",
                d.ENCODED_URL AS "Address",
                d.ENCODED_URL AS "Destination",
                l.ALT_TEXT AS "Alt Text",
                l.LINK_TEXT AS "Anchor",
                u.RESPONSE_CODE AS "Status Code",
                u.RESPONSE_MSG AS "Status",
                {nofollow_expr} AS nofollow_bool,
                {ugc_expr} AS ugc_bool,
                {sponsored_expr} AS sponsored_bool,
                {noopener_expr} AS noopener_bool,
                {noreferrer_expr} AS noreferrer_bool,
                l.TARGET AS "Target",
                l.PATH_TYPE AS "Path Type",
                l.ELEMENT_PATH AS "Link Path",
                l.ELEMENT_POSITION AS "Link Position",
                l.HREF_LANG AS "hreflang",
                l.LINK_TYPE AS "Link Type",
                l.SCOPE AS "Scope",
                l.ORIGIN AS "Origin"
            FROM {links_relation} l
            JOIN {unique_urls_relation} s ON l.SRC_ID = s.ID
            JOIN {unique_urls_relation} d ON l.DST_ID = d.ID
            LEFT JOIN {urls_relation} u ON u.ENCODED_URL = d.ENCODED_URL
        )
        SELECT
            "Type",
            "Source",
            "Address",
            "Destination",
            "Alt Text",
            "Anchor",
            "Status Code",
            "Status",
            CASE WHEN nofollow_bool IS NULL THEN NULL ELSE NOT nofollow_bool END AS "Follow",
            "Target",
            NULLIF(TRIM(CONCAT_WS(
                ' ',
                CASE WHEN nofollow_bool THEN 'nofollow' ELSE NULL END,
                CASE WHEN ugc_bool THEN 'ugc' ELSE NULL END,
                CASE WHEN sponsored_bool THEN 'sponsored' ELSE NULL END,
                CASE WHEN noopener_bool THEN 'noopener' ELSE NULL END,
                CASE WHEN noreferrer_bool THEN 'noreferrer' ELSE NULL END
            )), '') AS "Rel",
            "Path Type",
            "Link Path",
            "Link Position",
            "hreflang",
            "Link Type",
            "Scope",
            "Origin",
            nofollow_bool AS "NoFollow",
            ugc_bool AS "UGC",
            sponsored_bool AS "Sponsored",
            noopener_bool AS "Noopener",
            noreferrer_bool AS "Noreferrer"
        FROM shaped
        """
    )
    return True


class _RawRelationSourceBackend:
    def __init__(self, conn: Any, relations: Mapping[str, str]) -> None:
        self._conn = conn
        self._relations = dict(relations)

    def sql(self, query: str, params: Optional[Sequence[Any]] = None) -> Iterator[dict[str, Any]]:
        rewritten = str(query)
        for source_name, relation_name in self._relations.items():
            rewritten = re.sub(re.escape(source_name), relation_name, rewritten, flags=re.IGNORECASE)
        cursor = self._conn.execute(rewritten, list(params or []))
        columns = [desc[0] for desc in cursor.description or []]
        for row in iter_cursor_rows(cursor):
            yield {col: val for col, val in zip(columns, row)}

    def raw(self, table: str) -> Iterator[dict[str, Any]]:
        relation = self._relations.get(str(table).strip().upper())
        if not relation:
            raise NotImplementedError(f"Raw table not available in DuckDB cache: {table}")
        return iter_relation_rows(self._conn, relation)


def _raw_relation_source_backend(conn: Any, *, namespace: str | None = None) -> _RawRelationSourceBackend | None:
    relations: dict[str, str] = {}
    for table_name in ("APP.URLS", "APP.LINKS", "APP.UNIQUE_URLS"):
        relation = resolve_relation_name(conn, "raw", table_name, namespace=namespace)
        if not relation:
            return None
        relations[table_name] = relation
    return _RawRelationSourceBackend(conn, relations)


def _relation_columns(conn: Any, relation_name: str) -> list[str]:
    schema_name, _, table_name = relation_name.partition(".")
    if not table_name:
        schema_name, table_name = "main", schema_name
    return _table_columns(conn, schema_name, table_name)


def _normalize_export_row(row: Mapping[str, Any]) -> dict[str, Any]:
    normalized: dict[str, Any] = {}
    canonical_keys: dict[str, str] = {}
    for key, value in row.items():
        text = str(key)
        folded = text.casefold()
        existing_key = canonical_keys.get(folded)
        if existing_key is None:
            canonical_keys[folded] = text
            normalized[text] = value
            continue
        if normalized.get(existing_key) is None and value is not None:
            normalized[existing_key] = value
    return normalized


def _ordered_columns(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    seen: set[str] = set()
    columns: list[str] = []
    for row in rows:
        for key in row.keys():
            text = str(key)
            if text in seen:
                continue
            seen.add(text)
            columns.append(text)
    return columns


def _infer_duckdb_types(rows: Sequence[Mapping[str, Any]], columns: Sequence[str]) -> dict[str, str]:
    inferred: dict[str, str] = {}
    precedence = {"BOOLEAN": 0, "BIGINT": 1, "DOUBLE": 2, "TIMESTAMP": 3, "BLOB": 4, "VARCHAR": 5}
    for col in columns:
        best: str | None = None
        for row in rows:
            value = row.get(col)
            if value is None:
                continue
            current = _duckdb_type_for_value(value)
            if best is None or precedence[current] > precedence[best]:
                best = current
        inferred[col] = best or "VARCHAR"
    return inferred


def _duckdb_type_for_value(value: Any) -> str:
    if value is None:
        return "VARCHAR"
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int):
        return "BIGINT"
    if isinstance(value, float):
        return "DOUBLE"
    if isinstance(value, datetime):
        return "TIMESTAMP"
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "BLOB"
    return "VARCHAR"


def _create_relation(conn: Any, relation_name: str, columns: Sequence[str], type_map: Mapping[str, str]) -> None:
    _assert_safe_relation(relation_name)
    column_sql = ", ".join(
        f'{_quote_identifier(column)} {type_map.get(column, "VARCHAR")}' for column in columns
    )
    conn.execute(f"CREATE TABLE {relation_name} ({column_sql})")


def _insert_rows(
    conn: Any,
    relation_name: str,
    columns: Sequence[str],
    rows: Iterable[Mapping[str, Any]],
) -> None:
    _assert_safe_relation(relation_name)
    batch_size = _positive_int_from_env("SF_DUCKDB_INSERT_BATCH_SIZE", _DEFAULT_INSERT_BATCH_SIZE)
    batch: list[Mapping[str, Any]] = []
    for row in rows:
        batch.append(row)
        if len(batch) >= batch_size:
            _insert_row_batch(conn, relation_name, columns, batch)
            batch.clear()
    if batch:
        _insert_row_batch(conn, relation_name, columns, batch)


def _insert_row_batch(
    conn: Any,
    relation_name: str,
    columns: Sequence[str],
    rows: Sequence[Mapping[str, Any]],
) -> None:
    """Insert one batch through Arrow when available, with executemany fallback."""
    quoted_columns = ", ".join(_quote_identifier(column) for column in columns)
    use_arrow = str(os.environ.get("SF_DUCKDB_USE_ARROW", "1")).strip().lower() not in {
        "0",
        "false",
        "no",
    }
    if use_arrow and callable(getattr(conn, "register", None)):
        alias = f"sf_arrow_{uuid.uuid4().hex}"
        registered = False
        inserted = False
        try:
            import pyarrow as pa  # type: ignore

            payload = {
                column: [_convert_duckdb_value(row.get(column)) for row in rows]
                for column in columns
            }
            table = pa.table(payload)
            conn.register(alias, table)
            registered = True
            conn.execute(
                f"INSERT INTO {relation_name} ({quoted_columns}) "
                f"SELECT {quoted_columns} FROM {alias}"
            )
            inserted = True
        except Exception as exc:
            logger.debug("Arrow batch insert unavailable; using executemany: %s", exc)
        finally:
            if registered:
                try:
                    conn.unregister(alias)
                except Exception as exc:
                    logger.debug("Unable to unregister Arrow batch %s: %s", alias, exc)
        if inserted:
            return

    if callable(getattr(conn, "register", None)) and _insert_row_batch_pandas(
        conn, relation_name, columns, rows
    ):
        return

    # Last resort. executemany writes row by row, and in autocommit each row can
    # reach the disk on its own: a crawl of a few thousand pages takes minutes.
    placeholders = ", ".join("?" for _ in columns)
    sql = f"INSERT INTO {relation_name} ({quoted_columns}) VALUES ({placeholders})"
    values = [
        tuple(_convert_duckdb_value(row.get(column)) for column in columns)
        for row in rows
    ]
    conn.executemany(sql, values)


def _insert_row_batch_pandas(
    conn: Any,
    relation_name: str,
    columns: Sequence[str],
    rows: Sequence[Mapping[str, Any]],
) -> bool:
    """Insert one batch as a pandas frame; False when that is not possible.

    Used without pyarrow. Object columns keep None as NULL and let the target
    table's types apply. One INSERT statement, so a failure inserts nothing.
    """
    alias = f"sf_pandas_{uuid.uuid4().hex}"
    quoted = ", ".join(_quote_identifier(column) for column in columns)
    registered = False
    try:
        import pandas as pd  # type: ignore

        frame = pd.DataFrame(
            {
                column: pd.Series(
                    [_convert_duckdb_value(row.get(column)) for row in rows], dtype=object
                )
                for column in columns
            }
        )
        conn.register(alias, frame)
        registered = True
        conn.execute(f"INSERT INTO {relation_name} ({quoted}) SELECT {quoted} FROM {alias}")
        return True
    except Exception as exc:
        logger.debug("pandas batch insert unavailable; using executemany: %s", exc)
        return False
    finally:
        if registered:
            try:
                conn.unregister(alias)
            except Exception as exc:
                logger.debug("Unable to unregister pandas batch %s: %s", alias, exc)


def _insert_rows_evolving(
    conn: Any,
    relation_name: str,
    columns: list[str],
    type_map: dict[str, str],
    rows: Iterable[Mapping[str, Any]],
) -> None:
    """Insert streaming rows while preserving columns/types first seen late."""
    batch_size = _positive_int_from_env("SF_DUCKDB_INSERT_BATCH_SIZE", _DEFAULT_INSERT_BATCH_SIZE)
    batch: list[Mapping[str, Any]] = []

    def flush() -> None:
        if not batch:
            return
        discovered = _ordered_columns(batch)
        inferred = _infer_duckdb_types(batch, discovered)
        for column in discovered:
            if column not in type_map:
                data_type = inferred[column]
                conn.execute(
                    f"ALTER TABLE {relation_name} ADD COLUMN {_quote_identifier(column)} {data_type}"
                )
                columns.append(column)
                type_map[column] = data_type
                continue
            if not any(row.get(column) is not None for row in batch):
                continue
            widened = _widen_duckdb_type(type_map[column], inferred[column])
            if widened != type_map[column]:
                conn.execute(
                    f"ALTER TABLE {relation_name} ALTER COLUMN {_quote_identifier(column)} "
                    f"SET DATA TYPE {widened}"
                )
                type_map[column] = widened
        _insert_rows(conn, relation_name, columns, batch)
        batch.clear()

    for row in rows:
        batch.append(row)
        if len(batch) >= batch_size:
            flush()
    flush()


def _widen_duckdb_type(current: str, observed: str) -> str:
    if current == observed or observed == "VARCHAR" and current == "VARCHAR":
        return current
    numeric = {current, observed}
    if numeric <= {"BOOLEAN", "BIGINT", "DOUBLE"}:
        if "DOUBLE" in numeric:
            return "DOUBLE"
        if "BIGINT" in numeric:
            return "BIGINT"
        return "BOOLEAN"
    if current == "VARCHAR" or observed == "VARCHAR":
        return "VARCHAR"
    return current if current == observed else "VARCHAR"


def _convert_duckdb_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, memoryview):
        return bytes(value)
    if isinstance(value, bytearray):
        return bytes(value)
    derby_blob = _derby_blob_bytes(value)
    if derby_blob is not None:
        return derby_blob
    derby_clob = _derby_clob_text(value)
    if derby_clob is not None:
        return derby_clob
    java_scalar = _java_scalar_value(value)
    if java_scalar is not None:
        return java_scalar
    if isinstance(value, (dict, list, tuple, set)):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, Path):
        return str(value)
    java_fallback = _java_object_fallback(value)
    if java_fallback is not None:
        return java_fallback
    return value


def _ensure_metadata_tables(conn: Any) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sf_alpha_imports (
            namespace VARCHAR,
            source_label VARCHAR,
            source_fingerprint VARCHAR,
            imported_at TIMESTAMP
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sf_alpha_exports (
            namespace VARCHAR,
            export_name VARCHAR,
            kind VARCHAR,
            relation_name VARCHAR,
            schema_version BIGINT
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sf_alpha_helpers (
            namespace VARCHAR,
            helper_name VARCHAR,
            relation_name VARCHAR,
            schema_version BIGINT,
            created_at TIMESTAMP
        )
        """
    )
    columns = _table_columns(conn, "main", "sf_alpha_imports")
    if "namespace" not in {column.lower() for column in columns}:
        conn.execute("ALTER TABLE sf_alpha_imports ADD COLUMN namespace VARCHAR")
    if "source_fingerprint" not in {column.lower() for column in columns}:
        conn.execute("ALTER TABLE sf_alpha_imports ADD COLUMN source_fingerprint VARCHAR")
    export_columns = {column.lower() for column in _table_columns(conn, "main", "sf_alpha_exports")}
    if "namespace" not in export_columns:
        conn.execute("ALTER TABLE sf_alpha_exports ADD COLUMN namespace VARCHAR")
    if "schema_version" not in export_columns:
        # Pre-existing rows stay NULL, which _export_version_current reads as
        # stale, so every sidecar written before versioning rebuilds its tabs.
        conn.execute("ALTER TABLE sf_alpha_exports ADD COLUMN schema_version BIGINT")
    helper_columns = _table_columns(conn, "main", "sf_alpha_helpers")
    helper_column_names = {column.lower() for column in helper_columns}
    if "namespace" not in helper_column_names:
        conn.execute("ALTER TABLE sf_alpha_helpers ADD COLUMN namespace VARCHAR")
    if "schema_version" not in helper_column_names:
        conn.execute("ALTER TABLE sf_alpha_helpers ADD COLUMN schema_version BIGINT")
    if "created_at" not in helper_column_names:
        conn.execute("ALTER TABLE sf_alpha_helpers ADD COLUMN created_at TIMESTAMP")
    conn.execute("UPDATE sf_alpha_imports SET namespace = '' WHERE namespace IS NULL")
    conn.execute("UPDATE sf_alpha_exports SET namespace = '' WHERE namespace IS NULL")
    conn.execute("UPDATE sf_alpha_helpers SET namespace = '' WHERE namespace IS NULL")


def _get_import_metadata(conn: Any, *, namespace: str | None = None) -> dict[str, Any] | None:
    normalized_namespace = _normalize_namespace(namespace)
    columns = _table_columns(conn, "main", "sf_alpha_imports")
    has_namespace = "namespace" in {column.lower() for column in columns}
    has_fingerprint = "source_fingerprint" in {column.lower() for column in columns}
    if has_namespace:
        select_sql = (
            """
            SELECT source_label, source_fingerprint, imported_at
            FROM sf_alpha_imports
            WHERE COALESCE(namespace, '') = ?
            LIMIT 1
            """
            if has_fingerprint
            else """
            SELECT source_label, imported_at
            FROM sf_alpha_imports
            WHERE COALESCE(namespace, '') = ?
            LIMIT 1
            """
        )
        cursor = conn.execute(select_sql, [normalized_namespace])
    else:
        if normalized_namespace:
            return None
        select_sql = (
            "SELECT source_label, source_fingerprint, imported_at FROM sf_alpha_imports LIMIT 1"
            if has_fingerprint
            else "SELECT source_label, imported_at FROM sf_alpha_imports LIMIT 1"
        )
        cursor = conn.execute(select_sql)
    row = cursor.fetchone()
    if not row:
        return None
    if has_fingerprint:
        return {
            "namespace": normalized_namespace,
            "source_label": row[0],
            "source_fingerprint": row[1],
            "imported_at": row[2],
        }
    return {
        "namespace": normalized_namespace,
        "source_label": row[0],
        "source_fingerprint": None,
        "imported_at": row[1],
    }


def _get_export_objects(conn: Any, *, namespace: str | None = None) -> list[tuple[str, str, str]]:
    normalized_namespace = _normalize_namespace(namespace)
    if _table_has_column(conn, "main", "sf_alpha_exports", "namespace"):
        cursor = conn.execute(
            """
            SELECT export_name, kind, relation_name
            FROM sf_alpha_exports
            WHERE COALESCE(namespace, '') = ?
            """,
            [normalized_namespace],
        )
    else:
        if normalized_namespace:
            return []
        cursor = conn.execute("SELECT export_name, kind, relation_name FROM sf_alpha_exports")
    rows: list[tuple[str, str, str]] = []
    seen: set[tuple[str, str]] = set()
    for raw_export_name, raw_kind, raw_relation_name in cursor.fetchall():
        kind = str(raw_kind).strip().lower()
        if kind not in {"raw", "tab"}:
            continue
        export_name = _normalize_export_name(kind, raw_export_name)
        relation_name = str(raw_relation_name)
        try:
            _assert_safe_relation(relation_name)
        except ValueError:
            continue
        if not _relation_exists(conn, relation_name):
            continue
        key = (kind, export_name)
        if key in seen:
            continue
        seen.add(key)
        rows.append((export_name, kind, relation_name))
    return rows


def _drop_exported_objects(conn: Any, *, namespace: str | None = None) -> None:
    normalized_namespace = _normalize_namespace(namespace)
    if _table_has_column(conn, "main", "sf_alpha_exports", "namespace"):
        cursor = conn.execute(
            "SELECT relation_name FROM sf_alpha_exports WHERE COALESCE(namespace, '') = ?",
            [normalized_namespace],
        )
    else:
        if normalized_namespace:
            return
        cursor = conn.execute("SELECT relation_name FROM sf_alpha_exports")
    relations = [str(row[0]) for row in cursor.fetchall()]
    relations.extend(_list_helper_relations(conn, namespace=normalized_namespace))
    seen: set[str] = set()
    for relation in relations:
        if relation in seen:
            continue
        try:
            _assert_safe_relation(relation)
        except ValueError:
            continue
        seen.add(relation)
        _drop_relation(conn, relation)
    if _table_has_column(conn, "main", "sf_alpha_exports", "namespace"):
        conn.execute("DELETE FROM sf_alpha_exports WHERE COALESCE(namespace, '') = ?", [normalized_namespace])
        conn.execute("DELETE FROM sf_alpha_imports WHERE COALESCE(namespace, '') = ?", [normalized_namespace])
        if _relation_exists(conn, "main.sf_alpha_helpers"):
            conn.execute("DELETE FROM sf_alpha_helpers WHERE COALESCE(namespace, '') = ?", [normalized_namespace])
    else:
        conn.execute("DELETE FROM sf_alpha_exports")
        conn.execute("DELETE FROM sf_alpha_imports")
        if _relation_exists(conn, "main.sf_alpha_helpers"):
            conn.execute("DELETE FROM sf_alpha_helpers")


def _store_export_metadata(
    conn: Any,
    *,
    source_label: str,
    source_fingerprint: str | None,
    objects: Sequence[tuple[str, str, str]],
    namespace: str | None = None,
) -> None:
    normalized_namespace = _normalize_namespace(namespace)
    conn.execute(
        "DELETE FROM sf_alpha_exports WHERE COALESCE(namespace, '') = ?",
        [normalized_namespace],
    )
    conn.execute(
        "DELETE FROM sf_alpha_imports WHERE COALESCE(namespace, '') = ?",
        [normalized_namespace],
    )
    conn.execute(
        """
        INSERT INTO sf_alpha_imports (namespace, source_label, source_fingerprint, imported_at)
        VALUES (?, ?, ?, ?)
        """,
        [normalized_namespace, source_label, source_fingerprint, datetime.now(timezone.utc)],
    )
    rows = list(objects)
    if not rows:
        return
    conn.executemany(
        """
        INSERT INTO sf_alpha_exports (namespace, export_name, kind, relation_name, schema_version)
        VALUES (?, ?, ?, ?, ?)
        """,
        [
            (
                normalized_namespace,
                export_name,
                kind,
                relation_name,
                DUCKDB_EXPORT_SCHEMA_VERSION,
            )
            for export_name, kind, relation_name in rows
        ],
    )


def _export_version_current(kind: str, stored: Any) -> bool:
    """Return True when a cached export is at the current extraction version.

    ``raw`` relations are verbatim table copies, so a mapping change cannot
    invalidate them; only derived ``tab`` relations carry a version. A row
    written before versioning existed reports NULL and is treated as stale so
    it rebuilds once.
    """
    if kind != "tab":
        return True
    try:
        return int(stored) >= DUCKDB_EXPORT_SCHEMA_VERSION
    except (TypeError, ValueError):
        return False


def _drop_stale_tab_exports(conn: Any, *, namespace: str | None = None) -> int:
    """Drop cached tab relations extracted by an older mapping.

    A tab relation is a materialised *extraction*, so a mapping change alters
    the values inside it while its name and shape stay identical. Without this
    the cache would serve those wrong values forever (the "Redirect URL"
    self-redirect bug). Dropping the relation plus its metadata row makes the
    next read fall through to the source crawl and re-materialise.

    Rows are dropped rather than re-stamped because ``_store_export_metadata``
    rewrites the whole namespace from a carried-forward list: stamping in place
    would mark still-stale relations as current.
    """
    if not _relation_exists(conn, "main.sf_alpha_exports"):
        return 0
    if not _table_has_column(conn, "main", "sf_alpha_exports", "schema_version"):
        return 0
    normalized_namespace = _normalize_namespace(namespace)
    has_namespace = _table_has_column(conn, "main", "sf_alpha_exports", "namespace")
    where = "kind = 'tab' AND (schema_version IS NULL OR schema_version < ?)"
    params: list[Any] = [DUCKDB_EXPORT_SCHEMA_VERSION]
    if has_namespace:
        where += " AND COALESCE(namespace, '') = ?"
        params.append(normalized_namespace)
    elif normalized_namespace:
        return 0
    stale = conn.execute(
        f"SELECT export_name, relation_name FROM sf_alpha_exports WHERE {where}", params
    ).fetchall()
    if not stale:
        return 0
    for _export_name, relation_name in stale:
        try:
            _drop_relation(conn, str(relation_name))
        except ValueError:
            # Unsafe identifier: leave the relation, still drop the metadata so
            # the reader stops trusting it.
            continue
    conn.execute(f"DELETE FROM sf_alpha_exports WHERE {where}", params)
    logger.info(
        "Dropped %d cached tab relation(s) from an older extraction version (now v%d)",
        len(stale),
        DUCKDB_EXPORT_SCHEMA_VERSION,
    )
    return len(stale)


def _helper_schema_version(helper_name: str) -> int:
    return DUCKDB_HELPER_SCHEMA_VERSIONS.get(str(helper_name).strip().lower(), DUCKDB_HELPER_SCHEMA_VERSION)


def _helper_relation_ready(conn: Any, helper_name: str, *, namespace: str | None = None) -> bool:
    relation_name = _helper_relation_name(helper_name, namespace=namespace)
    if not _relation_exists(conn, relation_name):
        return False
    if not _relation_exists(conn, "main.sf_alpha_helpers"):
        return False
    normalized_namespace = _normalize_namespace(namespace)
    normalized_helper = str(helper_name).strip().lower()
    cursor = conn.execute(
        """
        SELECT schema_version
        FROM sf_alpha_helpers
        WHERE COALESCE(namespace, '') = ?
          AND helper_name = ?
          AND relation_name = ?
        LIMIT 1
        """,
        [normalized_namespace, normalized_helper, relation_name],
    )
    row = cursor.fetchone()
    if not row:
        return False
    try:
        return int(row[0]) == _helper_schema_version(normalized_helper)
    except (TypeError, ValueError):
        return False


def _store_helper_metadata(
    conn: Any,
    helper_name: str,
    relation_name: str,
    *,
    namespace: str | None = None,
) -> None:
    normalized_namespace = _normalize_namespace(namespace)
    normalized_helper = str(helper_name).strip().lower()
    conn.execute(
        """
        DELETE FROM sf_alpha_helpers
        WHERE COALESCE(namespace, '') = ?
          AND helper_name = ?
        """,
        [normalized_namespace, normalized_helper],
    )
    conn.execute(
        """
        INSERT INTO sf_alpha_helpers (namespace, helper_name, relation_name, schema_version, created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        [
            normalized_namespace,
            normalized_helper,
            relation_name,
            _helper_schema_version(normalized_helper),
            datetime.now(timezone.utc),
        ],
    )


def _drop_relation(conn: Any, relation_name: str) -> None:
    _assert_safe_relation(relation_name)
    conn.execute(f"DROP TABLE IF EXISTS {relation_name}")


def _relation_exists(conn: Any, relation_name: str) -> bool:
    schema_name, _, table_name = relation_name.partition(".")
    if not table_name:
        schema_name, table_name = "main", schema_name
    cursor = conn.execute(
        """
        SELECT 1
        FROM information_schema.tables
        WHERE lower(table_schema) = lower(?)
          AND lower(table_name) = lower(?)
        LIMIT 1
        """,
        [schema_name, table_name],
    )
    return cursor.fetchone() is not None


def _table_columns(conn: Any, schema_name: str, table_name: str) -> list[str]:
    cursor = conn.execute(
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


def _list_helper_relations(conn: Any, *, namespace: str | None = None) -> list[str]:
    normalized_namespace = _normalize_namespace(namespace)
    helper_prefix = _helper_relation_prefix(normalized_namespace)
    cursor = conn.execute(
        """
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE lower(table_schema) = 'main'
          AND lower(table_name) LIKE ? ESCAPE '\\'
        """,
        [
            helper_prefix.lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            + "%"
        ],
    )
    return [f"{row[0]}.{row[1]}" for row in cursor.fetchall()]


def _try_sqlite_fast_export_raw_tables(conn, backend, tables, *, namespace=None):
    """Use DuckDB's installed native scanner, with the portable row path as fallback."""
    from screamingfrog.backends.sqlite_backend import SQLiteBackend
    if not isinstance(backend, SQLiteBackend) or not tables or os.environ.get("SF_DUCKDB_SQLITE_FAST_EXPORT", "1") == "0":
        return []
    # Do not download extensions implicitly. Offline installations retain parity.
    installed = conn.execute("SELECT installed FROM duckdb_extensions() WHERE extension_name='sqlite_scanner'").fetchone()
    if not installed or not installed[0]:
        return []
    alias = "sf_sqlite_" + uuid.uuid4().hex
    exports = []
    attached = False
    try:
        conn.execute("LOAD sqlite")
        path = str(backend._db_root).replace("'", "''")
        conn.execute(f"ATTACH '{path}' AS {alias} (TYPE SQLITE, READ_ONLY)")
        attached = True
        for raw_name in tables:
            export_name = _normalize_export_name("raw", raw_name)
            table = str(raw_name).split(".")[-1].strip('"')
            relation = _raw_relation_name(export_name, namespace=namespace)
            try:
                _assert_safe_relation(relation)
                cursor = backend._conn.cursor()
                try:
                    cursor.execute('PRAGMA table_info(' + _quote_identifier(table) + ')')
                    columns = cursor.fetchall()
                finally:
                    cursor.close()
                if not columns:
                    continue
                projection = ', '.join(_quote_identifier(row[1]) + ' AS ' + _quote_identifier(row[1].upper()) for row in columns)
                source = alias + '.' + _quote_identifier(table)
                if not conn.execute(f"SELECT EXISTS(SELECT 1 FROM {source})").fetchone()[0]:
                    continue
                # CTAS is atomic: a conversion failure leaves the row fallback usable.
                conn.execute(f"CREATE OR REPLACE TABLE {relation} AS SELECT {projection} FROM {source}")
                exports.append((export_name, "raw", relation))
            except Exception:
                logger.debug("SQLite scanner fell back for %s", table, exc_info=True)
    except Exception:
        logger.debug("SQLite scanner unavailable; using portable export", exc_info=True)
    finally:
        if attached:
            conn.execute(f"DETACH {alias}")
    return exports


def _raw_relation_name(raw_name: str, *, namespace: str | None = None) -> str:
    normalized_namespace = _normalize_namespace(namespace)
    upper = str(raw_name).strip().upper()
    if "." in upper:
        schema_name, table_name = upper.split(".", 1)
    else:
        schema_name, table_name = "APP", upper
    if normalized_namespace:
        safe_namespace = _safe_namespace_component(normalized_namespace)
        safe_table = f"{schema_name.lower()}_{table_name.lower()}"
        return f"main.sf_{safe_namespace}_raw_{safe_table}"
    return f"{schema_name.lower()}.{table_name.lower()}"


def _normalize_tab_name(tab_name: str) -> str:
    name = str(tab_name).strip()
    if not name.lower().endswith(".csv"):
        name = f"{name}.csv"
    return name.lower()


def _normalize_export_name(kind: str, export_name: Any) -> str:
    if str(kind).strip().lower() == "raw":
        return str(export_name).strip().upper()
    return _normalize_tab_name(str(export_name))


def _tab_relation_name(tab_name: str, *, namespace: str | None = None) -> str:
    stem = Path(tab_name).stem
    safe = "".join(ch if ch.isalnum() else "_" for ch in stem)
    normalized_namespace = _normalize_namespace(namespace)
    if normalized_namespace:
        return f"main.sf_{_safe_namespace_component(normalized_namespace)}_tab_{safe}"
    return f"main.sf_tab_{safe}"


def _helper_relation_name(helper_name: str, *, namespace: str | None = None) -> str:
    safe = "".join(ch if ch.isalnum() else "_" for ch in str(helper_name).strip().lower())
    normalized_namespace = _normalize_namespace(namespace)
    if normalized_namespace:
        return f"main.sf_{_safe_namespace_component(normalized_namespace)}_helper_{safe}"
    return f"main.sf_helper_{safe}"


def _helper_relation_prefix(namespace: str | None) -> str:
    normalized_namespace = _normalize_namespace(namespace)
    if normalized_namespace:
        return f"sf_{_safe_namespace_component(normalized_namespace)}_helper_"
    return "sf_helper_"


def _safe_namespace_component(namespace: str) -> str:
    safe = "".join(ch if ch.isalnum() else "_" for ch in str(namespace).strip().lower())
    return safe or "default"


def _normalize_namespace(namespace: str | None) -> str:
    return str(namespace or "").strip().lower()


def _table_has_column(conn: Any, schema_name: str, table_name: str, column_name: str) -> bool:
    return str(column_name).lower() in {column.lower() for column in _table_columns(conn, schema_name, table_name)}


def _list_namespaces(conn: Any) -> list[str]:
    if not _relation_exists(conn, "main.sf_alpha_imports"):
        return [""]
    if not _table_has_column(conn, "main", "sf_alpha_imports", "namespace"):
        return [""]
    cursor = conn.execute(
        "SELECT DISTINCT COALESCE(namespace, '') FROM sf_alpha_imports ORDER BY COALESCE(namespace, '')"
    )
    return [str(row[0] or "") for row in cursor.fetchall()]


def iter_cursor_rows(cursor: Any, batch_size: int = _FETCH_BATCH_SIZE) -> Iterator[tuple[Any, ...]]:
    fetchmany = getattr(cursor, "fetchmany", None)
    if not callable(fetchmany):
        for row in cursor.fetchall():
            yield row
        return
    while True:
        rows = fetchmany(batch_size)
        if not rows:
            break
        for row in rows:
            yield row


def _derby_blob_bytes(value: Any) -> bytes | None:
    get_bytes = getattr(value, "getBytes", None)
    length_fn = getattr(value, "length", None)
    if not callable(get_bytes) or not callable(length_fn):
        return None
    try:
        length = int(length_fn())
    except Exception:
        return None
    try:
        return bytes(get_bytes(1, length))
    except Exception:
        return None


def _derby_clob_text(value: Any) -> str | None:
    get_substring = getattr(value, "getSubString", None)
    length_fn = getattr(value, "length", None)
    if not callable(get_substring) or not callable(length_fn):
        return None
    try:
        length = int(length_fn())
    except Exception:
        return None
    try:
        return str(get_substring(1, length))
    except Exception:
        return None


def _java_scalar_value(value: Any) -> Any:
    class_name = _java_class_name(value)
    if class_name is None:
        return None
    if class_name == "java.lang.Boolean":
        boolean_value = getattr(value, "booleanValue", None)
        if callable(boolean_value):
            try:
                return bool(boolean_value())
            except Exception:
                return None
        return None
    if class_name in {
        "java.lang.Integer",
        "java.lang.Long",
        "java.lang.Short",
        "java.lang.Byte",
        "java.math.BigInteger",
    }:
        try:
            return int(value)
        except Exception:
            return None
    if class_name in {
        "java.lang.Double",
        "java.lang.Float",
        "java.math.BigDecimal",
    }:
        try:
            return float(value)
        except Exception:
            return None
    if class_name in {"java.lang.String", "java.lang.Character"}:
        try:
            return str(value)
        except Exception:
            return None
    return None


def _java_object_fallback(value: Any) -> str | None:
    class_name = _java_class_name(value)
    if class_name is None:
        return None
    try:
        return str(value)
    except Exception:
        return None


def _java_class_name(value: Any) -> str | None:
    class_name = getattr(value, "__sf_java_class_name__", None)
    if isinstance(class_name, str) and class_name:
        return class_name
    type_text = str(type(value))
    prefix = "<java class '"
    suffix = "'>"
    if type_text.startswith(prefix) and type_text.endswith(suffix):
        return type_text[len(prefix) : -len(suffix)]
    return None


def _quote_identifier(value: str) -> str:
    return '"' + str(value).replace('"', '""') + '"'


def _resolve_export_tabs(backend: Any, tabs: Sequence[str] | str | None) -> tuple[str, ...]:
    if tabs is None:
        return DEFAULT_DUCKDB_TABS
    if isinstance(tabs, str):
        if tabs.strip().lower() != "all":
            return (_normalize_tab_name(tabs),)
        return tuple(_normalize_tab_name(name) for name in backend.list_tabs())
    return tuple(_normalize_tab_name(name) for name in tabs)


def _import_duckdb():
    try:
        import duckdb
    except ModuleNotFoundError as exc:  # pragma: no cover - dependency error path
        raise ImportError("duckdb is required for DuckDB export support.") from exc
    return duckdb


def _infer_source_fingerprint_from_backend(backend: Any) -> str | None:
    db_path = getattr(backend, "db_path", None)
    if db_path is None:
        return None
    try:
        return _source_fingerprint(Path(db_path))
    except Exception:
        return None


def _source_fingerprint(path: Path) -> str:
    target = path.resolve()
    if target.is_file():
        stat = target.stat()
        fingerprint = f"file:{stat.st_size}:{stat.st_mtime_ns}"
        wal = Path(str(target) + "-wal")
        if wal.is_file():
            wal_stat = wal.stat()
            fingerprint += f":wal:{wal_stat.st_size}:{wal_stat.st_mtime_ns}"
        return fingerprint

    # Directory mtimes change when an ignored cache/WAL is created, so only
    # source-file metadata participates in the fingerprint.
    latest_mtime = 0
    total_size = 0
    file_count = 0
    for child in target.rglob("*"):
        if not child.is_file():
            continue
        name = child.name.lower()
        if child.suffix.lower() == ".duckdb" or name.endswith(".duckdb.wal"):
            continue
        stat = child.stat()
        file_count += 1
        total_size += int(stat.st_size)
        latest_mtime = max(latest_mtime, int(stat.st_mtime_ns))
    return f"dir:{file_count}:{total_size}:{latest_mtime}"

