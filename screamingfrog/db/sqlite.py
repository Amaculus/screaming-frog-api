"""Detection and read-only access to SEO Spider 25+ SQLite crawl stores."""
from __future__ import annotations

import re
import sqlite3
import zipfile
from contextlib import closing
from functools import lru_cache
from pathlib import Path

SQLITE_HEADER = b"SQLite format 3\x00"


def is_sqlite_file(path: Path) -> bool:
    if not path.is_file():
        return False
    with path.open("rb") as handle:
        return handle.read(16) == SQLITE_HEADER


def find_sqlite_db(root: Path) -> Path | None:
    if is_sqlite_file(root):
        return root
    if root.is_dir():
        candidates = [p for p in root.rglob("sql") if is_sqlite_file(p)]
        if len(candidates) > 1:
            raise ValueError("Multiple SQLite crawls found; select one project/results directory")
        return candidates[0] if candidates else None
    return None


def is_native_sqlite_source(path: Path) -> bool:
    db = find_sqlite_db(path)
    if db is not None:
        with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
            names = {r[0].lower() for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        return {"urls", "links", "unique_urls"} <= names
    if path.is_file() and zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as archive:
            for name in archive.namelist():
                if name.rsplit("/", 1)[-1] == "sql":
                    with archive.open(name) as handle:
                        if handle.read(16) == SQLITE_HEADER:
                            return True
    return False


def _closing_paren(text: str, start: int) -> int | None:
    """Index just past the ")" that closes a "(" opened before ``start``."""
    depth, end = 1, start
    while end < len(text) and depth:
        depth += (text[end] == "(") - (text[end] == ")")
        end += 1
    return None if depth else end


def _translate_trim(text: str) -> str:
    """Rewrite "TRIM(BOTH c FROM x)" as "TRIM(x, c)".

    Called while literals are hidden behind NUL-delimited markers, so ``c`` is
    always one marker and parentheses inside literals cannot unbalance the scan.
    """
    pattern = re.compile(r"\bTRIM\s*\(\s*(BOTH|LEADING|TRAILING)\s+(\x00\d+\x00)\s+FROM\s+", re.I)
    names = {"BOTH": "TRIM", "LEADING": "LTRIM", "TRAILING": "RTRIM"}
    while matches := list(pattern.finditer(text)):
        match = matches[-1]
        end = _closing_paren(text, match.end())
        if end is None:
            break
        call = f"{names[match.group(1).upper()]}({text[match.end():end - 1]}, {match.group(2)})"
        text = text[: match.start()] + call + text[end:]
    return text


@lru_cache(maxsize=512)
def translate_sql(query: str) -> str:
    # Translate the small Derby dialect used by the shared crawl mappings.
    # Keep literals, quoted identifiers and comments byte-for-byte intact.
    parts = re.split(r"('(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|--[^\n]*|/\*[\s\S]*?\*/)", query)
    for i in range(0, len(parts), 2):
        text = re.sub(r"\bAPP\.", "", parts[i], flags=re.I)
        # OFFSET and FETCH go together: SQLite wants "LIMIT n OFFSET m".
        text = re.sub(
            r"\bOFFSET\s+(\d+)\s+ROWS?\s+FETCH\s+(?:FIRST|NEXT)(?:\s+(\d+))?\s+ROWS?\s+ONLY\b",
            lambda m: f"LIMIT {m.group(2) or 1} OFFSET {m.group(1)}",
            text,
            flags=re.I,
        )
        text = re.sub(r"\bOFFSET\s+(\d+)\s+ROWS?\b", r"LIMIT -1 OFFSET \1", text, flags=re.I)
        text = re.sub(r"\bFETCH\s+(?:FIRST|NEXT)\s+(\d+|\?)\s+ROWS?\s+ONLY\b", r"LIMIT \1", text, flags=re.I)
        text = re.sub(r"\bFETCH\s+(?:FIRST|NEXT)\s+ROW\s+ONLY\b", "LIMIT 1", text, flags=re.I)
        # Derby (and the Spider) count UTF-16 units; SQLite's LENGTH counts code points.
        text = re.sub(r"\bLENGTH\s*\(", "SF_LENGTH(", text, flags=re.I)
        # SQLite NUMERIC affinity would truncate integer/integer division.
        text = re.sub(r"\bDECIMAL\s*\(\s*\d+\s*,\s*\d+\s*\)", "REAL", text, flags=re.I)
        parts[i] = text
    # Hide literals/comments while matching balanced CHAR expressions. Derby's
    # CHAR conversion is a native TEXT cast in SQLite, not a Python callback.
    protected = {}
    for i in range(1, len(parts), 2):
        marker = f"\x00{i}\x00"
        protected[marker] = parts[i]
        parts[i] = marker
    text = "".join(parts)
    text = _translate_trim(text)
    # "CAST(x AS CHAR(10))" names a type, not the conversion function.
    while matches := [
        m
        for m in re.finditer(r"\bCHAR\s*\(", text, re.I)
        if not re.search(r"\bAS\s+$", text[: m.start()], re.I)
    ]:
        match = matches[-1]
        end = _closing_paren(text, match.end())
        if end is None:
            break  # Let SQLite report malformed input.
        text = text[:match.start()] + "CAST(" + text[match.end():end-1] + " AS TEXT)" + text[end:]
    for marker, value in protected.items():
        text = text.replace(marker, value)
    return text


class SQLiteCursor:
    def __init__(self, cursor):
        self.cursor = cursor

    def execute(self, query, parameters=()):
        self.cursor.execute(translate_sql(query), parameters)
        return self

    @property
    def description(self):
        description = self.cursor.description
        return [(c[0].upper(), *c[1:]) for c in description] if description else None

    def fetchone(self):
        return self.cursor.fetchone()

    def fetchmany(self, size=1000):
        return self.cursor.fetchmany(size)

    def fetchall(self):
        return self.cursor.fetchall()

    def close(self):
        self.cursor.close()


def _utf16_length(value):
    if value is None:
        return None
    if isinstance(value, bytes):
        return len(value)
    text = str(value)
    return len(text) if text.isascii() else len(text.encode("utf-16-le", "surrogatepass")) // 2


class SQLiteConnection:
    def __init__(self, path: Path):
        # Consumers read one crawl from a worker pool, serialised by their own
        # lock. The default same-thread check rejects that even when serialised;
        # the connection is read-only and SQLite is built thread-safe.
        self.connection = sqlite3.connect(
            path.resolve().as_uri() + "?mode=ro", uri=True, check_same_thread=False
        )
        self.connection.execute("PRAGMA query_only=ON")
        self.connection.create_function("SF_LENGTH", 1, _utf16_length, deterministic=True)

    def cursor(self):
        return SQLiteCursor(self.connection.cursor())

    def existing_tables(self):
        return frozenset("APP." + row[0].upper() for row in self.connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ))

    def close(self):
        self.connection.close()
