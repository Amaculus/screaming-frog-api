"""Reusable, indexed SQLite snapshots. Original crawls are never modified."""
from __future__ import annotations

import hashlib
import os
import shutil
import sqlite3
import tempfile
import zipfile
from contextlib import closing
from pathlib import Path

CACHE_VERSION = 2


def archive_snapshot(archive_path: Path) -> Path:
    """Publish a complete snapshot atomically; concurrent builders are harmless.

    Keys contain the archive's content hash, so replacements with unchanged
    timestamps cannot reuse stale data. Cache files have no open shared handles.
    Set SCREAMINGFROG_SQLITE_CACHE_DIR to control their location.
    """
    root = Path(os.environ.get("SCREAMINGFROG_SQLITE_CACHE_DIR", Path.home() / ".cache/screamingfrog/sqlite")).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    with archive_path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    target = root / f"v{CACHE_VERSION}-{digest.hexdigest()}.sqlite"
    if target.is_file():
        return target
    with tempfile.TemporaryDirectory(prefix="build-", dir=root) as temp:
        temp_path = Path(temp)
        # Read the same archive content we fingerprinted, even if its path is
        # replaced concurrently. Verify the private copy before using its key.
        private_archive = temp_path / "source.zip"
        shutil.copyfile(archive_path, private_archive)
        check = hashlib.sha256()
        with private_archive.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                check.update(chunk)
        if check.digest() != digest.digest():
            raise RuntimeError("Crawl archive changed while creating its snapshot; retry after saving")
        with zipfile.ZipFile(private_archive) as archive:
            names = archive.namelist()
            candidates = [n for n in names if n.rsplit("/", 1)[-1] == "sql"]
            if len(candidates) != 1:
                raise ValueError("Expected exactly one SQLite database in crawl archive")
            name = candidates[0]
            for member in (name, name + "-wal", name + "-shm"):
                if member in names:
                    with archive.open(member) as source, (temp_path / member.rsplit("/", 1)[-1]).open("wb") as output:
                        shutil.copyfileobj(source, output)
        snapshot = temp_path / "snapshot.sqlite"
        with closing(sqlite3.connect((temp_path / "sql").as_uri() + "?mode=ro", uri=True)) as source:
            with closing(sqlite3.connect(snapshot)) as dest:
                source.backup(dest)
                add_analysis_indexes(dest)
                dest.commit()
                dest.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                dest.execute("PRAGMA journal_mode=DELETE")
        try:
            os.replace(snapshot, target)
        except PermissionError:
            # Windows may refuse replacement while another reader uses the
            # identical winner of a concurrent build. Never overwrite it.
            if not target.is_file():
                raise
    return target


def add_analysis_indexes(connection: sqlite3.Connection) -> None:
    """Add covering indexes to our private snapshot, never the Spider's store."""
    specs = {
        "urls": [("response_code",), ("is_internal", "response_code"), ("content_type",)],
        # Key columns only: SQLite orders equal keys by rowid, which is the order
        # the Spider stored the links in. A trailing URL id would reorder them, and
        # "first hreflang" queries depend on that order.
        "links": [("src_id", "link_type"), ("dst_id", "link_type")],
    }
    for table, groups in specs.items():
        columns = {r[1].lower() for r in connection.execute(f'PRAGMA table_info("{table}")')}
        for group in groups:
            if set(group) <= columns:
                name = "sf_analysis_" + table + "_" + "_".join(group)
                connection.execute(f'CREATE INDEX IF NOT EXISTS "{name}" ON "{table}" ({",".join(group)})')
    connection.execute("ANALYZE")
