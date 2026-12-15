"""Native SQLite crawl backend sharing the mapped crawl analysis with Derby."""
from __future__ import annotations

import logging
import shutil
import os
import sqlite3
import tempfile
import zipfile
from pathlib import Path

from screamingfrog.backends.derby_backend import DerbyBackend
from screamingfrog.db.sqlite import SQLiteConnection, find_sqlite_db
from screamingfrog.db.sqlite_cache import archive_snapshot

logger = logging.getLogger(__name__)


class SQLiteBackend(DerbyBackend):
    """Read SEO Spider SQLite archives/files/projects without Java or the CLI.

    The legacy DatabaseBackend remains available for CSV-shaped SQLite stores.
    Native crawl SQL and rows use the same APP/uppercase convention as Derby.
    """

    def __init__(self, *args, **kwargs):
        try:
            super().__init__(*args, **kwargs)
        except Exception:
            self.close()
            raise

    def _open_connection(self, derby_jar=None):
        return SQLiteConnection(self._db_root)

    def _resolve_db_root(self) -> Path:
        root = find_sqlite_db(self.db_path)
        if root is not None:
            return root
        if self.db_path.is_file() and zipfile.is_zipfile(self.db_path):
            if self._work_dir is None and os.environ.get("SF_SQLITE_ARCHIVE_CACHE", "1") != "0":
                try:
                    return archive_snapshot(self.db_path)
                except (OSError, sqlite3.Error):
                    # The cache is an optimisation. A read-only or full cache
                    # location must not make the crawl unreadable.
                    logger.warning(
                        "SQLite snapshot cache unavailable; extracting to a temporary directory",
                        exc_info=True,
                    )
            # Always own a separate extraction directory, including WAL sidecars.
            # Never extract arbitrary archive paths into a caller's workspace.
            parent = self._work_dir
            if parent:
                parent.mkdir(parents=True, exist_ok=True)
            self._owned_work_dir = Path(tempfile.mkdtemp(prefix="sf_sqlite_", dir=parent))
            try:
                with zipfile.ZipFile(self.db_path) as archive:
                    candidates = [n for n in archive.namelist() if n.rsplit("/", 1)[-1] == "sql"]
                    if len(candidates) != 1:
                        raise ValueError("Expected exactly one SQLite sql file in crawl archive")
                    name = candidates[0]
                    for member in (name, name + "-wal", name + "-shm"):
                        if member in archive.namelist():
                            with archive.open(member) as source, (self._owned_work_dir / member.rsplit("/", 1)[-1]).open("wb") as target:
                                shutil.copyfileobj(source, target)
                root = find_sqlite_db(self._owned_work_dir)
                if root is None:
                    raise ValueError("Crawl archive sql file is not SQLite")
                return root
            except Exception:
                self.close()
                raise
        raise ValueError("Expected a native SQLite crawl file, .dbseospider archive or project directory")
