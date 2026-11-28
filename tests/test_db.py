import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from app.db import init_db


def test_schema_has_expected_columns(tmp_path: Path) -> None:
    db_path = tmp_path / "jobs.sqlite3"

    with closing(init_db(db_path)) as conn:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(jobs)")}
        assert {
            "key",
            "status",
            "attempts",
            "lease_token",
            "lease_until",
            "available_at",
            "payload_hash",
        } <= columns
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        indexes = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'jobs'"
            )
        }
        assert "idx_jobs_status_available_at" in indexes
        assert [
            row[2]
            for row in conn.execute("PRAGMA index_info(idx_jobs_status_available_at)")
        ] == ["status", "available_at"]

    with closing(init_db(db_path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0
        insert = (
            "INSERT INTO jobs "
            "(key, payload_hash, payload, status, available_at, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        values = ("k", "h", "{}", "queued", 0.0, 0.0, 0.0)
        conn.execute(insert, values)
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(insert, values)
