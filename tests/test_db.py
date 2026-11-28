from contextlib import closing
from pathlib import Path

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

    with closing(init_db(db_path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0
