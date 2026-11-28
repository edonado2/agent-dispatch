import hashlib
import json
import sqlite3
import time


class PayloadMismatchError(ValueError):
    pass


def _payload_hash(payload: dict) -> str:
    canonical = json.dumps(payload, sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _row_to_job(row: sqlite3.Row) -> dict:
    return {
        "id": row["id"],
        "key": row["key"],
        "payload_hash": row["payload_hash"],
        "payload": json.loads(row["payload"]),
        "status": row["status"],
        "attempts": row["attempts"],
        "lease_token": row["lease_token"],
        "lease_until": row["lease_until"],
        "available_at": row["available_at"],
        "result": json.loads(row["result"]) if row["result"] is not None else None,
        "error": row["error"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def create_job(conn: sqlite3.Connection, *, key: str, payload: dict) -> tuple[dict, bool]:
    payload_hash = _payload_hash(payload)
    now = time.time()
    payload_json = json.dumps(payload, sort_keys=True)
    try:
        cur = conn.execute(
            """
            INSERT INTO jobs (
                key, payload_hash, payload, status, attempts,
                lease_token, lease_until, available_at, result, error,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (key, payload_hash, payload_json, "queued", 0, None, None, now, None, None, now, now),
        )
        conn.commit()
        job = get_job(conn, cur.lastrowid)
        assert job is not None
        return job, False
    except sqlite3.IntegrityError:
        conn.rollback()
        row = conn.execute("SELECT * FROM jobs WHERE key = ?", (key,)).fetchone()
        if row is None:
            raise
        existing = _row_to_job(row)
        if existing["payload_hash"] != payload_hash:
            raise PayloadMismatchError("payload mismatch")
        return existing, True


def get_job(conn: sqlite3.Connection, job_id: int | str) -> dict | None:
    row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
    if row is None:
        return None
    return _row_to_job(row)
