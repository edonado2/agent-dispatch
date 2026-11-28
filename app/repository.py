import hashlib
import json
import sqlite3
import time
import uuid

from app.config import BACKOFF_BASE, BACKOFF_CAP, LEASE_SECONDS, MAX_ATTEMPTS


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


def cancel_job(conn: sqlite3.Connection, job_id: int | str) -> dict | None:
    cur = conn.execute(
        """
        UPDATE jobs
        SET status = 'cancelled', lease_token = NULL, lease_until = NULL,
            updated_at = ?
        WHERE id = ? AND status NOT IN ('succeeded', 'dead')
        """,
        (time.time(), job_id),
    )
    conn.commit()
    if cur.rowcount != 1:
        return None
    job = get_job(conn, job_id)
    assert job is not None
    return job


def claim_job(conn: sqlite3.Connection, *, worker_id: str, now: float) -> dict | None:
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            """
            SELECT id FROM jobs
            WHERE (status = 'queued' OR (status = 'running' AND lease_until < ?))
              AND available_at <= ?
            ORDER BY created_at
            LIMIT 1
            """,
            (now, now),
        ).fetchone()
        if row is None:
            conn.rollback()
            return None
        job_id = row[0]
        conn.execute(
            """
            UPDATE jobs
            SET status = 'running', lease_token = ?, lease_until = ?
            WHERE id = ?
            """,
            (uuid.uuid4().hex, now + LEASE_SECONDS, job_id),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    job = get_job(conn, job_id)
    assert job is not None
    return job


def heartbeat(
    conn: sqlite3.Connection, job_id: int | str, token: str, now: float
) -> bool:
    cur = conn.execute(
        """
        UPDATE jobs SET lease_until = ?
        WHERE id = ? AND lease_token = ? AND status = 'running'
        """,
        (now + LEASE_SECONDS, job_id, token),
    )
    conn.commit()
    return cur.rowcount == 1


def _retry_jitter(job_id: int | str) -> float:
    return (int(job_id) * 0.137) % 1.0


def complete_job(
    conn: sqlite3.Connection,
    job_id: int | str,
    token: str,
    result: object,
    now: float,
) -> dict | None:
    cur = conn.execute(
        """
        UPDATE jobs
        SET status = 'succeeded', result = ?, lease_token = NULL,
            lease_until = NULL, updated_at = ?
        WHERE id = ? AND lease_token = ? AND status = 'running'
        """,
        (json.dumps(result, sort_keys=True), now, job_id, token),
    )
    conn.commit()
    if cur.rowcount != 1:
        return None
    job = get_job(conn, job_id)
    assert job is not None
    return job


def fail_job(
    conn: sqlite3.Connection,
    job_id: int | str,
    token: str,
    error: str,
    now: float,
) -> dict | None:
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            """
            SELECT attempts FROM jobs
            WHERE id = ? AND lease_token = ? AND status = 'running'
            """,
            (job_id, token),
        ).fetchone()
        if row is None:
            conn.rollback()
            return None
        attempts = row[0] + 1
        if attempts >= MAX_ATTEMPTS:
            conn.execute(
                """
                UPDATE jobs
                SET status = 'dead', attempts = ?, error = ?, lease_token = NULL,
                    lease_until = NULL, updated_at = ?
                WHERE id = ?
                """,
                (attempts, error, now, job_id),
            )
        else:
            delay = min(BACKOFF_CAP, BACKOFF_BASE * 2 ** (attempts - 1))
            conn.execute(
                """
                UPDATE jobs
                SET status = 'queued', attempts = ?, error = ?, available_at = ?,
                    lease_token = NULL, lease_until = NULL, updated_at = ?
                WHERE id = ?
                """,
                (
                    attempts,
                    error,
                    now + delay + _retry_jitter(job_id),
                    now,
                    job_id,
                ),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    job = get_job(conn, job_id)
    assert job is not None
    return job
