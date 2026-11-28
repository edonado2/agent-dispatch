import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from fastapi.testclient import TestClient

from app.config import LEASE_SECONDS
from app.db import init_db
from app.main import create_app
from app.repository import claim_job, create_job, get_job, heartbeat


def _db_path(tmp_path: Path) -> Path:
    return tmp_path / "claim.sqlite3"


def _conn(tmp_path: Path) -> sqlite3.Connection:
    conn = init_db(_db_path(tmp_path))
    conn.row_factory = sqlite3.Row
    return conn


def test_second_worker_cannot_claim_same_job(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        created = client.post("/v1/jobs", json={"key": "k1", "payload": {"a": 1}})
        assert created.status_code == 201

        first = client.post("/v1/workers/claim", json={"worker_id": "w1"})
        assert first.status_code == 200
        claimed = first.json()
        assert claimed["id"] == created.json()["id"]
        assert claimed["status"] == "running"
        assert claimed["lease_token"]

        second = client.post("/v1/workers/claim", json={"worker_id": "w2"})
        assert second.status_code == 204
        assert second.content == b""


def test_concurrent_claims_are_exclusive(tmp_path: Path) -> None:
    with closing(_conn(tmp_path)) as conn:
        created, _ = create_job(conn, key="concurrent", payload={"a": 1})
    now = time.time()
    workers = 8
    barrier = threading.Barrier(workers)

    def claim_one(index: int) -> dict | None:
        conn = sqlite3.connect(str(_db_path(tmp_path)))
        conn.row_factory = sqlite3.Row
        try:
            barrier.wait()
            return claim_job(conn, worker_id=f"w{index}", now=now)
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(claim_one, range(workers)))

    claimed = [job for job in results if job is not None]
    assert len(claimed) == 1
    assert claimed[0]["id"] == created["id"]

    with closing(_conn(tmp_path)) as conn:
        running = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE status = 'running'"
        ).fetchone()[0]
        assert running == 1


def test_job_not_available_yet_is_not_claimed(tmp_path: Path) -> None:
    with closing(_conn(tmp_path)) as conn:
        job, _ = create_job(conn, key="later", payload={"a": 1})
        now = time.time()
        conn.execute(
            "UPDATE jobs SET available_at = ? WHERE id = ?", (now + 10, job["id"])
        )
        conn.commit()

        assert claim_job(conn, worker_id="w1", now=now) is None
        untouched = get_job(conn, job["id"])
        assert untouched is not None
        assert untouched["status"] == "queued"
        assert untouched["lease_token"] is None


def test_expired_running_job_is_reclaimed(tmp_path: Path) -> None:
    with closing(_conn(tmp_path)) as conn:
        job, replay = create_job(conn, key="k1", payload={"a": 1})
        assert not replay
        now = time.time()
        old_token = "old-token"
        conn.execute(
            "UPDATE jobs SET status = 'running', lease_token = ?, lease_until = ? WHERE id = ?",
            (old_token, now - 1, job["id"]),
        )
        conn.commit()

        claimed = claim_job(conn, worker_id="w1", now=now)
        assert claimed is not None
        assert claimed["id"] == job["id"]
        assert claimed["status"] == "running"
        assert claimed["lease_token"] != old_token
        assert claimed["lease_until"] == now + LEASE_SECONDS


def test_heartbeat_with_wrong_token_is_conflict(tmp_path: Path) -> None:
    with closing(_conn(tmp_path)) as conn:
        created, _ = create_job(conn, key="k1", payload={"a": 1})
        claimed = claim_job(conn, worker_id="w1", now=time.time())
        assert claimed is not None
        token = claimed["lease_token"]

        assert heartbeat(conn, created["id"], "wrong-token", time.time()) is False
        assert heartbeat(conn, created["id"], token, time.time()) is True
        refreshed = get_job(conn, created["id"])
        assert refreshed is not None
        assert refreshed["lease_until"] > claimed["lease_until"]

        conn.execute("UPDATE jobs SET status = 'succeeded' WHERE id = ?", (created["id"],))
        conn.commit()
        later = refreshed["lease_until"] + LEASE_SECONDS
        assert heartbeat(conn, created["id"], token, later) is False
        unchanged = get_job(conn, created["id"])
        assert unchanged is not None
        assert unchanged["lease_until"] == refreshed["lease_until"]

    with TestClient(create_app(_db_path(tmp_path))) as client:
        created = client.post("/v1/jobs", json={"key": "k2", "payload": {"a": 2}})
        assert created.status_code == 201
        claimed = client.post("/v1/workers/claim", json={"worker_id": "w1"})
        assert claimed.status_code == 200
        token = claimed.json()["lease_token"]
        job_id = claimed.json()["id"]

        wrong = client.post(f"/v1/jobs/{job_id}/heartbeat", json={"token": "wrong-token"})
        assert wrong.status_code == 409

        right = client.post(f"/v1/jobs/{job_id}/heartbeat", json={"token": token})
        assert right.status_code == 200
        assert right.json()["lease_until"] > claimed.json()["lease_until"]
