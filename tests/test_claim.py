import sqlite3
import time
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
