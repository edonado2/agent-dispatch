import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import repository
from app.db import init_db
from app.main import create_app


def _db_path(tmp_path: Path) -> Path:
    return tmp_path / "cancel.sqlite3"


def _conn(tmp_path: Path) -> sqlite3.Connection:
    conn = init_db(_db_path(tmp_path))
    conn.row_factory = sqlite3.Row
    return conn


def _create_and_claim(client: TestClient, key: str = "k1") -> dict:
    created = client.post("/v1/jobs", json={"key": key, "payload": {"a": 1}})
    assert created.status_code == 201
    claimed = client.post("/v1/workers/claim", json={"worker_id": "w1"})
    assert claimed.status_code == 200
    return claimed.json()


def test_cancel_active_lease(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        claimed = _create_and_claim(client)
        job_id = claimed["id"]
        assert claimed["lease_token"]

        resp = client.post(f"/v1/jobs/{job_id}/cancel")
        assert resp.status_code == 200
        cancelled = resp.json()
        assert cancelled["status"] == "cancelled"
        assert cancelled["lease_token"] is None
        assert cancelled["lease_until"] is None

        stored = client.get(f"/v1/jobs/{job_id}").json()
        assert stored["status"] == "cancelled"
        assert stored["lease_token"] is None
        assert stored["lease_until"] is None


def test_late_heartbeat_cannot_resurrect(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        claimed = _create_and_claim(client)
        job_id = claimed["id"]
        token = claimed["lease_token"]
        assert client.post(f"/v1/jobs/{job_id}/cancel").status_code == 200

        beat = client.post(f"/v1/jobs/{job_id}/heartbeat", json={"token": token})
        assert beat.status_code == 409
        complete = client.post(
            f"/v1/jobs/{job_id}/complete",
            json={"token": token, "result": {"ok": True}},
        )
        assert complete.status_code == 409

        stored = client.get(f"/v1/jobs/{job_id}").json()
        assert stored["status"] == "cancelled"
        assert stored["result"] is None
        assert stored["lease_token"] is None
        assert stored["lease_until"] is None


def test_cancelled_job_is_not_claimable(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        claimed = _create_and_claim(client)
        job_id = claimed["id"]
        assert client.post(f"/v1/jobs/{job_id}/cancel").status_code == 200

        second = client.post("/v1/workers/claim", json={"worker_id": "w2"})
        assert second.status_code == 204
        assert second.content == b""

    with closing(_conn(tmp_path)) as conn:
        assert repository.claim_job(conn, worker_id="w2", now=time.time() + 100_000) is None


@pytest.mark.parametrize("status", ["succeeded", "dead"])
def test_terminal_jobs_cannot_be_cancelled(tmp_path: Path, status: str) -> None:
    with closing(_conn(tmp_path)) as conn:
        created, replay = repository.create_job(conn, key="k1", payload={"a": 1})
        assert not replay
        conn.execute("UPDATE jobs SET status = ? WHERE id = ?", (status, created["id"]))
        conn.commit()

    with TestClient(create_app(_db_path(tmp_path))) as client:
        resp = client.post(f"/v1/jobs/{created['id']}/cancel")
        assert resp.status_code == 409
        stored = client.get(f"/v1/jobs/{created['id']}").json()
        assert stored["status"] == status


def test_unknown_job_cancel_is_conflict(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        resp = client.post("/v1/jobs/999/cancel")
        assert resp.status_code == 409


def test_cancel_job_repository_returns_dict_or_none(tmp_path: Path) -> None:
    with closing(_conn(tmp_path)) as conn:
        queued, replay = repository.create_job(conn, key="queued", payload={"a": 1})
        assert not replay
        cancelled = repository.cancel_job(conn, queued["id"])
        assert cancelled is not None
        assert cancelled["status"] == "cancelled"
        assert cancelled["lease_token"] is None
        assert cancelled["lease_until"] is None

        for key, status in (("done", "succeeded"), ("failed", "dead")):
            job, replay = repository.create_job(conn, key=key, payload={"a": 1})
            assert not replay
            conn.execute("UPDATE jobs SET status = ? WHERE id = ?", (status, job["id"]))
            conn.commit()
            assert repository.cancel_job(conn, job["id"]) is None
            stored = repository.get_job(conn, job["id"])
            assert stored is not None
            assert stored["status"] == status

        assert repository.cancel_job(conn, 999) is None
