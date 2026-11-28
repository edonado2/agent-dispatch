import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import repository
from app.config import BACKOFF_BASE, BACKOFF_CAP, MAX_ATTEMPTS
from app.db import init_db
from app.main import create_app


def _db_path(tmp_path: Path) -> Path:
    return tmp_path / "retry.sqlite3"


def _conn(tmp_path: Path) -> sqlite3.Connection:
    conn = init_db(_db_path(tmp_path))
    conn.row_factory = sqlite3.Row
    return conn


def _claim(tmp_path: Path, *, key: str = "retry") -> tuple[dict, float]:
    with closing(_conn(tmp_path)) as conn:
        created, replay = repository.create_job(conn, key=key, payload={"a": 1})
        assert not replay
        now = time.time()
        claimed = repository.claim_job(conn, worker_id="w1", now=now)
        assert claimed is not None
        return claimed, now


def test_fail_schedules_retry(tmp_path: Path) -> None:
    claimed, now = _claim(tmp_path)
    with closing(_conn(tmp_path)) as conn:
        failed = repository.fail_job(
            conn, claimed["id"], claimed["lease_token"], "boom", now
        )
        assert failed is not None
        assert failed["status"] == "queued"
        assert failed["attempts"] == 1
        assert failed["error"] == "boom"
        assert failed["lease_token"] is None
        assert now + BACKOFF_BASE <= failed["available_at"] < now + BACKOFF_BASE + 1

        assert repository.claim_job(conn, worker_id="w2", now=now) is None
        retried = repository.claim_job(conn, worker_id="w2", now=failed["available_at"])
        assert retried is not None
        assert retried["id"] == claimed["id"]
        assert retried["attempts"] == 1


def test_max_attempts_dead_letters(tmp_path: Path) -> None:
    claimed, now = _claim(tmp_path)
    with closing(_conn(tmp_path)) as conn:
        failed = None
        for attempt in range(1, MAX_ATTEMPTS + 1):
            current = (
                claimed
                if attempt == 1
                else repository.claim_job(conn, worker_id="w1", now=now)
            )
            assert current is not None
            failed = repository.fail_job(
                conn, current["id"], current["lease_token"], f"err{attempt}", now
            )
            assert failed is not None
            assert failed["attempts"] == attempt
            now = failed["available_at"] + 0.001

        assert failed["status"] == "dead"
        assert failed["lease_token"] is None
        assert repository.get_job(conn, claimed["id"])["status"] == "dead"
        assert (
            repository.claim_job(conn, worker_id="w2", now=now + 10_000) is None
        )
        assert (
            repository.complete_job(
                conn, claimed["id"], claimed["lease_token"], {"ok": True}, now
            )
            is None
        )


def test_complete_with_wrong_token_is_conflict(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        created = client.post("/v1/jobs", json={"key": "k1", "payload": {"a": 1}})
        assert created.status_code == 201
        claimed = client.post("/v1/workers/claim", json={"worker_id": "w1"})
        assert claimed.status_code == 200
        job_id = claimed.json()["id"]

        resp = client.post(
            f"/v1/jobs/{job_id}/complete",
            json={"token": "wrong", "result": {"ok": True}},
        )
        assert resp.status_code == 409

        job = client.get(f"/v1/jobs/{job_id}").json()
        assert job["status"] == "running"
        assert job["attempts"] == 0
        assert job["result"] is None


def test_complete_endpoint_stores_result_and_clears_lease(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        client.post("/v1/jobs", json={"key": "k1", "payload": {"a": 1}})
        claimed = client.post("/v1/workers/claim", json={"worker_id": "w1"}).json()
        token = claimed["lease_token"]

        resp = client.post(
            f"/v1/jobs/{claimed['id']}/complete",
            json={"token": token, "result": {"ok": True}},
        )
        assert resp.status_code == 200
        done = resp.json()
        assert done["status"] == "succeeded"
        assert done["result"] == {"ok": True}
        assert done["lease_token"] is None
        assert done["lease_until"] is None
        assert (
            client.post("/v1/workers/claim", json={"worker_id": "w2"}).status_code
            == 204
        )


def test_fail_with_wrong_token_is_conflict(tmp_path: Path) -> None:
    claimed, now = _claim(tmp_path)
    with closing(_conn(tmp_path)) as conn:
        assert (
            repository.fail_job(conn, claimed["id"], "wrong", "boom", now) is None
        )
        unchanged = repository.get_job(conn, claimed["id"])
        assert unchanged["status"] == "running"
        assert unchanged["attempts"] == 0
        assert unchanged["error"] is None

    with TestClient(create_app(_db_path(tmp_path))) as client:
        resp = client.post(
            f"/v1/jobs/{claimed['id']}/fail",
            json={"token": "wrong", "error": "boom"},
        )
        assert resp.status_code == 409


def test_fail_endpoint_schedules_retry(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        client.post("/v1/jobs", json={"key": "k1", "payload": {"a": 1}})
        claimed = client.post("/v1/workers/claim", json={"worker_id": "w1"}).json()

        resp = client.post(
            f"/v1/jobs/{claimed['id']}/fail",
            json={"token": claimed["lease_token"], "error": "boom"},
        )
        assert resp.status_code == 200
        failed = resp.json()
        assert failed["status"] == "queued"
        assert failed["attempts"] == 1
        assert failed["error"] == "boom"
        assert failed["available_at"] > time.time()


def test_non_running_jobs_reject_transitions(tmp_path: Path) -> None:
    claimed, now = _claim(tmp_path)
    with closing(_conn(tmp_path)) as conn:
        done = repository.complete_job(
            conn, claimed["id"], claimed["lease_token"], {"ok": True}, now
        )
        assert done is not None
        assert (
            repository.fail_job(conn, claimed["id"], claimed["lease_token"], "boom", now)
            is None
        )
        assert repository.get_job(conn, claimed["id"])["status"] == "succeeded"


def test_retry_jitter_is_stable_for_same_job(tmp_path: Path) -> None:
    claimed, now = _claim(tmp_path)
    with closing(_conn(tmp_path)) as conn:
        first = repository.fail_job(
            conn, claimed["id"], claimed["lease_token"], "boom", now
        )
        assert first is not None
        reclaimed = repository.claim_job(
            conn, worker_id="w2", now=first["available_at"]
        )
        assert reclaimed is not None
        second = repository.fail_job(
            conn,
            reclaimed["id"],
            reclaimed["lease_token"],
            "boom",
            first["available_at"],
        )
        assert second is not None
        first_delay = first["available_at"] - now
        second_delay = second["available_at"] - first["available_at"]
        assert second_delay - first_delay == pytest.approx(
            min(BACKOFF_CAP, 2 * BACKOFF_BASE) - min(BACKOFF_CAP, BACKOFF_BASE)
        )


def test_retry_jitter_depends_on_job_id(tmp_path: Path) -> None:
    delays = []
    for key in ("a", "b"):
        claimed, now = _claim(tmp_path, key=key)
        with closing(_conn(tmp_path)) as conn:
            failed = repository.fail_job(
                conn, claimed["id"], claimed["lease_token"], "boom", now
            )
            assert failed is not None
            delays.append(failed["available_at"] - now - BACKOFF_BASE)
    assert delays[0] != delays[1]


def test_fail_endpoint_rejects_succeeded_job_with_matching_token(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        client.post("/v1/jobs", json={"key": "k1", "payload": {"a": 1}})
        claimed = client.post("/v1/workers/claim", json={"worker_id": "w1"}).json()
        job_id = claimed["id"]
        token = claimed["lease_token"]

        completed = client.post(
            f"/v1/jobs/{job_id}/complete",
            json={"token": token, "result": {"ok": True}},
        )
        assert completed.status_code == 200

        resp = client.post(
            f"/v1/jobs/{job_id}/fail",
            json={"token": token, "error": "boom"},
        )
        assert resp.status_code == 409

        job = client.get(f"/v1/jobs/{job_id}").json()
        assert job["status"] == "succeeded"
        assert job["result"] == {"ok": True}
        assert job["error"] is None


def test_complete_endpoint_rejects_dead_job_with_matching_token(tmp_path: Path) -> None:
    claimed, now = _claim(tmp_path)
    token = claimed["lease_token"]
    with closing(_conn(tmp_path)) as conn:
        for _ in range(MAX_ATTEMPTS):
            failed = repository.fail_job(conn, claimed["id"], token, "boom", now)
            assert failed is not None
            if failed["status"] == "queued":
                reclaimed = repository.claim_job(
                    conn, worker_id="w2", now=failed["available_at"]
                )
                assert reclaimed is not None
                token = reclaimed["lease_token"]
                now = failed["available_at"]
        assert failed["status"] == "dead"

    with TestClient(create_app(_db_path(tmp_path))) as client:
        resp = client.post(
            f"/v1/jobs/{claimed['id']}/complete",
            json={"token": token, "result": {"ok": True}},
        )
        assert resp.status_code == 409

        job = client.get(f"/v1/jobs/{claimed['id']}").json()
        assert job["status"] == "dead"
        assert job["attempts"] == MAX_ATTEMPTS
