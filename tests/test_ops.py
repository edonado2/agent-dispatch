import sqlite3
from contextlib import closing
from pathlib import Path

from fastapi.testclient import TestClient

from app.config import MAX_ATTEMPTS
from app.main import create_app

COUNTERS = ("jobs_created", "jobs_claimed", "jobs_retried", "jobs_dead")


def _db_path(tmp_path: Path) -> Path:
    return tmp_path / "ops.sqlite3"


def _counters(client: TestClient) -> dict[str, int]:
    resp = client.get("/metrics")
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/plain")
    lines = resp.text.strip().splitlines()
    parsed = dict(line.split() for line in lines)
    assert len(lines) == len(COUNTERS)
    assert set(parsed) == set(COUNTERS)
    return {name: int(value) for name, value in parsed.items()}


def _make_available(tmp_path: Path) -> None:
    with closing(sqlite3.connect(str(_db_path(tmp_path)))) as conn:
        conn.execute("UPDATE jobs SET available_at = 0")
        conn.commit()


def _fail_once(client: TestClient) -> dict:
    claimed = client.post("/v1/workers/claim", json={"worker_id": "w1"})
    assert claimed.status_code == 200
    job = claimed.json()
    failed = client.post(
        f"/v1/jobs/{job['id']}/fail",
        json={"token": job["lease_token"], "error": "boom"},
    )
    assert failed.status_code == 200
    return failed.json()


def test_healthz(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_metrics(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        before = _counters(client)
        created = client.post(
            "/v1/jobs", json={"key": "ops-1", "payload": {"handler": "echo"}}
        )
        assert created.status_code == 201
        failed = _fail_once(client)
        assert failed["status"] == "queued"
        after = _counters(client)

    assert after["jobs_created"] - before["jobs_created"] == 1
    assert after["jobs_claimed"] - before["jobs_claimed"] == 1
    assert after["jobs_retried"] - before["jobs_retried"] == 1
    assert after["jobs_dead"] - before["jobs_dead"] == 0


def test_metrics_counts_dead_letter(tmp_path: Path) -> None:
    with TestClient(create_app(_db_path(tmp_path))) as client:
        before = _counters(client)
        created = client.post(
            "/v1/jobs", json={"key": "ops-2", "payload": {"handler": "echo"}}
        )
        assert created.status_code == 201
        for attempt in range(MAX_ATTEMPTS):
            if attempt:
                _make_available(tmp_path)
            failed = _fail_once(client)
        assert failed["status"] == "dead"
        after = _counters(client)

    assert after["jobs_created"] - before["jobs_created"] == 1
    assert after["jobs_claimed"] - before["jobs_claimed"] == MAX_ATTEMPTS
    assert after["jobs_retried"] - before["jobs_retried"] == MAX_ATTEMPTS - 1
    assert after["jobs_dead"] - before["jobs_dead"] == 1
