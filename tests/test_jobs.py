from pathlib import Path

from fastapi.testclient import TestClient

from app.db import init_db
from app.main import create_app


def _client(tmp_path: Path) -> TestClient:
    db_path = tmp_path / "jobs.sqlite3"
    init_db(db_path)
    return TestClient(create_app(db_path))


def test_create_job_returns_201_and_get(tmp_path: Path) -> None:
    with _client(tmp_path) as client:
        resp = client.post("/v1/jobs", json={"key": "k1", "payload": {"a": 1}})
        assert resp.status_code == 201
        body = resp.json()
        assert body["status"] == "queued"
        assert body["attempts"] == 0

        got = client.get(f"/v1/jobs/{body['id']}")
        assert got.status_code == 200
        assert got.json()["payload"] == {"a": 1}


def test_same_key_same_payload_replays(tmp_path: Path) -> None:
    with _client(tmp_path) as client:
        first = client.post("/v1/jobs", json={"key": "k1", "payload": {"a": 1}})
        assert first.status_code == 201
        second = client.post("/v1/jobs", json={"key": "k1", "payload": {"a": 1}})
        assert second.status_code == 200
        assert second.headers.get("Idempotent-Replay") == "true"
        assert second.json()["id"] == first.json()["id"]


def test_same_key_different_payload_rejects(tmp_path: Path) -> None:
    with _client(tmp_path) as client:
        first = client.post("/v1/jobs", json={"key": "k1", "payload": {"a": 1}})
        assert first.status_code == 201
        second = client.post("/v1/jobs", json={"key": "k1", "payload": {"a": 2}})
        assert second.status_code == 409
