import importlib
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi import FastAPI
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


def test_payload_mismatch_raises_typed_error(tmp_path: Path) -> None:
    from app.repository import PayloadMismatchError, create_job

    db_path = tmp_path / "jobs.sqlite3"
    conn = init_db(db_path)
    conn.row_factory = sqlite3.Row
    try:
        create_job(conn, key="k1", payload={"a": 1})
        with pytest.raises(PayloadMismatchError):
            create_job(conn, key="k1", payload={"a": 2})
    finally:
        conn.close()


def test_module_exports_app(monkeypatch, tmp_path: Path) -> None:
    db_path = tmp_path / "export.sqlite3"
    monkeypatch.setenv("AI_DISPATCH_DB", str(db_path))
    import app.main as main_mod

    main_mod = importlib.reload(main_mod)
    assert isinstance(main_mod.app, FastAPI)
    with TestClient(main_mod.app) as client:
        resp = client.post("/v1/jobs", json={"key": "k1", "payload": {"a": 1}})
        assert resp.status_code == 201


def test_concurrent_same_key_posts_create_one_job(tmp_path: Path) -> None:
    with _client(tmp_path) as client:
        def post_one(_i: int):
            return client.post("/v1/jobs", json={"key": "same", "payload": {"a": 1}})

        with ThreadPoolExecutor(max_workers=8) as pool:
            responses = list(pool.map(post_one, range(24)))

        assert all(r.status_code in (200, 201) for r in responses)
        ids = {r.json()["id"] for r in responses}
        assert len(ids) == 1
        assert sum(1 for r in responses if r.status_code == 201) == 1
        assert sum(1 for r in responses if r.status_code == 200) == 23
