import time
from pathlib import Path

from app.db import init_db
from app.repository import cancel_job, claim_job, create_job, get_job
from app.worker import HANDLERS, run_once


def _conn(tmp_path: Path, name: str = "worker.sqlite3"):
    conn = init_db(tmp_path / name)
    conn.row_factory = __import__("sqlite3").Row
    return conn


def test_echo_handler_returns_payload() -> None:
    assert HANDLERS["echo"]({"message": "hi"}) == {"message": "hi"}


def test_sleep_handler_is_bounded() -> None:
    start = time.monotonic()
    assert HANDLERS["sleep"]({"seconds": 99}) == {"slept": 5.0}
    assert time.monotonic() - start < 6
    assert HANDLERS["sleep"]({"seconds": -1}) == {"slept": 0.0}


def test_worker_stops_on_cancellation(tmp_path: Path) -> None:
    conn = _conn(tmp_path)
    try:
        job, _ = create_job(conn, key="k1", payload={"handler": "echo", "message": "hi"})
        now = job["available_at"]
        claimed = claim_job(conn, worker_id="w1", now=now)
        assert claimed is not None
        cancelled = cancel_job(conn, claimed["id"])
        assert cancelled is not None
        result = run_once(conn, worker_id="w2", now=now + 1)
        assert result == "idle"
        stored = get_job(conn, job["id"])
        assert stored is not None
        assert stored["status"] == "cancelled"
    finally:
        conn.close()


def test_unknown_handler_fails_job(tmp_path: Path) -> None:
    conn = _conn(tmp_path, "unknown.sqlite3")
    try:
        job, _ = create_job(conn, key="k1", payload={"handler": "nope"})
        now = job["available_at"]
        result = run_once(conn, worker_id="w1", now=now)
        assert result == "completed"
        stored = get_job(conn, job["id"])
        assert stored is not None
        assert stored["status"] == "queued"
        assert stored["attempts"] == 1
        assert "unknown handler" in (stored["error"] or "")
    finally:
        conn.close()


def test_run_once_returns_cancelled_when_job_cancelled_after_claim(tmp_path: Path, monkeypatch) -> None:
    conn = _conn(tmp_path, "cancelled.sqlite3")
    try:
        job, _ = create_job(conn, key="k1", payload={"handler": "echo", "x": 1})
        now = job["available_at"]

        import app.worker as worker

        real_claim = worker.claim_job

        def claim_then_cancel(c, *, worker_id: str, now: float):
            j = real_claim(c, worker_id=worker_id, now=now)
            if j is not None:
                cancel_job(c, j["id"])
            return j

        monkeypatch.setattr(worker, "claim_job", claim_then_cancel)
        result = worker.run_once(conn, worker_id="w1", now=now)
        assert result == "cancelled"
        stored = get_job(conn, job["id"])
        assert stored is not None
        assert stored["status"] == "cancelled"
    finally:
        conn.close()


def test_unhashable_handler_name_fails_job(tmp_path: Path) -> None:
    conn = _conn(tmp_path, "unhashable.sqlite3")
    try:
        job, _ = create_job(conn, key="k1", payload={"handler": ["echo"]})
        now = job["available_at"]
        result = run_once(conn, worker_id="w1", now=now)
        assert result == "completed"
        stored = get_job(conn, job["id"])
        assert stored is not None
        assert stored["status"] == "queued"
        assert stored["attempts"] == 1
        assert stored["lease_token"] is None
        assert stored["lease_until"] is None
        assert stored["error"]
        assert "unhashable type" in stored["error"]
    finally:
        conn.close()
