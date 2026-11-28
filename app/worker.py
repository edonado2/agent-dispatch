from __future__ import annotations

import os
import time
from collections.abc import Callable
from contextlib import closing

from app.db import init_db
from app.repository import claim_job, complete_job, fail_job, get_job

Handler = Callable[[dict], dict]


def _echo(payload: dict) -> dict:
    return dict(payload)


def _sleep(payload: dict) -> dict:
    seconds = payload.get("seconds", 0)
    try:
        seconds = float(seconds)
    except (TypeError, ValueError):
        seconds = 0.0
    seconds = min(5.0, max(0.0, seconds))
    time.sleep(seconds)
    return {"slept": seconds}


HANDLERS: dict[str, Handler] = {
    "echo": _echo,
    "sleep": _sleep,
}


def run_once(conn, worker_id: str, now: float) -> str:
    claimed = claim_job(conn, worker_id=worker_id, now=now)
    if claimed is None:
        return "idle"

    job = get_job(conn, claimed["id"])
    if job is None or job["status"] == "cancelled":
        return "cancelled"
    if job["status"] != "running":
        return "cancelled"

    token = job["lease_token"]
    if token is None:
        return "cancelled"

    try:
        handler_name = job["payload"].get("handler")
        handler = HANDLERS.get(handler_name)
        if handler is None:
            raise KeyError(f"unknown handler: {handler_name!r}")
        result = handler(job["payload"])
    except Exception as exc:
        fail_job(conn, job["id"], token, str(exc), now)
        return "completed"

    complete_job(conn, job["id"], token, result, now)
    return "completed"


def main() -> None:
    db_path = os.environ.get("AI_DISPATCH_DB", "dispatch.sqlite3")
    worker_id = os.environ.get("WORKER_ID", "worker")
    with closing(init_db(db_path)) as conn:
        while True:
            if run_once(conn, worker_id, time.time()) == "idle":
                time.sleep(0.2)


if __name__ == "__main__":
    main()
