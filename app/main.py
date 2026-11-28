import os
import sqlite3
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Response

from app.db import init_db
from app.models import CreateJobRequest
from app.repository import (
    PayloadMismatchError,
    cancel_job,
    claim_job,
    complete_job,
    create_job,
    fail_job,
    get_job,
    heartbeat,
)


def _db_path(app: FastAPI) -> str | Path:
    return app.state.db_path


def _open_conn(app: FastAPI) -> sqlite3.Connection:
    conn = sqlite3.connect(str(_db_path(app)))
    conn.row_factory = sqlite3.Row
    return conn


def create_app(db_path: str | Path) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        init_db(db_path).close()
        app.state.db_path = str(db_path)
        yield

    app = FastAPI(lifespan=lifespan)

    @app.post("/v1/jobs")
    def post_job(req: CreateJobRequest, response: Response):
        conn = _open_conn(app)
        try:
            try:
                job, replay = create_job(conn, key=req.key, payload=req.payload)
            except PayloadMismatchError as exc:
                raise HTTPException(status_code=409, detail="payload mismatch") from exc
            if replay:
                response.headers["Idempotent-Replay"] = "true"
                response.status_code = 200
            else:
                response.status_code = 201
            return job
        finally:
            conn.close()

    @app.post("/v1/workers/claim")
    def claim_route(req: dict):
        conn = _open_conn(app)
        try:
            job = claim_job(conn, worker_id=req.get("worker_id", ""), now=time.time())
        finally:
            conn.close()
        if job is None:
            return Response(status_code=204)
        return job

    @app.post("/v1/jobs/{job_id}/heartbeat")
    def heartbeat_route(job_id: int, req: dict):
        conn = _open_conn(app)
        try:
            if not heartbeat(conn, job_id, req.get("token", ""), time.time()):
                raise HTTPException(status_code=409, detail="invalid lease token")
            job = get_job(conn, job_id)
        finally:
            conn.close()
        return job

    @app.post("/v1/jobs/{job_id}/cancel")
    def cancel_route(job_id: int):
        conn = _open_conn(app)
        try:
            job = cancel_job(conn, job_id)
        finally:
            conn.close()
        if job is None:
            raise HTTPException(status_code=409, detail="job cannot be cancelled")
        return job

    @app.post("/v1/jobs/{job_id}/complete")
    def complete_route(job_id: int, req: dict):
        conn = _open_conn(app)
        try:
            job = complete_job(
                conn, job_id, req.get("token", ""), req.get("result"), time.time()
            )
        finally:
            conn.close()
        if job is None:
            raise HTTPException(status_code=409, detail="invalid lease token")
        return job

    @app.post("/v1/jobs/{job_id}/fail")
    def fail_route(job_id: int, req: dict):
        conn = _open_conn(app)
        try:
            job = fail_job(
                conn, job_id, req.get("token", ""), req.get("error", ""), time.time()
            )
        finally:
            conn.close()
        if job is None:
            raise HTTPException(status_code=409, detail="invalid lease token")
        return job

    @app.get("/v1/jobs/{job_id}")
    def get_job_route(job_id: int):
        conn = _open_conn(app)
        try:
            job = get_job(conn, job_id)
            if job is None:
                raise HTTPException(status_code=404, detail="job not found")
            return job
        finally:
            conn.close()

    return app


app = create_app(os.environ.get("AI_DISPATCH_DB", "dispatch.sqlite3"))
