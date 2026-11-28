import sqlite3
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Response

from app.db import init_db
from app.models import CreateJobRequest
from app.repository import create_job, get_job


def create_app(db_path: str | Path) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        conn = init_db(db_path)
        conn.row_factory = sqlite3.Row
        app.state.conn = conn
        try:
            yield
        finally:
            conn.close()

    app = FastAPI(lifespan=lifespan)

    @app.post("/v1/jobs")
    def post_job(req: CreateJobRequest, response: Response):
        try:
            job, replay = create_job(app.state.conn, key=req.key, payload=req.payload)
        except ValueError as exc:
            if str(exc) == "payload_mismatch":
                raise HTTPException(status_code=409, detail="payload mismatch") from exc
            raise
        if replay:
            response.headers["Idempotent-Replay"] = "true"
            response.status_code = 200
        else:
            response.status_code = 201
        return job

    @app.get("/v1/jobs/{job_id}")
    def get_job_route(job_id: int):
        job = get_job(app.state.conn, job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="job not found")
        return job

    return app
