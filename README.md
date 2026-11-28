# agent-dispatch

I built a small FastAPI service that stores jobs in SQLite and hands them to leased workers with retries and a dead-letter state.

## Install and run

I use Python 3.11 or newer.

```sh
pip install -e .
uvicorn app.main:app --reload
```

The API reads its database path from `AI_DISPATCH_DB` and defaults to `dispatch.sqlite3`. To run the API and both workers together:

```sh
docker compose up --build
```

The API listens on port 8000. Each worker container runs `python -m app.worker` with its own `WORKER_ID`, and all three services share a named volume for the database file.

## API

I kept the request bodies small. `POST /v1/jobs` takes `key` and `payload`; reusing a key with the same payload replays the stored job with a 200 and an `Idempotent-Replay: true` header, while a different payload returns 409. `GET /v1/jobs/{id}` returns the stored job. `POST /v1/workers/claim` takes `worker_id` and returns 204 when nothing is available. Heartbeat, complete and fail take the `token` from a claim, with `result` for complete and `error` for fail. `POST /v1/jobs/{id}/cancel` invalidates an active lease. `GET /healthz` returns `{"status": "ok"}`. `GET /metrics` returns plain text counters named `jobs_created`, `jobs_claimed`, `jobs_retried` and `jobs_dead`.

A failed job is requeued with exponential backoff until it reaches three attempts, then it becomes dead. The counters live in memory in `app/main.py`, so they reset when the process restarts.

## What I built and what was hard

I put every claim state change inside one `BEGIN IMMEDIATE` transaction in `app/repository.py`. That is what stops two workers from taking the same job when they claim at the same instant. Leases carry a token, so a late heartbeat or completion after cancellation returns 409 instead of resurrecting the job. The worker in `app/worker.py` calls registered handlers in process, with `echo` and `sleep` in `HANDLERS`. A payload names a handler, it never runs a shell command.

The hard part was time. A failed job only becomes claimable again when `available_at` arrives, and an expired running lease becomes claimable with a fresh token. I added a small deterministic jitter based on the job id to the backoff so retries from different jobs do not all land at the same instant. The compose setup runs two workers against one shared volume, which makes the claim rule real instead of theoretical.

## Tests

```sh
pytest -v
```

## License

MIT. See `LICENSE`.
