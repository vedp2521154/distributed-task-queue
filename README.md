# Distributed Task Queue

Python background job processing project with a PostgreSQL queue and independent
worker processes and an HTTP API. The original SQLite prototype remains available.

## Setup

Use Python 3.11 or newer.

~~~powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
~~~

## Run the SQLite prototype

~~~powershell
.\.venv\Scripts\python.exe main.py --db demo.db
~~~

The demo runs three tasks with three threads. The email task deliberately fails
and retries with exponential backoff. Use a new database filename for a fresh
demo. Existing completed task IDs are skipped. The SQLite prototype requires
exclusive ownership of its database by one process.

## PostgreSQL queue

Set `DATABASE_URL` to a dedicated PostgreSQL database. Initialize the schema
once before starting workers. The queue stores jobs and delayed retries in
PostgreSQL. Claims use row locks with `SKIP LOCKED`. Leases expire if a worker
stops renewing them. Tokens prevent stale workers from changing a reclaimed job.

~~~powershell
$env:DATABASE_URL = "postgresql://user:password@localhost:5432/task_queue"
@'
import os
from postgres_queue import PostgresQueue
queue = PostgresQueue(os.environ["DATABASE_URL"])
queue.initialize()
job = queue.submit("generate_pdf", {"document_id": 42}, max_retries=3)
claimed = queue.claim("demo-worker")
if claimed:
    queue.complete(claimed["id"], claimed["lease_token"], {"ok": True})
print(queue.get(job["id"]))
'@ | .\.venv\Scripts\python.exe -
~~~

Run the example against an empty demo database because claiming takes the next
available job. Execution can happen more than once after a crash or lease expiry.
Handlers should make external side effects idempotent. A worker must renew its
lease for long-running jobs. Expired final attempts are marked failed on the
next claim.

## Run distributed workers

Set `DATABASE_URL` in each terminal to the same PostgreSQL database. Initialize
once, then start a worker in each of two or more terminals.

~~~powershell
$env:DATABASE_URL = "postgresql://user:password@localhost:5432/task_queue"
.\.venv\Scripts\python.exe queue_cli.py init
.\.venv\Scripts\python.exe distributed_worker.py --worker-id worker-1
~~~

In another terminal, run the worker with `--worker-id worker-2`. In a third
terminal, submit a job and check its ID using the status command.

~~~powershell
.\.venv\Scripts\python.exe queue_cli.py submit echo '42'
.\.venv\Scripts\python.exe queue_cli.py status 1
~~~

Available kinds are `echo`, `sleep` with a JSON payload such as
`{"seconds": 5}`, and `fail`. Workers renew leases while handlers run.
If a worker dies, another worker can reclaim the job after lease expiry.
Failures retry with exponential backoff up to 60 seconds. Unknown kinds fail
immediately. Ctrl+C requests a graceful stop after the current job finishes.

Lease loss prevents the worker from saving its outcome. A running handler can
still have external side effects, so handlers must be idempotent. Each process
executes one job at a time. Use `--help` to see lease and polling options.

## HTTP API

Set the same `DATABASE_URL` in the API terminal. Initialize the queue once, then
start the API and one or more workers in separate terminals.

~~~powershell
$env:DATABASE_URL = "postgresql://user:password@localhost:5432/task_queue"
.\.venv\Scripts\python.exe queue_cli.py init
.\.venv\Scripts\python.exe -m uvicorn api:app --reload --host 127.0.0.1 --port 8000
~~~

Open [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs) for interactive
Swagger documentation. Use `POST /tasks` to submit a task and
`GET /tasks/{task_id}` to check its status and result. `GET /health` reports
whether the API can reach PostgreSQL. The API accepts `echo`, `sleep` and
`fail` task kinds.

## Docker Compose

Install and start Docker Desktop, then run the complete stack from the project
folder.

~~~powershell
docker compose up --build --scale worker=2
~~~

Compose starts PostgreSQL, waits until it is ready, initializes the queue,
then starts the API and two workers. Open
[http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs). The default database
password is for local development only. Stop the stack with `Ctrl+C` or
`docker compose down`. The PostgreSQL volume is kept when the stack stops.

Run the opt-in end-to-end test when Docker Desktop is running.

~~~powershell
$env:RUN_COMPOSE_E2E = "1"
.\.venv\Scripts\python.exe -m unittest tests.test_compose_e2e -v
~~~

This test starts its own Compose project and database volume, checks that a
failing task retries, kills the worker running a long task, and confirms a
replacement worker recovers it. It removes only its own test project and volume.

## Tests

~~~powershell
.\.venv\Scripts\python.exe -m unittest discover -v
$env:TEST_DATABASE_URL = "postgresql://user:password@localhost:5432/task_queue_test"
.\.venv\Scripts\python.exe -m unittest discover -v
~~~

PostgreSQL tests are skipped without `TEST_DATABASE_URL`. They create and remove
isolated schemas in the test database, so the test user needs schema privileges.

## Milestones

1. Basic queue and threaded workers — complete.
2. SQLite persistence and retry prototype — fixes and tests added.
3. PostgreSQL queue core — atomic claims, leases and retry primitives implemented.
4. Independent worker processes, heartbeats and crash recovery — implemented and tested.
5. FastAPI submission and status endpoints — implemented.
6. Docker Compose and end-to-end failure tests — implemented; run the opt-in test with Docker Desktop.
7. Architecture notes, demo and placement preparation.
