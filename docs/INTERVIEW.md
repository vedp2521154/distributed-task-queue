# Architecture and interview notes

## One-minute explanation

This project processes background jobs with a FastAPI submission service,
PostgreSQL, and independent Python worker processes. The API stores a job and
returns its ID. Workers poll PostgreSQL and atomically claim available jobs
using `FOR UPDATE SKIP LOCKED`. A worker runs a registered handler, renews a
lease while the job is active, and stores the result. Failures are retried with
exponential backoff. If a worker crashes, its lease expires and another worker
can claim the job. Docker Compose runs the API, database, and worker replicas.

## Design choices

| Topic | Current design | Reason |
| --- | --- | --- |
| Queue storage | PostgreSQL `queue_jobs` table | Jobs, results, and retry times survive process restarts. |
| Concurrent claims | Transaction with `FOR UPDATE SKIP LOCKED` | Workers can claim different rows without waiting on one busy row. |
| Worker recovery | Expiring task lease and renewal thread | Another worker can reclaim a task whose worker stopped. |
| Stale worker writes | Unique lease token checked on update | An old worker cannot overwrite a newer worker's database result. |
| Retry delay | `available_at` and exponential backoff capped at 60 seconds | Workers poll again after a failed task becomes available. |
| Execution capacity | One active task per worker process | Starting more worker replicas increases parallel capacity. |

The database initializer runs before the API and workers in Docker Compose.
Swagger UI is served by FastAPI at `/docs`. The terminal CLI connects directly
to PostgreSQL.

## Task states and retry counts

`PENDING` means available now or waiting until `available_at`. `RUNNING`
means a worker holds a lease. `SUCCESS` stores a result. `FAILED` records a
terminal error.

`attempts` counts claims, including the first execution. For example, a task
with `max_retries=1` can be claimed twice. When a handler fails and retries
remain, the task returns to `PENDING` with a later `available_at`. An expired
lease can be reclaimed directly on a later claim. An expired final attempt is
marked `FAILED` when a worker next scans the queue.

## Questions to practice

**Why use `SKIP LOCKED`?** It allows concurrent workers to skip a row another
worker has locked and claim a different job. The claim and status change happen
in one database transaction.

**What happens if a worker dies?** Its task lease stops being renewed. After
expiry, another worker can reclaim the task if retries remain.

**Can the same task execute twice?** Yes. A worker can perform an external
action and crash before saving success. The system provides at least once
execution. Handlers with external side effects must be idempotent.

**What does the lease token protect?** Updates to the database. A worker with
an old token cannot save a result after another worker has reclaimed the task.
The token cannot undo an external side effect that already happened.

**How do we add capacity?** Start more worker processes. For the local Compose
stack, run `docker compose up --build --detach --scale worker=3`. Each process
handles one task at a time.

**Why is there no separate retry scheduler?** A failed job stays in PostgreSQL
with a future `available_at`. Workers poll for jobs whose time has arrived.

## Current scope and limitations

- The API accepts the demonstration kinds `echo`, `sleep`, and `fail`.
  Adding a real job requires a handler in `job_handlers.py` and an allowed
  kind in `api.py`.
- The API has no authentication or per-user access control. Compose uses a
  development database password and binds ports to localhost.
- PostgreSQL is a single database instance in the local Compose setup.
- Tasks may execute more than once after a crash or lease expiry. The included
  handlers are demonstrations, so external side effects need their own
  idempotency handling.
- The status endpoint reads one task at a time. The project has no dashboard.

## Resume wording

Use wording that matches the work you can explain. These lines describe the
current implementation without performance claims.

- Built a Python background job system with FastAPI, PostgreSQL, and multiple
  independent workers, using atomic claims and persisted task results.
- Implemented exponential retries, task lease renewal, and crash recovery,
  then verified retry and worker replacement with a Docker Compose end-to-end
  check.

## Evidence to show in an interview

1. Run the [short demo](DEMO.md) and show a `SUCCESS` response.
2. Submit a failing task and show its retry count and final `FAILED` state.
3. Show the isolated crash-recovery check and explain why execution is at
   least once.
4. Point to `postgres_queue.py` for the atomic claim and lease token checks.
