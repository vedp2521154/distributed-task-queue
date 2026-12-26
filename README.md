# Distributed Task Queue

Python background job processing project with a PostgreSQL queue and independent
worker processes and an HTTP API. The original SQLite prototype remains available.

For a short walkthrough, see the [demo guide](docs/DEMO.md). For design
decisions and placement preparation, see the [architecture and interview
notes](docs/INTERVIEW.md).

## Architecture

~~~mermaid
%%{init: {"theme": "base", "themeVariables": {"darkMode": false, "lineColor": "#2563EB", "primaryColor": "#DBEAFE", "primaryTextColor": "#0F172A", "primaryBorderColor": "#3B82F6", "edgeLabelBackground": "#DBEAFE"}}}%%
flowchart LR
    Client["User or Client Application"]
    Swagger["Swagger UI in Browser"]
    CLI["Command Line Interface"]

    subgraph Stack["Docker Compose Environment"]
        Init["Database Initializer"]
        API["FastAPI Server"]
        DB[("PostgreSQL<br/>Task Queue, Status, Results")]

        subgraph Workers["Independent Worker Processes"]
            W1["Worker 1<br/>Handler + Lease Renewal"]
            W2["Worker 2<br/>Handler + Lease Renewal"]
            WN["Additional Workers<br/>Handler + Lease Renewal"]
        end
    end

    Client -->|Browser| Swagger
    Client -->|HTTP requests| API
    Client -->|Terminal commands| CLI
    Swagger -->|POST /tasks, GET /tasks/id| API
    API <-->|Save tasks, read status| DB
    CLI <-->|Submit tasks, read status| DB
    Init -.->|Create queue tables| DB
    W1 <-->|Claim, renew lease, save result| DB
    W2 <-->|Claim, renew lease, save result| DB
    WN <-->|Claim, renew lease, save result| DB

    classDef client fill:#DBEAFE,stroke:#60A5FA,color:#1E3A8A
    classDef swagger fill:#EDE9FE,stroke:#A78BFA,color:#4C1D95
    classDef cli fill:#FCE7F3,stroke:#F472B6,color:#831843
    classDef api fill:#CCFBF1,stroke:#2DD4BF,color:#134E4A
    classDef database fill:#FEF3C7,stroke:#FBBF24,color:#78350F
    classDef initializer fill:#E2E8F0,stroke:#94A3B8,color:#334155
    classDef worker fill:#DCFCE7,stroke:#4ADE80,color:#14532D

    class Client client
    class Swagger swagger
    class CLI cli
    class API api
    class DB database
    class Init initializer
    class W1,W2,WN worker
    style Stack fill:#EFF6FF,stroke:#2563EB,color:#0F172A,stroke-width:2px
    style Workers fill:#ECFDF5,stroke:#16A34A,color:#14532D,stroke-width:2px
    linkStyle default stroke:#2563EB,stroke-width:4px
~~~

FastAPI accepts a task through `POST /tasks` and saves it in PostgreSQL. Workers
poll the database and claim available tasks with `FOR UPDATE SKIP LOCKED`, so
one claim goes to one worker. Each worker runs its own registered handler and
renews the task lease while it works. The API returns task status and result
through `GET /tasks/{task_id}`. The command line tool talks directly to
PostgreSQL.

~~~mermaid
%%{init: {"theme": "base", "themeVariables": {"darkMode": false, "lineColor": "#2563EB", "primaryColor": "#DBEAFE", "primaryTextColor": "#0F172A", "primaryBorderColor": "#3B82F6", "edgeLabelBackground": "#DBEAFE"}}}%%
flowchart LR
    Pending["PENDING"] -->|Worker claims task| Running["RUNNING"]
    Running -->|Handler succeeds| Success["SUCCESS"]
    Running -->|Handler fails, retries remain| Delay["Wait until available_at"]
    Delay --> Pending
    Running -->|Handler fails, retries exhausted| Failed["FAILED"]
    Running -->|Worker crashes, lease expires| Reclaim["Another worker may reclaim"]
    Reclaim -->|Retries remain| Running
    Reclaim -->|Retries exhausted| Failed

    classDef pending fill:#DBEAFE,stroke:#60A5FA,color:#1E3A8A
    classDef running fill:#CFFAFE,stroke:#22D3EE,color:#155E75
    classDef success fill:#DCFCE7,stroke:#4ADE80,color:#14532D
    classDef failed fill:#FEE2E2,stroke:#F87171,color:#7F1D1D
    classDef waiting fill:#FEF3C7,stroke:#FBBF24,color:#78350F
    classDef recovery fill:#EDE9FE,stroke:#A78BFA,color:#4C1D95

    class Pending pending
    class Running running
    class Success success
    class Failed failed
    class Delay waiting
    class Reclaim recovery
    linkStyle default stroke:#2563EB,stroke-width:4px
~~~

A failed task is saved as `PENDING` with a future `available_at` time. Workers
retry it after that time using exponential backoff. If a worker crashes, its
lease expires and another worker can claim the task. This provides at least once
execution, so handlers that change external systems must handle repeated calls
safely. There is no separate retry scheduler in the PostgreSQL architecture.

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
job = queue.submit("echo", {"message": "hello"}, max_retries=3)
claimed = queue.claim("demo-worker")
if claimed:
    queue.complete(claimed["id"], claimed["lease_token"], claimed["payload"])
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
6. Docker Compose and end-to-end failure tests — implemented and verified.
7. Architecture notes, demo and placement preparation — complete.
