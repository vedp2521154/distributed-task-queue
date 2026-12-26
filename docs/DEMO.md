# Placement demo

This walkthrough shows submission, parallel workers, retries, and recovery.
Run the commands from the project folder in PowerShell with Docker Desktop
started. The default Compose credentials are for local development.

## Start the stack

```powershell
docker compose up --build --detach --scale worker=2
docker compose ps
Invoke-RestMethod http://127.0.0.1:8000/health
```

The service list should show a healthy API, a healthy PostgreSQL database,
and two running workers. The health endpoint should return `status: ok`.
Swagger is available at [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs).

## Show a successful task

```powershell
$job = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/tasks -ContentType application/json -Body '{"kind":"echo","payload":{"message":"hello"},"max_retries":1}'
$job.id
Invoke-RestMethod "http://127.0.0.1:8000/tasks/$($job.id)"
```

The first response may show `PENDING`. The second request should soon show
`SUCCESS`, one attempt, and the original message in `result`. Use the ID
returned by the API because existing database volumes keep earlier tasks.

## Show retries

```powershell
$failed = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/tasks -ContentType application/json -Body '{"kind":"fail","payload":{"message":"demo failure"},"max_retries":1}'
Start-Sleep -Seconds 2
Invoke-RestMethod "http://127.0.0.1:8000/tasks/$($failed.id)"
docker compose logs --tail 25 worker
```

The task should finish with `FAILED` and `attempts` equal to 2. The worker
log shows claims and outcomes. A failed attempt returns to `PENDING` until
its retry time is reached.

## Show crash recovery

The automated end-to-end check uses its own isolated Compose project. It
submits a long task, kills the worker that claimed it, waits for the lease to
expire, and verifies that another worker completes the task.

```powershell
$env:RUN_COMPOSE_E2E = "1"
.\.venv\Scripts\python.exe -m unittest tests.test_compose_e2e -v
```

This check passed during project development. It needs Docker Desktop and the
local Python dependencies from `requirements.txt`. It removes its own test
database volume when finished.

## Stop the main stack

```powershell
docker compose down
```

The main stack's PostgreSQL volume stays available for the next run.
