"""HTTP API for submitting background tasks and checking their status."""

import os
from contextlib import asynccontextmanager
from datetime import datetime
from enum import Enum
from typing import Any

import psycopg
from fastapi import FastAPI, HTTPException, Path, Request, status
from pydantic import BaseModel, ConfigDict, Field

from postgres_queue import PostgresQueue


class TaskKind(str, Enum):
    echo = "echo"
    sleep = "sleep"
    fail = "fail"


class TaskSubmission(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: TaskKind
    payload: dict[str, Any] = Field(default_factory=dict)
    max_retries: int = Field(default=3, ge=0, le=100)


class TaskStatus(BaseModel):
    id: int
    kind: TaskKind
    payload: dict[str, Any]
    status: str
    attempts: int
    max_retries: int
    available_at: datetime
    lease_until: datetime | None
    worker_id: str | None
    result: Any
    error: str | None
    created_at: datetime
    updated_at: datetime


def public_task(row):
    # The lease token is private queue coordination data.
    return {key: value for key, value in row.items() if key != "lease_token"}


def create_app(queue: PostgresQueue | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(application: FastAPI):
        application.state.queue = queue or PostgresQueue(os.getenv("DATABASE_URL", ""))
        if not application.state.queue.dsn:
            raise RuntimeError("Set DATABASE_URL before starting the API")
        try:
            application.state.queue.ping()
        except psycopg.Error as error:
            raise RuntimeError("The task queue database is unavailable") from error
        yield

    application = FastAPI(
        title="Distributed Task Queue API",
        description="Submit background tasks and inspect their execution status.",
        version="1.0.0",
        lifespan=lifespan,
    )

    @application.get("/health", tags=["system"])
    def health(request: Request):
        try:
            request.app.state.queue.ping()
        except psycopg.Error as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Queue database is unavailable",
            ) from error
        return {"status": "ok", "database": "connected"}

    @application.post(
        "/tasks",
        response_model=TaskStatus,
        status_code=status.HTTP_201_CREATED,
        tags=["tasks"],
        summary="Submit a task",
    )
    def submit_task(submission: TaskSubmission, request: Request):
        try:
            row = request.app.state.queue.submit(
                submission.kind.value, submission.payload, submission.max_retries
            )
        except psycopg.Error as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Could not save the task",
            ) from error
        return public_task(row)

    @application.get(
        "/tasks/{task_id}",
        response_model=TaskStatus,
        tags=["tasks"],
        summary="Get task status and result",
    )
    def get_task(request: Request, task_id: int = Path(gt=0)):
        try:
            row = request.app.state.queue.get(task_id)
        except psycopg.Error as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Could not read task status",
            ) from error
        if row is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Task {task_id} was not found",
            )
        return public_task(row)

    return application


app = create_app()
