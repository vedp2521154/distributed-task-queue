"""PostgreSQL-backed queue with expiring leases and fenced updates."""

import math
import uuid

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


class PostgresQueue:
    def __init__(self, dsn):
        self.dsn = dsn

    def connect(self):
        return psycopg.connect(self.dsn, row_factory=dict_row, connect_timeout=5)

    def initialize(self):
        with self.connect() as connection:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS queue_jobs (
                    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    kind TEXT NOT NULL,
                    payload JSONB NOT NULL,
                    status TEXT NOT NULL DEFAULT 'PENDING'
                        CHECK (status IN ('PENDING', 'RUNNING', 'SUCCESS', 'FAILED')),
                    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
                    max_retries INTEGER NOT NULL CHECK (max_retries >= 0),
                    available_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                    lease_until TIMESTAMPTZ,
                    lease_token UUID,
                    worker_id TEXT,
                    result JSONB,
                    error TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
            """)
            connection.execute("""
                CREATE INDEX IF NOT EXISTS queue_jobs_pending_idx
                ON queue_jobs (available_at, id) WHERE status = 'PENDING'
            """)
            connection.execute("""
                CREATE INDEX IF NOT EXISTS queue_jobs_lease_idx
                ON queue_jobs (lease_until, id) WHERE status = 'RUNNING'
            """)

    def ping(self):
        with self.connect() as connection:
            connection.execute("SELECT 1")
        return True

    def submit(self, kind, payload, max_retries=3):
        if not kind or not isinstance(max_retries, int) or max_retries < 0:
            raise ValueError("A task kind and nonnegative max_retries are required")
        with self.connect() as connection:
            return connection.execute("""
                INSERT INTO queue_jobs (kind, payload, max_retries)
                VALUES (%s, %s, %s) RETURNING *
            """, (kind, Jsonb(payload), max_retries)).fetchone()

    @staticmethod
    def _validate_lease(seconds):
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("Lease duration must be positive and finite")

    def claim(self, worker_id, lease_seconds=30):
        self._validate_lease(lease_seconds)
        if not worker_id:
            raise ValueError("worker_id is required")
        token = uuid.uuid4()
        with self.connect() as connection:
            # An expired final attempt has no retries left.
            connection.execute("""
                WITH expired AS (
                    SELECT id FROM queue_jobs
                    WHERE status='RUNNING' AND lease_until <= clock_timestamp()
                      AND attempts > max_retries
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE queue_jobs j SET status='FAILED', error='Lease expired',
                    lease_until=NULL, lease_token=NULL, worker_id=NULL,
                    updated_at=clock_timestamp()
                FROM expired WHERE j.id=expired.id
            """)
            return connection.execute("""
                WITH candidate AS (
                    SELECT id FROM queue_jobs
                    WHERE (status='PENDING' AND available_at <= clock_timestamp())
                       OR (status='RUNNING' AND lease_until <= clock_timestamp()
                           AND attempts <= max_retries)
                    ORDER BY available_at, id
                    LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                UPDATE queue_jobs j SET status='RUNNING', attempts=j.attempts+1,
                    lease_token=%s, worker_id=%s,
                    lease_until=clock_timestamp() + make_interval(secs => %s),
                    updated_at=clock_timestamp()
                FROM candidate WHERE j.id=candidate.id RETURNING j.*
            """, (token, worker_id, float(lease_seconds))).fetchone()

    def renew(self, job_id, token, lease_seconds=30):
        self._validate_lease(lease_seconds)
        with self.connect() as connection:
            connection.execute("SET LOCAL lock_timeout = '2s'")
            connection.execute("SET LOCAL statement_timeout = '3s'")
            return connection.execute("""
                UPDATE queue_jobs SET
                    lease_until=clock_timestamp() + make_interval(secs => %s),
                    updated_at=clock_timestamp()
                WHERE id=%s AND lease_token=%s AND status='RUNNING'
                  AND lease_until > clock_timestamp()
            """, (float(lease_seconds), job_id, token)).rowcount == 1

    def complete(self, job_id, token, result=None):
        with self.connect() as connection:
            return connection.execute("""
                UPDATE queue_jobs SET status='SUCCESS', result=%s, error=NULL,
                    lease_until=NULL, lease_token=NULL, worker_id=NULL,
                    updated_at=clock_timestamp()
                WHERE id=%s AND lease_token=%s AND status='RUNNING'
                  AND lease_until > clock_timestamp()
            """, (Jsonb(result), job_id, token)).rowcount == 1

    def fail(self, job_id, token, error, retry_delay=0, retryable=True):
        if not math.isfinite(retry_delay) or retry_delay < 0:
            raise ValueError("Retry delay must be nonnegative and finite")
        with self.connect() as connection:
            return connection.execute("""
                UPDATE queue_jobs SET
                    status=CASE WHEN %s AND attempts <= max_retries THEN 'PENDING' ELSE 'FAILED' END,
                    available_at=clock_timestamp() + make_interval(secs => %s),
                    error=%s, lease_until=NULL, lease_token=NULL, worker_id=NULL,
                    updated_at=clock_timestamp()
                WHERE id=%s AND lease_token=%s AND status='RUNNING'
                  AND lease_until > clock_timestamp()
            """, (retryable, float(retry_delay), str(error), job_id, token)).rowcount == 1

    def get(self, job_id):
        with self.connect() as connection:
            return connection.execute(
                "SELECT * FROM queue_jobs WHERE id=%s", (job_id,)
            ).fetchone()
