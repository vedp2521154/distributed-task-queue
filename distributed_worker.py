"""Run one independent PostgreSQL-backed worker process."""

import argparse
import json
import logging
import math
import os
import signal
import socket
import threading
import uuid

import psycopg

from job_handlers import HANDLERS
from postgres_queue import PostgresQueue

log = logging.getLogger(__name__)


class Heartbeat:
    def __init__(self, queue, job, lease_seconds, interval):
        self.queue = queue
        self.job = job
        self.lease_seconds = lease_seconds
        self.interval = interval
        self.stop_event = threading.Event()
        self.lost = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self):
        while not self.stop_event.wait(self.interval):
            try:
                renewed = self.queue.renew(
                    self.job["id"], self.job["lease_token"], self.lease_seconds
                )
            except Exception:
                log.exception("Heartbeat error for job %s", self.job["id"])
                renewed = False
            if not renewed:
                self.lost.set()
                log.warning("Lease lost for job %s", self.job["id"])
                return

    def start(self):
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.thread.join()


class DistributedWorker:
    def __init__(self, queue, worker_id, lease_seconds=30, heartbeat_interval=10,
                 poll_interval=1, retry_base=1):
        values = (lease_seconds, heartbeat_interval, poll_interval, retry_base)
        if not all(math.isfinite(value) for value in values):
            raise ValueError("Worker timings must be finite")
        if not 0 < heartbeat_interval < lease_seconds or poll_interval <= 0 or retry_base < 0:
            raise ValueError("Require 0 < heartbeat < lease, positive poll and nonnegative retry base")
        self.queue = queue
        self.worker_id = worker_id
        self.lease_seconds = lease_seconds
        self.heartbeat_interval = heartbeat_interval
        self.poll_interval = poll_interval
        self.retry_base = retry_base
        self.stopping = threading.Event()

    def execute(self, job):
        job_id, token = job["id"], job["lease_token"]
        handler = HANDLERS.get(job["kind"])
        if handler is None:
            self.queue.fail(job_id, token, f"Unknown task kind: {job['kind']}", retryable=False)
            return
        heartbeat = Heartbeat(self.queue, job, self.lease_seconds, self.heartbeat_interval)
        heartbeat.start()
        error = None
        result = None
        try:
            result = handler(job["payload"])
            json.dumps(result, allow_nan=False)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
        finally:
            heartbeat.stop()
        if heartbeat.lost.is_set():
            log.warning("Discarding outcome for job %s after lease loss", job_id)
            return
        if error is None:
            saved = self.queue.complete(job_id, token, result)
        else:
            # Bound the exponent as well as the resulting delay.
            delay = min(60, min(60, self.retry_base) * 2 ** min(job["attempts"] - 1, 16))
            saved = self.queue.fail(job_id, token, error, retry_delay=delay)
        if not saved:
            log.warning("Outcome rejected for job %s because its lease expired", job_id)
        else:
            log.info("Job %s %s", job_id, "completed" if error is None else "failed or scheduled for retry")

    def run(self):
        log.info("Worker %s started (pid %s)", self.worker_id, os.getpid())
        while not self.stopping.is_set():
            try:
                job = self.queue.claim(self.worker_id, self.lease_seconds)
                if job is None:
                    self.stopping.wait(self.poll_interval)
                    continue
                log.info("Worker %s claimed job %s, attempt %s",
                         self.worker_id, job["id"], job["attempts"])
                self.execute(job)
            except psycopg.Error:
                # A claimed job with an unsaved outcome becomes available after lease expiry.
                log.exception("Worker %s database error", self.worker_id)
                self.stopping.wait(min(5, max(1, self.poll_interval)))
        log.info("Worker %s stopped", self.worker_id)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url", default=os.getenv("DATABASE_URL"))
    parser.add_argument("--worker-id", default=f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}")
    parser.add_argument("--lease-seconds", type=float, default=30)
    parser.add_argument("--heartbeat-interval", type=float, default=10)
    parser.add_argument("--poll-interval", type=float, default=1)
    parser.add_argument("--retry-base", type=float, default=1)
    args = parser.parse_args()
    if not args.database_url:
        parser.error("Set DATABASE_URL or pass --database-url")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        worker = DistributedWorker(PostgresQueue(args.database_url), args.worker_id,
                                   args.lease_seconds, args.heartbeat_interval,
                                   args.poll_interval, args.retry_base)
    except ValueError as exc:
        parser.error(str(exc))
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: worker.stopping.set())
    worker.run()


if __name__ == "__main__":
    main()
