import os
import subprocess
import sys
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor

try:
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo
    from postgres_queue import PostgresQueue
except ImportError:
    psycopg = None


@unittest.skipUnless(psycopg and os.getenv("TEST_DATABASE_URL"),
                     "Set TEST_DATABASE_URL and install psycopg for PostgreSQL tests")
class PostgresQueueTests(unittest.TestCase):
    def setUp(self):
        self.dsn = os.environ["TEST_DATABASE_URL"]
        self.schema = "test_queue_" + uuid.uuid4().hex
        with psycopg.connect(self.dsn) as connection:
            connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.schema)))
        self.addCleanup(self.drop_schema)
        scoped = make_conninfo(self.dsn, options=f"-csearch_path={self.schema}")
        self.queue = PostgresQueue(scoped)
        self.queue.initialize()

    def drop_schema(self):
        with psycopg.connect(self.dsn) as connection:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))

    def expire(self, job_id):
        with self.queue.connect() as connection:
            connection.execute("""
                UPDATE queue_jobs SET lease_until=clock_timestamp() - interval '1 second'
                WHERE id=%s
            """, (job_id,))

    def start_worker(self, name):
        env = os.environ.copy()
        env["DATABASE_URL"] = self.queue.dsn
        process = subprocess.Popen([
            sys.executable, "-m", "distributed_worker", "--worker-id", name,
            "--lease-seconds", "1.5", "--heartbeat-interval", "0.3",
            "--poll-interval", "0.1", "--retry-base", "0.05",
        ], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(self.stop_worker, process)
        return process

    @staticmethod
    def stop_worker(process):
        if process.poll() is None:
            process.kill()
        process.wait(timeout=10)

    def wait_for(self, predicate, timeout=18):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.08)
        self.fail("Timed out waiting for worker")

    def test_concurrent_claims_are_unique(self):
        for i in range(30):
            self.queue.submit("example", {"number": i})

        def consume(worker):
            ids = []
            while job := self.queue.claim(str(worker)):
                ids.append(job["id"])
                self.assertTrue(self.queue.complete(job["id"], job["lease_token"], job["payload"]))
            return ids

        with ThreadPoolExecutor(max_workers=8) as pool:
            ids = [job_id for batch in pool.map(consume, range(8)) for job_id in batch]
        self.assertEqual(len(ids), 30)
        self.assertEqual(len(set(ids)), 30)

    def test_expired_lease_is_fenced_and_reclaimed(self):
        job = self.queue.submit("example", {})
        first = self.queue.claim("one")
        self.expire(job["id"])
        self.assertFalse(self.queue.renew(job["id"], first["lease_token"]))
        second = self.queue.claim("two")
        self.assertEqual(second["id"], job["id"])
        self.assertEqual(second["attempts"], 2)
        self.assertFalse(self.queue.complete(job["id"], first["lease_token"]))
        self.assertTrue(self.queue.renew(job["id"], second["lease_token"]))
        self.assertTrue(self.queue.complete(job["id"], second["lease_token"], {"ok": True}))
        self.assertEqual(self.queue.get(job["id"])["result"], {"ok": True})

    def test_retry_delay_and_limit(self):
        job = self.queue.submit("example", {}, max_retries=1)
        first = self.queue.claim("one")
        self.assertTrue(self.queue.fail(job["id"], first["lease_token"], "offline", 60))
        self.assertIsNone(self.queue.claim("two"))
        with self.queue.connect() as connection:
            connection.execute("""
                UPDATE queue_jobs SET available_at=clock_timestamp() - interval '1 second'
                WHERE id=%s
            """, (job["id"],))
        second = self.queue.claim("two")
        self.assertTrue(self.queue.fail(job["id"], second["lease_token"], "offline"))
        self.assertEqual(self.queue.get(job["id"])["status"], "FAILED")

    def test_expired_final_attempt_fails(self):
        job = self.queue.submit("example", {}, max_retries=0)
        self.queue.claim("one")
        self.expire(job["id"])
        self.assertIsNone(self.queue.claim("two"))
        self.assertEqual(self.queue.get(job["id"])["status"], "FAILED")

    def test_worker_heartbeat_and_crash_recovery(self):
        job = self.queue.submit("sleep", {"seconds": 2.5}, max_retries=1)
        first = self.start_worker("first")

        def running():
            row = self.queue.get(job["id"])
            return row if row["worker_id"] == "first" else None

        initial = self.wait_for(running)["lease_until"]

        def renewed():
            row = running()
            return row and row["lease_until"] > initial

        self.wait_for(renewed)
        self.stop_worker(first)
        self.start_worker("replacement")

        def completed():
            row = self.queue.get(job["id"])
            return row if row["status"] == "SUCCESS" else None

        result = self.wait_for(completed)
        self.assertEqual(result["attempts"], 2)
        self.assertEqual(result["result"], {"slept_seconds": 2.5})

    def test_independent_workers_and_retries(self):
        jobs = [self.queue.submit("sleep", {"seconds": 2}) for _ in range(6)]
        failed = self.queue.submit("fail", {"message": "offline"}, max_retries=1)
        unknown = self.queue.submit("unknown", {}, max_retries=3)
        for name in ("one", "two", "three"):
            self.start_worker(name)

        def multiple_workers_running():
            with self.queue.connect() as connection:
                row = connection.execute("""
                    SELECT count(DISTINCT worker_id) AS workers FROM queue_jobs
                    WHERE status='RUNNING'
                """).fetchone()
            return row["workers"] >= 2

        self.wait_for(multiple_workers_running)

        def all_done():
            rows = [self.queue.get(job["id"]) for job in [*jobs, failed, unknown]]
            return rows if all(row["status"] in ("SUCCESS", "FAILED") for row in rows) else None

        rows = self.wait_for(all_done)
        self.assertTrue(all(row["status"] == "SUCCESS" for row in rows[:6]))
        self.assertEqual((rows[6]["status"], rows[6]["attempts"]), ("FAILED", 2))
        self.assertEqual((rows[7]["status"], rows[7]["attempts"]), ("FAILED", 1))
        self.assertIn("Unknown task kind", rows[7]["error"])


if __name__ == "__main__":
    unittest.main()
