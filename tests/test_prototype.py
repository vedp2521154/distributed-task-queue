import contextlib
import io
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from database import Database
from main import run_prototype
from retry_scheduler import RetryScheduler
from task import Task
from task_queue import TaskQueue


class PrototypeTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = str(Path(self.directory.name) / "queue.db")
        self.db = Database(self.path)

    def run_demo(self, registry, tasks=()):
        with contextlib.redirect_stdout(io.StringIO()):
            run_prototype(self.db, registry, tasks, retry_base=0.01)

    def test_retries_and_terminal_status(self):
        calls = []

        def fails():
            calls.append(1)
            raise RuntimeError("offline")

        tasks = [Task(1, "ok", lambda: None), Task(2, "fail", fails, 2)]
        self.run_demo({"ok": tasks[0].function, "fail": fails}, tasks)
        self.assertEqual(self.db.load_task(1)[2], "SUCCESS")
        self.assertEqual(self.db.load_task(2)[2:5], ("FAILED", 2, 2))
        self.assertEqual(len(calls), 3)

    def test_recover_running_and_preserve_delayed_retry(self):
        calls = []
        task = Task(1, "job", lambda: calls.append(time.time()))
        task.status = "RUNNING"
        self.db.save_task(task)
        delayed = Task(2, "job", task.function)
        delayed.retry_at = time.time() + 0.12
        delayed.retry_count = 1
        self.db.save_task(delayed)
        deadline = delayed.retry_at
        self.run_demo({"job": task.function})
        self.assertEqual(len(calls), 2)
        self.assertGreaterEqual(max(calls), deadline - 0.01)
        self.assertEqual(self.db.load_task(1)[2], "SUCCESS")
        self.assertEqual(self.db.load_task(1)[3], 1)
        self.assertEqual(self.db.load_task(2)[3], 1)

    def test_exhausted_running_task_fails_on_recovery(self):
        task = Task(1, "job", lambda: self.fail("Must not run"), max_retries=0)
        task.status = "RUNNING"
        self.db.save_task(task)
        self.run_demo({"job": task.function})
        self.assertEqual(self.db.load_task(1)[2], "FAILED")

    def test_migrates_old_database(self):
        old_path = str(Path(self.directory.name) / "old.db")
        with contextlib.closing(sqlite3.connect(old_path)) as connection, connection:
            connection.execute("""CREATE TABLE tasks (
                task_id INTEGER PRIMARY KEY, name TEXT NOT NULL, status TEXT NOT NULL,
                retry_count INTEGER NOT NULL, max_retries INTEGER NOT NULL)""")
            connection.execute("INSERT INTO tasks VALUES (5, 'job', 'PENDING', 1, 3)")
        migrated = Database(old_path)
        self.assertEqual(migrated.load_task(5), (5, "job", "PENDING", 1, 3, None))

    def test_unknown_handler_is_reported(self):
        self.db.save_task(Task(1, "missing", lambda: None))
        with self.assertRaisesRegex(ValueError, "No registered handler"):
            self.run_demo({})

    def test_scheduler_stops_and_restarts(self):
        queue = TaskQueue()
        scheduler = RetryScheduler(queue)
        scheduler.start()
        scheduler.schedule("later", 0.05)
        scheduler.schedule("first", 0)
        self.assertEqual(queue.get_task(), "first")
        queue.task_done()
        self.assertEqual(queue.get_task(), "later")
        queue.task_done()
        scheduler.stop()
        scheduler.start()
        scheduler.stop()


if __name__ == "__main__":
    unittest.main()
