import sqlite3
from contextlib import closing


class Database:
    """SQLite storage for the single-process prototype."""

    def __init__(self, db_name="task_queue.db"):
        self.db_name = db_name
        with closing(self.connect()) as connection, connection:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS tasks (
                    task_id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    retry_count INTEGER NOT NULL,
                    max_retries INTEGER NOT NULL,
                    retry_at REAL
                )
            """)
            columns = {row[1] for row in connection.execute("PRAGMA table_info(tasks)")}
            if "retry_at" not in columns:
                connection.execute("ALTER TABLE tasks ADD COLUMN retry_at REAL")

    def connect(self):
        return sqlite3.connect(self.db_name, timeout=30)

    def save_task(self, task):
        with closing(self.connect()) as connection, connection:
            connection.execute("""
                INSERT INTO tasks (task_id, name, status, retry_count, max_retries, retry_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    name=excluded.name, status=excluded.status,
                    retry_count=excluded.retry_count, max_retries=excluded.max_retries,
                    retry_at=excluded.retry_at
            """, (task.task_id, task.name, task.status, task.retry_count,
                  task.max_retries, task.retry_at))

    def update_task(self, task):
        with closing(self.connect()) as connection, connection:
            cursor = connection.execute("""
                UPDATE tasks SET status=?, retry_count=?, retry_at=? WHERE task_id=?
            """, (task.status, task.retry_count, task.retry_at, task.task_id))
            if cursor.rowcount != 1:
                raise KeyError(f"Unknown task {task.task_id}")

    def load_task(self, task_id):
        with closing(self.connect()) as connection:
            return connection.execute("""
                SELECT task_id, name, status, retry_count, max_retries, retry_at
                FROM tasks WHERE task_id=?
            """, (task_id,)).fetchone()

    def load_pending_tasks(self):
        with closing(self.connect()) as connection:
            return connection.execute("""
                SELECT task_id, name, status, retry_count, max_retries, retry_at
                FROM tasks WHERE status='PENDING'
            """).fetchall()

    def load_all_task_ids(self):
        with closing(self.connect()) as connection:
            return {row[0] for row in connection.execute("SELECT task_id FROM tasks")}

    def recover_running_tasks(self):
        # Only safe when this prototype owns the database exclusively.
        with closing(self.connect()) as connection, connection:
            return connection.execute("""
                UPDATE tasks SET
                    status=CASE WHEN retry_count < max_retries THEN 'PENDING' ELSE 'FAILED' END,
                    retry_count=CASE WHEN retry_count < max_retries
                                     THEN retry_count + 1 ELSE retry_count END,
                    retry_at=NULL
                WHERE status='RUNNING'
            """).rowcount
