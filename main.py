import argparse
import threading
import time

from database import Database
from retry_scheduler import RetryScheduler
from task import Task
from task_queue import TaskQueue
from worker import Worker


def buy_groceries():
    time.sleep(3)
    print("Groceries purchased")


def send_email():
    time.sleep(3)
    raise RuntimeError("Email server is down")


def generate_pdf():
    time.sleep(3)
    print("PDF generated")


FUNCTION_REGISTRY = {
    "Buy groceries": buy_groceries,
    "Send email": send_email,
    "Generate PDF": generate_pdf,
}


def run_prototype(database, registry, seed_tasks=(), worker_count=3, retry_base=1):
    """Run the single-process demo. Only one instance may own this SQLite DB."""
    if worker_count < 1 or retry_base < 0:
        raise ValueError("Invalid worker count or retry delay")
    database.recover_running_tasks()
    existing_ids = database.load_all_task_ids()
    for task in seed_tasks:
        if task.task_id not in existing_ids:
            database.save_task(task)
            existing_ids.add(task.task_id)

    recovered = []
    for task_id, name, status, retries, maximum, retry_at in database.load_pending_tasks():
        if name not in registry:
            raise ValueError(f"No registered handler for task {task_id}: {name}")
        task = Task(task_id, name, registry[name], maximum)
        task.status, task.retry_count, task.retry_at = status, retries, retry_at
        recovered.append(task)

    if not recovered:
        return

    queue = TaskQueue()
    scheduler = RetryScheduler(queue)
    shutdown = object()
    finished = threading.Event()
    lock = threading.Lock()
    remaining = len(recovered)
    errors = []

    def worker_loop(worker):
        nonlocal remaining
        while True:
            task = queue.get_task()
            if task is None:
                continue
            try:
                if task is shutdown:
                    return
                with lock:
                    if errors:
                        continue
                task.status = "RUNNING"
                task.retry_at = None
                database.update_task(task)
                success = worker.execute(task)
                if not success and task.retry_count < task.max_retries:
                    task.retry_count += 1
                    delay = retry_base * 2 ** (task.retry_count - 1)
                    task.status = "PENDING"
                    task.retry_at = time.time() + delay
                    database.update_task(task)
                    scheduler.schedule(task, delay)
                else:
                    database.update_task(task)
                    with lock:
                        remaining -= 1
                        if remaining == 0:
                            finished.set()
            except Exception as error:
                with lock:
                    errors.append(error)
                    finished.set()
            finally:
                queue.task_done()

    for task in recovered:
        if task.retry_at is not None and task.retry_at > time.time():
            scheduler.schedule(task, task.retry_at - time.time())
        else:
            queue.add_task(task)

    threads = [threading.Thread(target=worker_loop, args=(Worker(f"Worker-{i + 1}"),))
               for i in range(worker_count)]
    scheduler.start()
    try:
        for thread in threads:
            thread.start()
        finished.wait()
    finally:
        scheduler.stop()
        for _ in threads:
            queue.add_task(shutdown)
        for thread in threads:
            if thread.ident is not None:
                thread.join()
    if errors:
        raise RuntimeError("Prototype worker failed") from errors[0]


def main():
    parser = argparse.ArgumentParser(description="Single-process queue demo")
    parser.add_argument("--db", default="task_queue.db")
    args = parser.parse_args()
    tasks = [Task(16 + i, name, function)
             for i, (name, function) in enumerate(FUNCTION_REGISTRY.items())]
    run_prototype(Database(args.db), FUNCTION_REGISTRY, tasks)


if __name__ == "__main__":
    main()
