import heapq
import itertools
import threading
import time


class RetryScheduler:
    def __init__(self, task_queue):
        self.task_queue = task_queue
        self.retry_heap = []
        self.condition = threading.Condition()
        self.sequence = itertools.count()
        self.running = False
        self.scheduler_thread = None

    def start(self):
        with self.condition:
            if self.running:
                raise RuntimeError("Scheduler already running")
            self.running = True
            self.scheduler_thread = threading.Thread(target=self.run, daemon=True)
            self.scheduler_thread.start()

    def stop(self):
        with self.condition:
            self.running = False
            self.condition.notify_all()
        if self.scheduler_thread is not None:
            self.scheduler_thread.join()

    def run(self):
        with self.condition:
            while self.running:
                if not self.retry_heap:
                    self.condition.wait()
                    continue
                deadline, _, task = self.retry_heap[0]
                remaining = deadline - time.monotonic()
                if remaining > 0:
                    self.condition.wait(remaining)
                    continue
                heapq.heappop(self.retry_heap)
                self.task_queue.add_task(task)

    def schedule(self, task, delay):
        with self.condition:
            heapq.heappush(self.retry_heap, (
                time.monotonic() + max(0, delay), next(self.sequence), task
            ))
            self.condition.notify_all()

    def is_idle(self):
        with self.condition:
            return not self.retry_heap
