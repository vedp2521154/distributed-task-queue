"""Opt-in end-to-end checks against the Docker Compose stack."""

import json
import os
import shutil
import socket
import subprocess
import time
import unittest
import urllib.request
import uuid


@unittest.skipUnless(
    os.getenv("RUN_COMPOSE_E2E") == "1",
    "Set RUN_COMPOSE_E2E=1 to build and exercise the Docker Compose stack",
)
class ComposeEndToEndTests(unittest.TestCase):
    @staticmethod
    def available_port():
        with socket.socket() as server:
            server.bind(("127.0.0.1", 0))
            return server.getsockname()[1]

    @classmethod
    def setUpClass(cls):
        if shutil.which("docker") is None:
            raise unittest.SkipTest("Docker CLI is not installed")
        cls.project = "queuee2e" + uuid.uuid4().hex[:10]
        cls.compose = ["docker", "compose", "--project-name", cls.project]
        cls.environment = os.environ.copy()
        cls.environment["API_HOST_PORT"] = str(cls.available_port())
        cls.environment["POSTGRES_HOST_PORT"] = str(cls.available_port())
        result = subprocess.run(
            cls.compose + ["up", "--build", "--detach", "--scale", "worker=2"],
            capture_output=True, text=True, timeout=600, env=cls.environment,
        )
        if result.returncode:
            cls.stop_stack()
            raise RuntimeError(f"Compose could not start:\n{result.stdout}\n{result.stderr}")
        cls.base_url = f"http://127.0.0.1:{cls.environment['API_HOST_PORT']}"
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            try:
                cls.request("GET", "/health")
                return
            except OSError:
                time.sleep(1)
        cls.stop_stack()
        raise RuntimeError("Compose API did not become healthy")

    @classmethod
    def tearDownClass(cls):
        cls.stop_stack()

    @classmethod
    def stop_stack(cls):
        project = getattr(cls, "project", None)
        if project:
            subprocess.run(
                ["docker", "compose", "--project-name", project,
                 "down", "--volumes", "--remove-orphans"],
                capture_output=True, text=True, timeout=120,
                env=getattr(cls, "environment", os.environ.copy()),
            )

    @classmethod
    def request(cls, method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(
            cls.base_url + path, data=data, method=method,
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.loads(response.read())

    def wait_for_task(self, task_id, predicate, timeout=50):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            task = self.request("GET", f"/tasks/{task_id}")
            if predicate(task):
                return task
            time.sleep(0.2)
        self.fail(f"Task {task_id} did not reach its expected state")

    def test_retry_and_worker_crash_recovery(self):
        failed = self.request("POST", "/tasks", {
            "kind": "fail", "payload": {"message": "expected failure"},
            "max_retries": 1,
        })
        result = self.wait_for_task(
            failed["id"],
            lambda task: task["status"] == "FAILED" and task["attempts"] == 2,
        )
        self.assertIn("expected failure", result["error"])

        long_job = self.request("POST", "/tasks", {
            "kind": "sleep", "payload": {"seconds": 12}, "max_retries": 1,
        })
        running = self.wait_for_task(
            long_job["id"], lambda task: task["status"] == "RUNNING"
        )
        worker_id = running["worker_id"]
        containers = subprocess.check_output(
            self.compose + ["ps", "--quiet", "worker"], text=True
        ).splitlines()
        victim = None
        for container in containers:
            hostname = subprocess.check_output(
                ["docker", "inspect", "--format", "{{.Config.Hostname}}", container],
                text=True,
            ).strip()
            if worker_id.startswith(hostname + "-"):
                victim = container
                break
        self.assertIsNotNone(victim, f"Could not match worker {worker_id} to a container")
        subprocess.run(["docker", "kill", victim], check=True, capture_output=True, text=True)

        recovered = self.wait_for_task(
            long_job["id"],
            lambda task: task["status"] == "SUCCESS" and task["attempts"] == 2,
            timeout=45,
        )
        self.assertEqual(recovered["result"], {"slept_seconds": 12.0})


if __name__ == "__main__":
    unittest.main()
