"""Explicit allowlist of functions that distributed workers can execute."""

import math
import time


def echo(payload):
    return payload


def sleep_job(payload):
    seconds = float(payload["seconds"])
    if not math.isfinite(seconds) or not 0 <= seconds <= 3600:
        raise ValueError("seconds must be between 0 and 3600")
    time.sleep(seconds)
    return {"slept_seconds": seconds}


def failing_job(payload):
    raise RuntimeError(str(payload.get("message", "Simulated failure")))


HANDLERS = {"echo": echo, "sleep": sleep_job, "fail": failing_job}
