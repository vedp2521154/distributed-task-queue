import time
import unittest
from unittest.mock import Mock, patch

try:
    from distributed_worker import DistributedWorker
except ImportError:
    DistributedWorker = None


@unittest.skipUnless(DistributedWorker, "Install psycopg for worker tests")
class WorkerTests(unittest.TestCase):
    def test_lost_lease_discards_handler_result(self):
        queue = Mock()
        queue.renew.return_value = False
        worker = DistributedWorker(queue, "test", lease_seconds=0.5, heartbeat_interval=0.02)

        def slow_handler(payload):
            time.sleep(0.08)
            return payload

        with patch.dict("distributed_worker.HANDLERS", {"slow": slow_handler}):
            worker.execute({"id": 1, "lease_token": "token", "kind": "slow",
                            "payload": {}, "attempts": 1})
        queue.renew.assert_called_once()
        queue.complete.assert_not_called()
        queue.fail.assert_not_called()

    def test_invalid_timings_are_rejected(self):
        with self.assertRaises(ValueError):
            DistributedWorker(Mock(), "test", lease_seconds=1, heartbeat_interval=1)
        with self.assertRaises(ValueError):
            DistributedWorker(Mock(), "test", retry_base=float("nan"))


if __name__ == "__main__":
    unittest.main()
