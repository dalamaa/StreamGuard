from __future__ import annotations

import unittest
from types import SimpleNamespace

from config import Settings
from engine import Emission, ProcessResult
from main import _publish_result


class _Future:
    def __init__(self, metadata):
        self.metadata = metadata

    def get(self, timeout):
        self.timeout = timeout
        return self.metadata


class _Producer:
    def __init__(self):
        self.sent = []
        self.flushed = False

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))
        return _Future(SimpleNamespace(partition=1, offset=len(self.sent) - 1))

    def flush(self):
        self.flushed = True


class RuntimeTest(unittest.TestCase):
    def test_publish_waits_for_each_ack_and_flushes_before_commit_boundary(self):
        settings = Settings(
            bootstrap_servers=("test:9092",),
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="SCRAM-SHA-512",
            username="user",
            password="pass",
            consumer_group="group",
            input_topic="input",
            trusted_topic="trusted",
            review_topic="review",
            history_topic="history",
        )
        producer = _Producer()
        result = ProcessResult(
            [
                Emission("review", {"streamguard": {"classification": "REVIEW", "eventId": "one", "reasonCodes": []}}, "v-1"),
                Emission("review", {"streamguard": {"classification": "REVIEW", "eventId": "two", "reasonCodes": []}}, "v-1"),
            ]
        )
        message = SimpleNamespace(topic="input", partition=0, offset=7)

        _publish_result(result, producer, settings, message)

        self.assertEqual([item[0] for item in producer.sent], ["review", "review"])
        self.assertEqual([item[1] for item in producer.sent], ["v-1", "v-1"])
        self.assertTrue(producer.flushed)


if __name__ == "__main__":
    unittest.main()
