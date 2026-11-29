from __future__ import annotations

import unittest
from types import SimpleNamespace

from kafka.structs import OffsetAndMetadata

from config import Settings
from engine import Emission, ProcessResult
from main import _commit_input_offset, _publish_result


class _Future:
    def __init__(self, metadata, events=None, error=None):
        self.metadata = metadata
        self.events = events if events is not None else []
        self.error = error

    def get(self, timeout):
        self.timeout = timeout
        if self.error is not None:
            raise self.error
        self.events.append("ack")
        return self.metadata


class _Producer:
    def __init__(self, events=None, error=None):
        self.sent = []
        self.flushed = False
        self.events = events if events is not None else []
        self.error = error

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))
        self.events.append("send")
        return _Future(SimpleNamespace(partition=1, offset=len(self.sent) - 1), self.events, self.error)

    def flush(self):
        self.flushed = True
        self.events.append("flush")


class _Consumer:
    def __init__(self, events):
        self.events = events
        self.offsets = None

    def commit(self, offsets):
        self.events.append("commit")
        self.offsets = offsets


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

    def test_real_kafka_offset_metadata_constructor_and_commit_shape(self):
        metadata = OffsetAndMetadata(42, "", -1)
        self.assertEqual(metadata.offset, 42)
        self.assertEqual(metadata.metadata, "")
        self.assertEqual(metadata.leader_epoch, -1)

        events = []
        consumer = _Consumer(events)
        message = SimpleNamespace(topic="input", partition=2, offset=7)
        _commit_input_offset(consumer, message)

        self.assertEqual(events, ["commit"])
        self.assertEqual(len(consumer.offsets), 1)
        committed_partition, committed_metadata = next(iter(consumer.offsets.items()))
        self.assertEqual((committed_partition.topic, committed_partition.partition), ("input", 2))
        self.assertEqual(committed_metadata, OffsetAndMetadata(8, "", -1))

    def test_input_commit_happens_only_after_all_outputs_are_acknowledged(self):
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
        result = ProcessResult(
            [Emission("trusted", {"streamguard": {"classification": "TRUSTED", "eventId": "one", "reasonCodes": []}}, "v-1")]
        )
        message = SimpleNamespace(topic="input", partition=0, offset=7)

        successful_events = []
        producer = _Producer(events=successful_events)
        consumer = _Consumer(successful_events)
        _publish_result(result, producer, settings, message)
        _commit_input_offset(consumer, message)
        self.assertEqual(successful_events, ["send", "ack", "flush", "commit"])

        failed_events = []
        failing_producer = _Producer(events=failed_events, error=RuntimeError("delivery failed"))
        failing_consumer = _Consumer(failed_events)
        with self.assertRaises(RuntimeError):
            _publish_result(result, failing_producer, settings, message)
        self.assertEqual(failed_events, ["send"])
        self.assertIsNone(failing_consumer.offsets)


if __name__ == "__main__":
    unittest.main()
