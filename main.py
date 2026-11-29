"""Kafka runtime for the StreamGuard Condense Transform."""

from __future__ import annotations

import json
import logging
import signal
import sys
from typing import Any

from config import Settings
from engine import ProcessResult, StreamGuardEngine


LOGGER = logging.getLogger("streamguard")
_STOP = False


def _handle_signal(signum: int, _frame: Any) -> None:
    global _STOP
    _STOP = True
    LOGGER.info("Shutdown requested by signal=%s", signum)


def _configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def _kafka_clients(settings: Settings):
    """Build clients lazily so the engine remains usable without kafka-python."""

    try:
        from kafka import KafkaConsumer, KafkaProducer
    except ImportError as exc:  # pragma: no cover - exercised in deployment, not unit tests
        raise RuntimeError("kafka-python is required to run the Transform") from exc

    if not settings.password:
        raise RuntimeError("KAFKA_PASSWORD is empty; provide it securely in the Condense deployment")

    common = {
        "bootstrap_servers": list(settings.bootstrap_servers),
        "security_protocol": settings.security_protocol,
        "sasl_mechanism": settings.sasl_mechanism,
        "sasl_plain_username": settings.username,
        "sasl_plain_password": settings.password,
    }
    consumer = KafkaConsumer(
        settings.input_topic,
        group_id=settings.consumer_group,
        enable_auto_commit=False,
        auto_offset_reset="latest",
        value_deserializer=None,
        **common,
    )
    producer = KafkaProducer(
        acks="all",
        retries=3,
        value_serializer=lambda value: json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8") if key is not None else None,
        **common,
    )
    return consumer, producer


def _publish_result(result: ProcessResult, producer: Any, settings: Settings, message: Any) -> None:
    """Publish every emission and wait for each acknowledgement before commit."""

    for emission in result.outputs:
        topic = settings.topic_for(emission.route)
        future = producer.send(topic, key=emission.key, value=emission.payload)
        metadata = future.get(timeout=settings.delivery_timeout_seconds)
        LOGGER.info(
            "delivery_ack classification=%s event_id=%s topic=%s partition=%s offset=%s",
            emission.payload["streamguard"]["classification"],
            emission.payload["streamguard"]["eventId"],
            topic,
            metadata.partition,
            metadata.offset,
        )

    # Flush makes the delivery boundary explicit even when a producer future
    # implementation is replaced by a test double.
    producer.flush()
    LOGGER.debug(
        "all_outputs_delivered input_topic=%s partition=%s offset=%s",
        message.topic,
        message.partition,
        message.offset,
    )


def _commit_input_offset(consumer: Any, message: Any) -> None:
    """Commit one input offset using kafka-python 2.1.x's full tuple shape."""

    from kafka.structs import OffsetAndMetadata, TopicPartition

    tp = TopicPartition(message.topic, message.partition)
    # kafka-python==2.1.0 requires (offset, metadata, leader_epoch). The
    # broker does not provide a metadata value here and -1 means unknown
    # leader epoch, so the input offset is represented explicitly and safely.
    consumer.commit(offsets={tp: OffsetAndMetadata(message.offset + 1, "", -1)})


def run() -> int:
    global _STOP
    settings = Settings.from_env()
    _configure_logging(settings.log_level)
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    LOGGER.info(
        "starting StreamGuard Transform input_topic=%s consumer_group=%s",
        settings.input_topic,
        settings.consumer_group,
    )
    consumer = producer = None
    try:
        consumer, producer = _kafka_clients(settings)
        engine = StreamGuardEngine(settings=settings)
        LOGGER.info("StreamGuard Transform started bootstrap_servers=%s", ",".join(settings.bootstrap_servers))

        while not _STOP:
            records = consumer.poll(timeout_ms=settings.poll_timeout_ms)
            for _topic_partition, messages in records.items():
                for message in messages:
                    try:
                        result = engine.process_json(message.value)
                        metadata = result.primary.payload["streamguard"]
                        output_topic = settings.topic_for(result.outputs[0].route)
                        LOGGER.info(
                            "classified event_id=%s classification=%s reason_codes=%s output_topic=%s input_partition=%s input_offset=%s",
                            metadata["eventId"],
                            metadata["classification"],
                            ",".join(metadata["reasonCodes"]) or "NONE",
                            output_topic,
                            message.partition,
                            message.offset,
                        )
                        _publish_result(result, producer, settings, message)
                    except Exception:
                        # Do not commit this offset. Exiting is safer than
                        # advancing past a partially delivered input record.
                        LOGGER.exception(
                            "processing_or_delivery_failed input_topic=%s partition=%s offset=%s; stopping without commit",
                            message.topic,
                            message.partition,
                            message.offset,
                        )
                        return 1

                    _commit_input_offset(consumer, message)
                    LOGGER.info(
                        "input_offset_committed topic=%s partition=%s offset=%s",
                        message.topic,
                        message.partition,
                        message.offset,
                    )
    except Exception:
        LOGGER.exception("StreamGuard Transform stopped during startup or Kafka operation")
        return 1
    finally:
        if producer is not None:
            producer.close()
        if consumer is not None:
            consumer.close()
        LOGGER.info("StreamGuard Transform stopped")
    return 0


if __name__ == "__main__":
    sys.exit(run())
