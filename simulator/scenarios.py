"""Deterministic synthetic telemetry scenarios for the StreamGuard demo."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from typing import Any, Iterable


LOGGER = logging.getLogger("streamguard.scenarios")


@dataclass(frozen=True)
class Scenario:
    name: str
    vehicle_id: str
    events: tuple[dict[str, Any], ...]


def _event(
    vehicle_id: str,
    timestamp: int,
    lat: float,
    lon: float,
    *,
    fuel: float = 70.0,
    engine_temp: float = 82.0,
    pressure: float = 34.0,
) -> dict[str, Any]:
    return {
        "vehicleId": vehicle_id,
        "timestamp": timestamp,
        "location": {"lat": lat, "lon": lon},
        "speed": 36.0,
        "rpm": 1800.0,
        "fuelLevel": fuel,
        "engineTemp": engine_temp,
        "tirePressure": {
            "frontLeft": pressure,
            "frontRight": pressure,
            "rearLeft": pressure,
            "rearRight": pressure,
        },
        "ignition": "on",
    }


def build_scenarios(start_timestamp: int = 1_800_000_000) -> tuple[Scenario, ...]:
    """Return a small, reproducible set of independent vehicle scenarios."""

    normal = (
        _event("demo-normal-01", start_timestamp, 6.5244, 3.3792),
        _event("demo-normal-01", start_timestamp + 60, 6.5270, 3.3820),
        _event("demo-normal-01", start_timestamp + 120, 6.5295, 3.3850),
    )
    gps_jump = (
        _event("demo-gps-jump-01", start_timestamp, 6.5244, 3.3792),
        _event("demo-gps-jump-01", start_timestamp + 60, 6.5270, 3.3820),
        _event("demo-gps-jump-01", start_timestamp + 120, 40.7128, -74.0060),
    )
    delayed_current = (
        _event("demo-delayed-01", start_timestamp, 6.5244, 3.3792),
        _event("demo-delayed-01", start_timestamp + 120, 6.5295, 3.3850),
        _event("demo-delayed-01", start_timestamp + 60, 6.5270, 3.3820),
    )
    duplicate_event = _event("demo-duplicate-01", start_timestamp, 6.5244, 3.3792)
    duplicate = (duplicate_event, duplicate_event.copy())
    temporary_fuel = (
        _event("demo-temporary-fuel-01", start_timestamp, 6.5244, 3.3792),
        _event("demo-temporary-fuel-01", start_timestamp + 60, 6.5270, 3.3820, fuel=12.0),
        _event("demo-temporary-fuel-01", start_timestamp + 120, 6.5295, 3.3850),
    )
    persistent_recovery = (
        _event("demo-persistent-01", start_timestamp, 6.5244, 3.3792, fuel=12.0, engine_temp=112.0, pressure=25.0),
        _event("demo-persistent-01", start_timestamp + 60, 6.5270, 3.3820, fuel=12.0, engine_temp=112.0, pressure=25.0),
        _event("demo-persistent-01", start_timestamp + 120, 6.5295, 3.3850, fuel=12.0, engine_temp=112.0, pressure=25.0),
        _event("demo-persistent-01", start_timestamp + 180, 6.5320, 3.3880),
        _event("demo-persistent-01", start_timestamp + 240, 6.5345, 3.3910),
    )
    return (
        Scenario("normal", "demo-normal-01", normal),
        Scenario("gps-jump", "demo-gps-jump-01", gps_jump),
        Scenario("delayed", "demo-delayed-01", delayed_current),
        Scenario("duplicate", "demo-duplicate-01", duplicate),
        Scenario("temporary-fuel", "demo-temporary-fuel-01", temporary_fuel),
        Scenario("persistent-recovery", "demo-persistent-01", persistent_recovery),
    )


def _selected_scenarios(names: list[str] | None) -> Iterable[Scenario]:
    scenarios = build_scenarios()
    if not names:
        return scenarios
    selected = {scenario.name: scenario for scenario in scenarios}
    unknown = sorted(set(names) - set(selected))
    if unknown:
        raise ValueError(f"unknown scenario(s): {', '.join(unknown)}")
    return (selected[name] for name in names)


def _publish(scenarios: Iterable[Scenario], args: argparse.Namespace) -> int:
    if args.dry_run:
        for scenario in scenarios:
            print(f"# scenario={scenario.name} vehicle={scenario.vehicle_id}")
            for event in scenario.events:
                print(json.dumps(event, sort_keys=True))
        return 0

    try:
        from kafka import KafkaProducer
    except ImportError:
        LOGGER.error("kafka-python is required unless --dry-run is used")
        return 1

    password = args.password or os.getenv("KAFKA_PASSWORD", "")
    if not password:
        LOGGER.error("KAFKA_PASSWORD is empty; provide it through the environment")
        return 1
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers.split(","),
        security_protocol=args.security_protocol,
        sasl_mechanism=args.sasl_mechanism,
        sasl_plain_username=args.username,
        sasl_plain_password=password,
        acks="all",
        retries=3,
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
    )
    try:
        for scenario in scenarios:
            LOGGER.info("publishing scenario=%s vehicle=%s", scenario.name, scenario.vehicle_id)
            for event in scenario.events:
                metadata = producer.send(args.topic, key=scenario.vehicle_id, value=event).get(timeout=args.timeout)
                LOGGER.info(
                    "delivery_ack scenario=%s vehicle=%s partition=%s offset=%s",
                    scenario.name,
                    scenario.vehicle_id,
                    metadata.partition,
                    metadata.offset,
                )
                if args.interval:
                    time.sleep(args.interval)
        producer.flush()
    finally:
        producer.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", action="append", dest="scenarios", help="scenario name; repeatable")
    parser.add_argument("--dry-run", action="store_true", help="print events without connecting to Kafka")
    parser.add_argument("--topic", default="dalamaa_test")
    parser.add_argument("--interval", type=float, default=0.0, help="seconds between acknowledged publishes")
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--bootstrap-servers", default="20.219.168.118:9093")
    parser.add_argument("--security-protocol", default="SASL_PLAINTEXT")
    parser.add_argument("--sasl-mechanism", default="SCRAM-SHA-512")
    parser.add_argument("--username", default="dalamaa")
    parser.add_argument("--password", default=None, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        return _publish(_selected_scenarios(args.scenarios), args)
    except (ValueError, OSError) as exc:
        LOGGER.error("scenario publishing failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
