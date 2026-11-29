"""Clearly labelled development fixtures for local dashboard demos."""

from __future__ import annotations

import copy
import time
from typing import Any


def _telemetry(vehicle_id: str, timestamp: int, lat: float, lon: float, **overrides: Any) -> dict[str, Any]:
    event = {
        "vehicleId": vehicle_id,
        "timestamp": timestamp,
        "location": {"lat": lat, "lon": lon},
        "speed": 38.0,
        "rpm": 1820.0,
        "fuelLevel": 68.0,
        "engineTemp": 83.0,
        "tirePressure": {"frontLeft": 34.0, "frontRight": 34.0, "rearLeft": 34.0, "rearRight": 34.0},
        "ignition": "on",
    }
    event.update(overrides)
    return event


def _classified(event: dict[str, Any], event_id: str, classification: str, reason_codes: list[str], explanation: str, *, trusted_location: dict[str, float] | None = None, anomaly_status: dict[str, str] | None = None, event_type: str = "TELEMETRY") -> dict[str, Any]:
    payload = copy.deepcopy(event)
    payload["streamguard"] = {
        "eventId": event_id,
        "classification": classification,
        "eventType": event_type,
        "reasonCodes": reason_codes,
        "explanation": explanation,
        "processedAt": "2026-11-29T12:00:00Z",
        "processingLatencyMs": 1.4,
        "trustedLocation": trusted_location,
        "anomalyStatus": anomaly_status or {},
    }
    return payload


def fixture_batch(tick: int) -> list[tuple[str, str, dict[str, Any]]]:
    now = int(time.time())
    normal = _telemetry("SG-104", now, 6.5244, 3.3792 + tick * 0.0003)
    review = _telemetry("SG-217", now, 40.7128, -74.0060)
    review_output = _classified(
        review,
        f"demo-review-{tick}",
        "REVIEW",
        ["GPS_JUMP"],
        "Reported movement exceeds the configured plausible speed.",
        trusted_location={"lat": 6.5270, "lon": 3.3820},
    )
    duplicate = _telemetry("SG-309", now - 60, 6.5295, 3.3850)
    duplicate_output = _classified(
        duplicate,
        f"demo-duplicate-{tick}",
        "DUPLICATE",
        ["DUPLICATE_EVENT"],
        "The exact event fingerprint was already processed.",
        trusted_location={"lat": 6.5295, "lon": 3.3850},
    )
    anomaly = _telemetry("SG-455", now, 6.5320, 3.3880, fuelLevel=12.0, engineTemp=112.0)
    anomaly_output = _classified(
        anomaly,
        f"demo-anomaly-{tick}",
        "REVIEW",
        ["PENDING_ANOMALY"],
        "Fuel level is pending confirmation after a qualifying observation.",
        trusted_location={"lat": 6.5320, "lon": 3.3880},
        anomaly_status={"low_fuel": "pending", "high_engine_temperature": "pending"},
    )
    return [
        ("raw", "dalamaa_test", normal),
        ("trusted", "dalamaa_trusted", _classified(normal, f"demo-trusted-{tick}", "TRUSTED", [], "Telemetry passed StreamGuard validation.", trusted_location=normal["location"])),
        ("raw", "dalamaa_test", review),
        ("review", "dalamaa_review", review_output),
        ("raw", "dalamaa_test", duplicate),
        ("historical", "dalamaa_history", duplicate_output),
        ("raw", "dalamaa_test", anomaly),
        ("review", "dalamaa_review", anomaly_output),
    ]


def demo_loop(hub: Any) -> None:
    tick = 0
    while not hub._stop.is_set() and not hub.has_live_data():
        for kind, topic, payload in fixture_batch(tick):
            hub.publish(kind, topic, payload, source="demo")
        tick += 1
        hub._stop.wait(4)
