"""Environment-backed configuration for the StreamGuard Transform."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env(name: str, default: str) -> str:
    return os.getenv(name, default).strip()


def _int_env(name: str, default: int) -> int:
    value = _env(name, str(default))
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc


def _float_env(name: str, default: float) -> float:
    value = _env(name, str(default))
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc


@dataclass(frozen=True)
class Settings:
    """All configuration needed by the engine and Kafka runtime.

    Thresholds are intentionally explicit demonstration settings. They should
    be calibrated for a real fleet instead of being treated as universal
    vehicle specifications.
    """

    bootstrap_servers: tuple[str, ...]
    security_protocol: str
    sasl_mechanism: str
    username: str
    password: str
    consumer_group: str
    input_topic: str
    trusted_topic: str
    review_topic: str
    history_topic: str
    max_plausible_speed_kmh: float = 180.0
    gps_distance_tolerance_km: float = 0.05
    anomaly_confirmation_count: int = 3
    anomaly_recovery_count: int = 2
    engine_temperature_threshold_c: float = 105.0
    tyre_pressure_threshold_psi: float = 28.0
    fuel_anomaly_threshold_percent: float = 20.0
    state_expiry_seconds: float = 3600.0
    deduplication_cache_expiry_seconds: float = 1800.0
    max_state_entries: int = 10_000
    log_level: str = "INFO"
    delivery_timeout_seconds: float = 10.0
    poll_timeout_ms: int = 1000

    @classmethod
    def from_env(cls) -> "Settings":
        servers = tuple(
            item.strip()
            for item in _env("KAFKA_BOOTSTRAP_SERVERS", "20.219.168.118:9093").split(",")
            if item.strip()
        )
        if not servers:
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS must contain at least one server")

        settings = cls(
            bootstrap_servers=servers,
            security_protocol=_env("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
            sasl_mechanism=_env("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
            username=_env("KAFKA_USERNAME", "dalamaa"),
            password=os.getenv("KAFKA_PASSWORD", ""),
            consumer_group=_env("KAFKA_CONSUMER_GROUP", "dalamaa_streamguard_v1"),
            input_topic=_env("INPUT_TOPIC", "dalamaa_test"),
            trusted_topic=_env("TRUSTED_TOPIC", "dalamaa_trusted"),
            review_topic=_env("REVIEW_TOPIC", "dalamaa_review"),
            history_topic=_env("HISTORY_TOPIC", "dalamaa_history"),
            max_plausible_speed_kmh=_float_env("MAX_PLAUSIBLE_SPEED_KMH", 180.0),
            gps_distance_tolerance_km=_float_env("GPS_DISTANCE_TOLERANCE_KM", 0.05),
            anomaly_confirmation_count=_int_env("ANOMALY_CONFIRMATION_COUNT", 3),
            anomaly_recovery_count=_int_env("ANOMALY_RECOVERY_COUNT", 2),
            engine_temperature_threshold_c=_float_env("ENGINE_TEMPERATURE_THRESHOLD_C", 105.0),
            tyre_pressure_threshold_psi=_float_env("TYRE_PRESSURE_THRESHOLD_PSI", 28.0),
            fuel_anomaly_threshold_percent=_float_env("FUEL_ANOMALY_THRESHOLD_PERCENT", 20.0),
            state_expiry_seconds=_float_env("STATE_EXPIRY_SECONDS", 3600.0),
            deduplication_cache_expiry_seconds=_float_env(
                "DEDUPLICATION_CACHE_EXPIRY_SECONDS", 1800.0
            ),
            max_state_entries=_int_env("MAX_STATE_ENTRIES", 10_000),
            log_level=_env("LOG_LEVEL", "INFO").upper(),
            delivery_timeout_seconds=_float_env("KAFKA_DELIVERY_TIMEOUT_SECONDS", 10.0),
            poll_timeout_ms=_int_env("KAFKA_POLL_TIMEOUT_MS", 1000),
        )
        settings.validate()
        return settings

    def validate(self) -> None:
        if self.max_plausible_speed_kmh <= 0:
            raise ValueError("MAX_PLAUSIBLE_SPEED_KMH must be greater than zero")
        if self.gps_distance_tolerance_km < 0:
            raise ValueError("GPS_DISTANCE_TOLERANCE_KM cannot be negative")
        if self.anomaly_confirmation_count <= 0:
            raise ValueError("ANOMALY_CONFIRMATION_COUNT must be greater than zero")
        if self.anomaly_recovery_count <= 0:
            raise ValueError("ANOMALY_RECOVERY_COUNT must be greater than zero")
        if self.state_expiry_seconds <= 0 or self.deduplication_cache_expiry_seconds <= 0:
            raise ValueError("state and deduplication expiry values must be greater than zero")
        if self.max_state_entries <= 0:
            raise ValueError("MAX_STATE_ENTRIES must be greater than zero")
        if self.delivery_timeout_seconds <= 0 or self.poll_timeout_ms <= 0:
            raise ValueError("Kafka timeout values must be greater than zero")

    def topic_for(self, route: str) -> str:
        topics = {
            "trusted": self.trusted_topic,
            "review": self.review_topic,
            "history": self.history_topic,
        }
        try:
            return topics[route]
        except KeyError as exc:
            raise ValueError(f"unknown StreamGuard route: {route}") from exc
