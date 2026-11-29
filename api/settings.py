"""Environment-backed settings for the read-only dashboard bridge."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env(name: str, default: str) -> str:
    return os.getenv(name, default).strip()


def _int_env(name: str, default: int) -> int:
    try:
        return int(_env(name, str(default)))
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc


def _float_env(name: str, default: float) -> float:
    try:
        return float(_env(name, str(default)))
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc


def _secret(name: str, file_name: str) -> str:
    value = os.getenv(name, "")
    if value:
        return value.strip()
    secret_file = os.getenv(file_name, "").strip()
    if not secret_file:
        return ""
    try:
        return Path(secret_file).read_text(encoding="utf-8").strip()
    except OSError:
        return ""


@dataclass(frozen=True)
class DashboardSettings:
    bootstrap_servers: tuple[str, ...]
    security_protocol: str
    sasl_mechanism: str
    username: str
    password: str
    input_topic: str
    trusted_topic: str
    review_topic: str
    history_topic: str
    consumer_group_prefix: str = "dalamaa_streamguard_dashboard"
    demo_mode: bool = False
    max_events: int = 500
    stale_after_seconds: float = 30.0
    snapshot_path: str = "/data/streamguard-snapshot.json"
    demo_fallback: bool = False
    cors_origins: tuple[str, ...] = ()
    api_host: str = "127.0.0.1"
    api_port: int = 8000

    @classmethod
    def from_env(cls) -> "DashboardSettings":
        servers = tuple(
            item.strip()
            for item in _env("KAFKA_BOOTSTRAP_SERVERS", "20.219.168.118:9093").split(",")
            if item.strip()
        )
        settings = cls(
            bootstrap_servers=servers,
            security_protocol=_env("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
            sasl_mechanism=_env("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
            username=_env("KAFKA_USERNAME", "dalamaa"),
            password=_secret("KAFKA_PASSWORD", "KAFKA_PASSWORD_FILE"),
            input_topic=_env("INPUT_TOPIC", "dalamaa_test"),
            trusted_topic=_env("TRUSTED_TOPIC", "dalamaa_trusted"),
            review_topic=_env("REVIEW_TOPIC", "dalamaa_review"),
            history_topic=_env("HISTORY_TOPIC", "dalamaa_history"),
            consumer_group_prefix=_env("DASHBOARD_CONSUMER_GROUP_PREFIX", "dalamaa_streamguard_dashboard"),
            demo_mode=_env("DASHBOARD_DEMO_MODE", "false").lower() in {"1", "true", "yes", "on"},
            max_events=_int_env("DASHBOARD_MAX_EVENTS", 500),
            stale_after_seconds=_float_env("DASHBOARD_STALE_AFTER_SECONDS", 30.0),
            snapshot_path=_env("DASHBOARD_SNAPSHOT_PATH", "/data/streamguard-snapshot.json"),
            demo_fallback=_env("DASHBOARD_DEMO_FALLBACK", "false").lower() in {"1", "true", "yes", "on"},
            cors_origins=tuple(item.strip() for item in _env("DASHBOARD_CORS_ORIGINS", "").split(",") if item.strip()),
            api_host=_env("DASHBOARD_API_HOST", "127.0.0.1"),
            api_port=_int_env("DASHBOARD_API_PORT", 8000),
        )
        settings.validate()
        return settings

    def validate(self) -> None:
        if not self.bootstrap_servers:
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS must contain at least one server")
        if not self.consumer_group_prefix.startswith("dalamaa_"):
            raise ValueError("DASHBOARD_CONSUMER_GROUP_PREFIX must start with dalamaa_")
        if self.max_events <= 0 or self.stale_after_seconds <= 0 or self.api_port <= 0 or not self.snapshot_path:
            raise ValueError("dashboard limits and port must be greater than zero")

    @property
    def topics(self) -> dict[str, str]:
        return {
            "raw": self.input_topic,
            "trusted": self.trusted_topic,
            "review": self.review_topic,
            "historical": self.history_topic,
        }

    def group_for(self, kind: str) -> str:
        return f"{self.consumer_group_prefix}_{kind}"
