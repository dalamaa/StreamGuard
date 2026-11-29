"""Thread-safe in-memory event store and normalized dashboard contract."""

from __future__ import annotations

import copy
import json
import logging
import os
import threading
from collections import Counter, defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


EVENT_KINDS = ("raw", "trusted", "review", "historical")
LOGGER = logging.getLogger("streamguard.dashboard.store")


def iso_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _vehicle_id(payload: dict[str, Any]) -> str:
    value = payload.get("vehicleId")
    return str(value) if value is not None else "unknown vehicle"


def _timestamp(payload: dict[str, Any]) -> int | float | None:
    value = payload.get("timestamp")
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def normalize_event(
    *,
    kind: str,
    topic: str,
    payload: dict[str, Any],
    source: str,
    received_at: str | None = None,
) -> dict[str, Any]:
    """Map every Kafka topic into one browser-safe, consistent event shape."""

    streamguard = payload.get("streamguard") if isinstance(payload.get("streamguard"), dict) else {}
    reason_codes = streamguard.get("reasonCodes") if isinstance(streamguard.get("reasonCodes"), list) else []
    event_id = streamguard.get("eventId") or f"{kind}-{_vehicle_id(payload)}-{_timestamp(payload) or 'unknown'}"
    classification = streamguard.get("classification") or ("RAW" if kind == "raw" else "UNKNOWN")
    return {
        "id": str(event_id),
        "kind": kind,
        "topic": topic,
        "source": source,
        "vehicleId": _vehicle_id(payload),
        "timestamp": _timestamp(payload),
        "receivedAt": received_at or iso_now(),
        "classification": str(classification),
        "eventType": str(streamguard.get("eventType") or "TELEMETRY"),
        "reasonCodes": [str(code) for code in reason_codes],
        "explanation": str(streamguard.get("explanation") or "Awaiting StreamGuard classification."),
        "trustedLocation": copy.deepcopy(streamguard.get("trustedLocation")),
        "anomalyStatus": copy.deepcopy(streamguard.get("anomalyStatus") or {}),
        "payload": copy.deepcopy(payload),
    }


class EventStore:
    """Bounded storage for the read-only dashboard process."""

    def __init__(self, max_events: int = 500, snapshot_path: str | None = None):
        self.max_events = max_events
        self.snapshot_path = Path(snapshot_path) if snapshot_path else None
        self._events: dict[str, deque[dict[str, Any]]] = {
            kind: deque(maxlen=max_events) for kind in EVENT_KINDS
        }
        self._counts: Counter[str] = Counter()
        self._latest_by_vehicle: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
        self._lock = threading.RLock()
        self.snapshot_loaded_at: str | None = None
        self.restored_event_count = 0
        self._load_snapshot()

    def add(self, event: dict[str, Any]) -> dict[str, Any]:
        kind = event["kind"] if event.get("kind") in EVENT_KINDS else "raw"
        with self._lock:
            self._events[kind].appendleft(copy.deepcopy(event))
            self._rebuild_indexes_locked()
            if event.get("source") == "live":
                self._persist_snapshot_locked()
        return event

    def _rebuild_indexes_locked(self) -> None:
        self._counts = Counter()
        self._latest_by_vehicle = defaultdict(dict)
        for kind in EVENT_KINDS:
            for event in self._events[kind]:
                self._counts[kind] += 1
                vehicle_id = str(event.get("vehicleId") or "unknown vehicle")
                previous = self._latest_by_vehicle[vehicle_id].get(kind)
                if previous is None or event.get("receivedAt", "") > previous.get("receivedAt", ""):
                    self._latest_by_vehicle[vehicle_id][kind] = event

    def _load_snapshot(self) -> None:
        if self.snapshot_path is None or not self.snapshot_path.is_file():
            return
        try:
            snapshot = json.loads(self.snapshot_path.read_text(encoding="utf-8"))
            if not isinstance(snapshot, dict) or snapshot.get("version") != 1:
                raise ValueError("unsupported snapshot version")
            events = snapshot.get("events")
            if not isinstance(events, list):
                raise ValueError("snapshot events must be a list")
            captured_at = iso_now()
            for raw_event in events:
                if not isinstance(raw_event, dict) or raw_event.get("source") == "demo":
                    continue
                kind = raw_event.get("kind")
                if kind not in EVENT_KINDS:
                    continue
                event = copy.deepcopy(raw_event)
                event["source"] = "captured"
                event["capturedAt"] = captured_at
                event["capturedFrom"] = str(raw_event.get("source") or "live")
                self._events[kind].append(event)
            self.snapshot_loaded_at = str(snapshot.get("savedAt") or captured_at)
            self.restored_event_count = sum(len(events) for events in self._events.values())
            self._rebuild_indexes_locked()
        except (OSError, TypeError, ValueError, json.JSONDecodeError) as exc:
            LOGGER.warning("dashboard snapshot ignored: %s", str(exc)[:200])

    def _persist_snapshot_locked(self) -> None:
        if self.snapshot_path is None:
            return
        temporary_path = self.snapshot_path.with_name(f".{self.snapshot_path.name}.{os.getpid()}.tmp")
        persisted_events = []
        for kind in EVENT_KINDS:
            for event in self._events[kind]:
                if event.get("source") not in {"live", "captured"}:
                    continue
                persisted_event = copy.deepcopy(event)
                persisted_event["source"] = "live"
                persisted_event.pop("capturedAt", None)
                persisted_event.pop("capturedFrom", None)
                persisted_events.append(persisted_event)
        payload = {
            "version": 1,
            "savedAt": iso_now(),
            "events": persisted_events,
        }
        try:
            self.snapshot_path.parent.mkdir(parents=True, exist_ok=True)
            with temporary_path.open("w", encoding="utf-8") as handle:
                json.dump(payload, handle, ensure_ascii=False, separators=(",", ":"))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_path, self.snapshot_path)
        except OSError as exc:
            LOGGER.warning("dashboard snapshot write failed: %s", str(exc)[:200])
            try:
                temporary_path.unlink(missing_ok=True)
            except OSError:
                pass

    def latest_event_at(self, source: str) -> str | None:
        with self._lock:
            values = [
                event.get("receivedAt")
                for events in self._events.values()
                for event in events
                if event.get("source") == source and event.get("receivedAt")
            ]
        return max(values) if values else None

    def source_counts(self) -> dict[str, int]:
        with self._lock:
            return {
                source: sum(
                    1
                    for events in self._events.values()
                    for event in events
                    if event.get("source") == source
                )
                for source in ("live", "captured", "demo")
            }

    def has_source(self, source: str) -> bool:
        return self.source_counts().get(source, 0) > 0

    def events(self, kind: str = "all", limit: int = 50, vehicle_id: str | None = None) -> list[dict[str, Any]]:
        safe_limit = max(1, min(limit, self.max_events))
        kinds = EVENT_KINDS if kind == "all" else (kind,)
        with self._lock:
            combined = [event for selected in kinds for event in self._events.get(selected, ())]
        if vehicle_id:
            combined = [event for event in combined if event["vehicleId"] == vehicle_id]
        combined.sort(key=lambda event: event["receivedAt"], reverse=True)
        return copy.deepcopy(combined[:safe_limit])

    def stats(self) -> dict[str, Any]:
        with self._lock:
            counts = dict(self._counts)
        classified_total = counts.get("trusted", 0) + counts.get("review", 0) + counts.get("historical", 0)
        trusted_percentage = round((counts.get("trusted", 0) / classified_total) * 100, 1) if classified_total else 0.0
        return {
            "totalEventsProcessed": counts.get("raw", 0),
            "rawEventCount": counts.get("raw", 0),
            "trustedEventCount": counts.get("trusted", 0),
            "trustedEventPercentage": trusted_percentage,
            "eventsRequiringReview": counts.get("review", 0),
            "historicalEventCount": counts.get("historical", 0),
            "classifiedEventCount": classified_total,
            "liveEventCount": self.source_counts()["live"],
            "capturedEventCount": self.source_counts()["captured"],
            "demoEventCount": self.source_counts()["demo"],
        }

    def vehicles(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = []
            for vehicle_id, latest in self._latest_by_vehicle.items():
                raw = latest.get("raw")
                review = latest.get("review")
                trusted = latest.get("trusted")
                historical = latest.get("historical")
                latest_observation = max(
                    (event for event in latest.values()),
                    key=lambda event: event["receivedAt"],
                    default=None,
                )
                rows.append(
                    {
                        "vehicleId": vehicle_id,
                        "status": "REVIEW" if review else "TRUSTED" if trusted else "RAW",
                        "lastSeenAt": latest_observation["receivedAt"] if latest_observation else None,
                        "latestRaw": copy.deepcopy(raw),
                        "latestTrusted": copy.deepcopy(trusted),
                        "latestReview": copy.deepcopy(review),
                        "latestHistorical": copy.deepcopy(historical),
                    }
                )
        rows.sort(key=lambda row: row["lastSeenAt"] or "", reverse=True)
        return rows

    def vehicle(self, vehicle_id: str) -> dict[str, Any] | None:
        rows = [row for row in self.vehicles() if row["vehicleId"] == vehicle_id]
        if not rows:
            return None
        recent = self.events(kind="all", limit=100, vehicle_id=vehicle_id)
        return {**rows[0], "recentEvents": recent}


class EventHub:
    """Coordinates Kafka/demo readers, health state, and SSE subscribers."""

    def __init__(self, settings: Any):
        self.settings = settings
        self.store = EventStore(settings.max_events, settings.snapshot_path)
        self._subscribers: set[Any] = set()
        self._threads: list[threading.Thread] = []
        self._stop = threading.Event()
        self._health_lock = threading.RLock()
        self._topic_health = {
            kind: {"status": "waiting", "group": settings.group_for(kind), "lastEventAt": None, "error": None}
            for kind in EVENT_KINDS
        }

    def start(self) -> None:
        if self.settings.demo_mode:
            from .demo_fixtures import demo_loop

            thread = threading.Thread(target=demo_loop, args=(self,), daemon=True, name="streamguard-demo")
            self._threads.append(thread)
            thread.start()
            return
        for kind, topic in self.settings.topics.items():
            thread = threading.Thread(
                target=self._kafka_loop,
                args=(kind, topic),
                daemon=True,
                name=f"streamguard-kafka-{kind}",
            )
            self._threads.append(thread)
            thread.start()
        if self.settings.demo_fallback and not self.store.has_source("captured"):
            from .demo_fixtures import demo_loop

            thread = threading.Thread(target=demo_loop, args=(self,), daemon=True, name="streamguard-demo-fallback")
            self._threads.append(thread)
            thread.start()

    def stop(self) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join(timeout=2)

    def publish(self, kind: str, topic: str, payload: dict[str, Any], source: str = "live") -> dict[str, Any]:
        event = self.store.add(normalize_event(kind=kind, topic=topic, payload=payload, source=source))
        with self._health_lock:
            if source == "demo":
                if self.settings.demo_mode:
                    self._topic_health[kind]["lastEventAt"] = event["receivedAt"]
                    self._topic_health[kind]["status"] = "demo"
            else:
                self._topic_health[kind]["lastEventAt"] = event["receivedAt"]
                self._topic_health[kind]["status"] = "connected"
                self._topic_health[kind]["error"] = None
            subscribers = list(self._subscribers)
        for subscriber in subscribers:
            try:
                subscriber.put_nowait(event)
            except Exception:
                pass
        return event

    def subscribe(self, queue: Any) -> None:
        with self._health_lock:
            self._subscribers.add(queue)

    def unsubscribe(self, queue: Any) -> None:
        with self._health_lock:
            self._subscribers.discard(queue)

    def health(self) -> dict[str, Any]:
        with self._health_lock:
            topic_health = copy.deepcopy(self._topic_health)
        last_events = [item["lastEventAt"] for item in topic_health.values() if item["lastEventAt"]]
        live_last_event = self.store.latest_event_at("live")
        captured_last_event = self.store.latest_event_at("captured")
        demo_last_event = self.store.latest_event_at("demo")
        freshness = self._data_status(live_last_event, captured_last_event, demo_last_event)
        return {
            "mode": "demo" if self.settings.demo_mode else "live",
            "status": "demo" if self.settings.demo_mode else self._overall_status(topic_health),
            "dataStatus": freshness,
            "topics": topic_health,
            "lastEventAt": live_last_event or captured_last_event or demo_last_event or (max(last_events) if last_events else None),
            "liveLastEventAt": live_last_event,
            "capturedLastEventAt": captured_last_event,
            "demoLastEventAt": demo_last_event,
            "snapshotLoadedAt": self.store.snapshot_loaded_at,
            "snapshotEventCount": self.store.restored_event_count,
            "consumerGroupPrefix": self.settings.consumer_group_prefix,
        }

    def has_live_data(self) -> bool:
        return self.store.has_source("live")

    def _data_status(self, live_last_event: str | None, captured_last_event: str | None, demo_last_event: str | None) -> str:
        if self.settings.demo_mode:
            return "demo"
        if live_last_event:
            try:
                age = (datetime.now(timezone.utc) - datetime.fromisoformat(live_last_event.replace("Z", "+00:00"))).total_seconds()
                return "live" if age <= self.settings.stale_after_seconds else "stale"
            except ValueError:
                return "stale"
        if captured_last_event:
            return "captured"
        if demo_last_event:
            return "demo"
        return "empty"

    @staticmethod
    def _overall_status(topic_health: dict[str, dict[str, Any]]) -> str:
        statuses = {item["status"] for item in topic_health.values()}
        if "connected" in statuses:
            return "connected"
        if "error" in statuses:
            return "error"
        return "connecting"

    def _kafka_loop(self, kind: str, topic: str) -> None:
        consumer = None
        try:
            from kafka import KafkaConsumer

            if not self.settings.password:
                raise RuntimeError("KAFKA_PASSWORD is empty; provide it to the server process")
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=list(self.settings.bootstrap_servers),
                group_id=self.settings.group_for(kind),
                enable_auto_commit=True,
                auto_offset_reset="latest",
                security_protocol=self.settings.security_protocol,
                sasl_mechanism=self.settings.sasl_mechanism,
                sasl_plain_username=self.settings.username,
                sasl_plain_password=self.settings.password,
            )
            with self._health_lock:
                self._topic_health[kind]["status"] = "connected"
            for message in consumer:
                if self._stop.is_set():
                    break
                try:
                    payload = message.value
                    if isinstance(payload, bytes):
                        import json

                        payload = json.loads(payload.decode("utf-8"))
                    if isinstance(payload, dict):
                        self.publish(kind, topic, payload, source="live")
                except Exception as exc:
                    self._set_topic_error(kind, f"Malformed event: {exc}")
            consumer.close()
        except Exception as exc:
            self._set_topic_error(kind, self._safe_error(exc))

    def _safe_error(self, exc: Exception) -> str:
        message = str(exc)
        if self.settings.password:
            message = message.replace(self.settings.password, "[redacted]")
        return message[:240] or exc.__class__.__name__

    def _set_topic_error(self, kind: str, error: str) -> None:
        with self._health_lock:
            self._topic_health[kind]["status"] = "error"
            self._topic_health[kind]["error"] = error


def merge_events(events: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Utility used by tests and future adapters to order event records."""

    return sorted(events, key=lambda event: event.get("receivedAt", ""), reverse=True)
