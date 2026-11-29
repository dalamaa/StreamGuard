"""Thread-safe in-memory event store and normalized dashboard contract."""

from __future__ import annotations

import copy
import threading
from collections import Counter, defaultdict, deque
from datetime import datetime, timezone
from typing import Any, Iterable


EVENT_KINDS = ("raw", "trusted", "review", "historical")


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

    def __init__(self, max_events: int = 500):
        self.max_events = max_events
        self._events: dict[str, deque[dict[str, Any]]] = {
            kind: deque(maxlen=max_events) for kind in EVENT_KINDS
        }
        self._counts: Counter[str] = Counter()
        self._latest_by_vehicle: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
        self._lock = threading.RLock()

    def add(self, event: dict[str, Any]) -> dict[str, Any]:
        kind = event["kind"] if event.get("kind") in EVENT_KINDS else "raw"
        with self._lock:
            self._events[kind].appendleft(event)
            self._counts[kind] += 1
            self._latest_by_vehicle[event["vehicleId"]][kind] = event
        return event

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
        self.store = EventStore(settings.max_events)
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

    def stop(self) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join(timeout=2)

    def publish(self, kind: str, topic: str, payload: dict[str, Any], source: str = "live") -> dict[str, Any]:
        event = self.store.add(normalize_event(kind=kind, topic=topic, payload=payload, source=source))
        with self._health_lock:
            self._topic_health[kind]["lastEventAt"] = event["receivedAt"]
            self._topic_health[kind]["status"] = "demo" if source == "demo" else "connected"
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
        return {
            "mode": "demo" if self.settings.demo_mode else "live",
            "status": "demo" if self.settings.demo_mode else self._overall_status(topic_health),
            "topics": topic_health,
            "lastEventAt": max(last_events) if last_events else None,
            "consumerGroupPrefix": self.settings.consumer_group_prefix,
        }

    @staticmethod
    def _overall_status(topic_health: dict[str, dict[str, Any]]) -> str:
        statuses = {item["status"] for item in topic_health.values()}
        if "connected" in statuses:
            return "connected"
        if "error" in statuses:
            return "error"
        return "connecting"

    def _kafka_loop(self, kind: str, topic: str) -> None:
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
            self._set_topic_error(kind, str(exc))

    def _set_topic_error(self, kind: str, error: str) -> None:
        with self._health_lock:
            self._topic_health[kind]["status"] = "error"
            self._topic_health[kind]["error"] = error


def merge_events(events: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Utility used by tests and future adapters to order event records."""

    return sorted(events, key=lambda event: event.get("receivedAt", ""), reverse=True)
