"""Deterministic, Kafka-independent StreamGuard processing engine."""

from __future__ import annotations

import copy
import hashlib
import json
import math
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Mapping

from config import Settings


ROUTE_TRUSTED = "trusted"
ROUTE_REVIEW = "review"
ROUTE_HISTORY = "history"

CLASSIFICATION_TRUSTED = "TRUSTED"
CLASSIFICATION_REVIEW = "REVIEW"
CLASSIFICATION_HISTORICAL = "HISTORICAL"
CLASSIFICATION_DUPLICATE = "DUPLICATE"

EVENT_TELEMETRY = "TELEMETRY"
EVENT_INCIDENT_CONFIRMED = "INCIDENT_CONFIRMED"
EVENT_INCIDENT_RECOVERED = "INCIDENT_RECOVERED"

INVALID_SCHEMA = "INVALID_SCHEMA"
INVALID_COORDINATES = "INVALID_COORDINATES"
GPS_JUMP = "GPS_JUMP"
OUT_OF_ORDER = "OUT_OF_ORDER"
DUPLICATE_EVENT = "DUPLICATE_EVENT"
PENDING_ANOMALY = "PENDING_ANOMALY"
PERSISTENT_ANOMALY = "PERSISTENT_ANOMALY"
ANOMALY_RECOVERED = "ANOMALY_RECOVERED"

ANOMALY_FUEL = "low_fuel"
ANOMALY_ENGINE_TEMP = "high_engine_temperature"
ANOMALY_TYRE_PRESSURE = "low_tyre_pressure"

_REQUIRED_FIELDS = (
    "vehicleId",
    "timestamp",
    "location",
    "speed",
    "rpm",
    "fuelLevel",
    "engineTemp",
    "tirePressure",
    "ignition",
)
_TYRE_FIELDS = ("frontLeft", "frontRight", "rearLeft", "rearRight")


@dataclass(frozen=True)
class Emission:
    """One output record to be delivered to one Kafka topic."""

    route: str
    payload: dict[str, Any]
    key: str | None


@dataclass
class ProcessResult:
    """Primary telemetry output plus any incident/recovery notifications."""

    outputs: list[Emission]

    @property
    def primary(self) -> Emission:
        return self.outputs[0]

    @property
    def event_id(self) -> str:
        return str(self.primary.payload["streamguard"]["eventId"])

    @property
    def classification(self) -> str:
        return str(self.primary.payload["streamguard"]["classification"])

    @property
    def reason_codes(self) -> list[str]:
        return list(self.primary.payload["streamguard"]["reasonCodes"])


@dataclass
class _AnomalyState:
    bad_count: int = 0
    good_count: int = 0
    confirmed: bool = False
    pending: bool = False


@dataclass
class _VehicleState:
    latest_event_timestamp: float
    trusted_location: dict[str, float] | None = None
    trusted_location_timestamp: float | None = None
    last_seen_at: float = 0.0
    anomalies: dict[str, _AnomalyState] = field(default_factory=dict)


@dataclass(frozen=True)
class _Validation:
    reasons: tuple[str, ...]
    vehicle_id: str | None
    timestamp: float | None
    coordinates_valid: bool
    sensors_valid: bool
    orderable: bool

    @property
    def valid(self) -> bool:
        return not self.reasons


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _iso8601(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def _location_copy(location: Mapping[str, Any] | None) -> dict[str, float] | None:
    if location is None:
        return None
    return {"lat": float(location["lat"]), "lon": float(location["lon"])}


def _haversine_km(first: Mapping[str, float], second: Mapping[str, float]) -> float:
    radius_km = 6371.0088
    lat1 = math.radians(first["lat"])
    lat2 = math.radians(second["lat"])
    delta_lat = math.radians(second["lat"] - first["lat"])
    delta_lon = math.radians(second["lon"] - first["lon"])
    hav = math.sin(delta_lat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(delta_lon / 2) ** 2
    return 2 * radius_km * math.asin(math.sqrt(min(1.0, hav)))


class StreamGuardEngine:
    """Process telemetry with bounded in-memory vehicle and fingerprint state.

    The engine is deliberately independent from Kafka. A caller supplies a
    clock for deterministic tests; production uses ``time.time``.
    """

    def __init__(self, settings: Settings | None = None, clock: Callable[[], float] | None = None):
        self.settings = settings or Settings.from_env()
        self.settings.validate()
        self._clock = clock or time.time
        self._vehicles: OrderedDict[str, _VehicleState] = OrderedDict()
        self._fingerprints: OrderedDict[str, float] = OrderedDict()

    @property
    def vehicle_state_count(self) -> int:
        return len(self._vehicles)

    @property
    def fingerprint_cache_count(self) -> int:
        return len(self._fingerprints)

    def process_json(self, raw: bytes | str) -> ProcessResult:
        """Decode one Kafka value and safely turn malformed JSON into REVIEW."""

        now = float(self._clock())
        raw_text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)
        try:
            parsed = json.loads(raw_text)
        except (json.JSONDecodeError, TypeError, ValueError):
            fingerprint = _sha256("raw-json:" + raw_text)
            return self._process_invalid(
                event={"rawEvent": raw_text},
                event_id=self._event_id(fingerprint),
                fingerprint=fingerprint,
                now=now,
                reason_codes=[INVALID_SCHEMA],
                explanation="Input is not valid JSON.",
                key=None,
            )

        if not isinstance(parsed, dict):
            fingerprint = _sha256("json-value:" + _canonical_json(parsed))
            return self._process_invalid(
                event={"rawEvent": copy.deepcopy(parsed)},
                event_id=self._event_id(fingerprint),
                fingerprint=fingerprint,
                now=now,
                reason_codes=[INVALID_SCHEMA],
                explanation="Telemetry must be a JSON object.",
                key=None,
            )
        return self.process_event(parsed, now=now)

    def process_event(self, event: Mapping[str, Any], now: float | None = None) -> ProcessResult:
        """Process one decoded telemetry object without mutating the caller's data."""

        processing_time = float(self._clock() if now is None else now)
        original = copy.deepcopy(dict(event)) if isinstance(event, Mapping) else {"rawEvent": copy.deepcopy(event)}
        fingerprint = _sha256("event:" + _canonical_json(original))
        return self._process_object(original, fingerprint, processing_time)

    def _process_object(self, event: dict[str, Any], fingerprint: str, now: float) -> ProcessResult:
        started = time.perf_counter()
        self._expire(now)
        event_id = self._event_id(fingerprint)
        vehicle_id = event.get("vehicleId") if isinstance(event.get("vehicleId"), str) else None

        if self._is_duplicate(fingerprint, now):
            return self._historical_or_duplicate(
                event=event,
                event_id=event_id,
                now=now,
                classification=CLASSIFICATION_DUPLICATE,
                reason_codes=[DUPLICATE_EVENT],
                explanation="The exact event fingerprint was already processed.",
                key=vehicle_id,
                started=started,
            )
        self._remember_fingerprint(fingerprint, now)

        validation = self._validate(event)
        if validation.orderable and validation.vehicle_id in self._vehicles:
            state = self._vehicles[validation.vehicle_id]
            if validation.timestamp is not None and validation.timestamp < state.latest_event_timestamp:
                return self._historical_or_duplicate(
                    event=event,
                    event_id=event_id,
                    now=now,
                    classification=CLASSIFICATION_HISTORICAL,
                    reason_codes=[OUT_OF_ORDER],
                    explanation="The event arrived after a newer observation for this vehicle.",
                    key=validation.vehicle_id,
                    started=started,
                )

        if not validation.valid and validation.reasons != (INVALID_COORDINATES,):
            return self._process_invalid(
                event=event,
                event_id=event_id,
                fingerprint=fingerprint,
                now=now,
                reason_codes=list(validation.reasons),
                explanation="Telemetry failed the required schema checks.",
                key=vehicle_id,
                started=started,
                remember=False,
            )

        if validation.vehicle_id is None or validation.timestamp is None:
            return self._process_invalid(
                event=event,
                event_id=event_id,
                fingerprint=fingerprint,
                now=now,
                reason_codes=[INVALID_SCHEMA],
                explanation="Telemetry requires a non-empty vehicleId and numeric timestamp.",
                key=vehicle_id,
                started=started,
                remember=False,
            )

        state = self._get_or_create_state(validation.vehicle_id, validation.timestamp, now)
        state.last_seen_at = now
        state.latest_event_timestamp = max(state.latest_event_timestamp, validation.timestamp)

        reason_codes: list[str] = []
        explanations: list[str] = []
        trusted_location = state.trusted_location

        if validation.reasons == (INVALID_COORDINATES,):
            reason_codes.append(INVALID_COORDINATES)
            explanations.append("Reported coordinates are outside valid latitude/longitude ranges.")
        elif validation.coordinates_valid:
            location = _location_copy(event["location"])
            jump = self._gps_jump(state, location, validation.timestamp)
            if jump:
                reason_codes.append(GPS_JUMP)
                explanations.append("Reported movement exceeds the configured plausible speed.")
            else:
                state.trusted_location = location
                state.trusted_location_timestamp = validation.timestamp
                trusted_location = state.trusted_location

        notifications: list[Emission] = []
        if validation.sensors_valid:
            anomaly_reasons, anomaly_explanations, anomaly_notifications = self._update_anomalies(
                state=state,
                event=event,
                vehicle_id=validation.vehicle_id,
                source_event_id=event_id,
                now=now,
                trusted_location=trusted_location,
                started=started,
            )
            reason_codes.extend(anomaly_reasons)
            explanations.extend(anomaly_explanations)
            notifications.extend(anomaly_notifications)

        reason_codes = list(dict.fromkeys(reason_codes))
        if reason_codes:
            classification = CLASSIFICATION_REVIEW
            route = ROUTE_REVIEW
            explanation = " ".join(explanations)
        else:
            classification = CLASSIFICATION_TRUSTED
            route = ROUTE_TRUSTED
            explanation = "Telemetry passed StreamGuard validation."

        primary_payload = self._with_metadata(
            event=event,
            event_id=event_id,
            classification=classification,
            event_type=EVENT_TELEMETRY,
            reason_codes=reason_codes,
            explanation=explanation,
            now=now,
            trusted_location=trusted_location,
            anomaly_status=self._anomaly_status(state),
            started=started,
        )
        return ProcessResult([Emission(route=route, payload=primary_payload, key=validation.vehicle_id), *notifications])

    def _process_invalid(
        self,
        event: dict[str, Any],
        event_id: str,
        fingerprint: str,
        now: float,
        reason_codes: list[str],
        explanation: str,
        key: str | None,
        started: float | None = None,
        remember: bool = True,
    ) -> ProcessResult:
        if remember:
            self._expire(now)
            self._remember_fingerprint(fingerprint, now)
        payload = self._with_metadata(
            event=event,
            event_id=event_id,
            classification=CLASSIFICATION_REVIEW,
            event_type=EVENT_TELEMETRY,
            reason_codes=list(dict.fromkeys(reason_codes)),
            explanation=explanation,
            now=now,
            trusted_location=None,
            anomaly_status={},
            started=started,
        )
        return ProcessResult([Emission(route=ROUTE_REVIEW, payload=payload, key=key)])

    def _historical_or_duplicate(
        self,
        event: dict[str, Any],
        event_id: str,
        now: float,
        classification: str,
        reason_codes: list[str],
        explanation: str,
        key: str | None,
        started: float,
    ) -> ProcessResult:
        payload = self._with_metadata(
            event=event,
            event_id=event_id,
            classification=classification,
            event_type=EVENT_TELEMETRY,
            reason_codes=reason_codes,
            explanation=explanation,
            now=now,
            trusted_location=self._trusted_location_for(key),
            anomaly_status={},
            started=started,
        )
        return ProcessResult([Emission(route=ROUTE_HISTORY, payload=payload, key=key)])

    def _validate(self, event: dict[str, Any]) -> _Validation:
        reasons: list[str] = []
        vehicle_id = event.get("vehicleId") if isinstance(event.get("vehicleId"), str) else None
        if not isinstance(vehicle_id, str) or not vehicle_id.strip():
            reasons.append(INVALID_SCHEMA)
            vehicle_id = None

        timestamp = event.get("timestamp")
        if not _is_number(timestamp) or timestamp < 0:
            reasons.append(INVALID_SCHEMA)
            timestamp_value = None
        else:
            timestamp_value = float(timestamp)

        for name in _REQUIRED_FIELDS:
            if name not in event:
                reasons.append(INVALID_SCHEMA)

        location = event.get("location")
        coordinates_valid = False
        if isinstance(location, Mapping) and "lat" in location and "lon" in location:
            lat, lon = location["lat"], location["lon"]
            if not (_is_number(lat) and _is_number(lon)):
                reasons.append(INVALID_SCHEMA)
            elif not (-90 <= lat <= 90 and -180 <= lon <= 180):
                reasons.append(INVALID_COORDINATES)
            else:
                coordinates_valid = True
        elif "location" in event:
            reasons.append(INVALID_SCHEMA)

        numeric_fields = ("speed", "rpm", "fuelLevel", "engineTemp")
        for name in numeric_fields:
            if name in event and not _is_number(event[name]):
                reasons.append(INVALID_SCHEMA)
        if _is_number(event.get("speed")) and event["speed"] < 0:
            reasons.append(INVALID_SCHEMA)
        if _is_number(event.get("rpm")) and event["rpm"] < 0:
            reasons.append(INVALID_SCHEMA)
        if _is_number(event.get("fuelLevel")) and not 0 <= event["fuelLevel"] <= 100:
            reasons.append(INVALID_SCHEMA)

        tyre_pressure = event.get("tirePressure")
        if isinstance(tyre_pressure, Mapping):
            for name in _TYRE_FIELDS:
                if name not in tyre_pressure or not _is_number(tyre_pressure[name]) or tyre_pressure[name] < 0:
                    reasons.append(INVALID_SCHEMA)
        elif "tirePressure" in event:
            reasons.append(INVALID_SCHEMA)

        if "ignition" in event and event["ignition"] not in {"on", "off"}:
            reasons.append(INVALID_SCHEMA)

        reasons = list(dict.fromkeys(reasons))
        coordinate_only = not any(reason == INVALID_SCHEMA for reason in reasons)
        sensors_valid = coordinate_only and all(
            name in event
            and _is_number(event[name])
            for name in numeric_fields
        )
        sensors_valid = sensors_valid and isinstance(tyre_pressure, Mapping) and all(
            name in tyre_pressure and _is_number(tyre_pressure[name]) and tyre_pressure[name] >= 0
            for name in _TYRE_FIELDS
        )
        return _Validation(
            reasons=tuple(reasons),
            vehicle_id=vehicle_id,
            timestamp=timestamp_value,
            coordinates_valid=coordinates_valid,
            sensors_valid=sensors_valid,
            orderable=vehicle_id is not None and timestamp_value is not None,
        )

    def _gps_jump(
        self, state: _VehicleState, location: dict[str, float], timestamp: float
    ) -> bool:
        if state.trusted_location is None or state.trusted_location_timestamp is None:
            return False
        distance_km = _haversine_km(state.trusted_location, location)
        if distance_km <= self.settings.gps_distance_tolerance_km:
            return False
        elapsed_seconds = timestamp - state.trusted_location_timestamp
        if elapsed_seconds <= 0:
            return True
        implied_speed_kmh = distance_km / elapsed_seconds * 3600
        return implied_speed_kmh > self.settings.max_plausible_speed_kmh

    def _update_anomalies(
        self,
        state: _VehicleState,
        event: Mapping[str, Any],
        vehicle_id: str,
        source_event_id: str,
        now: float,
        trusted_location: dict[str, float] | None,
        started: float,
    ) -> tuple[list[str], list[str], list[Emission]]:
        values = {
            ANOMALY_FUEL: float(event["fuelLevel"]) <= self.settings.fuel_anomaly_threshold_percent,
            ANOMALY_ENGINE_TEMP: float(event["engineTemp"]) >= self.settings.engine_temperature_threshold_c,
            ANOMALY_TYRE_PRESSURE: any(
                float(event["tirePressure"][name]) <= self.settings.tyre_pressure_threshold_psi
                for name in _TYRE_FIELDS
            ),
        }
        reasons: list[str] = []
        explanations: list[str] = []
        notifications: list[Emission] = []
        for anomaly_name, is_bad in values.items():
            anomaly = state.anomalies.setdefault(anomaly_name, _AnomalyState())
            if is_bad:
                anomaly.good_count = 0
                if anomaly.confirmed:
                    reasons.append(PERSISTENT_ANOMALY)
                    explanations.append(f"{self._display_name(anomaly_name)} remains outside its configured threshold.")
                else:
                    anomaly.bad_count += 1
                    anomaly.pending = True
                    if anomaly.bad_count >= self.settings.anomaly_confirmation_count:
                        anomaly.confirmed = True
                        anomaly.pending = False
                        reasons.append(PERSISTENT_ANOMALY)
                        explanations.append(f"{self._display_name(anomaly_name)} met the confirmation rule.")
                        notifications.append(
                            self._incident_emission(
                                event=event,
                                source_event_id=source_event_id,
                                vehicle_id=vehicle_id,
                                anomaly_name=anomaly_name,
                                event_type=EVENT_INCIDENT_CONFIRMED,
                                reason_code=PERSISTENT_ANOMALY,
                                explanation=(
                                    f"{self._display_name(anomaly_name)} qualified for "
                                    "operational review after consecutive observations."
                                ),
                                now=now,
                                trusted_location=trusted_location,
                                anomaly_status=self._anomaly_status(state),
                                started=started,
                            )
                        )
                    else:
                        reasons.append(PENDING_ANOMALY)
                        explanations.append(f"{self._display_name(anomaly_name)} is pending confirmation.")
            else:
                anomaly.bad_count = 0
                if anomaly.confirmed:
                    anomaly.good_count += 1
                    if anomaly.good_count >= self.settings.anomaly_recovery_count:
                        anomaly.confirmed = False
                        anomaly.pending = False
                        anomaly.good_count = 0
                        reasons.append(ANOMALY_RECOVERED)
                        explanations.append(f"{self._display_name(anomaly_name)} satisfied the recovery rule.")
                        notifications.append(
                            self._incident_emission(
                                event=event,
                                source_event_id=source_event_id,
                                vehicle_id=vehicle_id,
                                anomaly_name=anomaly_name,
                                event_type=EVENT_INCIDENT_RECOVERED,
                                reason_code=ANOMALY_RECOVERED,
                                explanation=f"{self._display_name(anomaly_name)} returned to the configured normal range.",
                                now=now,
                                trusted_location=trusted_location,
                                anomaly_status=self._anomaly_status(state),
                                started=started,
                            )
                        )
                else:
                    anomaly.pending = False
                    anomaly.good_count = 0
        return list(dict.fromkeys(reasons)), explanations, notifications

    def _incident_emission(
        self,
        event: Mapping[str, Any],
        source_event_id: str,
        vehicle_id: str,
        anomaly_name: str,
        event_type: str,
        reason_code: str,
        explanation: str,
        now: float,
        trusted_location: dict[str, float] | None,
        anomaly_status: dict[str, str],
        started: float,
    ) -> Emission:
        incident_seed = f"{vehicle_id}|{anomaly_name}|{event_type}|{event.get('timestamp')}"
        incident_id = self._event_id(_sha256("notification:" + incident_seed))
        payload = self._with_metadata(
            event=dict(event),
            event_id=incident_id,
            classification=CLASSIFICATION_REVIEW,
            event_type=event_type,
            reason_codes=[reason_code],
            explanation=explanation,
            now=now,
            trusted_location=trusted_location,
            anomaly_status=anomaly_status,
            started=started,
        )
        payload["streamguard"]["sourceEventId"] = source_event_id
        payload["streamguard"]["anomalyType"] = anomaly_name
        return Emission(route=ROUTE_REVIEW, payload=payload, key=vehicle_id)

    def _with_metadata(
        self,
        event: Mapping[str, Any],
        event_id: str,
        classification: str,
        event_type: str,
        reason_codes: list[str],
        explanation: str,
        now: float,
        trusted_location: dict[str, float] | None,
        anomaly_status: dict[str, str],
        started: float | None,
    ) -> dict[str, Any]:
        payload = copy.deepcopy(dict(event))
        latency_ms = 0.0 if started is None else round((time.perf_counter() - started) * 1000, 3)
        payload["streamguard"] = {
            "eventId": event_id,
            "classification": classification,
            "eventType": event_type,
            "reasonCodes": list(dict.fromkeys(reason_codes)),
            "explanation": explanation,
            "processedAt": _iso8601(now),
            "processingLatencyMs": latency_ms,
            "trustedLocation": copy.deepcopy(trusted_location),
            "anomalyStatus": dict(anomaly_status),
        }
        return payload

    def _anomaly_status(self, state: _VehicleState) -> dict[str, str]:
        status: dict[str, str] = {}
        for name, anomaly in state.anomalies.items():
            if anomaly.confirmed:
                status[name] = "confirmed"
            elif anomaly.pending:
                status[name] = "pending"
            else:
                status[name] = "normal"
        return status

    @staticmethod
    def _display_name(anomaly_name: str) -> str:
        return {
            ANOMALY_FUEL: "Fuel level",
            ANOMALY_ENGINE_TEMP: "Engine temperature",
            ANOMALY_TYRE_PRESSURE: "Tyre pressure",
        }[anomaly_name]

    def _trusted_location_for(self, vehicle_id: str | None) -> dict[str, float] | None:
        if vehicle_id is None or vehicle_id not in self._vehicles:
            return None
        return copy.deepcopy(self._vehicles[vehicle_id].trusted_location)

    def _get_or_create_state(self, vehicle_id: str, timestamp: float, now: float) -> _VehicleState:
        if vehicle_id in self._vehicles:
            self._vehicles.move_to_end(vehicle_id)
            return self._vehicles[vehicle_id]
        while len(self._vehicles) >= self.settings.max_state_entries:
            self._vehicles.popitem(last=False)
        state = _VehicleState(latest_event_timestamp=timestamp, last_seen_at=now)
        self._vehicles[vehicle_id] = state
        return state

    def _is_duplicate(self, fingerprint: str, now: float) -> bool:
        seen_at = self._fingerprints.get(fingerprint)
        if seen_at is None:
            return False
        if now - seen_at > self.settings.deduplication_cache_expiry_seconds:
            del self._fingerprints[fingerprint]
            return False
        self._fingerprints.move_to_end(fingerprint)
        return True

    def _remember_fingerprint(self, fingerprint: str, now: float) -> None:
        self._fingerprints[fingerprint] = now
        self._fingerprints.move_to_end(fingerprint)
        while len(self._fingerprints) > self.settings.max_state_entries * 10:
            self._fingerprints.popitem(last=False)

    def _expire(self, now: float) -> None:
        expired_vehicles = [
            vehicle_id
            for vehicle_id, state in self._vehicles.items()
            if now - state.last_seen_at > self.settings.state_expiry_seconds
        ]
        for vehicle_id in expired_vehicles:
            del self._vehicles[vehicle_id]
        expired_fingerprints = [
            fingerprint
            for fingerprint, seen_at in self._fingerprints.items()
            if now - seen_at > self.settings.deduplication_cache_expiry_seconds
        ]
        for fingerprint in expired_fingerprints:
            del self._fingerprints[fingerprint]

    @staticmethod
    def _event_id(fingerprint: str) -> str:
        return "sg-" + fingerprint[:24]
