from __future__ import annotations

import copy
import json
import unittest

from config import Settings
from engine import (
    ANOMALY_ENGINE_TEMP,
    ANOMALY_FUEL,
    ANOMALY_TYRE_PRESSURE,
    CLASSIFICATION_DUPLICATE,
    CLASSIFICATION_HISTORICAL,
    CLASSIFICATION_REVIEW,
    CLASSIFICATION_TRUSTED,
    EVENT_INCIDENT_CONFIRMED,
    EVENT_INCIDENT_RECOVERED,
    GPS_JUMP,
    INVALID_COORDINATES,
    INVALID_SCHEMA,
    OUT_OF_ORDER,
    PENDING_ANOMALY,
    PERSISTENT_ANOMALY,
    ROUTE_HISTORY,
    ROUTE_REVIEW,
    ROUTE_TRUSTED,
    StreamGuardEngine,
)


def settings(**overrides) -> Settings:
    values = dict(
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
        max_plausible_speed_kmh=180.0,
        gps_distance_tolerance_km=0.05,
        anomaly_confirmation_count=3,
        anomaly_recovery_count=2,
        engine_temperature_threshold_c=105.0,
        tyre_pressure_threshold_psi=28.0,
        fuel_anomaly_threshold_percent=20.0,
        state_expiry_seconds=100.0,
        deduplication_cache_expiry_seconds=100.0,
        max_state_entries=10,
    )
    values.update(overrides)
    return Settings(**values)


def telemetry(vehicle="v-1", timestamp=100, lat=6.5244, lon=3.3792, **overrides):
    event = {
        "vehicleId": vehicle,
        "timestamp": timestamp,
        "location": {"lat": lat, "lon": lon},
        "speed": 36.0,
        "rpm": 1800.0,
        "fuelLevel": 70.0,
        "engineTemp": 82.0,
        "tirePressure": {
            "frontLeft": 34.0,
            "frontRight": 34.0,
            "rearLeft": 34.0,
            "rearRight": 34.0,
        },
        "ignition": "on",
    }
    event.update(overrides)
    return event


class EngineTest(unittest.TestCase):
    def setUp(self):
        self.engine = StreamGuardEngine(settings(), clock=lambda: 1_000.0)

    def test_valid_schema_and_normal_movement_are_trusted(self):
        first = self.engine.process_event(telemetry(), now=1_000)
        second = self.engine.process_event(telemetry(timestamp=160, lat=6.5270, lon=3.3820), now=1_001)
        self.assertEqual(first.classification, CLASSIFICATION_TRUSTED)
        self.assertEqual(second.classification, CLASSIFICATION_TRUSTED)
        self.assertEqual(second.primary.route, ROUTE_TRUSTED)
        self.assertEqual(second.primary.payload["streamguard"]["trustedLocation"], {"lat": 6.527, "lon": 3.382})

    def test_invalid_schema_and_malformed_json_are_reviewed_without_crashing(self):
        missing = telemetry()
        del missing["rpm"]
        result = self.engine.process_event(missing, now=1_000)
        self.assertEqual(result.classification, CLASSIFICATION_REVIEW)
        self.assertIn(INVALID_SCHEMA, result.reason_codes)

        malformed = self.engine.process_json(b'{"vehicleId":')
        self.assertEqual(malformed.primary.route, ROUTE_REVIEW)
        self.assertIn(INVALID_SCHEMA, malformed.reason_codes)
        self.assertEqual(malformed.primary.payload["rawEvent"], '{"vehicleId":')

    def test_invalid_coordinates_do_not_replace_last_trusted_location(self):
        self.engine.process_event(telemetry(), now=1_000)
        result = self.engine.process_event(telemetry(timestamp=160, lat=91.0), now=1_001)
        self.assertEqual(result.primary.route, ROUTE_REVIEW)
        self.assertIn(INVALID_COORDINATES, result.reason_codes)
        self.assertEqual(result.primary.payload["streamguard"]["trustedLocation"], {"lat": 6.5244, "lon": 3.3792})
        self.assertEqual(result.primary.payload["fuelLevel"], 70.0)

    def test_impossible_gps_movement_is_reviewed_and_preserves_location(self):
        self.engine.process_event(telemetry(), now=1_000)
        result = self.engine.process_event(telemetry(timestamp=160, lat=40.7128, lon=-74.0060), now=1_001)
        self.assertIn(GPS_JUMP, result.reason_codes)
        self.assertEqual(result.primary.payload["streamguard"]["trustedLocation"], {"lat": 6.5244, "lon": 3.3792})

    def test_duplicate_routes_to_history_and_does_not_change_state(self):
        event = telemetry()
        self.engine.process_event(event, now=1_000)
        duplicate = self.engine.process_event(copy.deepcopy(event), now=1_001)
        self.assertEqual(duplicate.classification, CLASSIFICATION_DUPLICATE)
        self.assertEqual(duplicate.primary.route, ROUTE_HISTORY)
        self.assertEqual(duplicate.primary.payload["streamguard"]["reasonCodes"], ["DUPLICATE_EVENT"])
        self.assertEqual(duplicate.primary.payload["streamguard"]["trustedLocation"], {"lat": 6.5244, "lon": 3.3792})

    def test_delayed_event_is_historical_and_cannot_overwrite_state(self):
        self.engine.process_event(telemetry(), now=1_000)
        self.engine.process_event(telemetry(timestamp=200, lat=6.5295, lon=3.3850), now=1_001)
        delayed = self.engine.process_event(telemetry(timestamp=150, lat=6.5270, lon=3.3820), now=1_002)
        self.assertEqual(delayed.classification, CLASSIFICATION_HISTORICAL)
        self.assertEqual(delayed.primary.route, ROUTE_HISTORY)
        self.assertIn(OUT_OF_ORDER, delayed.reason_codes)
        current = self.engine.process_event(telemetry(timestamp=260, lat=6.5320, lon=3.3880), now=1_003)
        self.assertEqual(current.primary.payload["streamguard"]["trustedLocation"], {"lat": 6.532, "lon": 3.388})

    def test_equal_timestamps_with_different_content_are_not_assumed_duplicates(self):
        self.engine.process_event(telemetry(), now=1_000)
        equal = self.engine.process_event(telemetry(timestamp=100, fuelLevel=12.0), now=1_001)
        self.assertNotEqual(equal.classification, CLASSIFICATION_DUPLICATE)
        self.assertNotIn(OUT_OF_ORDER, equal.reason_codes)
        self.assertIn(PENDING_ANOMALY, equal.reason_codes)

    def test_temporary_fuel_anomaly_does_not_confirm(self):
        self.engine.process_event(telemetry(), now=1_000)
        pending = self.engine.process_event(telemetry(timestamp=160, fuelLevel=12.0), now=1_001)
        recovered = self.engine.process_event(telemetry(timestamp=220, fuelLevel=70.0), now=1_002)
        self.assertIn(PENDING_ANOMALY, pending.reason_codes)
        self.assertFalse(any(o.payload["streamguard"]["eventType"] == EVENT_INCIDENT_CONFIRMED for o in pending.outputs))
        self.assertEqual(recovered.primary.payload["streamguard"]["anomalyStatus"]["low_fuel"], "normal")

    def test_persistent_fuel_anomaly_confirms_once_and_recovers(self):
        for timestamp in (100, 160):
            self.engine.process_event(telemetry(timestamp=timestamp, fuelLevel=12.0), now=1_000 + timestamp)
        confirmed = self.engine.process_event(telemetry(timestamp=220, fuelLevel=12.0), now=1_003)
        incidents = [o for o in confirmed.outputs if o.payload["streamguard"]["eventType"] == EVENT_INCIDENT_CONFIRMED]
        self.assertEqual(len(incidents), 1)
        self.assertIn(PERSISTENT_ANOMALY, confirmed.reason_codes)

        still_bad = self.engine.process_event(telemetry(timestamp=280, fuelLevel=12.0), now=1_004)
        self.assertFalse(any(o.payload["streamguard"]["eventType"] == EVENT_INCIDENT_CONFIRMED for o in still_bad.outputs))

        first_good = self.engine.process_event(telemetry(timestamp=340, fuelLevel=70.0), now=1_005)
        recovered = self.engine.process_event(telemetry(timestamp=400, fuelLevel=70.0), now=1_006)
        self.assertFalse(any(o.payload["streamguard"]["eventType"] == EVENT_INCIDENT_RECOVERED for o in first_good.outputs))
        recovery_events = [o for o in recovered.outputs if o.payload["streamguard"]["eventType"] == EVENT_INCIDENT_RECOVERED]
        self.assertEqual(len(recovery_events), 1)

    def test_engine_temperature_and_tyre_anomalies_are_independent(self):
        for timestamp in (100, 160, 220):
            result = self.engine.process_event(
                telemetry(timestamp=timestamp, engineTemp=112.0, fuelLevel=70.0, pressure=34.0)
                | {"tirePressure": {"frontLeft": 25.0, "frontRight": 34.0, "rearLeft": 34.0, "rearRight": 34.0}},
                now=1_000 + timestamp,
            )
        incident_types = {
            output.payload["streamguard"].get("anomalyType")
            for output in result.outputs
            if output.payload["streamguard"]["eventType"] == EVENT_INCIDENT_CONFIRMED
        }
        self.assertEqual(incident_types, {ANOMALY_ENGINE_TEMP, ANOMALY_TYRE_PRESSURE})
        self.assertNotIn(ANOMALY_FUEL, incident_types)

    def test_multiple_vehicles_have_independent_anomaly_state(self):
        for timestamp in (100, 160):
            self.engine.process_event(telemetry(vehicle="v-a", timestamp=timestamp, fuelLevel=12.0), now=1_000 + timestamp)
        other = self.engine.process_event(telemetry(vehicle="v-b", timestamp=100, fuelLevel=12.0), now=1_003)
        self.assertIn(PENDING_ANOMALY, other.reason_codes)
        self.assertFalse(any(o.payload["streamguard"]["eventType"] == EVENT_INCIDENT_CONFIRMED for o in other.outputs))

    def test_state_and_dedup_cache_expire_and_state_is_bounded(self):
        bounded = StreamGuardEngine(settings(max_state_entries=2, state_expiry_seconds=5, deduplication_cache_expiry_seconds=5))
        event = telemetry(vehicle="one")
        bounded.process_event(event, now=0)
        bounded.process_event(telemetry(vehicle="two", timestamp=101), now=0)
        bounded.process_event(telemetry(vehicle="three", timestamp=102), now=0)
        self.assertEqual(bounded.vehicle_state_count, 2)
        self.assertEqual(bounded.fingerprint_cache_count, 3)
        bounded.process_event(telemetry(vehicle="four", timestamp=103), now=10)
        self.assertEqual(bounded.vehicle_state_count, 1)
        self.assertEqual(bounded.fingerprint_cache_count, 1)
        replay = bounded.process_event(event, now=10)
        self.assertNotEqual(replay.classification, CLASSIFICATION_DUPLICATE)

    def test_original_event_is_preserved_and_metadata_is_complete(self):
        event = telemetry(extra="preserve-me")
        result = self.engine.process_event(event, now=1_000)
        self.assertEqual(result.primary.payload["extra"], "preserve-me")
        self.assertEqual(
            set(result.primary.payload["streamguard"]),
            {"eventId", "classification", "eventType", "reasonCodes", "explanation", "processedAt", "processingLatencyMs", "trustedLocation", "anomalyStatus"},
        )
        self.assertEqual(event["location"]["lat"], 6.5244)


if __name__ == "__main__":
    unittest.main()
