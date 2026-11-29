from __future__ import annotations

import unittest

from api.store import EventStore, normalize_event


def telemetry(vehicle_id: str = "v-1", timestamp: int = 100) -> dict:
    return {
        "vehicleId": vehicle_id,
        "timestamp": timestamp,
        "location": {"lat": 6.5244, "lon": 3.3792},
        "speed": 36.0,
        "rpm": 1800.0,
        "fuelLevel": 70.0,
        "engineTemp": 82.0,
        "tirePressure": {"frontLeft": 34.0, "frontRight": 34.0, "rearLeft": 34.0, "rearRight": 34.0},
        "ignition": "on",
    }


class DashboardStoreTest(unittest.TestCase):
    def test_normalizes_raw_and_streamguard_metadata_without_reclassifying(self):
        event = normalize_event(
            kind="raw",
            topic="dalamaa_test",
            payload=telemetry(),
            source="demo",
            received_at="2026-11-29T12:00:00Z",
        )
        self.assertEqual(event["classification"], "RAW")
        self.assertEqual(event["source"], "demo")
        self.assertEqual(event["vehicleId"], "v-1")

        review_payload = telemetry()
        review_payload["streamguard"] = {
            "eventId": "sg-review",
            "classification": "REVIEW",
            "eventType": "TELEMETRY",
            "reasonCodes": ["GPS_JUMP"],
            "explanation": "Reported movement exceeds the configured plausible speed.",
            "trustedLocation": {"lat": 6.5244, "lon": 3.3792},
            "anomalyStatus": {},
        }
        review = normalize_event(kind="review", topic="dalamaa_review", payload=review_payload, source="live")
        self.assertEqual(review["classification"], "REVIEW")
        self.assertEqual(review["reasonCodes"], ["GPS_JUMP"])

    def test_stats_and_vehicle_snapshot_are_bounded_and_topic_aware(self):
        store = EventStore(max_events=2)
        for kind, topic, vehicle_id in (
            ("raw", "dalamaa_test", "v-1"),
            ("trusted", "dalamaa_trusted", "v-1"),
            ("review", "dalamaa_review", "v-1"),
            ("historical", "dalamaa_history", "v-1"),
        ):
            store.add(normalize_event(kind=kind, topic=topic, payload=telemetry(vehicle_id), source="live"))
        stats = store.stats()
        self.assertEqual(stats["totalEventsProcessed"], 1)
        self.assertEqual(stats["eventsRequiringReview"], 1)
        self.assertEqual(stats["historicalEventCount"], 1)
        self.assertEqual(stats["trustedEventPercentage"], 33.3)
        vehicle = store.vehicle("v-1")
        self.assertIsNotNone(vehicle)
        self.assertEqual(vehicle["latestTrusted"]["kind"], "trusted")
        self.assertEqual(len(vehicle["recentEvents"]), 2)


if __name__ == "__main__":
    unittest.main()
