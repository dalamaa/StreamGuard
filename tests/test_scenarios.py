from __future__ import annotations

import unittest

from simulator.scenarios import build_scenarios


class ScenarioGeneratorTest(unittest.TestCase):
    def test_controlled_scenario_catalog_covers_phase_three_cases(self):
        scenarios = {scenario.name: scenario for scenario in build_scenarios(start_timestamp=1000)}

        self.assertEqual(
            set(scenarios),
            {"normal", "gps-jump", "delayed", "duplicate", "temporary-fuel", "persistent-recovery"},
        )
        self.assertEqual(
            [event["timestamp"] for event in scenarios["normal"].events],
            [1000, 1060, 1120],
        )
        self.assertEqual(scenarios["gps-jump"].events[-1]["location"], {"lat": 40.7128, "lon": -74.006})
        self.assertEqual(
            [event["timestamp"] for event in scenarios["delayed"].events],
            [1000, 1120, 1060],
        )
        self.assertEqual(scenarios["duplicate"].events[0], scenarios["duplicate"].events[1])
        self.assertEqual(scenarios["temporary-fuel"].events[1]["fuelLevel"], 12.0)
        self.assertEqual([event["fuelLevel"] for event in scenarios["persistent-recovery"].events], [12.0, 12.0, 12.0, 70.0, 70.0])


if __name__ == "__main__":
    unittest.main()
