# Hackathon submission materials

## Concise project description

StreamGuard is a real-time mobility data assurance layer for fleet operations.
It runs inside Condense to validate vehicle telemetry before downstream users
act on it. The engine preserves trusted vehicle context, rejects impossible GPS
movement, detects duplicates and delayed events, and confirms persistent sensor
anomalies only after consecutive observations. Every result remains explainable
and is routed to trusted, review or historical Kafka topics. A read-only React
dashboard makes the trust boundary visible by placing raw telemetry beside the
actual Condense outputs, review reasons, vehicle inspection data and event
history. StreamGuard helps operators distinguish current, actionable state from
suspicious or late data without hiding the evidence.

## Submission evidence checklist

- [ ] Repository URL: `https://github.com/dalamaa/StreamGuard.git`
- [ ] Final `main` commit SHA recorded from `git rev-parse HEAD`.
- [ ] Condense deployment title recorded as `streamguard-live-v101`.
- [ ] Dashboard screenshot shows the accurate source badge (`Live telemetry`,
  `Captured snapshot` or `Demo fixtures`), raw versus trusted telemetry, and
  at least one explainable review reason.
- [ ] Demo recording follows [docs/demo.md](demo.md) and does not expose a
  Kafka password.
- [ ] The six controlled scenarios are described with observed routes and
  reason codes.
- [ ] Test output and production frontend build output are retained with the
  submission notes.
- [ ] Known limitations are disclosed: at-least-once delivery, process-local
  engine state, bounded dashboard snapshot retention and demonstration
  thresholds.
