# StreamGuard architecture

## Data flow

```mermaid
flowchart LR
    S[Condense simulator or controlled scenarios] --> K[(dalamaa_test)]
    K --> T[StreamGuard Condense Transform]
    T --> V[(dalamaa_trusted)]
    T --> R[(dalamaa_review)]
    T --> H[(dalamaa_history)]
    V --> C[Read-only dashboard bridge]
    R --> C
    H --> C
    C --> P[(Bounded server-only snapshot)]
    C --> U[React dashboard + REST/SSE]
```

The Transform is the only component that owns validation, vehicle state, duplicate detection, out-of-order protection, GPS consistency checks, anomaly confirmation and routing. The dashboard bridge and frontend consume the output topics; they must not reimplement these decisions.

The public dashboard bridge uses four independent read-only consumer groups. It
does not publish to Kafka and does not use the Transform's
`dalamaa_streamguard_v1` group. Live normalized records are retained in a
bounded server-only snapshot volume. When the bridge restarts, those records
are loaded with `source: "captured"`; they remain useful for inspection but are
never represented as current live telemetry. Synthetic fallback records use
`source: "demo"` and are visibly labelled in the UI. Health reports the Kafka
connection separately from the freshness and provenance of displayed data.

## Engine boundaries

`engine.py` is intentionally independent of Kafka. It accepts one decoded event or one raw JSON value and returns one primary `Emission`, plus optional incident/recovery emissions. This makes the core behavior deterministic and keeps the Transform runtime thin.

For each vehicle, the bounded in-memory state contains:

- the latest processed event timestamp;
- the last trusted location and its event timestamp;
- independent anomaly state for low fuel, high engine temperature and low tyre pressure;
- a processing-time expiry marker.

The fingerprint cache stores canonical SHA-256 fingerprints of original events. It is time-limited and bounded to ten times `MAX_STATE_ENTRIES`. State and cache are process-local. A restart therefore loses in-memory context and can produce at-least-once duplicate outputs; the system does not claim exactly-once processing.

## Routing rules

| Condition | Classification | Route | State effect |
| --- | --- | --- | --- |
| Valid telemetry with no active reason | `TRUSTED` | `dalamaa_trusted` | Updates current state |
| Invalid schema or coordinates | `REVIEW` | `dalamaa_review` | Sensor observations are retained only when their sensor fields are valid; invalid location never replaces trusted location |
| GPS movement above configured plausibility | `REVIEW` | `dalamaa_review` | Sensor observations may update; trusted location is preserved |
| Pending or confirmed anomaly | `REVIEW` | `dalamaa_review` | Consecutive state is updated |
| Exact fingerprint already seen | `DUPLICATE` | `dalamaa_history` | No state, anomaly or notification effect |
| Timestamp older than current vehicle timestamp | `HISTORICAL` | `dalamaa_history` | No state, anomaly or notification effect |

Events with equal timestamps are not automatically duplicates. A different fingerprint is processed once, and GPS speed validation is skipped when elapsed time is non-positive; this avoids a divide-by-zero decision while still allowing independent sensor observations.

## Anomaly semantics

The default demonstration rule is three consecutive qualifying observations to confirm and two consecutive normal observations to recover. Low fuel means fuel at or below the configured percentage; high temperature means temperature at or above the configured Celsius threshold; low tyre pressure means any tyre at or below the configured PSI threshold. These are review signals, not diagnoses.

The primary telemetry event receives a `streamguard` object with a deterministic `eventId`, classification, event type, reason codes, explanation, processing timestamp, latency, last trusted location and anomaly status. A transition emits a separate deterministic `INCIDENT_CONFIRMED` or `INCIDENT_RECOVERED` event to the review route.

## Known state limitations

State is memory-resident and process-local. A long vehicle disconnect can let state expire; the next observation starts a fresh context. Repeated incorrect positions can continue to be rejected because the last trusted position remains authoritative, but the engine cannot infer the true vehicle position while disconnected. A production deployment would need a durable state strategy, partition-aware ownership and fleet-calibrated thresholds.
