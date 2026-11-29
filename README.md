# StreamGuard — Real-Time Mobility Data Assurance

**Trust the data before you act.**

StreamGuard is a real-time mobility assurance layer for fleet operators,
telematics providers and mobility application developers. It receives vehicle
telemetry, validates it inside a Condense Transform, preserves trusted vehicle
context, confirms persistent sensor anomalies and routes each result to a
trusted, review or historical Kafka topic.

The repository contains the Kafka-independent engine, Condense runtime,
controlled scenario generator, read-only dashboard bridge and React/TypeScript
operations dashboard. Condense remains the only classification engine; the
dashboard consumes raw and classified topics without reproducing their logic.

## The mobility problem and business impact

Invalid GPS positions, delayed messages, duplicate events and temporary sensor
fluctuations can cause a mobility application to show the wrong vehicle
location or raise unreliable alerts. That wastes operator attention and puts
incorrect state in front of dispatchers, customer applications and downstream
automation.

StreamGuard makes the decision boundary explicit:

- trusted telemetry can update current vehicle state;
- suspicious telemetry is preserved for operational review;
- duplicates and delayed messages are isolated as history;
- anomaly notifications require consecutive qualifying observations;
- recovery is emitted only after consecutive normal observations.

Anomaly events are operational review signals. They do not prove theft,
mechanical failure or any other definitive diagnosis.

## StreamGuard solution

- Validates the telemetry contract and coordinates.
- Checks GPS movement against configured plausibility rules.
- Detects exact duplicates and out-of-order timestamps.
- Tracks fuel, engine temperature and tyre-pressure anomalies per vehicle.
- Requires consecutive abnormal readings before confirmation and consecutive
  normal readings before recovery.
- Preserves the original event and emits explainable reason codes.
- Routes trusted, review and historical outcomes to separate Kafka topics.

## Architecture and data flow

```mermaid
flowchart LR
    I[Vehicle telemetry or controlled scenario] --> K[(dalamaa_test)]
    K --> C[Condense Transform\nStreamGuard engine]
    C --> T[(dalamaa_trusted)]
    C --> R[(dalamaa_review)]
    C --> H[(dalamaa_history)]
    K --> B[Read-only dashboard bridge]
    T --> B
    R --> B
    H --> B
    B --> A[FastAPI REST + SSE]
    A --> U[React/TypeScript dashboard]
```

Condense is the central real-time processing layer. It owns validation,
vehicle state, duplicate detection, out-of-order protection, GPS consistency,
anomaly confirmation, recovery and Kafka routing. The Python bridge uses
separate `dalamaa_`-prefixed consumer groups for the four topics and only
normalizes data for the browser. The frontend is presentation and inspection
only.

## Core features

- Side-by-side raw versus trusted telemetry.
- Review and historical feeds with classification reasons.
- Live Kafka source and data-freshness indicators.
- Output mix for trusted, review and historical events.
- Vehicle roster, location inspection and sensor readouts.
- GPS consistency and anomaly status visualization.
- Recent event timeline over server-sent events.
- Clearly labelled demo fixtures when Kafka is unavailable.
- Responsive layout that collapses the navigation rail on smaller screens.

## Repository layout

```text
.
├── config.py                 # Environment-backed engine settings
├── engine.py                 # Kafka-independent StreamGuard engine
├── main.py                   # Condense Transform Kafka runtime
├── simulator/scenarios.py    # Controlled scenario publisher
├── api/                      # Server-side Kafka bridge + SSE API
├── frontend/                 # React/TypeScript operations dashboard
├── tests/                    # Engine, runtime, bridge and scenario tests
├── docs/architecture.md      # Detailed routing and state model
├── docs/deployment.md        # Condense deployment configuration
├── docs/demo.md              # Demo script and recording checklist
└── docs/submission.md        # Hackathon description and evidence checklist
```

## Local checks

The engine has no Kafka dependency at test time:

```bash
python3 -m unittest discover -v
python3 simulator/scenarios.py --dry-run
```

## Dashboard local startup

Install the bridge and frontend dependencies in their own directories:

```bash
python3 -m pip install -r api/requirements.txt
cd frontend && npm install
```

For a clearly labelled local fixture demo, run two terminals from the repository root:

```bash
# Terminal 1 — server-side bridge; no Kafka password is needed in demo mode
cd /Users/michaeltemmy/PycharmProjects/StreamGuard
export DASHBOARD_DEMO_MODE=true
python3 -m uvicorn api.app:app --host 127.0.0.1 --port 8000

# Terminal 2 — React dashboard
cd /Users/michaeltemmy/PycharmProjects/StreamGuard/frontend
npm run dev -- --host 127.0.0.1
```

Open `http://127.0.0.1:5173`. The dashboard displays `DEMO FIXTURES` and marks every record as `source: "demo"`; fixture observations are never presented as live Kafka data.

For live Kafka, start the bridge with a hidden terminal prompt. Never pass or
commit the password. The Vite development server proxies `/api` to the local
bridge; the production build uses same-origin relative API paths:

```bash
cd /Users/michaeltemmy/PycharmProjects/StreamGuard
export DASHBOARD_DEMO_MODE=false
printf 'Kafka password: '
read -r -s KAFKA_PASSWORD
printf '\n'
export KAFKA_PASSWORD
python3 -m uvicorn api.app:app --host 127.0.0.1 --port 8000
```

The browser receives normalized events over REST and SSE, never Kafka
credentials. See [api/README.md](api/README.md) for the four independent
dashboard consumer groups, durable snapshot behavior and endpoint contract.

The Transform runtime requires Python 3.12 and `kafka-python==2.1.0`:

```bash
python3 -m pip install -r requirements.txt
cp .env.example .env
# Put the Kafka password in the process environment; do not commit .env.
set -a; . ./.env; set +a
python3 main.py
```

## Actual live verification

The StreamGuard engine is running in Condense under deployment title
`streamguard-live-v101`. The built-in simulator `dalamaa-simulator-test` was
paused during controlled verification, and Phase 4 does not rebuild or
redeploy Condense.

The live bridge observed 45 records, all marked `source: "live"`:

| Topic | Records |
| --- | ---: |
| `dalamaa_test` | 19 |
| `dalamaa_trusted` | 12 |
| `dalamaa_review` | 12 |
| `dalamaa_history` | 2 |

The final snapshot reported 19 raw events, 12 trusted outputs, 12 review
outputs, 2 historical outputs and 26 classified outputs. All four dashboard
consumers remained connected, and the frontend was served locally.

### Controlled scenario results

| Scenario | Actual live result |
| --- | --- |
| Normal telemetry | 3 raw events classified `TRUSTED`; one repeated trusted output ID was also observed. |
| Impossible GPS jump | 2 `TRUSTED`, then 1 `REVIEW` with `GPS_JUMP` on `dalamaa_review`. |
| Duplicate event | Exact replay routed to `dalamaa_history` as `DUPLICATE` with `DUPLICATE_EVENT`. |
| Out-of-order event | Older timestamp routed to `dalamaa_history` as `HISTORICAL` with `OUT_OF_ORDER`. |
| Transient sensor anomaly | `PENDING_ANOMALY` review followed by trusted telemetry after recovery. |
| Persistent anomaly and recovery | Review outputs included `PERSISTENT_ANOMALY`, incident confirmations and `ANOMALY_RECOVERED` / incident recovery outputs. |

No synthetic fixture data was used for this live verification.

## Regression and release checks

```bash
python3 -m unittest discover -v
cd frontend && npm test && npm run build
```

The final check passed 19 Python tests and 1 frontend test, and the Vite
production build completed successfully. No performance benchmark is claimed;
the scenario run is a controlled functional demonstration.

## Known limitations

- The engine is at-least-once. A restart or replay can repeat a delivered
  output; exactly-once processing is not claimed.
- Vehicle state and the fingerprint cache are process-local and bounded. A
  restart loses that context, and a long disconnect can let it expire.
- The dashboard bridge keeps a bounded in-memory view backed by a server-only
  snapshot volume. Restored records are labelled `captured`, not `live`, and
  the snapshot is a demonstration continuity layer rather than a full archive.
- The observed normal scenario included one repeated trusted output ID. The
  engine was intentionally left unchanged; this should be monitored if the
  system moves toward exactly-once requirements.
- Demonstration thresholds are configuration examples, not universal vehicle
  safety or maintenance standards.

See [docs/demo.md](docs/demo.md) for the 2–3 minute demo and recording
checklist, and [docs/submission.md](docs/submission.md) for the concise
submission description and evidence checklist.

## Configuration and assumptions

The synthetic demonstration assumes Unix-second timestamps, speed in km/h, fuel level as a percentage, engine temperature in Celsius and tyre pressure in PSI. The defaults in `.env.example` are conservative demonstration thresholds, not universal manufacturer specifications. See [docs/deployment.md](docs/deployment.md) for every variable and [docs/architecture.md](docs/architecture.md) for state and routing behavior.

## License and tool disclosure

This project is released under the MIT license. ChatGPT/Codex assisted with the repository implementation and documentation. Vapr was not used for this implementation session. No AI or machine-learning API is part of the runtime.
