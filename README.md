# StreamGuard — Real-Time Mobility Data Assurance

**Trust the data before you act.**

StreamGuard is a lightweight real-time mobility assurance layer for fleet operators, telematics providers and mobility application developers. It receives vehicle telemetry, validates it inside a Condense Transform, preserves trusted vehicle context, confirms persistent sensor anomalies and routes each event to a trusted, review or historical Kafka topic.

This repository contains the Phase 1 core engine, Kafka runtime, deterministic scenario generator and Condense deployment documentation, plus a separate dashboard bridge and frontend for demonstration. The dashboard can be developed in fixture mode while live Condense publication is pending.

The dashboard is now available as a separate React/TypeScript application and read-only Python bridge. Condense remains the only classification engine; the dashboard consumes raw and classified topics without reproducing their logic.

## Why this matters

Invalid GPS positions, delayed messages, duplicate events and temporary sensor fluctuations can cause a mobility application to show the wrong vehicle location or raise unreliable alerts. StreamGuard makes the decision boundary explicit:

- trusted telemetry can update current vehicle state;
- suspicious telemetry is preserved for operational review;
- duplicates and delayed messages are isolated as history;
- anomaly notifications require consecutive qualifying observations;
- recovery is emitted only after consecutive normal observations.

Anomaly events are operational review signals. They do not prove theft, mechanical failure or any other definitive diagnosis.

## Phase 1 status

The deterministic test suite passes locally with the standard library test runner. No live Kafka or Condense deployment is claimed yet. Follow [docs/deployment.md](docs/deployment.md) for the deployment gate.

## Repository layout

```text
.
├── config.py                 # Environment-backed settings
├── engine.py                 # Kafka-independent StreamGuard intelligence
├── main.py                   # Condense Transform Kafka runtime
├── simulator/scenarios.py    # Controlled demo events and dry-run mode
├── api/                      # Server-side Kafka bridge + SSE API
├── frontend/                 # React/TypeScript operations dashboard
├── tests/test_engine.py      # Deterministic engine tests
├── docs/architecture.md
├── docs/deployment.md
└── docs/demo.md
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
export DASHBOARD_DEMO_MODE=true
uvicorn api.app:app --host 127.0.0.1 --port 8000

# Terminal 2 — React dashboard
cd frontend
npm run dev
```

Open `http://127.0.0.1:5173`. The dashboard displays `DEMO FIXTURES` and marks every record as `source: "demo"`; fixture observations are never presented as live Kafka data.

For live Kafka, keep `DASHBOARD_DEMO_MODE=false`, set `KAFKA_PASSWORD` only in the bridge server environment, and run the same commands. The browser receives normalized events over REST and SSE, never Kafka credentials. See [api/README.md](api/README.md) for the four independent dashboard consumer groups and endpoint contract.

The Transform runtime requires Python 3.12 and `kafka-python==2.1.0`:

```bash
python3 -m pip install -r requirements.txt
cp .env.example .env
# Put the Kafka password in the process environment; do not commit .env.
set -a; . ./.env; set +a
python3 main.py
```

## Configuration and assumptions

The synthetic demonstration assumes Unix-second timestamps, speed in km/h, fuel level as a percentage, engine temperature in Celsius and tyre pressure in PSI. The defaults in `.env.example` are conservative demonstration thresholds, not universal manufacturer specifications. See [docs/deployment.md](docs/deployment.md) for every variable and [docs/architecture.md](docs/architecture.md) for state and routing behavior.

## License and tool disclosure

This project is released under the MIT license. ChatGPT/Codex assisted with the repository implementation and documentation. Vapr was not used for this implementation session. No AI or machine-learning API is part of the runtime.
