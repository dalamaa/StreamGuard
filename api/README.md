# StreamGuard dashboard bridge

The bridge is a read-only server-side adapter. It consumes the four existing Kafka topics with independent consumer groups and exposes normalized REST endpoints plus an SSE stream to the browser.

## Live startup

From the repository root, with the Kafka password available only to the server process:

```bash
python3 -m pip install -r api/requirements.txt
read -r -s KAFKA_PASSWORD
printf '\n'
export KAFKA_PASSWORD
uvicorn api.app:app --host 127.0.0.1 --port 8000
```

Type the password when prompted; it is not echoed or passed as a command-line argument. In the same terminal, run `unset KAFKA_PASSWORD` after stopping the bridge.

The browser never receives Kafka credentials. Consumer groups are:

```text
dalamaa_streamguard_dashboard_raw
dalamaa_streamguard_dashboard_trusted
dalamaa_streamguard_dashboard_review
dalamaa_streamguard_dashboard_historical
```

The bridge uses `latest` offsets and does not commit to StreamGuard's `dalamaa_streamguard_v1` group.

## Development fixtures

When Kafka is unavailable, run the bridge with clearly labelled fixtures:

```bash
export DASHBOARD_DEMO_MODE=true
uvicorn api.app:app --host 127.0.0.1 --port 8000
```

The API marks every fixture event with `source: "demo"`; the UI renders `DEMO FIXTURES` instead of `LIVE KAFKA`. Simulated observations are never represented as live data.

## API contract

- `GET /api/health` — bridge mode, topic health, freshness and consumer group prefix.
- `GET /api/stats` — observed raw and output counts.
- `GET /api/events?kind=all&limit=50` — normalized event records.
- `GET /api/vehicles` — latest raw/trusted/review/historical record per vehicle.
- `GET /api/vehicles/{vehicleId}` — vehicle snapshot and recent event timeline.
- `GET /api/events/stream` — server-sent events with the same normalized record shape.

The dashboard consumes this contract in both live and demo modes without changing frontend code.
