# StreamGuard operations dashboard

React + TypeScript frontend for the StreamGuard read-only dashboard bridge.

## Start locally

From the repository root:

```bash
python3 -m pip install -r api/requirements.txt
export DASHBOARD_DEMO_MODE=true
uvicorn api.app:app --host 127.0.0.1 --port 8000
```

In a second terminal:

```bash
cd frontend
npm install
npm run dev
```

Open `http://127.0.0.1:5173`. Demo mode is intentionally visible in the source badge and banner. Turn it off for live Kafka and set `KAFKA_PASSWORD` only in the Python server process:

```bash
export DASHBOARD_DEMO_MODE=false
read -r -s KAFKA_PASSWORD
printf '\n'
export KAFKA_PASSWORD
uvicorn api.app:app --host 127.0.0.1 --port 8000
```

Type the password when prompted; it is not echoed or passed as a command-line argument. In the same terminal, run `unset KAFKA_PASSWORD` after stopping the bridge.

Use `VITE_API_URL` if the bridge runs on another host or port:

```bash
VITE_API_URL=http://127.0.0.1:8000 npm run dev
```

## Checks

```bash
npm test
npm run build
```

The browser consumes the same normalized event contract in live and demo modes. It does not connect directly to Kafka and never receives Kafka credentials.
