# Condense Transform deployment

The StreamGuard Transform is running in Condense under deployment title
`streamguard-live-v101`. The six controlled scenarios were verified against the
live deployment through the read-only dashboard bridge. Phase 4 freezes the
engine and does not rebuild or redeploy Condense.

## Application settings

Use these values in Condense:

| Field | Value |
| --- | --- |
| Application name | `streamguard-engine` |
| Image name | `streamguard-engine` |
| Version | `v1.0.1` |
| Application type | `Transform` |
| Description | `Real-time mobility telemetry validation and intelligent event routing.` |
| Repository workspace | `/home/condense/workspace` |
| Entry point | Root `Dockerfile` (`python -u main.py`) |

The Dockerfile copies only `config.py`, `engine.py`, `main.py` and the runtime requirements. It does not expose an HTTP or TCP port.

The Docker build installs `kafka-python==2.1.0` through the organizers' recommended Tsinghua PyPI mirror (`https://pypi.tuna.tsinghua.edu.cn/simple`). This is intentional: direct `pypi.org` downloads repeatedly timed out during the Condense build, while the mirror completed the dependency installation.

## Environment variables

Set these exact names in the application environment. Supply `KAFKA_PASSWORD` through Condense's secure secret mechanism; never commit it.

| Variable | Default / example | Purpose |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `20.219.168.118:9093` | Kafka bootstrap server(s), comma separated |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_PLAINTEXT` | Kafka security protocol |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` | SASL mechanism |
| `KAFKA_USERNAME` | `dalamaa` | Kafka username |
| `KAFKA_PASSWORD` | secure secret | Kafka password |
| `KAFKA_CONSUMER_GROUP` | `dalamaa_streamguard_v1` | Consumer group |
| `INPUT_TOPIC` | `dalamaa_test` | Raw input topic |
| `TRUSTED_TOPIC` | `dalamaa_trusted` | Trusted output topic |
| `REVIEW_TOPIC` | `dalamaa_review` | Suspicious and notification output topic |
| `HISTORY_TOPIC` | `dalamaa_history` | Duplicate and delayed output topic |
| `MAX_PLAUSIBLE_SPEED_KMH` | `180` | Demonstration GPS speed ceiling |
| `GPS_DISTANCE_TOLERANCE_KM` | `0.05` | Movement below this distance is tolerated |
| `ANOMALY_CONFIRMATION_COUNT` | `3` | Consecutive abnormal readings to confirm |
| `ANOMALY_RECOVERY_COUNT` | `2` | Consecutive normal readings to recover |
| `ENGINE_TEMPERATURE_THRESHOLD_C` | `105` | Demonstration high-temperature threshold |
| `TYRE_PRESSURE_THRESHOLD_PSI` | `28` | Demonstration low-pressure threshold |
| `FUEL_ANOMALY_THRESHOLD_PERCENT` | `20` | Demonstration low-fuel threshold |
| `STATE_EXPIRY_SECONDS` | `3600` | Vehicle state inactivity expiry |
| `DEDUPLICATION_CACHE_EXPIRY_SECONDS` | `1800` | Fingerprint cache expiry |
| `MAX_STATE_ENTRIES` | `10000` | Vehicle-state bound; fingerprint bound is 10x this value |
| `LOG_LEVEL` | `INFO` | Runtime log level |
| `KAFKA_DELIVERY_TIMEOUT_SECONDS` | `10` | Per-output acknowledgement timeout |
| `KAFKA_POLL_TIMEOUT_MS` | `1000` | Consumer poll interval |

## Import and deploy (reference procedure)

1. Push this repository to the public GitHub repository that will be the submission source of truth.
2. In Condense, import or clone that repository into `/home/condense/workspace`.
3. Select the repository root so Condense sees the root `Dockerfile` and `requirements.txt`.
4. Create the application with the settings above, choose `Transform`, and publish version `v1.0.1`.
5. Add the environment variables. Enter the real SASL password only through the secure Condense configuration.
6. Deploy one Transform consumer instance initially.
7. Confirm startup logs before sending a controlled event.

Expected startup messages include:

```text
starting StreamGuard Transform input_topic=dalamaa_test consumer_group=dalamaa_streamguard_v1
StreamGuard Transform started bootstrap_servers=20.219.168.118:9093
```

The runtime disables automatic offset commits. It waits for every output acknowledgement, flushes the producer, and only then commits the input offset. If any output fails, it stops without committing that input offset. After a restart, previously delivered outputs can be repeated; this is at-least-once behavior, not exactly-once processing.

## Verify topics

Use the Condense topic viewers or Kafka tooling to verify:

1. A valid raw event in `dalamaa_test` produces a `TRUSTED` event in `dalamaa_trusted` with `eventType=TELEMETRY`.
2. An impossible GPS movement produces `REVIEW` with `GPS_JUMP` in `dalamaa_review`, while `trustedLocation` remains the previous location.
3. An exact replay produces `DUPLICATE` with `DUPLICATE_EVENT` in `dalamaa_history`.
4. A delayed timestamp produces `HISTORICAL` with `OUT_OF_ORDER` in `dalamaa_history`.
5. Three qualifying anomaly observations produce one `INCIDENT_CONFIRMED` notification in `dalamaa_review`; normal observations then produce one `INCIDENT_RECOVERED` after the recovery count.

Record the actual deployment timestamp, application logs, topic evidence and final demonstrated commit SHA in the submission notes. Do not state that live integration succeeded until these checks have actually been observed.

## Public dashboard deployment

The public dashboard is deployed separately from the frozen Condense Transform.
The production branch is based on the submitted commit and adds only the
dashboard bridge persistence/source labels plus `deploy/` container and proxy
configuration. It does not rebuild, restart or reconfigure the existing
Condense application.

The deployment consists of two containers in the isolated Compose project
`streamguard-public`: a non-root FastAPI bridge on loopback port 8094 and a
non-root static frontend on loopback port 8093. Host Nginx routes only
`streamguard.penipex.com` to those ports. The Kafka password is bind-mounted
read-only from `/opt/streamguard/secrets/kafka_password` to
`/run/secrets/streamguard_kafka_password`. The host file is `root:10001` with
mode `0640`; only the backend's non-root UID/GID 10001 can read it in the
container. It is not placed in the frontend build or a committed environment
file.

The bridge uses these dashboard-only groups:

```text
dalamaa_streamguard_public_dashboard_raw
dalamaa_streamguard_public_dashboard_trusted
dalamaa_streamguard_public_dashboard_review
dalamaa_streamguard_public_dashboard_historical
```

The bounded snapshot is stored at `/opt/streamguard/data/` through the named
volume `streamguard_public_snapshot`. It contains normalized live records only.
After restart, records are marked `captured`; no record is presented as live
unless it arrived from Kafka during the current process lifetime. If no live or
captured records exist, the optional production fallback emits explicitly
labelled `demo` fixtures until the first live record arrives.

The host Nginx site uses the existing Certbot-managed setup. Provisioning is a
two-stage operation: first enable an HTTP-only ACME challenge location and
obtain the certificate with the existing `certbot` installation, then install
the final HTTPS site and validate with `nginx -t` before a reload. Cloudflare's
zone-wide SSL mode is not changed; the origin certificate is Let's Encrypt and
Cloudflare should use Full (strict).

## Updating the existing Condense application to v1.0.1

After pulling the pushed commit, update the existing `streamguard-engine` application rather than creating a second deployment:

1. In Condense, refresh or re-import the repository at the new commit.
2. Keep the application type, Kafka credentials, topic names and environment variables unchanged.
3. Rebuild the root Dockerfile. Confirm the build log uses `pypi.tuna.tsinghua.edu.cn/simple` for dependency installation.
4. Publish image/application version `v1.0.1`.
5. Restart or redeploy the existing Transform with one consumer instance.
6. Send one controlled telemetry event and verify a delivery acknowledgement followed by `input_offset_committed` in the logs.
7. Confirm `dalamaa_trusted`, `dalamaa_review` and `dalamaa_history` behavior remains unchanged.

The offset commit compatibility fix uses the kafka-python 2.1.0 constructor shape `OffsetAndMetadata(offset, "", -1)`. Output delivery is still acknowledged and flushed before the input offset is committed. This remains at-least-once processing; it does not claim exactly-once semantics.
