# StreamGuard production handoff

This document describes the isolated public dashboard deployment for
`https://streamguard.penipex.com`. The Condense Transform remains frozen and is
not managed by this deployment.

## Baseline and branch

- Submitted baseline: `7d0c7dc1676199e82982f3292b01f65d636b3e1d`
- Production branch: `production/streamguard-dashboard`
- Repository: `https://github.com/dalamaa/StreamGuard`
- VPS: `ubuntu@158.69.216.89`
- Deployment root: `/opt/streamguard`

The production branch preserves `main` and the submitted commit. Dashboard
hardening changes are limited to the bridge/frontend source, `deploy/`, and
production documentation. The root Condense `Dockerfile`, `main.py`,
`engine.py`, and Condense configuration remain unchanged.

## Architecture

```text
Cloudflare DNS + proxy
        |
Host Nginx :443 (streamguard.penipex.com)
        |-- /              -> 127.0.0.1:8093 -> streamguard-public-web
        |-- /api/*         -> 127.0.0.1:8094 -> streamguard-public-api
        `-- /api/events/stream (SSE, no buffering, 1h timeout)
                                      |
                                      `-- Kafka read-only consumers
                                          + bounded snapshot volume
```

Compose project: `streamguard-public`
Network: `streamguard_public_net`
Containers: `streamguard-public-web`, `streamguard-public-api`
Snapshot volume: `streamguard_public_snapshot` backed by `/opt/streamguard/data`

The backend consumes only these topics with dedicated groups:

- `dalamaa_test`
- `dalamaa_trusted`
- `dalamaa_review`
- `dalamaa_history`

The browser receives normalized REST/SSE records only. It never receives Kafka
credentials and has no write or administrative API.

## Secret installation

Run this command from the operator Mac. It prompts on the VPS, does not echo the
password, does not put it in the command line, and does not write it to shell
history or application logs:

```bash
ssh -tt ovh 'umask 077; read -r -s -p "Kafka password: " KAFKA_PASSWORD; printf "\n"; if [ -z "$KAFKA_PASSWORD" ]; then echo "Password cannot be empty" >&2; exit 1; fi; sudo -n install -d -m 700 -o root -g root /opt/streamguard/secrets; printf "%s" "$KAFKA_PASSWORD" | sudo -n tee /opt/streamguard/secrets/kafka_password >/dev/null; sudo -n chown root:10001 /opt/streamguard/secrets/kafka_password; sudo -n chmod 640 /opt/streamguard/secrets/kafka_password; unset KAFKA_PASSWORD'
```

The Compose file bind-mounts that root-owned, group-readable file read-only as
`/run/secrets/streamguard_kafka_password`. Only the backend's dedicated numeric
group (GID 10001) can read it in the container. Verify readability without
printing its contents:

```bash
ssh ovh 'docker exec -u 10001 streamguard-public-api sh -c "test -r /run/secrets/streamguard_kafka_password && test \"\$(wc -c < /run/secrets/streamguard_kafka_password)\" -gt 0"'
```

## Cloudflare and HTTPS

Create or verify this record without changing zone-wide settings:

| Field | Value |
|---|---|
| Type | `A` |
| Name | `streamguard` |
| Content | `158.69.216.89` |
| Proxy | Proxied / orange cloud |
| TTL | Auto |
| SSL/TLS | Full (strict) |

Do not add an AAAA record unless IPv6 is intentionally enabled. The origin
certificate is `/etc/letsencrypt/live/streamguard.penipex.com/` and renewal is
handled by the existing `certbot.timer`. The StreamGuard Nginx site is isolated
to `/etc/nginx/sites-available/streamguard.penipex.com.conf` and its symlink in
`sites-enabled`.

## Operations

From the VPS:

```bash
cd /opt/streamguard/app/deploy
docker compose -f compose.production.yml ps
docker compose -f compose.production.yml logs --tail=100 api web
docker compose -f compose.production.yml top
curl -fsS http://127.0.0.1:8094/api/health
curl -fsS http://127.0.0.1:8093/healthz
```

Restart only StreamGuard:

```bash
cd /opt/streamguard/app/deploy
docker compose -f compose.production.yml restart api web
```

No global Docker restart, pruning, OS upgrade, Docker upgrade, Nginx package
upgrade, reboot, or unrelated Compose operation is required.

## Updates

1. Confirm the intended commit is on `production/streamguard-dashboard`.
2. Audit `git diff`, tracked credential-shaped files, and the Docker build
   context.
3. Build and test locally.
4. Copy only the audited deployment checkout to `/opt/streamguard/app`.
5. Run `docker compose ... config` and `docker compose ... up -d --build` for
   this project only.
6. Validate container health, HTTPS, REST, SSE and existing application state.

The secret file and `/opt/streamguard/data/` must never be copied into Git or a
frontend build context.

## Snapshot backup

The bounded snapshot is stored at:

```text
/opt/streamguard/data/streamguard-snapshot.json
```

Back it up using a root-readable destination outside the repository. Do not
place backups in the Git worktree or print them to logs. The snapshot is an
operator continuity aid, not an unlimited archive and may contain telemetry
payloads. For example:

```bash
sudo -n install -d -m 700 /var/backups/streamguard
sudo -n cp --preserve=mode,ownership,timestamps \
  /opt/streamguard/data/streamguard-snapshot.json \
  "/var/backups/streamguard/streamguard-snapshot-$(date -u +%Y%m%dT%H%M%SZ).json"
sudo -n chmod 600 /var/backups/streamguard/streamguard-snapshot-*.json
```

## Rollback

Disable only the StreamGuard site, validate Nginx, reload Nginx, and stop only
the StreamGuard Compose project. Preserve the snapshot volume unless data
removal is explicitly intended:

```bash
sudo -n rm /etc/nginx/sites-enabled/streamguard.penipex.com.conf
sudo -n nginx -t
sudo -n systemctl reload nginx
cd /opt/streamguard/app/deploy
docker compose -f compose.production.yml down
```

Do not run `docker system prune`, `docker compose down` from another project,
or any system-wide restart.

## Data provenance and limitations

- `live`: received from Kafka during the current backend process lifetime.
- `captured`: restored from the bounded server-side snapshot after a restart.
- `demo`: synthetic fixture data, visibly labelled and never reported as live.
- The Condense engine remains the only classifier and Kafka publisher.
- Kafka retention remains unchanged at its existing 30-minute policy.
- The dashboard snapshot is bounded per event lane and is not a full archive.
- StreamGuard processing remains at-least-once; exactly-once behavior is not
  claimed.

## Verification record

Initial deployment verification was completed 2026-11-29 UTC after a scoped
restart of both StreamGuard containers. The final acceptance run below then
restarted only the API container so the bounded snapshot could be tested:

- Deployed application source commit: `0735b06e9d301216d0b7fa14f1834da5fb40e1b0`.
  The production branch contains the deployment and documentation updates;
  `main` and the submitted baseline remain unchanged.
- Production images: API `sha256:0806a99136a0393623ab29d1e04a9ea10f520738288b54ad60ffcdfd9414013d`; web `sha256:889ce381fcadef7b0feb2bc813c43faaf5e7d779bd83b3d5e1e3c65bb6442d25`.
- Both containers reported `healthy` after restart. API resource usage was
  approximately 39.5 MiB of 768 MiB and web 4.4 MiB of 256 MiB; CPU was 1.22%
  and 0.00% at measurement time.
- The server had 3.2 GiB available memory, 36 GiB free on the 72 GiB root disk
  (51% used), and 923 MiB free swap at measurement time.
- The secret was verified without reading its contents: regular file,
  `root:10001`, mode `0640`, 32 bytes on the host; the non-root backend read it
  through the read-only mount successfully.
- A bounded read-only Kafka probe succeeded with `SASL_PLAINTEXT` and
  `SCRAM-SHA-512`; the API health endpoint reported all four dedicated groups
  as `connected`.
- No live telemetry was arriving during verification. The API accurately
  reported `dataStatus: demo`, `liveEventCount: 0`, and demo records labelled
  `source: demo`; the snapshot file was absent because no live event had yet
  been captured. The bounded snapshot volume is mounted and ready for genuine
  live records, which will restore as `captured` after restart.
- External checks from outside the VPS returned HTTPS `200`, REST health,
  stats, events, and vehicles responses, `405` for a write attempt to
  `/api/events`, and a streaming SSE response. Desktop and mobile user-agent
  checks both returned the production frontend. SSE and proxy buffering were
  verified through the public Cloudflare path.
- `nginx -t` succeeded; the certificate is the dedicated Let's Encrypt
  certificate at `/etc/letsencrypt/live/streamguard.penipex.com/`, valid through
  2027-02-27, with the existing renewal timer. Internal ports 8093 and 8094
  listen on loopback only.
- Existing Condense/Penipex/infra containers remained up/healthy in the
  post-deployment check. No operating-system, Docker, Nginx package, reboot,
  global Docker restart, prune, or unrelated Compose operation was performed.

Repository audit verified the required documentation files, clean tracked
credential patterns, no tracked private keys or actual environment files, and
no Kafka host/password material in the frontend bundle or Docker build
context. Historical Git commits contain only explicit placeholder password
examples; history was not rewritten, in accordance with the preservation
requirement.

### Final controlled acceptance run

The final acceptance run was completed 2026-11-29 UTC using the existing
Condense deployment `streamguard-live-v101`; Condense was not restarted or
reconfigured.

- One one-shot producer ran inside `streamguard-public-api` as UID 10001,
  read the already-mounted secret without printing it, acknowledged 19 input
  events, and exited. Run tag: `acceptance-20261129190455-e2ab7e139b`; base
  telemetry timestamp: `1795979095` (fresh for this run). No producer was left
  running.
- The public bridge received all 19 raw records and all Condense outputs while
  the backend was live: 11 trusted, 12 review, and 2 historical. All 44 were
  tagged `source: live` before the restart and were written to the bounded
  snapshot.
- Condense behavior observed through the output topics matched the six
  scenarios: GPS jump to review, delayed event to history, exact replay to
  duplicate history, temporary fuel review followed by trusted recovery,
  persistent fuel/temperature/pressure review with confirmation and recovery
  notifications, and three trusted normal observations. The output set had 25
  records and 24 unique `streamguard.eventId` values; the sole repeated ID was
  the intentional exact duplicate replay.
- Snapshot metadata before restart showed 44 records with lane counts raw 19,
  trusted 11, review 12, historical 2, and only `source: live` values.
- Only `streamguard-public-api` was restarted. After restart, health reported
  `status: connected`, `dataStatus: captured`, `snapshotEventCount: 44`, and
  all four dedicated Kafka groups connected. The same run was restored as 44
  `source: captured` records (`capturedFrom: live`), with zero live and zero
  demo records; no restored record was presented as current live telemetry.
- From outside the VPS, the public desktop and mobile frontend requests
  returned HTTP 200. Public REST health, stats, and the tagged event feed
  returned the captured state. The public SSE endpoint returned HTTP 200;
  its long-lived curl check was allowed to time out after the headers, as
  expected for an open stream.
- Final post-test resources: API 40.08 MiB of 768 MiB and web 4.418 MiB of
  256 MiB; host available memory 3.2 GiB, root disk free 36 GiB (51% used),
  and free swap 902 MiB. Both StreamGuard containers were healthy, Nginx
  validation passed, and 28 existing application containers remained up or
  healthy. No unrelated service was restarted or reconfigured.
