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
payloads.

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

This section is completed after deployment with the final branch commit, image
digests, container health, resource usage, certificate expiry, public HTTPS
checks, SSE checks, Kafka health, and before/after health of unrelated services.
