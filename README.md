# ppstat

ppstat is the standalone, high-throughput telemetry ingest service for PPCDN live streaming. It is deliberately separate from ppcenter:

- ppcenter keeps control-plane concerns (play decision, sessions, billing, permissions)
- ppstat only ingests versioned client events and stores them in its own MySQL 8 database
- pplayer posts small batches asynchronously; the upload never blocks playback

The full event contract lives in [docs/telemetry-spec.md](docs/telemetry-spec.md).

## Design

```text
pplayer --POST /v1/telemetry/events--> ppstat --bounded channel--> batch workers --> MySQL 8
          (viewer token auth)              (no DB on request path)      (dedupe by event ID)
```

- Request path: validate JSON, verify the viewer token, enqueue, return `202 Accepted`
- Credential cache: background lookups read app credentials from ppcenter MySQL (default TTL 5m). A cold cache returns `503 auth_unavailable` with `Retry-After`.
- Idempotency: the unique `event_id` index compares IDs byte for byte. Retrying a batch leaves rows with existing IDs unchanged.
- Backpressure: bounded queue; full queue returns `503` with `Retry-After`
- Retention: raw events are pruned after 30 days by a background job
- No playback/control-plane database writes in the request path

## Quick start

### Local, static dev credential

```bash
cp .env.example .env
# For a quick local run, replace PPCENTER_MYSQL_DSN with:
# PPSTAT_STATIC_APP_ID=keyc0c021b8ef993bcc
# PPSTAT_STATIC_APP_SECRET=your-app-secret
# PPSTAT_MYSQL_DSN=root:change-root-me@tcp(127.0.0.1:3306)/ppstat?parseTime=true&loc=UTC
go run .
```

`PPSTAT_STATIC_APP_ID` / `PPSTAT_STATIC_APP_SECRET` are development-only. Production should use `PPCENTER_MYSQL_DSN` with a read-only account.

### Docker Compose

```bash
cp .env.example .env
docker compose up -d --build
curl http://127.0.0.1:8090/healthz
```

The service creates the current `telemetry_events` schema automatically on a fresh database. For an existing database with the original schema, apply [002_binary_event_ids.sql](migrations/002_binary_event_ids.sql) before deploying this release.

## Configuration

| Env | Default | Purpose |
| --- | --- | --- |
| `PPSTAT_LISTEN` | `:8090` | HTTP listen address |
| `PPSTAT_MYSQL_DSN` | required | ppstat event database |
| `PPCENTER_MYSQL_DSN` | — | read-only ppcenter DB used for viewer-token auth |
| `PPSTAT_STATIC_APP_ID` / `PPSTAT_STATIC_APP_SECRET` | — | local-dev auth fallback |
| `PPSTAT_CREDENTIAL_CACHE_TTL` | `5m` | app credential cache |
| `PPSTAT_QUEUE_SIZE` | `200000` | bounded in-memory queue |
| `PPSTAT_WORKERS` | `4` | concurrent batch writers |
| `PPSTAT_BATCH_SIZE` | `200` | rows per insert |
| `PPSTAT_FLUSH_INTERVAL` | `200ms` | max batch wait |
| `PPSTAT_RETENTION_DAYS` | `30` | raw event retention |
| `PPSTAT_RETENTION_INTERVAL` | `1h` | retention scan interval |
| `PPSTAT_MAX_BODY_BYTES` | `1048576` | request body limit |
| `PPSTAT_CORS_ORIGINS` | `https://pplayer.pp-cdn.org` | comma-separated origins, `*` for dev |
| `PPSTAT_TRUST_PROXY` | `false` | trust `X-Forwarded-For` from a known proxy |

## API

### `POST /v1/telemetry/events`

Auth uses the same short-lived viewer token pplayer already carries (`appId`, `streamName`, `txTime`, `txSecret`). No appSecret is exposed to the browser.

```json
{
  "appId": "keyc0c021b8ef993bcc",
  "streamName": "3drush-fwh",
  "txTime": "6B49D200",
  "txSecret": "v1.default....",
  "sessionId": "viewer-session-uuid",
  "clientId": "anonymous-browser-id",
  "events": [
    {
      "eventId": "evt-uuid",
      "eventType": "first_frame",
      "schemaVersion": 1,
      "occurredAt": "2026-12-03T10:00:00.000Z",
      "path": "edge",
      "properties": { "costTimeMs": 412 }
    }
  ]
}
```

- `1..100` events per request, body <= 1MB
- Success: `202 {"status":"accepted","accepted":N}`
- Queue full: `503 {"status":"queue_full","accepted":N}` with `Retry-After: 1`
- Bad token: `401 invalid_credentials`
- Bad shape: `400 invalid_request`
- Auth lookup pending or unavailable: `503 auth_unavailable` with `Retry-After: 1`

### `GET /healthz` / `GET /readyz` / `GET /metrics`

- `healthz`: liveness
- `readyz`: MySQL ping
- `metrics`: Prometheus text counters (`ppstat_events_*`, queue length/capacity)

## pplayer integration

pplayer already has a non-blocking telemetry queue. Point it at ppstat:

```text
https://pplayer.pp-cdn.org/...?telemetryUrl=https%3A%2F%2Fstat.example.com%2Fv1%2Ftelemetry%2Fevents
```

Or before creating the player:

```js
window.pplayer = window.pplayer || {};
window.pplayer.config = {
  ...(window.pplayer.config || {}),
  telemetryUrl: 'https://stat.example.com/v1/telemetry/events',
};
```

`?telemetry=0` disables uploads. The client flushes after 5 seconds or 20 events and uses bounded `sendBeacon` requests on page unload. Network failures, `429` and `5xx` retry with backoff and reuse the original event IDs and session. A `401` discards the rejected batch and refreshes the token for future events in the active session.

## Operational notes

- Use at least a MySQL 8 primary with InnoDB; point `PPCENTER_MYSQL_DSN` at a read replica.
- The ppcenter auth account only needs `SELECT` on `user_apps`:

  ```sql
  CREATE USER 'ppstat_ro'@'%' IDENTIFIED BY 'change-me';
  GRANT SELECT ON ppcdn.user_apps TO 'ppstat_ro'@'%';
  ```

- For a non-compose deployment, create the ppstat database first; the service creates `telemetry_events` automatically.
- Run multiple ppstat instances behind a load balancer; the queue is per instance.
- A process crash loses events still in the in-memory queue. This is intentional: telemetry is analytics, not billing, and the request path must never block on MySQL.
- Do not use ppstat for billing or exact accounting; use ppcenter's business tables.
- Keep IP/user-agent retention short and document it; never put tokens or secrets in `properties`.

## Tests

```bash
go test ./...
```

The included tests cover viewer-token verification, batch validation/auth, async enqueue/write, and non-object properties rejection.
