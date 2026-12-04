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

Create `bin/.env` from the template if it does not exist. Set
`PPSTAT_MYSQL_PASSWORD` and `PPSTAT_STATIC_APP_SECRET` there. Set
`mysql_dsn` and `static_app_id` in [config.local.yml](bin/conf/config.local.yml).

```bash
mkdir -p bin
test -e bin/.env || cp .env.example bin/.env
# Set the database credentials and static app settings before running.
go run .
```

Use the static app credential for development. For production, set
`ppcenter_mysql_dsn` in YAML and `PPCENTER_MYSQL_PASSWORD` in the environment
for a read-only ppcenter account.

### Docker Compose

Set `APP_ENV=compose`, `PPSTAT_MYSQL_PASSWORD`, `MYSQL_ROOT_PASSWORD`, and
`PPSTAT_STATIC_APP_SECRET` in `bin/.env`. The Compose profile uses
`static_app_id: ppstat-dev`.

```bash
docker compose --env-file bin/.env up -d --build
curl http://127.0.0.1:8090/healthz
```

The service creates the current `telemetry_events` schema automatically on a fresh database. For an existing database with the original schema, apply [002_binary_event_ids.sql](migrations/002_binary_event_ids.sql) before deploying this release.

## Configuration

The repository keeps profiles at `bin/conf/config.{APP_ENV}.yml`. Start
from the repository root with `go run .`, or place the compiled executable in
`bin/` beside `conf/` and `.env`. `APP_ENV` defaults to `local`.
For environment variables, the process environment takes precedence over
`bin/.env`, which takes precedence over a root `.env` file.

Write passwordless DSNs in YAML using the format
`user@tcp(host:port)/database?parseTime=true`. Set the database passwords
in `PPSTAT_MYSQL_PASSWORD` and `PPCENTER_MYSQL_PASSWORD`. Existing deployments
may supply complete `PPSTAT_MYSQL_DSN` and `PPCENTER_MYSQL_DSN` values through
the process environment or dotenv as overrides during migration.

| YAML key | Default | Purpose |
| --- | --- | --- |
| `listen` | `:8090` | HTTP listen address |
| `mysql_dsn` | required | ppstat event database |
| `ppcenter_mysql_dsn` | — | read-only ppcenter DB for viewer-token auth |
| `static_app_id` | — | local development app ID |
| `credential_cache_ttl` | `5m` | app credential cache |
| `queue_size` | `200000` | bounded in-memory queue |
| `workers` | `4` | concurrent batch writers |
| `batch_size` | `200` | rows per insert |
| `flush_interval` | `200ms` | max batch wait |
| `retention_days` | `30` | raw event retention |
| `retention_interval` | `1h` | retention scan interval |
| `max_body_bytes` | `1048576` | request body limit |
| `cors_origins` | `["https://pplayer.pp-cdn.org"]` | allowed origins, `["*"]` for dev |
| `trust_proxy` | `false` | trust `X-Forwarded-For` from a known proxy |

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

### Hourly playback quality

[qoe_hourly.sql](reports/qoe_hourly.sql) reads schema v1 events for one app and
groups them by UTC hour, stream and path. Use a MySQL account with `SELECT`
access to `telemetry_events`. Run the report on a read replica if available.

```sql
SET @qoe_app_id = 'app1';
SET @qoe_from_utc = '2026-12-03 10:00:00';
SET @qoe_to_utc = '2026-12-03 13:00:00';
SOURCE reports/qoe_hourly.sql
```

The time range includes the start and excludes the end. Schedule closed UTC
hours and rerun recent hours to account for delayed uploads. Buckets use
`occurred_at`, and a playback session may contribute to more than one bucket
or path. Counters describe events and ICE observations. For a TCP share, divide
TCP observations by TCP plus UDP observations when that denominator is positive.
Startup P50/P95 use nearest-rank percentiles over nonnegative JSON numbers;
`startup_samples` counts eligible samples. A rebuffer event with missing or
invalid duration still increments the event count. Its duration is excluded
from the total. The report emits `NULL` when a bucket has rebuffer events but
none supplies a valid duration.

### Service operation

- Use at least a MySQL 8 primary with InnoDB and point `ppcenter_mysql_dsn` at a read replica.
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
