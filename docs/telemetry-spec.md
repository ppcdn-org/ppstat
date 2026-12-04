# PPCDN Telemetry Specification v1

Status: draft, implemented by ppstat v1 and pplayer's telemetry queue.

## 1. Goals and boundaries

ppstat is an analytics ingest service, not a billing or control-plane system.

In scope:

- viewer playback quality and lifecycle events
- transport/ABR/audio-only behavior
- error and startup diagnostics
- high-volume, idempotent batch ingestion

Out of scope:

- play decisions, billing, permissions
- exact accounting (use ppcenter's business tables)
- long-term raw event storage (raw events default to 30 days)

## 2. Event model

Every event is immutable and has a stable `eventId`. A retried batch must reuse
the same `eventId`; ppstat uses it as the idempotency key and stores at most one
row per ID.

Fields:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `eventId` | string(64) | yes | UUID or opaque unique ID; client-generated |
| `eventType` | string(64) | yes | lower_snake_case stable name |
| `schemaVersion` | int | no | defaults to 1 |
| `occurredAt` | RFC3339 timestamp | no | client time; missing/implausible is replaced by server receive time |
| `path` | string(16) | no | `edge`, `p2p`, or future transport name |
| `properties` | JSON object | no | event-specific; object only, <=16KB |

Batch-level fields:

| Field | Required | Notes |
| --- | --- | --- |
| `appId` | yes | PPCDN app ID |
| `streamName` | yes | stream name without codec suffix |
| `txTime`, `txSecret` | yes | ppcenter viewer token; no appSecret in the browser |
| `sessionId` | recommended | viewer session ID; fallback is `clientId` or `anonymous` |
| `clientId` | recommended | stable per-browser analytics ID; no PII |

Server-added fields: `receivedAt`, `ip`, `userAgent`, `schemaVersion` default.

## 3. Batch API

`POST /v1/telemetry/events`

Request:

```json
{
  "appId": "app1",
  "streamName": "live1",
  "txTime": "6B49D200",
  "txSecret": "v1.default.hex...",
  "sessionId": "viewer-session-uuid",
  "clientId": "browser-analytics-uuid",
  "events": [
    {
      "eventId": "evt-430fab...",
      "eventType": "first_frame",
      "schemaVersion": 1,
      "occurredAt": "2026-12-03T10:00:00.000Z",
      "path": "edge",
      "properties": {"costTimeMs": 412}
    }
  ]
}
```

Limits:

- 1 to 100 events per request
- request body <= 1MB
- `properties` must be a JSON object, <=16KB
- event IDs and event types are clipped/validated to the column limits

Responses:

| Status | Meaning | Client action |
| --- | --- | --- |
| `202` | all events enqueued | none |
| `400` | malformed request/event | do not retry unchanged |
| `401` | invalid viewer token | do not retry; refresh playback token |
| `429`/`503` | queue/auth temporarily unavailable | retry with backoff |
| `503 queue_full` | bounded queue full | retry full batch later; dedupe via eventId |

The request path never waits for MySQL. A `202` means accepted into the
in-process queue, not durably committed.

## 4. Authentication

ppstat verifies the same `txTime`/`txSecret` pair used by ppcenter's play
session endpoints, signed over `{appId}/{streamName}`. It supports the current
`v1.<keyId>.<hex>` format, the transitional `v1.<hex>` format, and legacy MD5
during migration.

Production uses a read-only ppcenter MySQL connection (`user_apps`) with a
process-local credential cache. App secret rotation is picked up after the
cache TTL (default 5 minutes). On a cache miss, ppstat starts a background
lookup and returns `503 auth_unavailable` with `Retry-After`. The signed
`txTime` is the token expiration, expressed as hexadecimal Unix seconds.
`static_app_id` and `PPSTAT_STATIC_APP_SECRET` are used for local development
and tests.

## 5. Event catalogue v1

### `session_start`

Emitted once when playback starts and the viewer session opens.

```json
{"path":"edge","costTimeMs":0,"qualityLevel":"720p"}
```

### `first_frame`

Emitted once when the first decoded video frame is presented.

```json
{"path":"edge","costTimeMs":412}
```

### `session_stop`

Emitted on teardown/page unload.

```json
{"endReason":"client_stopped","lagCount":2,"lagDurationMs":1830}
```

### `abr_switch`

Emitted whenever ABR changes layer (including audio-only and recovery).

```json
{
  "from": 1, "to": 2, "decision": "downgrade", "reason": "congestion",
  "rttMs": 380, "lossPct": 0.4, "fps": 29.9, "sourceFps": 30,
  "incomingKbps": 0
}
```

### `rebuffer`

Emitted when a stall ends. `count` is the session's running stall count.
`durationMs` is the duration of the completed stall.

```json
{"count":1,"durationMs":820,"path":"edge"}
```

### `audio_only`

Emitted when the player enters audio-only mode.

```json
{"reason":"auto_bandwidth","from":2}
```

### `ice_transport`

Emitted when the selected ICE pair is observed.

```json
{"protocol":"udp","rttMs":371,"incomingBps":0,"path":"edge"}
```

Properties may grow additively. Consumers must ignore unknown keys. Do not
rename/reuse an existing event type for a different meaning; introduce a new
type instead.

## 6. Versioning

- `schemaVersion` starts at 1.
- Additive property fields do not require a new version.
- Removing/renaming/retyping a property requires a new version.
- Unknown event types and properties must be accepted by ppstat and ignored by
  analytics jobs until understood.
- Dashboards should pin to `schemaVersion` when a property meaning changes.

## 7. Storage and retention

`telemetry_events` is an independent table:

- unique `(event_id)` with byte-for-byte comparison for idempotency
- indexes on `(app_id, occurred_at)`, `(event_type, occurred_at)`, `occurred_at`, `session_id`
- `properties` stored as MySQL `JSON`
- raw events pruned after `retention_days` (default 30)
- aggregates/materialized views are a later phase; do not make the ingest path
  do analytical aggregation

## 8. Delivery semantics and failure handling

- At-least-once at the HTTP boundary, effectively once in the table via
  `event_id`.
- In-memory queue is bounded; a full queue yields `503` and the client retries.
- Workers retry a failed batch up to 3 times; after that the batch is dropped
  and counted in `ppstat_events_dropped_total`.
- A process crash loses queued-but-not-inserted events. This is acceptable for
  analytics; never rely on telemetry for billing or audit.
- The service must stay non-blocking for playback: no synchronous DB call in
  the request path, no unbounded queues.

## 9. Privacy

- Never put tokens, appSecret, full URLs with query secrets, or user identity in
  `properties`.
- IP and user-agent are stored for abuse/debugging; give them the same short
  retention as raw events.
- `clientId` is an analytics ID, not a user ID.

## 10. Minimum QoE event set for dashboards

For a useful v1 dashboard, ingest at least:

- session_start / first_frame / session_stop
- rebuffer
- abr_switch
- audio_only
- ice_transport

Suggested derived metrics: startup P50/P95, rebuffer rate, average session
duration, ABR switch rate, audio-only rate, TCP-vs-UDP share, P2P share, and
error/stop-reason breakdown.

The [hourly QoE report](../reports/qoe_hourly.sql) reads v1 events by app and
UTC time window and groups playback measurements by hour, stream, and path.
