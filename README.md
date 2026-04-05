# Pulse Notification Service

Async notification service built with Go. Accepts notifications over HTTP, queues them through Redis Streams with priority ordering and delivers via configurable webhooks. Handles retries, rate limiting, batching and idempotency out of the box.

## Architecture

The architecture follows an asynchronous fire and forget pattern. The API’s main job is validation and persistence, once a notification hits the database, we return 202 Accepted to keep latency low.

As long as notifications get persisted in the database, then pushed to Redis Streams based on channel (`email`/`sms`/`push`) and priority (`high`/`normal`/`low`). Workers consume from these streams in strict priority order -- high first, then normal, then low -- so urgent messages don't get stuck behind bulk sends.

Each channel is rate-limited to 100 msg/sec via a Redis sliding window script. Failed deliveries get retried with exponential backoff (capped at 5min). After exhausting retries, messages land in a dead-letter stream.

Notification lifecycle: `pending` -> `queued` -> `sending` -> `sent` (or `failed` after max retries). Pending notifications can be cancelled via the API.

## Getting Started

You'll need Docker and Docker Compose.

```bash
git clone https://github.com/onrylmz/pulse-notification-service.git
cd pulse-notification-service

# grab a test URL from https://webhook.site
WEBHOOK_BASE_URL=https://webhook.site/<your-uuid> docker-compose up --build
```

This brings up the app on `:8080`, Postgres on `:5432` and Redis on `:6379`. Migrations run automatically.

Verify it's running:

```bash
curl localhost:8080/healthz
# {"status":"ok","postgres":"healthy","redis":"healthy"}
```

For local dev without Docker (you still need Postgres and Redis running):

```bash
docker-compose up postgres redis -d
cp .env.example .env   # edit WEBHOOK_BASE_URL
export $(grep -v '^#' .env | xargs)
make run
```

## API

Swagger UI at `http://localhost:8080/docs/index.html` if you prefer that.

### Send a notification

```bash
curl -X POST localhost:8080/api/v1/notifications \
  -H 'Content-Type: application/json' \
  -d '{
    "recipient": "+905551234567",
    "channel": "sms",
    "content": "Your code is 123456",
    "priority": "high"
  }'
```

Returns `202` with the notification object. Channels: `email`, `sms`, `push`. Priorities: `high`, `normal`, `low`. Content limits are enforced per channel (SMS: 160 chars, push: 4KB, email: 100KB).

Optional fields: `subject` (for emails), `idempotency_key` (prevents duplicate sends), `max_retries` (overrides default of 3).

### Batch send

Same endpoint, just pass an array. Up to 1000 per request. All items share a `batch_id`.

```bash
curl -X POST localhost:8080/api/v1/notifications \
  -H 'Content-Type: application/json' \
  -d '[
    {"recipient": "alice@example.com", "channel": "email", "content": "Welcome!", "subject": "Hi", "priority": "normal"},
    {"recipient": "+905559876543", "channel": "sms", "content": "Your order shipped", "priority": "low"}
  ]'
# {"batch_id": "...", "notification_ids": ["...", "..."], "count": 2}
```

### Check status

```bash
# single notification
curl localhost:8080/api/v1/notifications/<id>

# all notifications in a batch
curl localhost:8080/api/v1/notifications/batch/<batch_id>
```

### Cancel

Only works if the notification is still `pending`:

```bash
curl -X DELETE localhost:8080/api/v1/notifications/<id>
# {"status": "cancelled"}
```

Returns `409` if it's already been picked up by a worker.

### List with filters

```bash
# filter by status and channel, paginated
curl "localhost:8080/api/v1/notifications?status=sent&channel=sms&page=1&per_page=10"

# filter by date range (RFC3339)
curl "localhost:8080/api/v1/notifications?from=2026-04-01T00:00:00Z&to=2026-04-04T23:59:59Z"
```

### Metrics

```bash
curl localhost:8080/api/v1/metrics
```

Returns per-channel counters (sent/failed), queue depth by priority and p50/p95/p99 latency.

## Configuration

All via environment variables (see `.env.example`):

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | -- | Postgres connection string (required) |
| `REDIS_URL` | -- | Redis connection string (required) |
| `WEBHOOK_BASE_URL` | -- | Where to POST notifications (required) |
| `PORT` | `8080` | HTTP server port |
| `WORKER_COUNT` | `2` | Workers per channel |
| `MAX_RETRIES` | `3` | Delivery retry limit |
| `RATE_LIMIT_PER_SEC` | `100` | Per-channel rate limit |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |

## Development

```bash
make build          # build binary to bin/pulse
make test           # tests with -race
make lint           # go vet + gofmt check
make swagger        # regenerate swagger docs
make docker-up      # docker-compose up --build
make docker-down    # tear down + remove volumes
```
