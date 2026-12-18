# Go Distributed Job Queue

A Go job queue backed by Redis Streams. The API accepts jobs; workers process them asynchronously.

## What it supports

- `POST /jobs` to submit jobs; `GET /jobs/{id}` to check status.
- `GET /dlq` to inspect dead-lettered jobs; `POST /dlq/{entry-id}/replay` to replay one.
- Redis consumer groups with recovery of abandoned deliveries.
- Exponential retries with jitter and a dead-letter stream.
- Graceful API and worker shutdown.
- Docker Compose with Redis password auth, AOF persistence, and health checks.

Delivery is **at least once**. Handlers must be safe to run more than once. Handler errors are permanent unless marked retryable.

Built-in handlers are `log`, `http`, and `flaky`. For `http` and `flaky`, the job's `payload` string contains handler-specific JSON. The `http` handler sends a POST with a 10-second timeout. Set `HTTP_ALLOWED_HOSTS` to a comma-separated list of exact hostnames before using it; destinations not on that list are rejected and redirects are not followed. Network errors and 5xx responses are retryable, while 4xx responses are permanent. Its payload is JSON with `url` and `body` fields:

```json
{"url":"https://hooks.example.com/jobs","body":"hello"}
```

The `flaky` handler accepts a duration and a failure probability from 0 to 1:

```json
{"duration":"250ms","failure_probability":0.5}
```

Submit it with the payload encoded as a JSON string:

```powershell
curl.exe -X POST -H "Content-Type: application/json" `
  -d '{"type":"flaky","payload":"{\"duration\":\"250ms\",\"failure_probability\":0.5}"}' `
  http://localhost:8080/jobs
```

`POST /jobs` also accepts an optional `Idempotency-Key` header. The key-to-job mapping and stream enqueue are written by one Redis script and expire after 24 hours. Reusing a key with a different type or payload returns `409 Conflict`. This prevents duplicate enqueueing for that key; it does not change at-least-once delivery or make a handler idempotent.

`GET /dlq` accepts `limit` (default 50, maximum 100) and an optional `cursor` from the previous response's `next_cursor`. Each entry's `id` is its Redis stream entry ID; use it in the replay path. Listing includes the job ID, type, status, attempt count, error, and timestamps, but not the payload. Replay returns `202 Accepted`, reuses the job ID, resets attempts and processing timestamps, and preserves the original creation time. The replay operation moves the entry back to the main stream atomically. These operational endpoints have no built-in authentication; expose the API only on trusted networks.

## Run with Docker Compose

Copy `.env.example` to `.env` and replace the sample value with a strong password. Then run:

```powershell
docker compose up --build -d
```

The API is available at `http://localhost:8080`; ports are bound to localhost. Redis uses a named volume with AOF `everysec` persistence. This is not a backup or high-availability setup.

Submit a job:

```powershell
curl.exe -X POST -H "Content-Type: application/json" `
  -d '{"type":"log","payload":"hello"}' http://localhost:8080/jobs
```

Use the returned ID to check status:

```powershell
curl.exe http://localhost:8080/jobs/<job-id>
```

View logs and stop the services:

```powershell
docker compose logs -f api worker
docker compose down
```

`docker compose down` preserves Redis data. Add `-v` only to delete the data volume.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `REDIS_USERNAME`, `REDIS_PASSWORD` | empty | Redis ACL credentials |
| `REDIS_TLS` | `false` | Enable TLS for Redis connections |
| `HTTP_ALLOWED_HOSTS` | empty | Exact hostnames the `http` handler may POST to |
| `JOB_MAX_RETRIES` | `3` | Retries after the initial attempt |
| `JOB_RETRY_BASE_DELAY` | `1s` | Initial retry delay |
| `JOB_RETRY_MAX_DELAY` | `1m` | Maximum retry delay |
| `API_SHUTDOWN_TIMEOUT` | `10s` | API drain timeout |
| `WORKER_SHUTDOWN_TIMEOUT` | `30s` | Worker job-drain timeout |

Redis is pinged at startup. Job status is retained for seven days. The local Compose Redis service does not use TLS; the Redis client supports TLS for external Redis deployments.

## Test

```powershell
go test ./...
```

---