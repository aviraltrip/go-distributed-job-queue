# Go Distributed Job Queue

A Go job queue backed by Redis Streams. The API accepts jobs; workers process them asynchronously.

## What it supports

- `POST /jobs` to submit jobs; `GET /jobs/{id}` to check status.
- Redis consumer groups with recovery of abandoned deliveries.
- Exponential retries with jitter and a dead-letter stream.
- Graceful API and worker shutdown.
- Docker Compose with Redis password auth, AOF persistence, and health checks.

Delivery is **at least once**. Handlers must be safe to run more than once. The only built-in handler is `log`; add handlers for your own job types. Handler errors are permanent unless marked retryable.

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