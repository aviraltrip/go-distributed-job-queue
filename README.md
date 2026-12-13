# Distributed Job Queue (Go + Redis)

A lightweight distributed job queue built in Go that demonstrates asynchronous task processing using a queue-based architecture.  

The system decouples job submission from execution and supports horizontal scaling through independent worker processes.

---

## Overview

The Distributed Job Queue allows clients to submit jobs via an HTTP API.  
Submitted jobs are pushed into a Redis-backed queue and processed asynchronously by one or more worker services.

The architecture mirrors patterns commonly used in production systems for background processing, task scheduling, and event-driven workloads.

---

## Architecture

```
Client
  |
  v
Job API (Go)
  |
  v
Redis Queue
  |
  v
Worker Service(s)
```

### Core Components

- **Job API**  
  Accepts incoming job requests over HTTP and enqueues them into Redis.

- **Redis**  
  Stores jobs in a Redis Stream. Workers use a consumer group so unacknowledged jobs can be recovered after a worker stops.

- **Worker Service**  
  Runs as an independent process that continuously consumes and processes jobs from the queue.

---

## API Contract

The API accepts a job and returns once it has been added to the queue. It does not wait for the worker to finish.

### Submit a job

```http
POST /jobs
Content-Type: application/json
```

```json
{
  "type": "log",
  "payload": "hello world"
}
```

`type` and `payload` are required and must not be blank. `payload` is currently a string; its meaning depends on the handler registered for the job type. The worker includes a `log` handler that writes the payload to its log. Requests must use `Content-Type: application/json`, contain one JSON object with no unknown fields, and stay under 1 MiB.

Successful submission returns `202 Accepted`:

```json
{
  "id": "f2c3e9a1-7b4f-4b52-a0c0-2d8b2c9b8c9a",
  "status": "queued"
}
```

Malformed or invalid input returns `400 Bad Request`; a body over 1 MiB returns `413 Request Entity Too Large`; other content types return `415 Unsupported Media Type`. A method other than `POST` returns `405 Method Not Allowed`. If the job cannot be queued, the API returns `500 Internal Server Error`.

### Check a job

```http
GET /jobs/{id}
```

The status response includes the job ID, type, status, attempt count, timestamps, and a failure reason when available. A retry-scheduled job also includes `next_attempt_at`. A queued job that has not run reports zero attempts; a currently running job includes its current attempt. Status is kept for seven days, after which the ID returns `404 Not Found`.

### Job states

Jobs move through `queued` and `running`. A retryable failure moves the job to `retry_scheduled`; processing can then begin again. The terminal states are `succeeded` and `failed`.

## Processing and retries

- The worker dispatches jobs to a handler registered for their `type`. The built-in `log` handler logs the payload; an unknown type is a permanent failure.
- Handler errors are permanent by default. Handlers must return `retryableError(err)` for temporary failures; other errors go to the dead-letter stream. Retryable errors use exponential backoff with jitter and a configurable retry limit.
- The default is three retries after the initial attempt, with a one-second base delay and a one-minute maximum delay. Set `JOB_MAX_RETRIES`, `JOB_RETRY_BASE_DELAY`, or `JOB_RETRY_MAX_DELAY` to change these values.
- The next attempt time is stored in Redis. A job that cannot be processed after its retries is marked `failed` and copied to the `jobs:dead` stream for inspection.
- Delivery is at least once. Handlers should be safe to run more than once.
- A pending delivery can be reclaimed after it has been idle for one minute. Long-running handlers may be delivered again and should be safe to retry.
- Job status is retained for seven days. The retention period is not configurable yet.

## Redis connection and shutdown

The API and worker use the same Redis connection settings. Redis is pinged during startup, so a process exits with an error if Redis is unavailable or the connection settings are invalid.

| Environment variable | Default | Description |
| --- | --- | --- |
| `REDIS_ADDR` | `localhost:6379` | Redis host and port |
| `REDIS_USERNAME` | empty | Redis ACL username |
| `REDIS_PASSWORD` | empty | Redis password |
| `REDIS_TLS` | `false` | Set to `true` to enable TLS (minimum TLS 1.2) |
| `REDIS_TLS_SERVER_NAME` | empty | Optional TLS server name; requires `REDIS_TLS=true` |
| `REDIS_DIAL_TIMEOUT` | `5s` | Redis connection timeout |
| `REDIS_READ_TIMEOUT` | `3s` | Redis read timeout |
| `REDIS_WRITE_TIMEOUT` | `3s` | Redis write timeout |
| `API_SHUTDOWN_TIMEOUT` | `10s` | Maximum time the API waits for active requests to finish |
| `WORKER_SHUTDOWN_TIMEOUT` | `30s` | Maximum time the worker waits for its active job |

On interrupt or termination, the API stops accepting new connections and drains active requests before closing Redis. The worker stops taking new jobs and lets its current job finish before closing Redis. If that job exceeds the shutdown timeout, the worker exits and the unacknowledged delivery can be recovered by another worker.

## Current implementation status

The API supports job submission and status lookup. The worker includes a sample `log` handler; applications can register their own job handlers. The queue stores job status in Redis, acknowledges jobs after completion, recovers pending deliveries, schedules retries, and stores permanent failures in the dead-letter stream. Existing list-based jobs are migrated when the new queue first starts; stop the old API and workers before upgrading so they do not add jobs during migration.

The current Compose setup does not enable Redis persistence. Streams protect jobs from worker crashes, but Redis persistence must also be configured to protect them from Redis restarts.

---

## Project Structure

```
.
├── cmd/
│   ├── api/
│   │   └── main.go        # Job submission API
│   └── worker/
│       └── main.go        # Worker process
├── pkg/
│   ├── model/
│   │   └── job.go         # Job definition
│   └── queue/
│       └── redis.go       # Redis queue implementation
├── docker-compose.yml     # Redis setup
├── go.mod
├── go.sum
└── README.md
```

---

## Running Locally

### 1. Start Redis
```bash
docker compose up -d
```

### 2. Start the Job API
```bash
go run ./cmd/api
```

### 3. Start the Worker
```bash
go run ./cmd/worker
```

### 4. Submit a Job
```bash
curl -X POST \
  -H "Content-Type: application/json" \
  -d '{"type":"log","payload":"hello world"}' \
  http://localhost:8080/jobs
```

Use the returned job ID to check progress:

```bash
curl http://localhost:8080/jobs/<job-id>
```

---