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
  Holds jobs in a Redis list. The worker waits for jobs using a blocking pop. Persistence is not configured yet.

- **Worker Service**  
  Runs as an independent process that continuously consumes and processes jobs from the queue.

---

## Target API Contract

The planned API accepts a job and returns once it has been added to the queue. It does not wait for the worker to finish. Some parts of this contract are not implemented yet; see [Current implementation status](#current-implementation-status).

### Submit a job

```http
POST /jobs
Content-Type: application/json
```

```json
{
  "type": "email",
  "payload": "hello world"
}
```

`type` and `payload` are required and must not be empty. `payload` is currently a string; its meaning depends on the handler registered for the job type.

Successful submission returns `202 Accepted`:

```json
{
  "id": "f2c3e9a1-7b4f-4b52-a0c0-2d8b2c9b8c9a",
  "status": "queued"
}
```

Malformed or invalid input returns `400 Bad Request`. A method other than `POST` returns `405 Method Not Allowed`. If the job cannot be queued, the API returns `500 Internal Server Error`.

### Check a job

```http
GET /jobs/{id}
```

The status response includes the job ID, type, status, attempt count, timestamps, and a failure reason when available. An unknown ID returns `404 Not Found`.

### Job states

Jobs move through `queued` and `running`. A retryable failure moves the job to `retry_scheduled`; processing can then begin again. The terminal states are `succeeded` and `failed`.

## Processing and retries

- The worker dispatches jobs to a handler registered for their `type`. An unknown type is a permanent failure; it must not be reported as a successful job.
- Handler errors are classified as retryable or permanent. Retryable errors use exponential backoff with jitter and a configurable retry limit. The current default is three retries after the initial attempt.
- A job that cannot be processed after its retries is marked `failed` and kept in a dead-letter stream for inspection.
- Delivery is at least once. Handlers should be safe to run more than once.
- Job status is retained for seven days by default; deployments can change this period.

## Current implementation status

The API and worker are still the initial MVP: only job submission is implemented, the worker's processor is a stub, and the queue uses Redis lists. The status endpoint, validation, durable delivery, retry policy, and dead-letter behavior above describe the target contract for the next implementation phases.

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
  -d '{"type":"email","payload":"hello world"}' \
  http://localhost:8080/jobs
```

---