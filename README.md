# FILE: README.md
# Distributed Job Queue System

A containerized job-queue demo with a REST API, BullMQ worker, Redis-compatible datastore, and live dashboard. It demonstrates retries, priority queues, circuit breaking, a dead-letter queue, rate limiting, and queue telemetry.

## 🏗️ System Architecture

```text
                                +---------------------------+
                                |  Prometheus Metrics Scrape|
                                +-------------+-------------+
                                              | (Every 15s)
                                              v
+------------+   POST /jobs     +-------------+-------------+   Read/Write   +-----------+
|   Client   +----------------->|    Express REST API       +--------------->|   Redis   |
+------------+                  +-------------+-------------+                +-----+-----+
                                              |                                    ^
                                              | (Enqueue Task)                     | (Pull Job
                                              v                                    |  & State)
+------------+                  +-------------+-------------+                      v
| Prometheus |<-----------------+   BullMQ Queue            |                +-----+-----+
+------------+                  +---------------------------+                |  Worker 1 | (Concurrency: 5-20)
                                                                             +-----+-----+
                                                                                   | (Circuit Breaker)
                                                                                   v
                                                                             +-----+-----+
                                                                             | Job Proc  |
                                                                             +-----+-----+
                                                                                   | (If retries exhaust)
                                                                                   v
                                                                             +-----+-----+
                                                                             |    DLQ    | (Archive State)
                                                                             +-----------+
```

---

## 🛠️ Technology Stack
- **Runtime Environment**: Node.js v20 (ESM)
- **Primary Queue Orchestrator**: BullMQ
- **State & Telemetry Store**: Redis v7
- **HTTP Engine**: Express with `express-async-errors`
- **Schema Validation Engine**: Zod
- **Structured Logging Framework**: Pino
- **Monitoring & Dashboard**: Bull Board (UI Adapter)
- **Telemetry Ingestion**: prom-client & Prometheus
- **Fault-Tolerance Layer**: Opossum (Circuit Breaker)

---

## ⚙️ Environment Configuration

| Variable | Default | Description |
| :--- | :--- | :--- |
| `NODE_ENV` | `production` | Execution environment mode (`development` \| `production` \| `test`). |
| `PORT` | `3000` | Port the Express API server listens on inside the container. |
| `REDIS_HOST` | `redis` | Redis server hostname. Set to `localhost` for host execution and `redis` for Docker Compose. |
| `REDIS_PORT` | `6379` | Port connection to the Redis service. |
| `REDIS_URL` | unset | Preferred connection string for managed Redis-compatible services. Supports `redis://` and `rediss://`; takes precedence over host/port. |
| `REDIS_PASSWORD` | unset | Optional password when using host/port configuration. |
| `REDIS_TLS` | `false` | Set to `true` to use TLS with host/port configuration. |
| `ADMIN_API_KEY` | unset | Required in production. Protects job APIs and Bull Board. |
| `ENABLE_FAILURE_SIMULATION` | `false` | Enables deterministic and random failures for local demos only. |
| `LOG_LEVEL` | `info` | Minimum log logging level threshold (`fatal` \| `error` \| `warn` \| `info` \| `debug` \| `trace`). |

---

## 🚀 Quick Start Guide

```bash
# 1. Clone this project and navigate into it
git clone <repository_url> && cd distributed-job-queue

# 2. Copy the environment variables template
cp .env.example .env

# 3. Spin up the entire infrastructure via Docker Compose
docker compose up --build
```
*Once running, the API is accessible at `http://localhost:3000`, the Prometheus server is on `http://localhost:9090`, and the Bull Board dashboard is hosted at `http://localhost:3000/admin/queues`.*

### Local access key

Set `ADMIN_API_KEY` in `.env` before starting the stack. The dashboard prompts for this key once per browser tab. Job APIs and Bull Board require it; `/health` and aggregate Prometheus metrics remain available for service checks and scraping. Use a unique random value for each deployed environment.

## ☁️ Deploy on Render

This repository includes a `render.yaml` Blueprint for the API web service, background worker, and Render Key Value datastore. In Render, create a new Blueprint from this repository and deploy the three services in the same region. The Blueprint wires `REDIS_URL` to the datastore's internal connection string, generates `ADMIN_API_KEY`, enables the `noeviction` queue policy, and configures journal plus snapshot persistence.

After deployment:

1. Open the API web service's Environment page and copy `ADMIN_API_KEY`.
2. Open the API's `onrender.com` URL and enter the key in the dashboard prompt.
3. Use that key as a Bearer token for `/jobs` requests. Keep it private.

The Blueprint uses paid service plans, and the 256 MB Key Value plan is required for persistent queue storage. Render documents that free Key Value instances do not persist data and recommends `noeviction` for queues. See [Render Key Value](https://render.com/docs/key-value), [Blueprint YAML](https://render.com/docs/blueprint-spec), and [Docker services](https://render.com/docs/docker).

The current worker processor is a demo simulator: it validates progress flow and returns a simulated result; it does not send email, generate reports, or create exports. Replace `worker/src/processors/jobProcessor.js` with the real integrations before accepting business-critical jobs. Random and deterministic failure injection is disabled unless `ENABLE_FAILURE_SIMULATION=true`.

---

## 📡 REST API Reference & CURL Examples

In production, send `Authorization: Bearer $ADMIN_API_KEY` with every `/jobs` request. `POST /jobs` also accepts an optional `Idempotency-Key` header so client retries do not enqueue a duplicate while the original job remains retained.

### 1. Submit a Job (`POST /jobs`)
Submit a validated job payload. Supported types: `email`, `report`, `dataExport`. Inject unique `traceId` correlation headers:
```bash
curl -X POST http://localhost:3000/jobs \
  -H "Authorization: Bearer $ADMIN_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "type": "email",
    "userId": "user_123",
    "payload": {
      "to": "dev@example.com",
      "subject": "System Upgrade Notification",
      "templateId": "tpl_v4_release"
    },
    "priority": "HIGH"
  }'
```

### 2. Dynamically Re-prioritize a Job (`PATCH /jobs/:id/priority`)
Modify priority for pending (`waiting`) jobs. Accepted priority inputs: `HIGH`, `NORMAL`, `LOW`:
```bash
curl -X PATCH http://localhost:3000/jobs/<JOB_ID>/priority \
  -H "Content-Type: application/json" \
  -d '{
    "priority": "LOW"
  }'
```

### 3. Get Job Details & Progress (`GET /jobs/:id`)
Fetch state, progress updates, failure diagnostics, and return payloads:
```bash
curl http://localhost:3000/jobs/<JOB_ID>
```

### 4. Query & Filter Queue Jobs (`GET /jobs`)
Fetch paginated lists of jobs by their state (`waiting`, `active`, `completed`, `failed`, `delayed`):
```bash
curl "http://localhost:3000/jobs?state=active&limit=10&page=1"
```

### 5. Fetch Scrape-Ready Prometheus Metrics (`GET /metrics`)
Aggregated real-time metrics showing worker health, concurrency levels, execution duration, and queue counts:
```bash
curl http://localhost:3000/metrics
```

### 6. List Dead-Letter Queue Archives (`GET /jobs/dead`)
Inspect dead-letter jobs that have exhausted all processing attempts:
```bash
curl http://localhost:3000/jobs/dead
```

### 7. Replay a Dead-Letter Job (`POST /jobs/dead/:id/replay`)
Re-add a dead-letter job to the main processing queue with `HIGH` priority and clean execution attempts:
```bash
curl -X POST http://localhost:3000/jobs/dead/<JOB_ID>/replay
```

### 8. System Status & Health Check (`GET /health`)
Public health checks return service and Redis connectivity. Authenticated dashboard requests also include queue status, worker concurrency, and circuit breaker details:
```bash
curl http://localhost:3000/health
```

---

## 🧠 Engineering Decisions

- **Jittered Exponential Backoff**: Jobs get up to five attempts with a 2-second exponential seed and 50% jitter, reducing synchronized retries when a dependency fails.
- **Worker Circuit Breaker Pattern**: `opossum` opens after at least five requests when the failure threshold is exceeded. An open circuit moves the current job atomically to a 60-second delay rather than completing a duplicate copy.
- **Separate DLQ Queue vs BullMQ's Built-In Failed State**: Standard BullMQ keeps failed jobs in the main queue's `failed` set, which quickly becomes cluttered and memory-heavy. I created a dedicated, lightweight `deadLetterQueue` to isolate permanently exhausted jobs. This provides a separate data store for auditable job failures and allows replaying operations via the `/replay` endpoint without corrupting main queue state.
- **Worker Concurrency Auto-Scaler**: Worker performance demands vary with load spikes. Rather than manual container scaling, I implemented an automated loop in the worker process itself. Every 10 seconds, the worker checks the waiting job count. If load exceeds 50, concurrency increases (up to 20 threads) to process the backlog. When load falls below 10, concurrency scales down to 5 to optimize memory footprint.
- **prom-client over Custom HTTP Parsing**: A shared Redis hash holds worker counters and active state. The API exposes queue and worker metrics at `/metrics` for scraping.

The worker processor is intentionally simulated: it does not send email, build reports, or create data exports. Add real business handlers and integration credentials before using the queue for customer work.
