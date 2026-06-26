# FILE: README.md
# Production-Grade Distributed Job Queue System

A highly resilient, containerized, and instrumented distributed job queue system designed for high throughput and fault-tolerant background processing. Built with **Node.js (ESM)**, **BullMQ**, **Redis**, and **Express**.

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

---

## 📡 REST API Reference & CURL Examples

### 1. Submit a Job (`POST /jobs`)
Submit a validated job payload. Supported types: `email`, `report`, `dataExport`. Inject unique `traceId` correlation headers:
```bash
curl -X POST http://localhost:3000/jobs \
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
Full diagnostic summary of redis connectivity/latency, queue status, active worker concurrency, and circuit breaker status:
```bash
curl http://localhost:3000/health
```

---

## 🧠 Engineering Decisions

- **Jittered Exponential Backoff Over Linear Retries**: Linear retries exacerbate downstream resource exhaustion (the "thundering herd" problem). I implemented an exponential backoff retry scheme (`attempts: 5, delay: 2000ms`) to spread worker retry intervals dynamically, allowing downstream databases or third-party APIs time to recover from failures.
- **Worker Circuit Breaker Pattern**: When downstream components fail repeatedly, worker execution should halt to preserve network I/O and processing slots. Using `opossum`, processing operations fail-fast once the error rate exceeds 50% across 10 jobs. In the open circuit state, jobs are captured and gracefully re-queued in Redis with a 60s delay, maintaining "at-least-once" delivery guarantees without overloading resources.
- **Separate DLQ Queue vs BullMQ's Built-In Failed State**: Standard BullMQ keeps failed jobs in the main queue's `failed` set, which quickly becomes cluttered and memory-heavy. I created a dedicated, lightweight `deadLetterQueue` to isolate permanently exhausted jobs. This provides a separate data store for auditable job failures and allows replaying operations via the `/replay` endpoint without corrupting main queue state.
- **Worker Concurrency Auto-Scaler**: Worker performance demands vary with load spikes. Rather than manual container scaling, I implemented an automated loop in the worker process itself. Every 10 seconds, the worker checks the waiting job count. If load exceeds 50, concurrency increases (up to 20 threads) to process the backlog. When load falls below 10, concurrency scales down to 5 to optimize memory footprint.
- **prom-client over Custom HTTP Parsing**: Standardizing on Prometheus format (`prom-client` registry) simplifies integration with production monitoring stacks. By utilizing a shared Redis hash structure (`metrics:worker:<workerId>`), the REST API aggregates telemetry across all active workers, enabling a single scraped `/metrics` port that represents the entire cluster state.
