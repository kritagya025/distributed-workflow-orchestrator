# Distributed Workflow Orchestrator

A PostgreSQL + Redis backed distributed DAG workflow orchestrator built with Java 21, Spring Boot 3.4, Spring Web MVC, Spring Data JPA, Flyway, and Spring Data Redis.

## Milestones & Architecture

- **Milestone 1 — Control Plane V1 (Complete):**
  - Flyway-managed PostgreSQL schema ([V1__init_orchestrator_schema.sql](src/main/resources/db/migration/V1__init_orchestrator_schema.sql)) verified with `ddl-auto: validate`.
  - In-memory DAG validation (Kahn's algorithm cycle check, self-dependency, duplicate `taskKey`, and missing-parent checks) prior to persistence.
  - Transactional ingestion of `workflow_runs`, `task_executions`, and `task_dependencies` with deterministic `idempotency_key` (`<workflowRunId>:<taskKey>`) and post-commit `LPUSH` to Redis.
- **Milestone 3 — Worker Plane + Crash Recovery (Complete):**
  - Flyway `V2__add_task_error_message.sql` adds `error_message` on `task_executions`.
  - **Redis `BRPOP` FIFO Consumption:** Producers `LPUSH` task UUIDs to `orchestrator:tasks:ready`; bounded Java 21 virtual-thread workers block on `BRPOP` (`rightPop` with timeout in `RedisQueueService`).
  - **Atomic Postgres Task Claim:** `TaskClaimService` claims tasks with `UPDATE task_executions SET status = 'RUNNING', ... WHERE id = :taskId AND status = 'READY'`, incrementing `attempt_count` and setting `lease_expires_at`.
  - **`(worker_id + attempt_count)` Fencing:** Lease heartbeat renewal, completion, and failure updates all require `WHERE id = :taskId AND status = 'RUNNING' AND worker_id = :workerId AND attempt_count = :attemptCount`, blocking stale workers after crash recovery.
  - **`O(1)` CTE Child Unlocking + `afterCommit()` Redis Push:** On completion, `TaskCompletionService` atomically decrements `unmet_dependencies - 1` on direct children via `UPDATE ... FROM task_dependencies ... RETURNING` and promotes children reaching `0` from `PENDING` to `READY` exactly once, pushing unlocked UUIDs to Redis only after the transaction commits.
  - **Periodic Lease Heartbeat Renewal:** `TaskLeaseHeartbeat` renews `lease_expires_at` every `orchestrator.worker.heartbeat-interval-seconds` while `TaskHandler.execute(...)` runs and stops immediately in `finally` (or if the lease is lost).
  - **`FOR UPDATE SKIP LOCKED` Lease Expiration Sweeper:** `LeaseSweeperService` queries expired `RUNNING` tasks via the V1 partial index `idx_task_executions_expired_leases` (`WHERE status = 'RUNNING'`), requeues tasks with retries remaining (`attempt_count <= max_retries`) to `READY` + Redis `afterCommit()`, and fails exhausted tasks along with their parent `workflow_runs` row.

## Prerequisites

- Java 21
- Docker & Docker Compose

## Local Infrastructure & Startup

1. Copy `.env.example` to `.env` if you need a non-default PostgreSQL host port (for example `DB_PORT=5433` when a local Postgres instance already binds `5432`):

```bash
cp .env.example .env
```

2. Start PostgreSQL 16 and Redis 7:

```bash
docker compose up -d --wait
```

3. Run the monolithic Control Plane + Worker process (Flyway applies `V1` and `V2` on startup):

```bash
./mvnw spring-boot:run
```

On Windows PowerShell (set `DB_PORT` if overriding `5432`):

```powershell
.\mvnw.cmd spring-boot:run
```

## Run the Multi-Process Crash Recovery Demo

Package the fat JAR once:

```bash
./mvnw -DskipTests package
```

Start three isolated JVM processes (export `DB_PORT=5433` first if your `.env` overrides Postgres port `5432`):

1. **API + Lease Sweeper (`api-sweeper`, port `8080`):**

```bash
java -jar target/workflow-orchestrator-0.1.0-SNAPSHOT.jar \
  --server.port=8080 \
  --orchestrator.worker.enabled=false \
  --orchestrator.sweeper.enabled=true \
  --orchestrator.sweeper.interval-ms=2000
```

2. **Worker 1 (`worker-1`, port `8081`):**

```bash
java -jar target/workflow-orchestrator-0.1.0-SNAPSHOT.jar \
  --server.port=8081 \
  --orchestrator.worker.enabled=true \
  --orchestrator.worker.id=worker-1 \
  --orchestrator.worker.concurrency=1 \
  --orchestrator.worker.lease-duration-seconds=8 \
  --orchestrator.worker.heartbeat-interval-seconds=2 \
  --orchestrator.sweeper.enabled=false
```

3. **Worker 2 (`worker-2`, port `8082`):**

```bash
java -jar target/workflow-orchestrator-0.1.0-SNAPSHOT.jar \
  --server.port=8082 \
  --orchestrator.worker.enabled=true \
  --orchestrator.worker.id=worker-2 \
  --orchestrator.worker.concurrency=1 \
  --orchestrator.worker.lease-duration-seconds=8 \
  --orchestrator.worker.heartbeat-interval-seconds=2 \
  --orchestrator.sweeper.enabled=false
```

Submit a diamond payment workflow (use `sleepMs: 6000` on `charge-card`, then hard-kill `worker-1` with `kill -9` / `Stop-Process -Force` mid-execution to watch `api-sweeper` reclaim the expired lease and `worker-2` finish the DAG):

```bash
curl -i -X POST http://localhost:8080/api/v1/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "workflowName": "checkout-diamond-saga",
    "inputPayload": {
      "orderId": "ord-9001",
      "currency": "USD"
    },
    "tasks": [
      {
        "taskKey": "charge-card",
        "taskType": "PAYMENT",
        "inputPayload": { "sleepMs": 6000 },
        "maxRetries": 3,
        "dependsOn": []
      },
      {
        "taskKey": "reserve-inventory",
        "taskType": "INVENTORY",
        "inputPayload": { "sleepMs": 1000 },
        "maxRetries": 3,
        "dependsOn": ["charge-card"]
      },
      {
        "taskKey": "create-shipment",
        "taskType": "SHIPPING",
        "inputPayload": { "sleepMs": 1000 },
        "maxRetries": 3,
        "dependsOn": ["charge-card"]
      },
      {
        "taskKey": "send-receipt",
        "taskType": "NOTIFICATION",
        "inputPayload": { "sleepMs": 500 },
        "maxRetries": 3,
        "dependsOn": ["reserve-inventory", "create-shipment"]
      }
    ]
  }'
```

## Verify with `curl`

### Inspect Workflow Run & Task States (`GET /api/v1/workflows/{id}`)

Replace `<WORKFLOW_RUN_ID>` with the `id` returned from `POST /api/v1/workflows`:

```bash
curl -i http://localhost:8080/api/v1/workflows/<WORKFLOW_RUN_ID>
```

### Inspect Ready Tasks in Redis

```bash
docker exec -it orchestrator-redis redis-cli LRANGE orchestrator:tasks:ready 0 -1
```

## Run Tests

```bash
./mvnw test
```
