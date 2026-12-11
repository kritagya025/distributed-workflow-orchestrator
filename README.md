# Distributed Workflow Orchestrator (Control Plane V1)

Control Plane V1 for a PostgreSQL + Redis backed distributed DAG workflow orchestrator built with Java 21, Spring Boot 3.4, Spring Web MVC, Spring Data JPA, Flyway, and Spring Data Redis.

## Scope (Milestone 1)

- PostgreSQL schema managed via Flyway (`V1__init_orchestrator_schema.sql`) with `ddl-auto: validate`
- Transactional DAG ingestion (`POST /api/v1/workflows`) with:
  - Missing-parent, duplicate-key, self-loop, and cycle detection
  - Atomic persistence of `workflow_runs`, `task_executions`, and `task_dependencies`
  - Deterministic `idempotency_key` generation (`<workflowRunId>:<taskKey>`)
  - Post-commit `LPUSH` of `READY` task IDs to Redis list `orchestrator:tasks:ready`
- Workflow run and task status inspection (`GET /api/v1/workflows/{id}`)

## Prerequisites

- Java 21
- Docker & Docker Compose

## Local Infrastructure & Startup

1. Start PostgreSQL 16 and Redis 7:

```bash
docker compose up -d
```

2. Run the application (Flyway runs migrations automatically on startup):

```bash
./mvnw spring-boot:run
```

On Windows PowerShell:

```powershell
.\mvnw.cmd spring-boot:run
```

## Verify with `curl`

### 1. Submit a Workflow DAG (`POST /api/v1/workflows`)

```bash
curl -i -X POST http://localhost:8080/api/v1/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "workflowName": "etl-daily-orders",
    "inputPayload": {
      "batchDate": "2026-12-11"
    },
    "tasks": [
      {
        "taskKey": "extract",
        "taskType": "http_fetch",
        "inputPayload": { "source": "orders-api" },
        "maxRetries": 3,
        "dependsOn": []
      },
      {
        "taskKey": "transform-a",
        "taskType": "normalize_items",
        "inputPayload": { "currency": "USD" },
        "maxRetries": 3,
        "dependsOn": ["extract"]
      },
      {
        "taskKey": "transform-b",
        "taskType": "enrich_customer",
        "inputPayload": {},
        "maxRetries": 2,
        "dependsOn": ["extract"]
      },
      {
        "taskKey": "load",
        "taskType": "warehouse_upsert",
        "inputPayload": { "targetTable": "fact_orders" },
        "maxRetries": 5,
        "dependsOn": ["transform-a", "transform-b"]
      }
    ]
  }'
```

### 2. Inspect Workflow Run & Task States (`GET /api/v1/workflows/{id}`)

Replace `<WORKFLOW_RUN_ID>` with the `id` returned from the `POST` response:

```bash
curl -i http://localhost:8080/api/v1/workflows/<WORKFLOW_RUN_ID>
```

### 3. Optional: Inspect Ready Tasks Pushed to Redis

```bash
docker exec -it orchestrator-redis redis-cli LRANGE orchestrator:tasks:ready 0 -1
```

## Run Tests

```bash
./mvnw test
```
