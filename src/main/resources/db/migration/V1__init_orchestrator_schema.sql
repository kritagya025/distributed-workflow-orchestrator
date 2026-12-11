CREATE TABLE workflow_runs (
    id UUID PRIMARY KEY,
    workflow_name VARCHAR(120) NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED')),
    input_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE task_executions (
    id UUID PRIMARY KEY,
    workflow_run_id UUID NOT NULL REFERENCES workflow_runs(id) ON DELETE CASCADE,
    task_key VARCHAR(120) NOT NULL,
    task_type VARCHAR(120) NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (status IN ('PENDING', 'READY', 'RUNNING', 'COMPLETED', 'FAILED')),
    unmet_dependencies INT NOT NULL DEFAULT 0 CHECK (unmet_dependencies >= 0),
    input_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    output_payload JSONB,
    attempt_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 3,
    idempotency_key VARCHAR(255) NOT NULL UNIQUE,
    worker_id VARCHAR(120),
    lease_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (workflow_run_id, task_key)
);

CREATE TABLE task_dependencies (
    parent_task_id UUID NOT NULL REFERENCES task_executions(id) ON DELETE CASCADE,
    child_task_id UUID NOT NULL REFERENCES task_executions(id) ON DELETE CASCADE,
    PRIMARY KEY (parent_task_id, child_task_id)
);

CREATE INDEX idx_task_executions_run_id ON task_executions(workflow_run_id);

CREATE INDEX idx_task_executions_expired_leases
    ON task_executions(lease_expires_at)
    WHERE status = 'RUNNING';
