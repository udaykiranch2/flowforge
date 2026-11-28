CREATE TABLE tenant_guard (
    tenant_id text PRIMARY KEY
);

CREATE TABLE workflow (
    id uuid PRIMARY KEY,
    tenant_id text NOT NULL REFERENCES tenant_guard,
    name text NOT NULL,
    UNIQUE (tenant_id, name),
    UNIQUE (id, tenant_id)
);

CREATE TABLE workflow_definition (
    workflow_id uuid NOT NULL REFERENCES workflow,
    version integer NOT NULL CHECK (version > 0),
    body jsonb NOT NULL,
    PRIMARY KEY (workflow_id, version)
);

CREATE TABLE workflow_run (
    id uuid PRIMARY KEY,
    workflow_id uuid NOT NULL,
    definition_version integer NOT NULL,
    tenant_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('PENDING','RUNNING','SUCCEEDED','FAILED','CANCELLED')),
    input jsonb NOT NULL,
    idempotency_key text,
    correlation_id uuid NOT NULL,
    traceparent text,
    created_at timestamptz NOT NULL,
    finished_at timestamptz,
    FOREIGN KEY (workflow_id, definition_version) REFERENCES workflow_definition,
    FOREIGN KEY (workflow_id, tenant_id) REFERENCES workflow (id, tenant_id),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX active_runs_by_tenant ON workflow_run (tenant_id) WHERE status IN ('PENDING','RUNNING');

CREATE TABLE task_run (
    run_id uuid NOT NULL REFERENCES workflow_run,
    task_id text NOT NULL,
    handler text NOT NULL,
    status text NOT NULL CHECK (status IN ('PENDING','READY','RUNNING','RETRY_WAIT','SUCCEEDED','FAILED','CANCELLED')),
    attempt integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL,
    timeout_seconds integer NOT NULL,
    worker_id text,
    claim_id uuid,
    lease_until timestamptz,
    deadline_at timestamptz,
    fencing_token bigint NOT NULL DEFAULT 0,
    next_retry_at timestamptz,
    output jsonb,
    error text,
    PRIMARY KEY (run_id, task_id),
    CHECK (attempt >= 0 AND attempt <= max_attempts),
    CHECK ((status = 'RUNNING') = (lease_until IS NOT NULL)),
    CHECK ((status = 'RETRY_WAIT') = (next_retry_at IS NOT NULL))
);

CREATE INDEX ready_tasks ON task_run (run_id, task_id) WHERE status = 'READY';
CREATE INDEX expiring_tasks ON task_run (lease_until, run_id) WHERE status = 'RUNNING';
CREATE INDEX retrying_tasks ON task_run (next_retry_at, run_id) WHERE status = 'RETRY_WAIT';

CREATE TABLE dependency (
    run_id uuid NOT NULL,
    task_id text NOT NULL,
    prerequisite_id text NOT NULL,
    PRIMARY KEY (run_id, task_id, prerequisite_id),
    FOREIGN KEY (run_id, task_id) REFERENCES task_run,
    FOREIGN KEY (run_id, prerequisite_id) REFERENCES task_run
);

CREATE TABLE task_completion (
    run_id uuid NOT NULL,
    task_id text NOT NULL,
    fencing_token bigint NOT NULL,
    body jsonb NOT NULL,
    PRIMARY KEY (run_id, task_id, fencing_token),
    FOREIGN KEY (run_id, task_id) REFERENCES task_run
);

CREATE TABLE outbox (
    sequence_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    aggregate_id uuid NOT NULL REFERENCES workflow_run,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    published_at timestamptz
);

CREATE INDEX unpublished_events ON outbox (sequence_id) WHERE published_at IS NULL;
