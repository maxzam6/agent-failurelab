-- PostgreSQL 17 migration draft. Application roles are provisioned separately.
BEGIN;

CREATE SCHEMA runtime;
CREATE SCHEMA sandbox;
REVOKE ALL ON SCHEMA runtime, sandbox FROM PUBLIC;

CREATE TABLE runtime.tasks (
    task_id uuid PRIMARY KEY,
    requested_by text NOT NULL,
    objective text NOT NULL,
    status text NOT NULL DEFAULT 'OPEN'
        CHECK (status IN ('OPEN', 'PAUSED', 'CLOSED')),
    current_plan_version_id uuid,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE runtime.plan_versions (
    task_id uuid NOT NULL REFERENCES runtime.tasks (task_id),
    plan_version_id uuid NOT NULL,
    version_no integer NOT NULL CHECK (version_no > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (task_id, plan_version_id),
    UNIQUE (task_id, version_no)
);

ALTER TABLE runtime.tasks
    ADD CONSTRAINT tasks_current_plan_fk
    FOREIGN KEY (task_id, current_plan_version_id)
    REFERENCES runtime.plan_versions (task_id, plan_version_id);

CREATE TABLE runtime.plan_nodes (
    task_id uuid NOT NULL,
    plan_version_id uuid NOT NULL,
    plan_node_id uuid NOT NULL,
    node_type text NOT NULL CHECK (node_type IN ('INVESTIGATE', 'DECIDE', 'WRITE')),
    intent_key uuid,
    required_state jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(required_state) = 'object'),
    preconditions jsonb NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(preconditions) = 'array'),
    declared_effects jsonb NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(declared_effects) = 'array'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (task_id, plan_version_id, plan_node_id),
    FOREIGN KEY (task_id, plan_version_id)
        REFERENCES runtime.plan_versions (task_id, plan_version_id),
    UNIQUE (task_id, plan_version_id, intent_key),
    CHECK ((node_type = 'WRITE') = (intent_key IS NOT NULL))
);

CREATE TABLE runtime.plan_node_dependencies (
    task_id uuid NOT NULL,
    plan_version_id uuid NOT NULL,
    prerequisite_node_id uuid NOT NULL,
    dependent_node_id uuid NOT NULL,
    required_claims jsonb NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(required_claims) = 'array'),
    PRIMARY KEY (task_id, plan_version_id, prerequisite_node_id, dependent_node_id),
    FOREIGN KEY (task_id, plan_version_id, prerequisite_node_id)
        REFERENCES runtime.plan_nodes (task_id, plan_version_id, plan_node_id),
    FOREIGN KEY (task_id, plan_version_id, dependent_node_id)
        REFERENCES runtime.plan_nodes (task_id, plan_version_id, plan_node_id),
    CHECK (prerequisite_node_id <> dependent_node_id)
);

CREATE INDEX plan_dependencies_by_dependent
    ON runtime.plan_node_dependencies (task_id, plan_version_id, dependent_node_id);

CREATE TABLE runtime.operations (
    operation_id uuid PRIMARY KEY,
    task_id uuid NOT NULL REFERENCES runtime.tasks (task_id),
    intent_key uuid NOT NULL,
    sandbox_instance_id uuid NOT NULL,
    account_id text NOT NULL CHECK (account_id <> ''),
    idempotency_key text NOT NULL CHECK (idempotency_key <> ''),
    payload_hash text NOT NULL CHECK (payload_hash ~ '^[0-9a-f]{64}$'),
    target_type text NOT NULL CHECK (target_type <> ''),
    target_id text NOT NULL CHECK (target_id <> ''),
    operation_type text NOT NULL CHECK (operation_type <> ''),
    parameters jsonb NOT NULL CHECK (jsonb_typeof(parameters) = 'object'),
    dispatch_deadline timestamptz NOT NULL CHECK (isfinite(dispatch_deadline)),
    status text NOT NULL DEFAULT 'REGISTERED' CHECK (
        status IN ('REGISTERED', 'IN_FLIGHT', 'UNKNOWN', 'COMMITTED', 'DEFINITELY_NOT_EXECUTED')
    ),
    terminal_evidence_id uuid,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (task_id, operation_id),
    UNIQUE (task_id, intent_key),
    UNIQUE (sandbox_instance_id, account_id, idempotency_key),
    CHECK ((status IN ('COMMITTED', 'DEFINITELY_NOT_EXECUTED')) =
           (terminal_evidence_id IS NOT NULL))
);

CREATE TABLE runtime.node_runs (
    node_run_id uuid PRIMARY KEY,
    task_id uuid NOT NULL,
    plan_version_id uuid NOT NULL,
    plan_node_id uuid NOT NULL,
    run_no integer NOT NULL CHECK (run_no > 0),
    execution_status text NOT NULL CHECK (
        execution_status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'UNKNOWN', 'BLOCKED')
    ),
    input_ref text,
    output_ref text,
    observed_effects jsonb NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(observed_effects) = 'array'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    started_at timestamptz,
    finished_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (task_id, node_run_id),
    UNIQUE (task_id, plan_version_id, plan_node_id, run_no),
    FOREIGN KEY (task_id, plan_version_id, plan_node_id)
        REFERENCES runtime.plan_nodes (task_id, plan_version_id, plan_node_id),
    CHECK (finished_at IS NULL OR started_at IS NULL OR finished_at >= started_at)
);

CREATE TABLE runtime.evidence_records (
    evidence_id uuid PRIMARY KEY,
    task_id uuid NOT NULL REFERENCES runtime.tasks (task_id),
    operation_id uuid,
    source_system text NOT NULL,
    source_ref text NOT NULL,
    source_event_at timestamptz,
    observed_at timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    payload jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(payload) = 'object'),
    UNIQUE (task_id, evidence_id),
    UNIQUE (task_id, operation_id, evidence_id),
    FOREIGN KEY (task_id, operation_id)
        REFERENCES runtime.operations (task_id, operation_id)
);

ALTER TABLE runtime.operations
    ADD CONSTRAINT operations_terminal_evidence_fk
    FOREIGN KEY (task_id, operation_id, terminal_evidence_id)
    REFERENCES runtime.evidence_records (task_id, operation_id, evidence_id);

CREATE TABLE runtime.node_run_evidence (
    task_id uuid NOT NULL,
    node_run_id uuid NOT NULL,
    evidence_id uuid NOT NULL,
    PRIMARY KEY (task_id, node_run_id, evidence_id),
    FOREIGN KEY (task_id, node_run_id)
        REFERENCES runtime.node_runs (task_id, node_run_id),
    FOREIGN KEY (task_id, evidence_id)
        REFERENCES runtime.evidence_records (task_id, evidence_id)
);

CREATE INDEX node_run_evidence_by_evidence
    ON runtime.node_run_evidence (task_id, evidence_id);

CREATE TABLE runtime.investigation_cases (
    case_id uuid PRIMARY KEY,
    task_id uuid NOT NULL REFERENCES runtime.tasks (task_id),
    operation_id uuid,
    question text NOT NULL,
    status text NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'ESCALATED', 'CLOSED')),
    policy jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(policy) = 'object'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (task_id, case_id),
    FOREIGN KEY (task_id, operation_id)
        REFERENCES runtime.operations (task_id, operation_id)
);

CREATE INDEX investigation_cases_by_operation
    ON runtime.investigation_cases (task_id, operation_id)
    WHERE operation_id IS NOT NULL;
CREATE INDEX investigation_cases_by_task_status
    ON runtime.investigation_cases (task_id, status, created_at);

CREATE TABLE runtime.investigation_items (
    item_id uuid PRIMARY KEY,
    task_id uuid NOT NULL,
    case_id uuid NOT NULL,
    question text NOT NULL,
    hypothesis text,
    tool_ref text,
    skill_ref text,
    observation text,
    inference text,
    uncertainty text,
    conclusion text,
    information_gaps text,
    suggested_action text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (task_id, item_id),
    FOREIGN KEY (task_id, case_id)
        REFERENCES runtime.investigation_cases (task_id, case_id)
);

CREATE INDEX investigation_items_by_case
    ON runtime.investigation_items (task_id, case_id, created_at, item_id);

CREATE TABLE runtime.investigation_item_evidence (
    task_id uuid NOT NULL,
    item_id uuid NOT NULL,
    evidence_id uuid NOT NULL,
    PRIMARY KEY (task_id, item_id, evidence_id),
    FOREIGN KEY (task_id, item_id)
        REFERENCES runtime.investigation_items (task_id, item_id),
    FOREIGN KEY (task_id, evidence_id)
        REFERENCES runtime.evidence_records (task_id, evidence_id)
);

CREATE INDEX investigation_item_evidence_by_evidence
    ON runtime.investigation_item_evidence (task_id, evidence_id);

CREATE TABLE runtime.execution_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_id uuid NOT NULL REFERENCES runtime.tasks (task_id),
    node_run_id uuid,
    operation_id uuid,
    attempt_id uuid,
    case_id uuid,
    evidence_id uuid,
    event_type text NOT NULL CHECK (event_type <> ''),
    actor_ref text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    details jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(details) = 'object'),
    FOREIGN KEY (task_id, node_run_id)
        REFERENCES runtime.node_runs (task_id, node_run_id),
    FOREIGN KEY (task_id, operation_id)
        REFERENCES runtime.operations (task_id, operation_id),
    FOREIGN KEY (task_id, case_id)
        REFERENCES runtime.investigation_cases (task_id, case_id),
    FOREIGN KEY (task_id, evidence_id)
        REFERENCES runtime.evidence_records (task_id, evidence_id),
    CHECK (
        event_type <> 'ATTEMPT_DISPATCHING'
        OR (attempt_id IS NOT NULL AND node_run_id IS NOT NULL)
    )
);

CREATE INDEX execution_events_by_task
    ON runtime.execution_events (task_id, event_id);
CREATE INDEX execution_events_by_node_run
    ON runtime.execution_events (task_id, node_run_id, event_id)
    WHERE node_run_id IS NOT NULL;
CREATE INDEX execution_events_by_operation
    ON runtime.execution_events (task_id, operation_id, event_id)
    WHERE operation_id IS NOT NULL;
CREATE INDEX execution_events_by_attempt
    ON runtime.execution_events (attempt_id, event_id)
    WHERE attempt_id IS NOT NULL;
CREATE UNIQUE INDEX execution_events_one_dispatch_per_attempt
    ON runtime.execution_events (attempt_id)
    WHERE event_type = 'ATTEMPT_DISPATCHING';
CREATE INDEX execution_events_by_evidence
    ON runtime.execution_events (task_id, evidence_id, event_id)
    WHERE evidence_id IS NOT NULL;

-- One reusable work item per operation. The request body comes from operations.
CREATE TABLE runtime.outbox_messages (
    operation_id uuid PRIMARY KEY REFERENCES runtime.operations (operation_id),
    state text NOT NULL DEFAULT 'READY' CHECK (state IN ('READY', 'LEASED', 'PAUSED', 'DONE')),
    next_action text NOT NULL DEFAULT 'DISPATCH' CHECK (next_action IN ('DISPATCH', 'RECONCILE')),
    available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_token uuid,
    lease_expires_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (
        (state = 'LEASED' AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)
        OR (state <> 'LEASED' AND lease_token IS NULL AND lease_expires_at IS NULL)
    )
);

-- An operation and its outbox entry must exist together at transaction commit.
ALTER TABLE runtime.operations
    ADD CONSTRAINT operations_outbox_fk
    FOREIGN KEY (operation_id) REFERENCES runtime.outbox_messages (operation_id)
    DEFERRABLE INITIALLY DEFERRED;

CREATE INDEX outbox_ready
    ON runtime.outbox_messages (available_at, operation_id) WHERE state = 'READY';
CREATE INDEX outbox_expired_leases
    ON runtime.outbox_messages (lease_expires_at, operation_id) WHERE state = 'LEASED';

CREATE TABLE sandbox.orders (
    sandbox_instance_id uuid NOT NULL,
    account_id text NOT NULL CHECK (account_id <> ''),
    order_id text NOT NULL CHECK (order_id <> ''),
    status text NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'CANCELED')),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (sandbox_instance_id, account_id, order_id)
);

CREATE TABLE sandbox.operation_bindings (
    sandbox_instance_id uuid NOT NULL,
    account_id text NOT NULL CHECK (account_id <> ''),
    operation_id uuid NOT NULL,
    idempotency_key text NOT NULL CHECK (idempotency_key <> ''),
    payload_hash text NOT NULL CHECK (payload_hash ~ '^[0-9a-f]{64}$'),
    operation_type text NOT NULL CHECK (operation_type = 'CANCEL_ORDER'),
    target_type text NOT NULL CHECK (target_type = 'order'),
    target_id text NOT NULL CHECK (target_id <> ''),
    dispatch_deadline timestamptz NOT NULL CHECK (isfinite(dispatch_deadline)),
    state text NOT NULL DEFAULT 'RESERVED'
        CHECK (state IN ('RESERVED', 'COMMITTED', 'CLOSED_NO_EFFECT')),
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    terminal_at timestamptz,
    result_order_version bigint CHECK (result_order_version > 0),
    close_reason text CHECK (close_reason <> ''),
    full_receipt jsonb CHECK (jsonb_typeof(full_receipt) = 'object'),
    receipt_retain_until timestamptz,
    PRIMARY KEY (sandbox_instance_id, account_id, operation_id),
    UNIQUE (sandbox_instance_id, account_id, idempotency_key),
    CHECK (accepted_at < dispatch_deadline),
    CHECK (terminal_at IS NULL OR terminal_at >= accepted_at),
    CHECK (receipt_retain_until IS NULL OR
           receipt_retain_until >= greatest(terminal_at, dispatch_deadline)),
    CHECK (
        (state = 'RESERVED' AND terminal_at IS NULL AND result_order_version IS NULL
         AND close_reason IS NULL AND full_receipt IS NULL AND receipt_retain_until IS NULL)
        OR
        (state = 'COMMITTED' AND terminal_at IS NOT NULL AND result_order_version IS NOT NULL
         AND close_reason IS NULL AND receipt_retain_until IS NOT NULL)
        OR
        (state = 'CLOSED_NO_EFFECT' AND terminal_at IS NOT NULL AND result_order_version IS NULL
         AND close_reason IS NOT NULL AND receipt_retain_until IS NOT NULL)
    )
);

CREATE INDEX sandbox_bindings_expired_reservations
    ON sandbox.operation_bindings (dispatch_deadline) WHERE state = 'RESERVED';
CREATE INDEX sandbox_bindings_receipt_cleanup
    ON sandbox.operation_bindings (receipt_retain_until) WHERE full_receipt IS NOT NULL;

COMMIT;
