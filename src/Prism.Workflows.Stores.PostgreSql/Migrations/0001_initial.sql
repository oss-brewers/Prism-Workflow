-- Prism AI Workflow, schema prism_workflow, version 1: the tables of every store.
-- Run by WorkflowMigrator as prism_workflow_owner, inside one transaction. Real columns for what is
-- queried; JSON text for the rest, which the stores read back whole.

CREATE TABLE prism_workflow.instances (
    instance_id varchar(100) PRIMARY KEY,
    tenant_id varchar(200) NOT NULL,
    workflow_name varchar(400) NOT NULL,
    workflow_version varchar(200) NOT NULL,
    status varchar(30) NOT NULL,
    context_json text NULL,
    result_json text NULL,
    terminal_reason text NULL,
    attempt_count integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL DEFAULT 5,
    next_retry_at timestamptz NULL,
    latest_checkpoint_id varchar(200) NULL,
    lease_owner varchar(200) NULL,
    lease_expires_at timestamptz NULL,
    correlation_id varchar(200) NULL,
    idempotency_key varchar(300) NULL,
    rerun_of_instance_id varchar(100) NULL,
    cancellation_requested boolean NOT NULL DEFAULT false,
    initiator_id varchar(400) NULL,
    max_lifetime interval NULL,
    active_duration interval NOT NULL DEFAULT interval '0',
    running_since timestamptz NULL,
    created_at timestamptz NOT NULL,
    started_at timestamptz NULL,
    completed_at timestamptz NULL,
    updated_at timestamptz NOT NULL,
    version bigint NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX ux_instances_idempotency_key ON prism_workflow.instances (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX ix_instances_claimable ON prism_workflow.instances (created_at, instance_id)
    WHERE status IN ('Pending', 'Running', 'RetryScheduled', 'Dispatchable', 'AwaitingInput', 'AwaitingApproval', 'Suspended');
CREATE INDEX ix_instances_running ON prism_workflow.instances (tenant_id) WHERE status = 'Running';
CREATE INDEX ix_instances_tenant ON prism_workflow.instances (tenant_id, created_at);

CREATE TABLE prism_workflow.events (
    instance_id varchar(100) NOT NULL,
    sequence bigint NOT NULL,
    tenant_id varchar(200) NULL,
    event_type varchar(200) NOT NULL,
    executor_id varchar(400) NULL,
    superstep integer NULL,
    payload_json text NOT NULL,
    trace_id varchar(200) NULL,
    workflow_name varchar(400) NULL,
    occurred_at timestamptz NOT NULL,
    PRIMARY KEY (instance_id, sequence)
);
CREATE INDEX ix_events_tenant ON prism_workflow.events (tenant_id);

CREATE TABLE prism_workflow.logs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instance_id varchar(100) NOT NULL,
    tenant_id varchar(200) NULL,
    sequence bigint NOT NULL,
    level varchar(40) NOT NULL,
    executor_id varchar(400) NULL,
    superstep integer NULL,
    message text NOT NULL,
    exception_type varchar(400) NULL,
    stack_trace text NULL,
    trace_id varchar(200) NULL,
    logged_at timestamptz NOT NULL
);
CREATE INDEX ix_logs_instance ON prism_workflow.logs (instance_id, logged_at, id);
CREATE INDEX ix_logs_tenant ON prism_workflow.logs (tenant_id);

CREATE TABLE prism_workflow.approvals (
    approval_id varchar(100) PRIMARY KEY,
    instance_id varchar(100) NOT NULL,
    tenant_id varchar(200) NOT NULL,
    executor_id varchar(400) NOT NULL,
    state varchar(30) NOT NULL,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    claimed_until timestamptz NULL,
    idempotency_key varchar(300) NULL,
    escalated_once boolean NOT NULL DEFAULT false,
    assignees text[] NOT NULL DEFAULT '{}',
    request_json text NOT NULL
);
CREATE UNIQUE INDEX ux_approvals_idempotency_key ON prism_workflow.approvals (instance_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX ix_approvals_instance ON prism_workflow.approvals (instance_id, created_at, approval_id);
CREATE INDEX ix_approvals_expiry ON prism_workflow.approvals (expires_at, approval_id) WHERE state = 'Pending';
CREATE INDEX ix_approvals_tenant_pending ON prism_workflow.approvals (tenant_id, expires_at) WHERE state = 'Pending';
CREATE INDEX ix_approvals_assignees ON prism_workflow.approvals USING gin (assignees) WHERE state = 'Pending';

CREATE TABLE prism_workflow.approval_decisions (
    approval_id varchar(100) NOT NULL REFERENCES prism_workflow.approvals (approval_id) ON DELETE CASCADE,
    decider_key varchar(400) NOT NULL,
    tenant_id varchar(200) NOT NULL,
    position bigint GENERATED ALWAYS AS IDENTITY,
    decision_json text NOT NULL,
    PRIMARY KEY (approval_id, decider_key)
);
CREATE INDEX ix_approval_decisions_tenant ON prism_workflow.approval_decisions (tenant_id);

CREATE TABLE prism_workflow.requests (
    instance_id varchar(100) NOT NULL,
    request_id varchar(200) NOT NULL,
    tenant_id varchar(200) NOT NULL,
    port_id varchar(400) NOT NULL,
    request_json text NULL,
    response_type text NULL,
    state varchar(30) NOT NULL,
    response_json text NULL,
    answered_by varchar(400) NULL,
    created_at timestamptz NOT NULL,
    answered_at timestamptz NULL,
    PRIMARY KEY (instance_id, request_id)
);
CREATE INDEX ix_requests_tenant ON prism_workflow.requests (tenant_id);

-- A host-wide policy has the empty tenant and no instance; an instance's override has the instance's tenant.
CREATE TABLE prism_workflow.gate_policies (
    tenant_id varchar(200) NOT NULL,
    workflow_name varchar(400) NOT NULL,
    workflow_version varchar(200) NOT NULL,
    instance_id varchar(100) NOT NULL,
    executor_id varchar(400) NOT NULL,
    gate_json text NOT NULL
);
CREATE UNIQUE INDEX ux_gate_policies_scope ON prism_workflow.gate_policies
    (lower(tenant_id), lower(workflow_name), lower(workflow_version), lower(instance_id), lower(executor_id));

CREATE TABLE prism_workflow.audit (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instance_id varchar(100) NULL,
    tenant_id varchar(200) NULL,
    action varchar(200) NOT NULL,
    approval_id varchar(100) NULL,
    actor_id varchar(400) NOT NULL,
    reason text NULL,
    detail text NULL,
    occurred_at timestamptz NOT NULL
);
CREATE INDEX ix_audit_instance ON prism_workflow.audit (instance_id, occurred_at);
CREATE INDEX ix_audit_occurred ON prism_workflow.audit (occurred_at, id);
CREATE INDEX ix_audit_tenant ON prism_workflow.audit (tenant_id);

CREATE TABLE prism_workflow.audit_records (
    instance_id varchar(100) PRIMARY KEY,
    tenant_id varchar(200) NULL,
    workflow_name varchar(400) NOT NULL,
    workflow_version varchar(200) NOT NULL,
    root_kind varchar(200) NOT NULL,
    root_key text NOT NULL,
    status varchar(100) NOT NULL,
    attributes_json text NOT NULL,
    opened_utc timestamptz NOT NULL,
    closed_utc timestamptz NULL
);
CREATE INDEX ix_audit_records_workflow ON prism_workflow.audit_records (workflow_name, opened_utc DESC);
CREATE INDEX ix_audit_records_tenant ON prism_workflow.audit_records (tenant_id);

CREATE TABLE prism_workflow.audit_record_entries (
    instance_id varchar(100) NOT NULL,
    section_kind varchar(200) NOT NULL,
    entry_key text NOT NULL,
    id uuid NOT NULL,
    tenant_id varchar(200) NULL,
    has_key boolean NOT NULL,
    payload_json text NOT NULL,
    sequence integer NOT NULL,
    recorded_utc timestamptz NOT NULL,
    PRIMARY KEY (instance_id, section_kind, entry_key)
);
CREATE INDEX ix_audit_record_entries_tenant ON prism_workflow.audit_record_entries (tenant_id);

CREATE TABLE prism_workflow.subscriptions (
    subscription_id varchar(100) PRIMARY KEY,
    kind varchar(20) NOT NULL,
    topic_filter varchar(400) NOT NULL,
    correlation_key text NULL,
    tenant_id varchar(200) NULL,
    scope varchar(20) NULL,
    instance_id varchar(100) NULL,
    executor_id varchar(400) NULL,
    delivered_payload_json text NULL,
    delivered_message_id varchar(200) NULL,
    expires_at timestamptz NULL,
    on_expiry varchar(20) NOT NULL,
    expired boolean NOT NULL DEFAULT false,
    workflow_name varchar(400) NULL,
    workflow_version varchar(200) NULL,
    created_at timestamptz NOT NULL
);
CREATE UNIQUE INDEX ux_subscriptions_wait ON prism_workflow.subscriptions (instance_id, executor_id) WHERE kind = 'Wait';
CREATE INDEX ix_subscriptions_open ON prism_workflow.subscriptions (created_at) WHERE delivered_message_id IS NULL AND NOT expired;
CREATE INDEX ix_subscriptions_expiry ON prism_workflow.subscriptions (expires_at)
    WHERE kind = 'Wait' AND delivered_message_id IS NULL AND NOT expired AND expires_at IS NOT NULL;
CREATE INDEX ix_subscriptions_tenant ON prism_workflow.subscriptions (tenant_id);

CREATE TABLE prism_workflow.blobs (
    uri varchar(600) PRIMARY KEY,
    instance_id varchar(100) NULL,
    tenant_id varchar(200) NULL,
    content bytea NOT NULL,
    created_at timestamptz NOT NULL
);
CREATE INDEX ix_blobs_instance ON prism_workflow.blobs (instance_id);
CREATE INDEX ix_blobs_tenant ON prism_workflow.blobs (tenant_id);

CREATE TABLE prism_workflow.checkpoints (
    session_id varchar(100) NOT NULL,
    checkpoint_id varchar(200) NOT NULL,
    position bigint GENERATED ALWAYS AS IDENTITY,
    tenant_id varchar(200) NULL,
    parent_checkpoint_id varchar(200) NULL,
    payload bytea NOT NULL,
    size_bytes integer NOT NULL,
    committed_at timestamptz NOT NULL,
    PRIMARY KEY (session_id, checkpoint_id)
);
CREATE INDEX ix_checkpoints_order ON prism_workflow.checkpoints (session_id, position);
CREATE INDEX ix_checkpoints_tenant ON prism_workflow.checkpoints (tenant_id);

CREATE TABLE prism_workflow.cache (
    key varchar(600) PRIMARY KEY,
    tenant_id varchar(200) NULL,
    value_json text NULL,
    expires_at timestamptz NULL
);
CREATE INDEX ix_cache_tenant ON prism_workflow.cache (tenant_id);

-- Control signals, for the PostgreSQL messaging package: a NOTIFY carries the signal live, and the row is
-- what a replica that was not listening finds when it next claims the instance.
CREATE TABLE prism_workflow.control_signals (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instance_id varchar(100) NOT NULL,
    tenant_id varchar(200) NULL,
    action varchar(40) NOT NULL,
    reason text NULL,
    signalled_at timestamptz NOT NULL
);
CREATE INDEX ix_control_signals_instance ON prism_workflow.control_signals (instance_id, id);
CREATE INDEX ix_control_signals_tenant ON prism_workflow.control_signals (tenant_id);

GRANT USAGE ON SCHEMA prism_workflow TO prism_workflow_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA prism_workflow TO prism_workflow_app;
REVOKE INSERT, UPDATE, DELETE ON prism_workflow.schema_info FROM prism_workflow_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA prism_workflow TO prism_workflow_app;
