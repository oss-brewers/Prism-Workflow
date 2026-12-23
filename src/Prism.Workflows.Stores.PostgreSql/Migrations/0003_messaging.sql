-- Prism AI Workflow, schema prism_workflow, version 3: the tables of the PostgreSQL messaging package.
-- A distributed domain message is kept, so that a replica that was not listening when it was published
-- reads it on its next pass, and so that a consumer group's delivery can be claimed by one replica only.

CREATE TABLE prism_workflow.domain_messages (
    position bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message_id varchar(200) NOT NULL UNIQUE,
    topic varchar(400) NOT NULL,
    tenant_id varchar(200) NULL,
    message_json text NOT NULL,
    published_at timestamptz NOT NULL
);
CREATE INDEX ix_domain_messages_tenant ON prism_workflow.domain_messages (tenant_id);

-- One row for each message a consumer group has taken: the claim, and then what the handler concluded.
CREATE TABLE prism_workflow.domain_deliveries (
    message_id varchar(200) NOT NULL,
    consumer_group varchar(400) NOT NULL,
    tenant_id varchar(200) NULL,
    state varchar(20) NOT NULL,
    attempts integer NOT NULL DEFAULT 1,
    reason text NULL,
    claimed_at timestamptz NOT NULL,
    PRIMARY KEY (message_id, consumer_group)
);
CREATE INDEX ix_domain_deliveries_tenant ON prism_workflow.domain_deliveries (tenant_id);

GRANT SELECT, INSERT, UPDATE, DELETE ON prism_workflow.domain_messages, prism_workflow.domain_deliveries TO prism_workflow_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA prism_workflow TO prism_workflow_app;

DO $rls$
DECLARE
    t text;
    readable constant text := 'tenant_id IS NULL OR prism_workflow.scope_is_system() OR tenant_id = prism_workflow.current_tenant()';
    writable constant text := 'prism_workflow.scope_is_system() OR tenant_id = prism_workflow.current_tenant()';
BEGIN
    FOREACH t IN ARRAY ARRAY['domain_messages', 'domain_deliveries']
    LOOP
        EXECUTE format('ALTER TABLE prism_workflow.%I ENABLE ROW LEVEL SECURITY', t);
        EXECUTE format('ALTER TABLE prism_workflow.%I FORCE ROW LEVEL SECURITY', t);
        EXECUTE format('CREATE POLICY tenant_select ON prism_workflow.%I FOR SELECT USING (%s)', t, readable);
        EXECUTE format('CREATE POLICY tenant_insert ON prism_workflow.%I FOR INSERT WITH CHECK (%s)', t, writable);
        EXECUTE format('CREATE POLICY tenant_update ON prism_workflow.%I FOR UPDATE USING (%s) WITH CHECK (%s)', t, writable, writable);
        EXECUTE format('CREATE POLICY tenant_delete ON prism_workflow.%I FOR DELETE USING (%s)', t, writable);
    END LOOP;
END
$rls$;
