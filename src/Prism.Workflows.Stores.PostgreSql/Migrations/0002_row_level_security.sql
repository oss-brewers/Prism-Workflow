-- Prism AI Workflow, schema prism_workflow, version 2: row-level security on every table.
-- A connection says its tenant in prism_workflow.tenant_id, or that it runs in the system scope in
-- prism_workflow.scope. A tenant sees and changes its own rows only; the system scope, every row; a
-- connection that said neither, nothing. Enabled and forced, so the owner is held to it too.

CREATE FUNCTION prism_workflow.scope_is_system() RETURNS boolean
    LANGUAGE sql STABLE
    AS $$ SELECT coalesce(current_setting('prism_workflow.scope', true), '') = 'system' $$;

CREATE FUNCTION prism_workflow.current_tenant() RETURNS text
    LANGUAGE sql STABLE
    AS $$ SELECT nullif(current_setting('prism_workflow.tenant_id', true), '') $$;

DO $rls$
DECLARE
    t record;
    own constant text := 'prism_workflow.scope_is_system() OR tenant_id = prism_workflow.current_tenant()';
    readable text;
    writable text;
BEGIN
    FOR t IN
        SELECT * FROM (VALUES
            ('instances', 'own'), ('events', 'own'), ('logs', 'own'), ('approvals', 'own'),
            ('approval_decisions', 'own'), ('requests', 'own'), ('gate_policies', 'host-shared'),
            ('audit', 'own'), ('audit_records', 'own'), ('audit_record_entries', 'own'),
            ('subscriptions', 'null-shared'), ('blobs', 'own'), ('checkpoints', 'own'),
            ('cache', 'null-shared'), ('control_signals', 'own'), ('schema_info', 'catalog')
        ) AS v(name, kind)
    LOOP
        readable := CASE t.kind
            WHEN 'own' THEN own
            -- Host-wide gate policies, stored with the empty tenant, apply to every tenant.
            WHEN 'host-shared' THEN 'tenant_id = '''' OR ' || own
            -- Host-level listeners and cache entries written outside a tenant are shared.
            WHEN 'null-shared' THEN 'tenant_id IS NULL OR ' || own
            WHEN 'catalog' THEN 'true'
        END;
        writable := CASE t.kind WHEN 'catalog' THEN 'prism_workflow.scope_is_system()' ELSE own END;

        EXECUTE format('ALTER TABLE prism_workflow.%I ENABLE ROW LEVEL SECURITY', t.name);
        EXECUTE format('ALTER TABLE prism_workflow.%I FORCE ROW LEVEL SECURITY', t.name);
        EXECUTE format('CREATE POLICY tenant_select ON prism_workflow.%I FOR SELECT USING (%s)', t.name, readable);
        EXECUTE format('CREATE POLICY tenant_insert ON prism_workflow.%I FOR INSERT WITH CHECK (%s)', t.name, writable);
        EXECUTE format('CREATE POLICY tenant_update ON prism_workflow.%I FOR UPDATE USING (%s) WITH CHECK (%s)', t.name, writable, writable);
        EXECUTE format('CREATE POLICY tenant_delete ON prism_workflow.%I FOR DELETE USING (%s)', t.name, writable);
    END LOOP;
END
$rls$;
