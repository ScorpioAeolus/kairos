-- Optional business writer only. Existing observations start pending.
ALTER TABLE kairos_audit_issue ADD COLUMN export_revision BIGINT NOT NULL DEFAULT 0;
ALTER TABLE kairos_audit_issue ADD COLUMN export_due BOOLEAN GENERATED ALWAYS AS (observations > export_revision);
CREATE INDEX idx_audit_export ON kairos_audit_issue(namespace,application,export_due,last_seen_at,outbox_id);
