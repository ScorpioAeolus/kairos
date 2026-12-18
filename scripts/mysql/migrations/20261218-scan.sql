-- Center schema, manual upgrade for existing installations only.
CREATE INDEX idx_schedule_scan ON kairos_schedule(namespace,application,recovery,trigger_at,task_id);
CREATE INDEX idx_task_admission ON kairos_task(status,namespace,application,current_attempt_id);
