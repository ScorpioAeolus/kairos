-- Read-only MySQL 8. Bind parameters in a SQL client on the selected schema.
-- Center preflight. Stop migration if any schedule lacks its expected group lock.
SELECT s.namespace,s.application,s.task_id
FROM kairos_schedule s
LEFT JOIN kairos_group_runtime g ON g.namespace=s.namespace AND g.application=s.application
WHERE g.id IS NULL LIMIT 20;

-- Compare plans before and after upgrade on a representative test copy.
EXPLAIN SELECT task_id,version,trigger_at,namespace,application,callback,handler_version,recovery
FROM kairos_schedule
WHERE namespace=:ns AND application=:app AND recovery=FALSE
  AND trigger_at>:from_ms AND trigger_at<=:until_ms
ORDER BY namespace,application,recovery,trigger_at,task_id LIMIT 500;

-- Center, after migration. Compare acceptance and starts with the probe's run UUID.
SELECT status, COUNT(*) AS tasks, SUM(attempts) AS starts,
       SUM(CASE WHEN started_at<scheduled_at THEN 1 ELSE 0 END) AS early_starts,
       MAX(started_at-scheduled_at) AS max_start_lag_ms
FROM kairos_task
WHERE namespace=:ns AND application=:app AND callback='kairos.drill'
  AND idempotency_key LIKE CONCAT(:run_uuid,'-%')
GROUP BY status;

-- Business writer only. Count pending snapshots and independently check completed windows.
SELECT COUNT(*) AS pending,MIN(last_seen_at) AS oldest_pending
FROM kairos_audit_issue WHERE namespace=:ns AND application=:app AND export_due=TRUE;
SELECT last_commit_at,last_complete_at,consecutive_errors
FROM kairos_audit_progress WHERE namespace=:ns AND application=:app;
