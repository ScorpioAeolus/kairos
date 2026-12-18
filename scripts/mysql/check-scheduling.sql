-- Read-only MySQL 8 operator checks. Use the selected center schema.
-- Bind :ns, :app, :from_ms and :until_ms through your SQL client. Use small time windows.
-- Match schedule and task state. Retry verification also uses RETRY_WAIT.
SELECT t.id, t.status, t.next_trigger_at, t.version, s.version AS scheduled_version
FROM kairos_task t LEFT JOIN kairos_schedule s ON s.task_id=t.id
WHERE t.namespace=:ns AND t.application=:app
  AND t.next_trigger_at>=:from_ms AND t.next_trigger_at<:until_ms
  AND t.status IN ('WAITING','RETRY_WAIT')
  AND (s.task_id IS NULL OR t.version<>s.version OR t.next_trigger_at<>s.trigger_at
       OR t.namespace<>s.namespace OR t.application<>s.application
       OR t.callback<>s.callback OR t.handler_version<>s.handler_version)
ORDER BY t.next_trigger_at,t.id LIMIT 100;

SELECT s.task_id, s.trigger_at, t.status
FROM kairos_schedule s LEFT JOIN kairos_task t ON t.id=s.task_id
WHERE s.namespace=:ns AND s.application=:app
  AND s.trigger_at>=:from_ms AND s.trigger_at<:until_ms
  AND (t.id IS NULL OR t.status NOT IN ('WAITING','RETRY_WAIT'))
ORDER BY s.trigger_at,s.task_id LIMIT 100;

SELECT t.id, t.status, t.current_attempt_id, a.status AS attempt_status, a.lease_until
FROM kairos_task t LEFT JOIN kairos_task_attempt a ON a.id=t.current_attempt_id
WHERE t.namespace=:ns AND t.application=:app
  AND t.next_trigger_at>=:from_ms AND t.next_trigger_at<:until_ms
  AND t.status IN ('DISPATCHING','RUNNING')
  AND (a.id IS NULL OR a.task_id<>t.id OR a.status<>t.status
       OR a.lease_until<=CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED))
ORDER BY t.next_trigger_at,t.id LIMIT 100;

SELECT t.id, COUNT(*) AS active_attempts
FROM kairos_task t JOIN kairos_task_attempt a ON t.id=a.task_id
WHERE t.namespace=:ns AND t.application=:app
  AND t.next_trigger_at>=:from_ms AND t.next_trigger_at<:until_ms
  AND a.status IN ('DISPATCHING','RUNNING')
GROUP BY t.id HAVING COUNT(*)>1 LIMIT 100;

-- Only after installing the optional sharding migration. Administrative scope.
SELECT COUNT(*) AS total_slots,
       SUM(CASE WHEN lease_until>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED)
                AND owner_id IS NOT NULL THEN 1 ELSE 0 END) AS leased_slots,
       MIN(epoch) AS min_epoch, MAX(epoch) AS max_epoch
FROM kairos_scheduler_shard WHERE shard_id BETWEEN 0 AND 63;
