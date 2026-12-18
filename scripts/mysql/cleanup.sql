-- Manual inspection only. Never delete kairos_task directly: that bypasses
-- archive transactions and can remove idempotency/evidence under concurrency.
-- Enable bounded kairos.maintenance after choosing retention; see docs/operations.md.
-- UNKNOWN is deliberately excluded from both archive and history purging.
SELECT status, COUNT(*) AS task_count, MIN(finished_at) AS oldest_finished_at
FROM kairos_task GROUP BY status;
SELECT COUNT(*) AS archived_tasks, MIN(archived_at) AS oldest_archive_at FROM kairos_task_archive;
SELECT COUNT(*) AS retained_idempotency_records FROM kairos_idempotency;
-- Audit and idempotency retention are explicit operator policies; this script deletes neither.
