-- Apply manually with scheduling stopped; back up first. MySQL 8 only.
ALTER TABLE kairos_task_attempt ADD execution_deadline_at BIGINT NULL, ADD recovery BOOLEAN NOT NULL DEFAULT FALSE;
-- Stop centers and pause/drain legacy executors before applying this migration and upgrading.
-- Old protocol RUNNING attempts had a fixed default 30s timeout. Preserve their original start;
-- attempts already beyond this deadline become UNKNOWN on recovery, never silently re-execute.
UPDATE kairos_task_attempt
 SET execution_deadline_at=COALESCE(started_at,created_at)+30000
 WHERE status='RUNNING' AND execution_deadline_at IS NULL;


CREATE TABLE kairos_schedule (
 task_id VARCHAR(36) PRIMARY KEY, trigger_at BIGINT NOT NULL, version BIGINT NOT NULL,
 namespace VARCHAR(64) NOT NULL, application VARCHAR(64) NOT NULL,
 callback VARCHAR(128) NOT NULL, handler_version INT NOT NULL, recovery BOOLEAN NOT NULL DEFAULT FALSE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX idx_schedule_due ON kairos_schedule(trigger_at,task_id);
CREATE TABLE kairos_idempotency (
 namespace VARCHAR(64) NOT NULL, idempotency_key VARCHAR(128) NOT NULL,
 task_id VARCHAR(36) NOT NULL, request_hash VARCHAR(64), receipt_json MEDIUMTEXT,
 created_at BIGINT NOT NULL, PRIMARY KEY(namespace,idempotency_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_group_runtime (
 id VARCHAR(36) PRIMARY KEY, namespace VARCHAR(64) NOT NULL, application VARCHAR(64) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_task_archive (
 task_id VARCHAR(36) PRIMARY KEY, task_json MEDIUMTEXT NOT NULL, archived_at BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_attempt_archive (
 id VARCHAR(36) PRIMARY KEY, task_id VARCHAR(36) NOT NULL, evidence_json MEDIUMTEXT NOT NULL, created_at BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_event_archive (
 id VARCHAR(36) PRIMARY KEY, task_id VARCHAR(36) NOT NULL, evidence_json MEDIUMTEXT NOT NULL, created_at BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
INSERT INTO kairos_schedule(task_id,trigger_at,version,namespace,application,callback,handler_version)
 SELECT id,next_trigger_at,version,namespace,application,callback,handler_version FROM kairos_task WHERE status IN ('WAITING','RETRY_WAIT');
-- Legacy hashes are populated lazily from retained task/archive using normalized Java records.
-- Cleanup writes compact receipt/hash before removing the source task. No payload is duplicated here.
INSERT INTO kairos_idempotency(namespace,idempotency_key,task_id,created_at)
 SELECT namespace,idempotency_key,id,created_at FROM kairos_task;
CREATE INDEX idx_task_group_active ON kairos_task(namespace,application,status);
-- Java UUID.nameUUIDFromBytes(namespace + NUL + application), UUID version 3.
INSERT INTO kairos_group_runtime(id,namespace,application)
 SELECT CONCAT(SUBSTRING(h,1,8),'-',SUBSTRING(h,9,4),'-3',SUBSTRING(h,14,3),'-',SUBSTRING('89ab',1+(CONV(SUBSTRING(h,17,1),16,10)&3),1),SUBSTRING(h,18,3),'-',SUBSTRING(h,21,12)),namespace,application
 FROM (SELECT namespace,application,MD5(CONCAT(namespace,CHAR(0),application)) h FROM kairos_task GROUP BY namespace,application) groups_to_lock;

CREATE INDEX idx_schedule_group ON kairos_schedule(namespace,application,recovery);

CREATE INDEX idx_task_cleanup ON kairos_task(status,finished_at,id);
CREATE INDEX idx_attempt_archive_task ON kairos_attempt_archive(task_id,created_at,id);
CREATE INDEX idx_event_archive_task ON kairos_event_archive(task_id,created_at,id);

-- Late evidence remains independent of normal completion and of live task retention.
CREATE TABLE kairos_attempt_evidence (
 attempt_id VARCHAR(36) NOT NULL, task_id VARCHAR(36) NOT NULL,
 result_hash VARCHAR(64) NOT NULL, result_json MEDIUMTEXT NOT NULL, received_at BIGINT NOT NULL,
 PRIMARY KEY(attempt_id,result_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX idx_evidence_task ON kairos_attempt_evidence(task_id,received_at,attempt_id);

-- Optional explicit archive-retention scan; idempotency tombstones are not purged.
CREATE INDEX idx_task_archive_retention ON kairos_task_archive(archived_at,task_id);
