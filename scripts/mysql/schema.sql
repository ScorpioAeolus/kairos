-- MANUAL INITIALIZATION ONLY. Select an EMPTY database first; no CREATE DATABASE.
-- Apply manually to a database selected by the operator. This script never creates a database.
-- MySQL 8.0+, UTF-8; UTC epoch milliseconds are used for timestamps.
CREATE TABLE kairos_task (
 id VARCHAR(36) NOT NULL PRIMARY KEY,
 namespace VARCHAR(64) NOT NULL,
 application VARCHAR(64) NOT NULL,
 callback VARCHAR(128) NOT NULL,
 handler_version INT NOT NULL,
 business_key VARCHAR(128) NOT NULL,
 idempotency_key VARCHAR(128) NOT NULL,
 request_json MEDIUMTEXT NOT NULL,
 scheduled_at BIGINT NOT NULL,
 next_trigger_at BIGINT NOT NULL,
 status VARCHAR(24) NOT NULL,
 version BIGINT NOT NULL,
 attempts INT NOT NULL,
 current_attempt_id VARCHAR(36),
 started_at BIGINT,
 finished_at BIGINT,
 created_at BIGINT NOT NULL,
 UNIQUE (namespace, idempotency_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX idx_task_schedule ON kairos_task(status, next_trigger_at, id);
CREATE INDEX idx_task_business ON kairos_task(namespace, application, business_key, created_at, id);
CREATE TABLE kairos_task_attempt (
 id VARCHAR(36) NOT NULL PRIMARY KEY,
 task_id VARCHAR(36) NOT NULL,
 token VARCHAR(36) NOT NULL,
 instance_id VARCHAR(64) NOT NULL,
 status VARCHAR(24) NOT NULL,
 lease_until BIGINT NOT NULL,
 execution_deadline_at BIGINT,
 recovery BOOLEAN NOT NULL DEFAULT FALSE,
 started_at BIGINT,
 finished_at BIGINT,
 result_json TEXT,
 created_at BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX idx_attempt_lease ON kairos_task_attempt(status, lease_until, id);
CREATE INDEX idx_attempt_task ON kairos_task_attempt(task_id, created_at, id);
CREATE TABLE kairos_executor (
 instance_id VARCHAR(64) NOT NULL PRIMARY KEY,
 namespace VARCHAR(64) NOT NULL,
 application VARCHAR(64) NOT NULL,
 registration_json TEXT NOT NULL,
 last_heartbeat BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX idx_executor_scope ON kairos_executor(namespace, application, last_heartbeat);
CREATE TABLE kairos_task_event (
 id VARCHAR(36) NOT NULL PRIMARY KEY,
 task_id VARCHAR(36) NOT NULL,
 attempt_id VARCHAR(36),
 event_type VARCHAR(32) NOT NULL,
 detail VARCHAR(2000) NOT NULL,
 created_at BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX idx_event_task ON kairos_task_event(task_id, created_at, id);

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

CREATE INDEX idx_task_group_active ON kairos_task(namespace,application,status);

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

CREATE TABLE kairos_admin_namespace (id VARCHAR(128) PRIMARY KEY, title VARCHAR(255) NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_admin_user (id VARCHAR(36) PRIMARY KEY, username VARCHAR(128) NOT NULL UNIQUE, password_hash VARCHAR(100) NOT NULL, enabled BOOLEAN NOT NULL, administrator BOOLEAN NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_admin_role (id VARCHAR(36) PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_admin_permission (role_id VARCHAR(36) NOT NULL, permission VARCHAR(80) NOT NULL, PRIMARY KEY(role_id,permission)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_admin_user_role (user_id VARCHAR(36) NOT NULL, role_id VARCHAR(36) NOT NULL, PRIMARY KEY(user_id,role_id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_admin_user_group (user_id VARCHAR(36) NOT NULL, group_id VARCHAR(36) NOT NULL, PRIMARY KEY(user_id,group_id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_admin_session (token_hash VARCHAR(64) PRIMARY KEY, user_id VARCHAR(36) NOT NULL, csrf VARCHAR(64) NOT NULL, expires_at BIGINT NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_admin_group (id VARCHAR(36) PRIMARY KEY, namespace VARCHAR(128) NOT NULL, application VARCHAR(128) NOT NULL, title VARCHAR(255) NOT NULL, accepting BOOLEAN NOT NULL, dispatching BOOLEAN NOT NULL, max_in_flight INT NOT NULL, weight INT NOT NULL, max_per_executor INT NOT NULL, hosts TEXT NOT NULL, UNIQUE(namespace,application)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_admin_credential (id VARCHAR(36) PRIMARY KEY, group_id VARCHAR(36) NOT NULL, name VARCHAR(128) NOT NULL, token_hash VARCHAR(64) NOT NULL UNIQUE, permissions TEXT NOT NULL, secret_cipher TEXT NOT NULL, previous_cipher TEXT, previous_until BIGINT, previous_token_hash VARCHAR(64), expires_at BIGINT, enabled BOOLEAN NOT NULL, created_at BIGINT NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE kairos_admin_audit (id VARCHAR(36) PRIMARY KEY, actor VARCHAR(128) NOT NULL, action VARCHAR(100) NOT NULL, target VARCHAR(255) NOT NULL, created_at BIGINT NOT NULL, detail TEXT NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX idx_admin_audit_time ON kairos_admin_audit(created_at,id);

CREATE INDEX idx_admin_session_expiry ON kairos_admin_session(expires_at,token_hash);
CREATE INDEX idx_admin_previous_token ON kairos_admin_credential(previous_token_hash,previous_until);

CREATE INDEX idx_schedule_scan ON kairos_schedule(namespace,application,recovery,trigger_at,task_id);
CREATE INDEX idx_task_admission ON kairos_task(status,namespace,application,current_attempt_id);
