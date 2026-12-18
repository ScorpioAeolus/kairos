-- Optional. Execute manually on the same business writer as kairos_outbox.
CREATE TABLE kairos_audit_progress (
 namespace VARCHAR(64) NOT NULL,
 application VARCHAR(64) NOT NULL,
 lease_owner VARCHAR(36),
 lease_until BIGINT NOT NULL DEFAULT 0,
 next_at BIGINT NOT NULL DEFAULT 0,
 window_until BIGINT NOT NULL,
 cursor_at BIGINT NOT NULL,
 cursor_id VARCHAR(36) NOT NULL,
 retry_turn BOOLEAN NOT NULL DEFAULT FALSE,
 scan_after BIGINT NOT NULL DEFAULT 0,
 last_commit_at BIGINT,
 last_complete_at BIGINT,
 consecutive_errors INT NOT NULL DEFAULT 0,
 PRIMARY KEY(namespace,application)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE kairos_audit_issue (
 namespace VARCHAR(64) NOT NULL,
 application VARCHAR(64) NOT NULL,
 outbox_id VARCHAR(36) NOT NULL,
 task_id VARCHAR(36),
 scheduled_at BIGINT NOT NULL,
 state VARCHAR(16) NOT NULL,
 first_finding VARCHAR(40) NOT NULL,
 finding VARCHAR(40) NOT NULL,
 requires_proof BOOLEAN NOT NULL,
 first_seen_at BIGINT NOT NULL,
 last_seen_at BIGINT NOT NULL,
 observations BIGINT NOT NULL,
 retry_at BIGINT NOT NULL,
 resolved_at BIGINT,
 PRIMARY KEY(namespace,application,outbox_id),
 KEY idx_audit_retry(namespace,application,state,retry_at,outbox_id),
 KEY idx_audit_open(namespace,application,state,first_seen_at,outbox_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
