-- Optional. Run manually in the business database, beside the order table.
CREATE TABLE kairos_outbox (
 id VARCHAR(36) NOT NULL PRIMARY KEY,
 namespace VARCHAR(64) NOT NULL,
 application VARCHAR(64) NOT NULL,
 idempotency_key VARCHAR(128) NOT NULL,
 business_key VARCHAR(128) NOT NULL,
 task_type VARCHAR(128) NOT NULL,
 scheduled_at BIGINT NOT NULL,
 request_json MEDIUMTEXT NOT NULL,
 status VARCHAR(16) NOT NULL,
 retry_count INT NOT NULL DEFAULT 0,
 next_retry_at BIGINT NOT NULL,
 lease_owner VARCHAR(36),
 lease_until BIGINT,
 task_id VARCHAR(36),
 last_error VARCHAR(128),
 created_at BIGINT NOT NULL,
 updated_at BIGINT NOT NULL,
 UNIQUE KEY uk_outbox_submission (namespace,idempotency_key),
 KEY idx_outbox_due (namespace,application,status,next_retry_at,id),
 KEY idx_outbox_lease (namespace,application,status,lease_until,id),
 KEY idx_outbox_sent (namespace,application,status,updated_at,id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX idx_outbox_audit ON kairos_outbox(namespace,application,scheduled_at,id);
