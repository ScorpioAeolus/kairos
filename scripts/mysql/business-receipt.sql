-- Optional. Must use the same transaction and datasource as the business change.
CREATE TABLE kairos_execution_receipt (
 namespace VARCHAR(64) NOT NULL,
 application VARCHAR(64) NOT NULL,
 operation_key VARCHAR(192) NOT NULL,
 task_id VARCHAR(36) NOT NULL,
 attempt_id VARCHAR(64) NOT NULL,
 business_key VARCHAR(128) NOT NULL,
 task_type VARCHAR(128) NOT NULL,
 result_json TEXT,
 completed_at BIGINT,
 PRIMARY KEY(namespace,application,operation_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX idx_receipt_task ON kairos_execution_receipt(namespace,application,task_id);
