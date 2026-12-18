-- Optional center writer only. Apply before enabling kairos.server.operations-enabled.
CREATE TABLE kairos_ops_feed (
 namespace VARCHAR(64) NOT NULL, application VARCHAR(64) NOT NULL,
 received_at BIGINT NOT NULL, completed_at BIGINT NOT NULL,
 PRIMARY KEY(namespace,application)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE kairos_ops_issue (
 namespace VARCHAR(64) NOT NULL, application VARCHAR(64) NOT NULL,
 outbox_id VARCHAR(36) NOT NULL, task_id VARCHAR(36), revision BIGINT NOT NULL,
 state VARCHAR(16) NOT NULL, finding VARCHAR(40) NOT NULL, first_seen_at BIGINT NOT NULL,
 last_seen_at BIGINT NOT NULL, assignee VARCHAR(128),
 PRIMARY KEY(namespace,application,outbox_id),
 KEY idx_ops_state(namespace,application,state,first_seen_at,outbox_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE kairos_ops_node (
 node_id VARCHAR(36) PRIMARY KEY, sharded BOOLEAN NOT NULL,
 last_scan BIGINT NOT NULL, pending INT NOT NULL, failures BIGINT NOT NULL,
 heartbeat BIGINT NOT NULL, KEY idx_ops_heartbeat(heartbeat)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
