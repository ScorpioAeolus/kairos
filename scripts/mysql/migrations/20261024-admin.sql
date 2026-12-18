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
