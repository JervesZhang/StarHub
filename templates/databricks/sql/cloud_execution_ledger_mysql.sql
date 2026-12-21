-- Candidate MySQL 8 migration; explicit approval/migration required, no auto-DDL.
-- Independent execution ownership, NOT a data readiness or source schema table.
-- Use dedicated regional execution DB; all actors share it across workspace aliases
-- using the same UC metastore. InnoDB transactions/DictCursor required.
-- No TTL/automatic unlock. Failed/deleted/repaired runs require controlled recovery.
CREATE TABLE cdc_cloud_run (
    binding_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    binding_json LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    workspace_id BIGINT NOT NULL,
    run_id BIGINT NULL,
    status ENUM('INTENT','SUBMITTED','REMOTE_SUCCEEDED','FAILED','VERIFIED') NOT NULL,
    evidence_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (binding_digest),
    UNIQUE KEY uq_workspace_run (workspace_id,run_id)
) ENGINE=InnoDB;

CREATE TABLE cdc_cloud_target_lease (
    lease_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    target_identity VARCHAR(1024) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    owner_binding CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (lease_key),
    KEY ix_lease_owner (owner_binding),
    CONSTRAINT fk_cloud_lease_run FOREIGN KEY (owner_binding) REFERENCES cdc_cloud_run(binding_digest)
) ENGINE=InnoDB;
