-- Candidate MySQL8 separate execution scheduling ledger. Explicit migration only.
-- Not a Manager readiness table, source schema repository or Airflow metadata DB.
-- Do not truncate/rebind/delete a slot during retry/clear/recovery. A new release,
-- hour or input revision for the SAME DAG Run conflicts; it does not grant a run.
-- Input payloads must be bounded canonical nonsecret JSON; regional ACL/encryption,
-- retention and authenticated remote digest lookup remain integration gates.
CREATE TABLE cdc_cloud_schedule_slot (
    slot_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_json MEDIUMTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    binding_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    plan_json MEDIUMTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (slot_key),
    KEY ix_schedule_binding (binding_digest)
) ENGINE=InnoDB;
-- No FK to cdc_cloud_run: slot must exist BEFORE intent/leases/remote submission.
