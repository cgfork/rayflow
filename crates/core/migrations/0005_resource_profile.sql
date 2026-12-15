CREATE TABLE IF NOT EXISTS resource_profile (
    id               BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    uuid             VARCHAR(36)     NOT NULL,
    cpu_cores        INT UNSIGNED    NOT NULL,
    memory_bytes     BIGINT UNSIGNED NOT NULL,
    gpu_memory_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE KEY uk_resource_profile_uuid (uuid),
    UNIQUE KEY uk_resource_profile_resources (cpu_cores, memory_bytes, gpu_memory_bytes)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'shared job resource requirements';
-- #[toasty::breakpoint]

-- MySQL commits each ALTER separately. Skip completed steps on retry and
-- when the database was initialized from core.sql.
SET @rayflow_migration_sql = IF(
    EXISTS(SELECT 1 FROM information_schema.COLUMNS
           WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'job' AND COLUMN_NAME = 'profile_id'),
    'SELECT 1',
    'ALTER TABLE job ADD COLUMN profile_id VARCHAR(36) NULL AFTER task_id,
                     ADD COLUMN priority INT NOT NULL DEFAULT 0 AFTER profile_id'
);
-- #[toasty::breakpoint]
PREPARE rayflow_migration FROM @rayflow_migration_sql;
-- #[toasty::breakpoint]
EXECUTE rayflow_migration;
-- #[toasty::breakpoint]
DEALLOCATE PREPARE rayflow_migration;
-- #[toasty::breakpoint]

-- Generate UUIDs after grouping. The job snapshots already include all overrides.
INSERT INTO resource_profile (uuid, cpu_cores, memory_bytes, gpu_memory_bytes)
SELECT UUID(), r.cpu, r.ram, r.gpu
FROM (
    SELECT DISTINCT required_cpu_cores AS cpu, required_memory_bytes AS ram,
                    required_gpu_memory_bytes AS gpu
    FROM job WHERE profile_id IS NULL
) r
ON DUPLICATE KEY UPDATE id = id;
-- #[toasty::breakpoint]
UPDATE job j
JOIN resource_profile p ON p.cpu_cores = j.required_cpu_cores
    AND p.memory_bytes = j.required_memory_bytes
    AND p.gpu_memory_bytes = j.required_gpu_memory_bytes
SET j.profile_id = p.uuid, j.updated_at = j.updated_at
WHERE j.profile_id IS NULL;
-- #[toasty::breakpoint]

SET @rayflow_migration_sql = IF(
    EXISTS(SELECT 1 FROM information_schema.TABLE_CONSTRAINTS
           WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'job'
             AND CONSTRAINT_NAME = 'fk_job_resource_profile'),
    'SELECT 1',
    'ALTER TABLE job MODIFY COLUMN profile_id VARCHAR(36) NOT NULL COMMENT ''resource profile uuid'',
                     ADD KEY idx_job_profile_id (profile_id),
                     ADD CONSTRAINT fk_job_resource_profile FOREIGN KEY (profile_id) REFERENCES resource_profile (uuid)'
);
-- #[toasty::breakpoint]
PREPARE rayflow_migration FROM @rayflow_migration_sql;
-- #[toasty::breakpoint]
EXECUTE rayflow_migration;
-- #[toasty::breakpoint]
DEALLOCATE PREPARE rayflow_migration;
