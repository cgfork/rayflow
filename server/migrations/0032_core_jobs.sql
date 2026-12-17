-- MySQL DDL commits before its migration record is written. All job columns
-- change in one ALTER so a retry can skip the completed statement.
SET @rayflow_migration_sql = IF(
    EXISTS(SELECT 1 FROM information_schema.COLUMNS
           WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'job' AND COLUMN_NAME = 'spec'),
    'SELECT 1',
    'ALTER TABLE job
        ADD COLUMN spec VARCHAR(64) COLLATE utf8mb4_bin NOT NULL DEFAULT '''',
        ADD COLUMN priority INT NOT NULL DEFAULT 0,
        ADD COLUMN config JSON NOT NULL DEFAULT (CAST(''null'' AS JSON)),
        ADD COLUMN lease_ms BIGINT UNSIGNED NOT NULL DEFAULT 0,
        ADD COLUMN required_cpu_millicores BIGINT UNSIGNED NOT NULL DEFAULT 0,
        MODIFY COLUMN node_run_id CHAR(36) NULL,
        MODIFY COLUMN node_config_id CHAR(36) NULL,
        MODIFY COLUMN run_config_id CHAR(36) NULL,
        ADD KEY idx_job_scheduled_spec (status, spec, priority DESC, id)'
);
-- #[toasty::breakpoint]
PREPARE rayflow_migration FROM @rayflow_migration_sql;
-- #[toasty::breakpoint]
EXECUTE rayflow_migration;
-- #[toasty::breakpoint]
DEALLOCATE PREPARE rayflow_migration;
-- #[toasty::breakpoint]
CREATE TABLE IF NOT EXISTS job_result (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    uuid VARCHAR(36) NOT NULL,
    job_id VARCHAR(36) NOT NULL,
    action VARCHAR(16) NOT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_job_result_uuid (uuid),
    KEY idx_job_result_job_id (job_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
