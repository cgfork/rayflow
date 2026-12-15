-- Skip the ALTER if MySQL committed it before the migration was recorded
-- or if the database was initialized from core.sql.
SET @rayflow_migration_sql = IF(
    EXISTS(SELECT 1 FROM information_schema.STATISTICS
           WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'job'
             AND INDEX_NAME = 'idx_job_scheduled_profile'),
    'SELECT 1',
    'ALTER TABLE job ADD KEY idx_job_scheduled_profile (status, profile_id, priority DESC, id)'
);
-- #[toasty::breakpoint]
PREPARE rayflow_migration FROM @rayflow_migration_sql;
-- #[toasty::breakpoint]
EXECUTE rayflow_migration;
-- #[toasty::breakpoint]
DEALLOCATE PREPARE rayflow_migration;
