-- MySQL commits DDL before Toasty records the migration. Skip the column on retry or after a schema import.
SET @rayflow_migration_sql = IF(
    EXISTS(SELECT 1 FROM information_schema.COLUMNS
           WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'job'
             AND COLUMN_NAME = 'config'),
    'SELECT 1',
    'ALTER TABLE job ADD COLUMN config JSON NOT NULL DEFAULT (CAST(''null'' AS JSON)) COMMENT ''effective node configuration at dispatch'' AFTER status'
);
-- #[toasty::breakpoint]
PREPARE rayflow_migration FROM @rayflow_migration_sql;
-- #[toasty::breakpoint]
EXECUTE rayflow_migration;
-- #[toasty::breakpoint]
DEALLOCATE PREPARE rayflow_migration;
