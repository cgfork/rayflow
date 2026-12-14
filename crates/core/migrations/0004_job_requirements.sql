-- MySQL commits DDL before Toasty records the migration. Allow retry after
-- repairing legacy rows, or after importing core.sql directly.
SET @rayflow_migration_sql = IF(
    EXISTS(SELECT 1 FROM information_schema.COLUMNS
           WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'job' AND COLUMN_NAME = 'lease_ms'),
    'SELECT 1',
    'ALTER TABLE job ADD COLUMN lease_ms BIGINT UNSIGNED NULL AFTER config'
);
-- #[toasty::breakpoint]
PREPARE rayflow_migration FROM @rayflow_migration_sql;
-- #[toasty::breakpoint]
EXECUTE rayflow_migration;
-- #[toasty::breakpoint]
DEALLOCATE PREPARE rayflow_migration;
-- #[toasty::breakpoint]

-- Recover the lease only from the exact effective config of the original
-- node version. Never re-evaluate annotations against current run settings.
UPDATE job j
JOIN task t ON t.uuid = j.task_id
JOIN node_run n ON n.id = t.node_run_id
JOIN (
    -- Flat settings take precedence over the original nested resource fields.
    SELECT node_id, version, config, lease,
           COALESCE(config->'$.cpu_cores', config->'$.resource.cpu_cores') AS cpu,
           COALESCE(config->'$.memory_bytes', config->'$.resource.memory_bytes') AS ram,
           COALESCE(config->'$.gpu_memory_bytes', config->'$.resource.gpu_memory_bytes') AS gpu
    FROM node_config
) c ON c.node_id = n.node_id AND c.version = n.version AND c.config = j.config
SET j.lease_ms = c.lease,
    j.required_cpu_cores = c.cpu,
    j.required_memory_bytes = c.ram,
    j.required_gpu_memory_bytes = COALESCE(NULLIF(JSON_UNQUOTE(c.gpu), 'null'), 0),
    j.updated_at = j.updated_at
WHERE j.lease_ms IS NULL
  AND c.lease BETWEEN 1 AND TIMESTAMPDIFF(MICROSECOND, UTC_TIMESTAMP(6), '9999-12-30 22:00:00') DIV 1000
  AND JSON_TYPE(c.cpu) = 'INTEGER'
  AND c.cpu BETWEEN 1 AND 4294967295
  AND JSON_TYPE(c.ram) IN ('INTEGER', 'UNSIGNED INTEGER')
  AND c.ram > 0
  AND (c.gpu IS NULL OR JSON_TYPE(c.gpu) = 'NULL'
       OR (JSON_TYPE(c.gpu) IN ('INTEGER', 'UNSIGNED INTEGER') AND c.gpu > 0))
  AND NOT EXISTS (
      SELECT 1 FROM node_config other
      WHERE other.node_id = n.node_id AND other.version = n.version
        AND other.config = j.config AND NOT (other.lease <=> c.lease)
  );
-- #[toasty::breakpoint]

-- Stop on unresolved legacy rows. Supply their verified lease and resource
-- requirements explicitly before retrying, without restarting any expiry.
ALTER TABLE job
    MODIFY COLUMN lease_ms BIGINT UNSIGNED NOT NULL COMMENT 'pinned lifetime per delivery in milliseconds',
    MODIFY COLUMN required_cpu_cores INT UNSIGNED NOT NULL COMMENT 'CPU requirement in cores',
    MODIFY COLUMN required_memory_bytes BIGINT UNSIGNED NOT NULL COMMENT 'memory requirement in bytes';
