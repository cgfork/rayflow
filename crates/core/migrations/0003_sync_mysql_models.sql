-- Toasty's MySQL default for Uuid is VARCHAR(36). The job agent_id
-- model field explicitly uses CHAR(36).
ALTER TABLE graph
    MODIFY COLUMN uuid VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'graph identifier shared by its versions';
-- #[toasty::breakpoint]

ALTER TABLE graph_draft
    MODIFY COLUMN uuid VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'graph identifier';
-- #[toasty::breakpoint]

ALTER TABLE run
    MODIFY COLUMN uuid VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'run unique identifier',
    MODIFY COLUMN data_id VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'data unique identifier',
    MODIFY COLUMN graph_id VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'graph unique identifier';
-- #[toasty::breakpoint]

ALTER TABLE run_config
    MODIFY COLUMN uuid VARCHAR(36) NOT NULL COMMENT 'stable run config identity',
    MODIFY COLUMN run_id VARCHAR(36) NULL DEFAULT NULL COMMENT 'owning run uuid';
-- #[toasty::breakpoint]

ALTER TABLE node_run
    MODIFY COLUMN uuid VARCHAR(36) NOT NULL COMMENT 'stable node-run identity',
    MODIFY COLUMN run_id VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'owning run uuid',
    MODIFY COLUMN data_id VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'data unique identifier',
    MODIFY COLUMN graph_id VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'graph unique identifier',
    MODIFY COLUMN node_id VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'node unique identifier';
-- #[toasty::breakpoint]

ALTER TABLE task
    MODIFY COLUMN uuid VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'task unique identifier',
    MODIFY COLUMN data_id VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'data unique identifier',
    MODIFY COLUMN graph_id VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'graph unique identifier',
    MODIFY COLUMN node_id VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'node unique identifier';
-- #[toasty::breakpoint]

ALTER TABLE node_config
    MODIFY COLUMN uuid VARCHAR(36) NOT NULL COMMENT 'stable node config identity',
    MODIFY COLUMN node_id VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'owning node identifier';
-- #[toasty::breakpoint]

ALTER TABLE job
    MODIFY COLUMN uuid VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'job unique identifier',
    MODIFY COLUMN task_id VARCHAR(36) NOT NULL DEFAULT '' COMMENT 'task unique identifier';
-- #[toasty::breakpoint]

CREATE TABLE IF NOT EXISTS agent_instance (
    id               BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    uuid             VARCHAR(36)     NOT NULL,
    cpu_cores        INT UNSIGNED    NOT NULL,
    memory_bytes     BIGINT UNSIGNED NOT NULL,
    gpu_memory_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    gpu_devices      JSON            NULL,
    active_jobs      INT UNSIGNED    NOT NULL,
    first_seen_at    DATETIME(6)     NOT NULL,
    last_seen_at     DATETIME(6)     NOT NULL,
    online_until     DATETIME(6)     NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_agent_instance_uuid (uuid),
    KEY idx_agent_instance_online_until (online_until)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'agent capacity and liveness';
-- #[toasty::breakpoint]

CREATE TABLE IF NOT EXISTS job_result (
    id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'monotonic event offset',
    uuid       VARCHAR(36)     NOT NULL COMMENT 'unique event identifier',
    job_id     VARCHAR(36)     NOT NULL COMMENT 'UUID of the job that reported the result',
    action     VARCHAR(16)     NOT NULL COMMENT 'Yield, Succeed, Fail, Terminate, or Cancel',
    created_at DATETIME(6)     NOT NULL COMMENT 'event creation timestamp',
    PRIMARY KEY (id),
    UNIQUE KEY uk_job_result_uuid (uuid),
    KEY idx_job_result_job_id (job_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'append-only job result events';
