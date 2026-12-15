-- Rayflow core MySQL schema.

CREATE TABLE IF NOT EXISTS graph (
    id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment primary key',
    uuid       VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'graph identifier shared by its versions',
    name       VARCHAR(255)    NOT NULL DEFAULT '' COMMENT 'graph name',
    version    BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'graph version',
    graph      JSON            NOT NULL COMMENT 'serialized graph definition including nodes and edges',
    updated_at DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6) COMMENT 'last update timestamp',
    updated_by VARCHAR(64)     NOT NULL DEFAULT '' COMMENT 'last updater of the record',
    created_at DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'creation timestamp',
    created_by VARCHAR(64)     NOT NULL DEFAULT '' COMMENT 'creator of the record',
    PRIMARY KEY (id),
    UNIQUE KEY uk_graph_uuid_version (uuid, version),
    KEY idx_graph_uuid (uuid)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'versioned graph definitions with audit metadata';

CREATE TABLE IF NOT EXISTS graph_draft (
    id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment primary key',
    uuid       VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'graph identifier',
    name       VARCHAR(255)    NOT NULL DEFAULT '' COMMENT 'graph name',
    graph      JSON            NOT NULL COMMENT 'serialized editable graph definition including nodes and edges',
    updated_at DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6) COMMENT 'last update timestamp',
    updated_by VARCHAR(64)     NOT NULL DEFAULT '' COMMENT 'last updater of the record',
    created_at DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'creation timestamp',
    created_by VARCHAR(64)     NOT NULL DEFAULT '' COMMENT 'creator of the record',
    PRIMARY KEY (id),
    UNIQUE KEY uk_graph_draft_uuid (uuid)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'editable graph drafts with audit metadata';

CREATE TABLE IF NOT EXISTS run (
    id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment primary key',
    uuid       VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'run unique identifier',
    data_id    VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'data unique identifier',
    graph_id   VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'graph unique identifier',
    version    BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'graph version under execution',
    revision   BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'run revision, incremented on rerun/dryrun',
    created_at DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'creation timestamp',
    updated_at DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6) COMMENT 'last update timestamp',
    PRIMARY KEY (id),
    UNIQUE KEY uk_run_uuid (uuid),
    UNIQUE KEY uk_run_data_graph (data_id, graph_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'dag execution run, one row per (data_id, graph_id)';

CREATE TABLE IF NOT EXISTS run_config (
    id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment primary key',
    uuid       VARCHAR(36)     NOT NULL COMMENT 'stable run config identity',
    run_id     VARCHAR(36)     NULL DEFAULT NULL COMMENT 'owning run uuid',
    annotation JSON            NOT NULL COMMENT 'run annotation key/value map',
    created_at DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'creation timestamp',
    updated_at DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6) COMMENT 'last update timestamp',
    created_by VARCHAR(64)     NOT NULL DEFAULT '' COMMENT 'creator of the record',
    updated_by VARCHAR(64)     NOT NULL DEFAULT '' COMMENT 'last updater of the record',
    PRIMARY KEY (id),
    UNIQUE KEY uk_run_config_uuid (uuid),
    UNIQUE KEY uk_run_config_run_id (run_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'run annotation snapshots';

CREATE TABLE IF NOT EXISTS node_run (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment primary key',
    uuid        VARCHAR(36)     NOT NULL COMMENT 'stable node-run identity',
    run_id      VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'owning run uuid',
    data_id     VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'data unique identifier',
    graph_id    VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'graph unique identifier',
    version     BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'graph version used by the owning run',
    node_id     VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'node unique identifier',
    revision    BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'node revision, incremented on rerun/dryrun',
    status      VARCHAR(16)     NOT NULL DEFAULT 'Ready' COMMENT 'node status',
    ineffective INT UNSIGNED    NOT NULL DEFAULT 0 COMMENT 'invalidated by an upstream rerun or upgrade',
    created_at  DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'creation timestamp',
    updated_at  DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6) COMMENT 'last update timestamp',
    PRIMARY KEY (id),
    UNIQUE KEY uk_node_run_uuid (uuid),
    UNIQUE KEY uk_node_run_run_node_revision (run_id, node_id, revision),
    KEY idx_node_run_data_graph (data_id, graph_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'node status within a dag execution run, one row per revision';

CREATE TABLE IF NOT EXISTS task (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment task offset',
    uuid        VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'task unique identifier',
    data_id     VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'data unique identifier',
    graph_id    VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'graph unique identifier',
    node_id     VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'node unique identifier',
    node_run_id BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'numeric primary key of the owning node run',
    created_at  DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'creation timestamp',
    PRIMARY KEY (id),
    UNIQUE KEY uk_task_uuid (uuid),
    KEY idx_task_node_run_id (node_run_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'task record';

CREATE TABLE IF NOT EXISTS node_config (
    id               BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment primary key',
    uuid             VARCHAR(36)     NOT NULL COMMENT 'stable node config identity',
    node_id          VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'owning node identifier',
    version          BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'config version',
    name             VARCHAR(255)    COLLATE utf8mb4_bin NOT NULL DEFAULT 'default' COMMENT 'configuration name',
    annotation_match VARCHAR(255)    NOT NULL DEFAULT '' COMMENT 'run annotation match expression',
    config           JSON            NOT NULL COMMENT 'node configuration payload',
    lease            BIGINT UNSIGNED NULL COMMENT 'job lifetime in milliseconds',
    created_at       DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'creation timestamp',
    updated_at       DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6) COMMENT 'last update timestamp',
    created_by       VARCHAR(64)     NOT NULL DEFAULT '' COMMENT 'creator of the record',
    updated_by       VARCHAR(64)     NOT NULL DEFAULT '' COMMENT 'last updater of the record',
    PRIMARY KEY (id),
    UNIQUE KEY uk_node_config_uuid (uuid),
    UNIQUE KEY uk_node_config_node_version_name (node_id, version, name),
    KEY idx_node_config_node_id (node_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'named node configurations by version';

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

CREATE TABLE IF NOT EXISTS job (
    id                        BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment primary key',
    uuid                      VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'job unique identifier',
    task_id                   VARCHAR(36)     NOT NULL DEFAULT '' COMMENT 'task unique identifier',
    profile_id                VARCHAR(36)     NOT NULL COMMENT 'resource profile uuid',
    priority                  INT             NOT NULL DEFAULT 0,
    status                    VARCHAR(16)     NOT NULL DEFAULT 'Scheduled' COMMENT 'Scheduled, Polled, Yielded, Succeeded, Failed, or Terminated',
    config                    JSON            NOT NULL DEFAULT (CAST('null' AS JSON)) COMMENT 'effective node configuration at dispatch',
    lease_ms                  BIGINT UNSIGNED NOT NULL COMMENT 'pinned lifetime per delivery in milliseconds',
    required_cpu_cores        INT UNSIGNED    NOT NULL COMMENT 'CPU requirement in cores',
    required_memory_bytes     BIGINT UNSIGNED NOT NULL COMMENT 'memory requirement in bytes',
    required_gpu_memory_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'GPU memory requirement in bytes',
    assigned_gpu_cdi_device   VARCHAR(255)    COLLATE utf8mb4_bin NULL,
    agent_id                  CHAR(36)        NULL COMMENT 'agent assigned to execute the job',
    polled_at                 DATETIME(6)     NULL COMMENT 'most recent delivery to the agent',
    expired_at                DATETIME(6)     NULL COMMENT 'job runtime expiry set on delivery',
    created_at                DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'creation timestamp',
    updated_at                DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6) COMMENT 'last update timestamp',
    PRIMARY KEY (id),
    UNIQUE KEY uk_job_uuid (uuid),
    KEY idx_job_profile_id (profile_id),
    CONSTRAINT fk_job_resource_profile FOREIGN KEY (profile_id) REFERENCES resource_profile (uuid),
    KEY idx_job_status (status),
    KEY idx_job_scheduled_profile (status, profile_id, priority DESC, id),
    KEY idx_job_agent_id (agent_id),
    KEY idx_job_polled_at (polled_at),
    KEY idx_job_expired_at (expired_at),
    KEY idx_job_task_id (task_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'job execution instance referencing its logical task';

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

CREATE TABLE IF NOT EXISTS poll_offset (
    name       VARCHAR(64)     NOT NULL COMMENT 'append-only log name',
    `offset`   BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'last acknowledged row offset',
    gap_since  DATETIME(6)     NULL DEFAULT NULL COMMENT 'when the current missing-id gap was first observed',
    updated_at DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6) COMMENT 'last update timestamp',
    PRIMARY KEY (name)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = 'global append-only log offset and gap state';
