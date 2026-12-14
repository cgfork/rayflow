# Rayflow core

## Job requirements

The core dispatcher decodes the selected, merged `settings.config` as
[`DockerSettings`](src/graph/domain/settings/docker.rs). A CPU-only node can
use the following settings.

```json
{
  "settings": {
    "config": {
      "image": "worker",
      "command": ["run"],
      "env": ["MODE=batch"],
      "timeout": "30s",
      "cpu_cores": 2,
      "memory_bytes": 1073741824
    }
  }
}
```

The image must be a nonblank string. The optional `command` and `env` fields
are arrays of strings. The job keeps the complete JSON, including additional keys.

CPU cores and memory bytes must be positive integers. For GPU jobs, set
`gpu_memory_bytes` to a positive integer. Omitting it reserves zero GPU
memory. Dispatch still reads previously published nested `resource` fields.
Top-level values take precedence for each field.

Dispatch copies the selected configuration, resource requirements and
validated `node_config.lease` into the job. The lease must represent at least
one millisecond and fit timestamp arithmetic. Dispatch leaves `expired_at` unset.

## Upgrading a core database

Set `DATABASE_URL` to the dedicated core MySQL database and run
`crates/core/init-db.sh` from the workspace root. The server uses a different
schema.

Migration 4 backfills jobs using the stored configuration and the original
node version. If MySQL reports an invalid use of NULL, inspect the unresolved
jobs with the following query.

```sql
SELECT uuid, task_id, config FROM job WHERE lease_ms IS NULL;
```

For each unresolved job, verify its original requirements, set
`required_cpu_cores`, `required_memory_bytes`, `required_gpu_memory_bytes` and
`lease_ms` together, then rerun the initializer. Preserve any existing
`expired_at`. The migration skips rows whose lease is already set.
