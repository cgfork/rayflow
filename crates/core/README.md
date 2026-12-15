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

Set `cpu_cores` and `memory_bytes` directly in `settings.config` as positive
integers. For GPU jobs, also set `gpu_memory_bytes` to a positive integer.
Omitting it reserves zero GPU memory.

Dispatch copies the selected configuration, resource requirements and
validated `node_config.lease` into the job. The lease must represent at least
one millisecond and fit timestamp arithmetic. Dispatch leaves `expired_at` unset.

Jobs with identical CPU, memory and GPU memory requirements share one
`resource_profile`. The job's `profile_id` references `resource_profile.uuid`.
The job also retains its numeric resource requirements. Each job has its own
signed integer `priority`, which defaults to zero.

## Database backend

Core requires one database feature. MySQL is the default. Use
`--no-default-features --features pg` for PostgreSQL. With PostgreSQL, the profile
upsert uses Toasty's generated query. The MySQL path uses `ON DUPLICATE KEY UPDATE`.

Set `DATABASE_URL` to the dedicated core database and run `crates/core/init-db.sh`
from the workspace root. The script selects the feature from the URL. MySQL
initialization can create the database. PostgreSQL initialization applies the
schema to an existing database. PostgreSQL stores unsigned values in signed
`BIGINT` columns and accepts values up to `i64::MAX`.

## Upgrading a core MySQL database

Set `DATABASE_URL` to the dedicated core MySQL database and run
`crates/core/init-db.sh` from the workspace root. The server uses a different
schema.

Migration 4 backfills jobs using top-level resource fields from the stored
configuration and the original node version. If MySQL reports an invalid use of
NULL, inspect the unresolved jobs with the following query.

```sql
SELECT uuid, task_id, config FROM job WHERE lease_ms IS NULL;
```

For each unresolved job, verify its original requirements, set
`required_cpu_cores`, `required_memory_bytes`, `required_gpu_memory_bytes` and
`lease_ms` together, then rerun the initializer. Preserve any existing
`expired_at`. The migration skips rows whose lease is already set.

Migration 5 creates a profile for each distinct set of job requirements,
links existing jobs to their profile UUIDs and initializes priority to zero.
It preserves job timestamps and existing leases.
