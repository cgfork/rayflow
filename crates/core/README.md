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
      "cpu_millicores": 250,
      "memory_bytes": 1073741824
    }
  }
}
```

The image must be a nonblank string. The optional `command` and `env` fields
are arrays of strings. The job keeps the complete JSON, including additional keys.

Set `cpu_millicores` and `memory_bytes` directly in `settings.config` as
positive integers. Use `250` for a quarter of a CPU core. For GPU jobs, set
`gpu_memory_bytes` to the memory required on one device. Omitting it reserves
zero GPU memory.

Dispatch copies the selected configuration, resource requirements and
validated `node_config.lease` into the job. The lease must represent at least
one millisecond and fit timestamp arithmetic. Dispatch leaves `expired_at` unset.

Dispatch rounds each request up to the smallest fitting tier and stores the
result as `job.spec`. CPU tiers start at `0.1c`, `0.25c`, `0.5c`, `1c`, `1.5c`,
`2c`, `3c`, and `4c`. Host and GPU memory use the same binary tiers, starting
at `256m`, `512m`, `1g`, `1.5g`, and `2g`. Tiers double above 64 cores or
64 GiB. A job requesting 900 millicores, 4.5 GiB of host memory, and 15 GiB of
GPU memory has spec `1c5g1x16gv`. A CPU-only job omits the GPU suffix.

The scheduler groups scheduled jobs by priority and spec. It prefers higher
priorities among fitting groups and locks jobs from the selected group in job
ID order. The job's `required_*` fields retain the exact CPU, host memory, and
GPU memory requests for active capacity accounting and GPU placement. Each job
has a signed integer `priority` that defaults to zero.

## Database backend

Core requires one database feature. MySQL is the default. Use
`--no-default-features --features pg` for PostgreSQL.

Set `DATABASE_URL` to the dedicated core database and run `crates/core/init-db.sh`
from the workspace root. The script selects the feature from the URL. MySQL
initialization can create the database. PostgreSQL initialization applies the
schema to an existing database. PostgreSQL stores unsigned values in signed
`BIGINT` columns and accepts values up to `i64::MAX`.

The resource-spec schema is a breaking change. Initialize it in a fresh core
database when moving from an earlier job schema.
