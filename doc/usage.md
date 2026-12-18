# Usage

This guide covers local development, configuration, HTTP operations, and the
durable files used by agents.

See [Authentication](authentication.md) for user login, company SSO, LDAP, and
agent credentials. Authentication is opt-in; enable it before exposing the
console or API outside a trusted development environment.

## Prerequisites

Rayflow uses Rust edition 2024 and MySQL. Install rustup; Cargo selects the
nightly pinned in `rust-toolchain.toml`, including rustfmt and Clippy. The server
requires nightly for `#![feature(return_type_notation)]`, which lets its generic
HTTP handlers require `S::load(..): Send` while `GraphStore` uses native
`async fn` declarations.

Initialize the MySQL database before starting the server or pilot. The script
requires Cargo, plus permission to create the database and create or alter its
tables:

```sh
export DATABASE_URL='mysql://root:password@127.0.0.1:3306/rayflow'
./init-db.sh
```

`init-db.sh` runs `cargo run -p server --bin init-db`. It loads `rayflow.yaml`,
`RAYFLOW_CONFIG`, and environment overrides through the server's existing
configuration loader. `DATABASE_URL` can override the configured connection.
It creates the database if needed and applies the embedded Toasty `MigrationSet`
from `server/src/migration.rs`. Applied migration IDs are recorded in
`__toasty_migrations`, so subsequent runs skip completed migrations. Node.js and
the MySQL command-line client are not required.

The Toasty models define the application schema. `rayflow.sql` documents its
current SQL form, and versioned files in `server/migrations/` describe database
changes. The initial migration creates all application tables. For later schema
changes, add a new migration file with a new ID in `MIGRATIONS` and update
`rayflow.sql`; do not edit migrations already applied to a database.
Migration 4 adds `command_result` for permanently failed command applications.
Migration 5 stores stable error codes and messages separately, preserving errors
recorded by migration 4.

Stop the server, pilot, and agents before initializing an existing database.
The script can be rerun and preserves existing rows. In addition to creating
missing tables, it adds zero defaults for obsolete `job.assignment_version` and
`job.steal_count` columns if they still exist without defaults. This allows the
current job inserts to work with the older schema while preserving old values.
It does not add these retired columns to new databases.

For existing databases using the previous versioned run key, the script adds
the unique `(data_id, graph_id)` key. If duplicate pairs exist, it stops with an
error; resolve those records explicitly before rerunning. Inspect duplicates with:

```sql
SELECT data_id, graph_id, COUNT(*) AS run_count
FROM run GROUP BY data_id, graph_id HAVING COUNT(*) > 1;
```

MySQL DDL can commit before a migration finishes. A failed migration is not
recorded as applied, and these initialization migrations can be retried after
resolving the reported error.

Migration 22 resumes partially completed UUID changes, including existing
configuration UUID columns, indexes, and temporary job reference columns. If an
earlier attempt stopped and a retry reports `Duplicate column name 'uuid'`,
update to the fixed initializer and rerun `./init-db.sh`; existing UUIDs are
preserved. Legacy zero references for absent optional node or run configurations
become nil UUIDs. Missing nonzero references, or a missing owning node run,
still stop the migration before it removes the numeric references; repair those
references explicitly and retry.

Migration 23 adds durable ownership and catalog associations for job result
uploads. Apply it before starting servers that expose
`JobService/PrepareJobArtifact` and `JobService/CommitJobArtifact`.

Migration 26 names existing node configs `default` and allows additional
named configs for each node version while preserving job references.

Migration 32 moves jobs to core's resource tiers and config snapshots and
creates the job-result log. Drain pending legacy task events and dry-run commands
before stopping the old pilot. Upgrade the server, pilot, and agents together
after running `./init-db.sh`. Agent workdirs use the new job payload, so finish
in-flight work with the old agent before switching binaries.

Do not commit credentials in `rayflow.yaml`. Use an environment variable or a
local, untracked configuration file for `database_url`.

## Local startup

The launcher requires Bash, Cargo, curl, and the Node.js/npm versions described
in [Web UI](#web-ui).

After configuring MySQL and running `./init-db.sh`, run this command from the
repository root:

```sh
./dev.sh
```

The script installs UI dependencies when needed, builds the Rust binaries, and
starts the API server, pilot, and Vite UI. It waits for the API and the UI proxy
to become ready, then prints their addresses. The default UI address is
`http://127.0.0.1:5173`, and the API listens on `127.0.0.1:5172`. Configuration
uses the existing `rayflow.yaml` and environment overrides; the script does not
create or migrate the database.

The launcher adds loopback addresses and the selected local host to its
services' proxy exclusions so they can reach the local API and UI directly.

For example, select a database explicitly or change the local ports:

```sh
DATABASE_URL=mysql://root:password@127.0.0.1:3306/rayflow ./dev.sh
RAYFLOW_DEV_API_PORT=8081 RAYFLOW_DEV_UI_PORT=5174 ./dev.sh
```

To also run a local execution agent, start Docker and use:

```sh
./dev.sh --agent
```

The script passes `RAYFLOW_AGENT_SERVER_URL` directly to the agent, using
`http://127.0.0.1:5172` or the port selected by `RAYFLOW_DEV_API_PORT`. You do not
need to add `server_url` to the configuration file for `./dev.sh --agent`.
The agent logs the resolved URL in `.rayflow/dev/agent.log` when it starts.
Unless `RAYFLOW_AGENT_ID` is set, the script generates a stable UUID in
`.rayflow/dev/agent-id` and reuses it across restarts. Other agent settings use
the existing configuration. Configure each node's
Docker image, CPU and memory requirements, and timeout in Orchestration before
publishing, then start a run from Runtime.

Logs are written to `.rayflow/dev/{server,pilot,ui,agent}.log` and replaced on
each startup. Press Ctrl-C to stop the processes started by the script. If a
service exits unexpectedly or startup times out, the script stops its remaining
services and exits with an error. Agent job containers retain the normal agent
shutdown/recovery behavior. Use `./dev.sh --help` for options.

The server, pilot, and agent use `tracing` to log to stderr, with `info` as the
default level. Set `RUST_LOG` to change the level or filter individual crates:

```sh
RUST_LOG=info,pilot=debug,agent=debug ./dev.sh --agent
```

## Build and test

```sh
cargo build
cargo check --workspace
cargo test --workspace
cargo fmt
cargo clippy
```

The pilot and server workflow tests skip when `DATABASE_URL` is absent. They
create, migrate, and drop a separate schema for each test. Supply credentials
with permission to create and drop test schemas.

```sh
export DATABASE_URL=mysql://root:password@127.0.0.1:3306/rayflow
cargo test -p pilot --test workflow
cargo test -p server --test workflow_http
```

The Docker workflow test runs the HTTP server, pilot, and agent together. Set
`RAYFLOW_TEST_DOCKER_IMAGE` to a locally available image with `sh` and `sleep`.
The agent's Docker lifecycle test uses the same image.
Add `127.0.0.1` to `NO_PROXY` if the environment uses an HTTP proxy.

```sh
export RAYFLOW_TEST_DOCKER_IMAGE=busybox:1.36
export NO_PROXY="${NO_PROXY:+$NO_PROXY,}127.0.0.1"
cargo test -p pilot --test e2e -- --ignored
cargo test -p agent --test lifecycle -- --ignored
```

## Configuration

Configuration is layered from defaults, an optional `rayflow.yaml` file, and
environment variables. An explicit file can be selected with `RAYFLOW_CONFIG`;
the pilot and agent also accept their component-specific selectors.

Duration fields use strings such as `10s`, `250ms`, and `1.5s`. Integer fields
whose names end in `_ms` remain integer milliseconds.

### Server

The server reads `addr`, `database_url`, `poll_timeout`, and
`poll_retry_interval`:

```yaml
addr: 0.0.0.0:8080
database_url: mysql://root:password@127.0.0.1:3306/rayflow
poll_timeout: 30s
poll_retry_interval: 250ms
```

Defaults and environment overrides are:

| Field | Default | Environment |
| --- | --- | --- |
| `addr` | `0.0.0.0:8080` | `RAYFLOW_ADDR` |
| `poll_timeout` | `30s` | `RAYFLOW_POLL_TIMEOUT` |
| `poll_retry_interval` | `250ms` | `RAYFLOW_POLL_RETRY_INTERVAL` |
| `database_url` | empty | `DATABASE_URL` or `RAYFLOW_DATABASE_URL` |

`poll_timeout` must be at least `2ms`; `poll_retry_interval` must be at least
`1ms`. Start the server with:

```sh
RAYFLOW_DATABASE_URL=mysql://root:password@127.0.0.1:3306/rayflow \
  cargo run -p server
```

### Pilot

The pilot uses the same configuration file and reads:

```yaml
database_url: mysql://root:password@127.0.0.1:3306/rayflow
batch: 64
poll_interval_ms: 250
leader_name: rayflow
leader_lease_ms: 10000
gap_timeout_ms: 10000
job_timeout_gap: 10s
```

`RAYFLOW_PILOT_CONFIG` selects the pilot file and takes precedence over
`RAYFLOW_CONFIG`. `RAYFLOW_PILOT_*` variables override pilot settings; the
unprefixed `DATABASE_URL` is also accepted. `poll_interval_ms` must be less
than `leader_lease_ms`.

Run a pilot with:

```sh
DATABASE_URL=mysql://root:password@127.0.0.1:3306/rayflow cargo run -p pilot
```

Only the pilot holding the named coordinator lease consumes the global logs.
Run multiple pilots for failover, but give them access to the same database and
use compatible lease and poll settings.

### Agent

The agent identity is stable across restarts. Set `id` explicitly when managing
multiple agents, or omit it and let the first startup generate it in
`<workdir>/.agent-owner.json`; later starts recover that UUID. The other
settings have defaults. `server_url` is the server base URL; the agent appends
`/api/v1` automatically.

```yaml
id: 12345678-1234-4234-8234-123456789abc
server_url: http://127.0.0.1:8080
workdir: .rayflow/jobs
data_dir: .rayflow/data
asset_dir: .rayflow/assets
asset_cache_max_bytes: 10737418240
batch: 64
poll_interval: 1s
request_timeout: 60s
multipart_threshold: 67108864
resources:
  cpu_cores: 4
  memory_bytes: 4294967296
```

`RAYFLOW_AGENT_CONFIG` selects an explicit agent configuration file and
otherwise `RAYFLOW_CONFIG` is used. Environment variables use the
`RAYFLOW_AGENT_` prefix. Nested resource fields use double underscores, for
example `RAYFLOW_AGENT_RESOURCES__CPU_CORES=2`.
Files larger than `multipart_threshold` bytes use multipart upload and ranged
download. The default threshold is 64 MiB.

To run GPU jobs, make the GPU Container Device Interface (CDI) specifications
available to the Docker daemon. Docker Engine 28.3 and later enables CDI by
default for Linux containers. List each available GPU by its qualified CDI name
and usable memory in bytes. Include each physical device once.
[Docker CDI configuration](https://docs.docker.com/reference/cli/dockerd/#configure-cdi-devices)

```yaml
gpu_devices:
  - cdi_device: nvidia.com/gpu=0
    memory_bytes: 8589934592
  - cdi_device: nvidia.com/gpu=1
    memory_bytes: 17179869184
```

Use `gpu_devices` for one or more GPUs. For a CPU-only agent, omit the list or
set it to `[]`. Apply database migrations 29 through 31 before starting the
upgraded server.

`asset_dir` (or `RAYFLOW_AGENT_ASSET_DIR`) holds the shared cache and
per-job asset directories. It can point to a separate cloud disk that supports
hard links and link counts, file locking, and atomic renames.
`asset_source_dir` (or `RAYFLOW_AGENT_ASSET_SOURCE_DIR`) can point to a
read-only mounted object storage bucket. On a cache miss, the agent reads the
granted object key below the mount and verifies it before writing to
`asset_dir`. Point `asset_source_dir` at the bucket root so the mounted paths
include the server's configured storage prefix.

`asset_cache_max_bytes` (or `RAYFLOW_AGENT_ASSET_CACHE_MAX_BYTES`) is the
shared asset cache budget in bytes. The default is 10 GiB. The agent evicts
the least recently used files that have no job links. Set the budget to zero
to keep files only while jobs link to them.

Run the default Docker-backed agent with Docker available:

```sh
RAYFLOW_AGENT_ID=12345678-1234-4234-8234-123456789abc \
  RAYFLOW_AGENT_SERVER_URL=http://127.0.0.1:8080 \
  cargo run -p agent
```

Each agent needs a unique stable ID, a persistent workdir, and a persistent
`data_dir` for artifacts. Set `RAYFLOW_AGENT_DATA_DIR` to override the latter.
The agent uses
Docker's standard environment variables, including `DOCKER_HOST`, when a
non-default Docker endpoint is required.

## Web UI

The React/TypeScript application lives in `ui/`. Use Node.js 20.19+ on the 20.x
line, or 22.12+ on a newer line, with npm. Start the API server, then run:

```sh
npm ci --prefix ui
npm run dev --prefix ui
```

Open `http://127.0.0.1:5173`. Vite forwards `/api/v1/*` requests to
`http://127.0.0.1:8080/api/v1/*`. To use another API server:

```sh
RAYFLOW_API_URL=http://127.0.0.1:8081 npm run dev --prefix ui
```

The console uses the same resource APIs as other clients:

- **Orchestration** lets you create graphs, connect nodes, edit inputs and
  outputs, save drafts, and publish immutable versions. The Drafts table lists
  editable workflows. In Published versions, choose **Diff** on a target row
  and select a base version to compare workflow fields, nodes, node settings,
  ports, and connections. The comparison canvas highlights added, removed,
  and modified nodes and draws removed connections with dashed lines. Select
  a node to inspect its changes. **Include other workflows** expands the
  choice of base versions.
  In **Node Properties**, **Docker configuration** accepts one command argument
  per row and environment variables in `NAME=value` form. The JSON editor
  opens the same configuration.
  The JSON editor supports import through pasted JSON and export. It flags
  cycles and invalid roots and marks unreferenced outputs as informational.
  Publishing also runs the server validator. Node positions are local to the
  open editor.
- **Assets** publishes versioned files for reuse by nodes. The browser sends
  file bytes to RustFS using a presigned upload URL. In a draft, add an asset
  under Node Properties and choose the exact version and mount path.
- **Runtime:** start runs and inspect every node in a run's pinned graph version.
  Use **Rerun** in the run list or detail header to choose a starting node, or
  select a node on the graph and use **Rerun node**. Ready, succeeded, failed,
  and terminated nodes can rerun using their latest state at or before the
  current revision; pending nodes in the current revision can resume. Rerun
  keeps the data ID and published graph version and creates a new revision
  one higher than the run's current revision, preserving earlier node runs.
  These actions append commands; the pilot applies them
  asynchronously. Historical run versions are read-only because command
  endpoints target a data/graph pair.
- **Schedule:** filter jobs by status, run, or owning agent. Cancel and terminate
  use the existing job APIs and require an active claim. The agent reconciles
  lost ownership or expiry before stopping its container.
- **Agents:** inspect online/offline status, reported resource budgets, last
  activity, and reported active job counts; open the agent's claimed jobs.

Use **Refresh** in Runtime, Schedule, and Agents to get the latest data.
Lists use cursor pagination; text search and counts cover the displayed page.
Runtime requires a published workflow selected in the header. Search workflows
by name or ID; the selected workflow stays visible in the search bar. Runs,
pagination, and refreshes are scoped to that workflow across its published
versions. Opening Runtime from a published workflow selects it automatically.
Select a node to see the result and resource usage of its latest job attempt
in **Node State**. In the run detail, **Refresh** also checks both archives
for the selected node. Each archive appears once its upload is committed and
the console fetches it.
Start a run uses the selected workflow's latest published version. Publishing
snapshots node settings into versioned execution configuration, so each run
uses the settings from its pinned graph version.

The graph API reads and writes core DAGs. Node execution settings are stored together under `settings`:

```json
{
  "settings": {
    "config": {
      "image": "alpine:3.21",
      "command": ["sh", "-c", "echo hello"],
      "env": ["MODE=batch"],
      "working_dir": "/tmp",
      "cpu_millicores": 1000,
      "memory_bytes": 268435456,
      "timeout": "10s"
    },
    "overrides": {
      "long": {
        "annotation_match": "has(annotations.priority) && annotations.priority == 'high'",
        "timeout": "2m"
      }
    }
  }
}
```

Docker requires `image`. `command`, `env`, and `working_dir` are optional.
The JSON editor for base and override settings preserves additional keys. The
Docker provider applies the CPU and memory limits pinned in the dispatched job.
The UI displays memory in MiB. JSON stores bytes. Set
`settings.config.gpu_memory_bytes` to a positive byte count to request GPU
memory, or leave the GPU memory field blank for CPU-only jobs. When polling for
work, the server chooses the device with the smallest available VRAM budget
that fits the request, breaking ties by CDI name. Jobs share a device when
their reservations fit. Each job reserves memory on a single device, and
Docker exposes that device through CDI. The workload controls its own GPU
memory usage. Timeouts
accept duration strings such as `10s`, `250ms`, and `2m`, with positive
whole-millisecond precision.
Timeouts use the existing job lease: delivery starts the expiry clock, and
active polls do not extend it. Older graph JSON without settings remains
readable but needs valid settings before republishing.

Publishing creates a `default` config and one config for each key in
`settings.overrides`. Each override can supply `annotation_match` and any
fields from `settings.config`. Core merges overrides into the base config.
To clear an inherited GPU reservation, set `gpu_memory_bytes` to null.
A nonempty `annotation_match` must be a Google CEL expression of at most
255 bytes with a boolean result.
It matches when it evaluates to `true` over the run's `annotations` map of
string keys to string values. The example matches `{"priority": "high"}`.
Use `has(annotations.priority)` to check for a key, or `'dataset-id' in annotations`
when the key contains a hyphen. If multiple overrides match, the one whose
name sorts first wins. When no annotation snapshot exists or no predicate
matches, the job uses `default` from the node run's graph version.

Rewrite existing JSONPath expressions in the draft and publish a new version
to use CEL. Job creation skips older stored JSONPath predicates.

In the DAG payload, an input contains the producer UUID as `node_id` and the
producer's `output` with `name` and `kind`. The agent stages each input under
that output name and requires it before running the job. Choose an input's source
from another node's declared outputs. Selection creates
the dependency when needed and excludes sources that would create a cycle.
Producer and output renames update references; removing an output clears its
bindings so they must be selected again before publishing. Unused outputs remain
allowed. The publish API writes the graph and node configuration in one
transaction; direct `DraftGraphStore::publish` callers must also provision
`NodeConfig` before execution.

The sidebar's audit identity is stored locally in the browser and sent as the
draft/publish `actor`. It is audit metadata, not authentication. Deploy the UI
and API behind your existing access controls.

### Production hosting

```sh
npm run build --prefix ui
```

Serve `ui/dist/` at the site's root and proxy `/api/v1/` to the Rayflow server,
preserving the `/api/v1` prefix. Alternatively, build the server with `embed-ui` to serve the UI assets directly.
`RAYFLOW_API_URL` configures only the Vite development proxy. For example, inside
an nginx `server` block:

```nginx
root /srv/rayflow/ui/dist;

location / {
    try_files $uri $uri/ /index.html;
}

location /api/v1/ {
    proxy_pass http://127.0.0.1:8080;
    proxy_read_timeout 90s;
}
```

Use HTTPS for deployments beyond localhost; the editor generates UUIDs with
the browser's secure-context `crypto.randomUUID()` API.

## ConnectRPC API

Use the base URL ending in `/api/v1` with the
[protobuf schema](../crates/api/proto/rayflow/v1/rayflow.proto). Send
`Connect-Protocol-Version: 1` and `Content-Type: application/proto` or
`application/json`. Each procedure has a generated request and response type.
With ProtoJSON, send `{}` for a request with no fields and decimal strings
for 64-bit integers. Successful calls return HTTP 200. An empty response
message appears as `{}` in ProtoJSON.

Rust services and clients are generated at build time with
`connectrpc-build`. Run `npm --prefix ui run generate:rpc` after changing the
schema to regenerate the browser client definitions. Both commands use
`protoc`.

Connect errors carry a protocol code and a human-readable message.

```json
{
  "code": "not_found",
  "message": "run not found: 00000000-0000-0000-0000-000000000001"
}
```

For application errors, use the `Rayflow-Error-Code` response header to
distinguish business errors that share a Connect code.

| HTTP status | Business error codes |
| --- | --- |
| `400 Bad Request` | `RAYFLOW_INVALID_REQUEST`, `RAYFLOW_GRAPH_ID_MISMATCH`, `RAYFLOW_INVALID_GRAPH`, `RAYFLOW_INVALID_UPGRADE_VERSION`, `RAYFLOW_INVALID_UPGRADE_NODE`, `RAYFLOW_INVALID_TASK_EVENT` |
| `400 Bad Request` | `RAYFLOW_INVALID_CATALOG_URL`, `RAYFLOW_INVALID_CATALOG_FIELD`, `RAYFLOW_MISSING_CATALOG_FIELD`, `RAYFLOW_INVALID_ARTIFACT_PATH`, `RAYFLOW_INVALID_STORAGE_CONFIGURATION`, `RAYFLOW_INVALID_OBJECT_URL`, `RAYFLOW_INVALID_PRESIGN_EXPIRY`, `RAYFLOW_INVALID_MULTIPART_OPERATION` |
| `404 Not Found` | `RAYFLOW_RUN_NOT_FOUND`, `RAYFLOW_NODE_RUN_NOT_FOUND`, `RAYFLOW_NODE_NOT_FOUND`, `RAYFLOW_TASK_NOT_FOUND`, `RAYFLOW_JOB_NOT_FOUND`, `RAYFLOW_GRAPH_NOT_FOUND`, `RAYFLOW_GRAPH_DRAFT_NOT_FOUND` |
| `404 Not Found` | `RAYFLOW_ARTIFACT_NOT_FOUND`, `RAYFLOW_CATALOG_NOT_FOUND`, `RAYFLOW_FILE_NOT_FOUND`, `RAYFLOW_COMMAND_NOT_FOUND`, `RAYFLOW_TASK_EVENT_NOT_FOUND` |
| `409 Conflict` | `RAYFLOW_JOB_CONFLICT`, `RAYFLOW_JOB_RESULT_OWNER_UNKNOWN`, `RAYFLOW_RUN_ALREADY_STARTED`, `RAYFLOW_INVALID_TRANSITION`, `RAYFLOW_CONCURRENT_UPDATE` |
| `500 Internal Server Error` | `RAYFLOW_DATABASE_ERROR`, `RAYFLOW_GRAPH_ERROR`, `RAYFLOW_GRAPH_METADATA_MISMATCH`, `RAYFLOW_GRAPH_DRAFT_METADATA_MISMATCH`, `RAYFLOW_GRAPH_VERSION_OVERFLOW`, `RAYFLOW_STORAGE_ERROR` |
| `500 Internal Server Error` | `RAYFLOW_INVALID_JOB_TIMEOUT_GAP`, `RAYFLOW_INVALID_JOB_LEASE`, `RAYFLOW_JOB_LEASE_NOT_FOUND` |
| `503 Service Unavailable` | `RAYFLOW_STORAGE_UNAVAILABLE`, `RAYFLOW_STORAGE_CREDENTIALS_EXPIRED` |

The lease errors above indicate invalid or missing persisted job configuration.
Rust consumers calling the application directly can inspect
`AppError::status_code()` and `AppError::code()`.

The service endpoints are:

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/` | Embedded UI, or `rayflow` without `embed-ui`. |
| `GET` | `/health`, `/api/v1/health` | Liveness probe; returns `ok`. |
| `GET` | `/metrics` | Prometheus text metrics for the server process. |
| `POST` | `/api/v1/rayflow.v1.GraphService/ListGraphs` | List published graph versions; optional `graph_id` filter. |
| `POST` | `/api/v1/rayflow.v1.GraphService/ReadGraph` | Read a published graph; optional exact `version`, otherwise latest. |
| `POST` | `/api/v1/rayflow.v1.GraphService/CompareGraphs` | Compare exact published `from_version` and `version` values. Set `from_graph_id` to use a base version from another workflow. |
| `POST` | `/api/v1/rayflow.v1.GraphService/SharedGraphNodes` | List shared restart node UUIDs between exact published `from_version` and newer `version`. |
| `POST` | `/api/v1/rayflow.v1.GraphService/ListDrafts` | List editable DAGs. |
| `POST` | `/api/v1/rayflow.v1.RunService/ListRuns` | List runs; optional `graph_id` filter. |
| `POST` | `/api/v1/rayflow.v1.RunService/InspectRun` | Inspect the exact run UUID, its state, and its pinned graph. |
| `POST` | `/api/v1/rayflow.v1.RunService/StartRun` | Start a run with `data_id`, `graph_id`, optional `nodes`, and optional `annotations`. |
| `POST` | `/api/v1/rayflow.v1.RunService/RerunRun` | Rerun one node; body has `data_id`, `graph_id`, and `node`. |
| `POST` | `/api/v1/rayflow.v1.RunService/UpgradeRun` | Upgrade an existing run; body has `data_id`, `graph_id`, the newer published `version`, and a `node` selected from the shared nodes. |
| `POST` | `/api/v1/rayflow.v1.RunService/ResumeRun` | Resume one pending node; body has `data_id`, `graph_id`, and `node`. |
| `POST` | `/api/v1/rayflow.v1.RunService/GetGraphState` | Read state with `data_id` and `graph_id`. |
| `POST` | `/api/v1/rayflow.v1.GraphService/ReadGraphDraft` | Read the editable graph draft. |
| `POST` | `/api/v1/rayflow.v1.GraphService/WriteGraphDraft` | Create or replace the draft. |
| `POST` | `/api/v1/rayflow.v1.GraphService/PublishGraphDraft` | Validate and publish the draft as the next graph version. |
| `POST` | `/api/v1/rayflow.v1.JobService/EmitTaskEvent` | Emit an event for an existing task; body has `task_id` and `event`. |
| `POST` | `/api/v1/rayflow.v1.JobService/ListJobs` | List jobs; optional `status`, `agent_id`, and `run_id` filters. |
| `POST` | `/api/v1/rayflow.v1.AgentService/ListAgents` | List agent instances; optional `online=true` or `online=false`. |
| `POST` | `/api/v1/rayflow.v1.JobService/PollJobs` | Long-poll and claim jobs that fit an agent's resources. |
| `POST` | `/api/v1/rayflow.v1.JobService/CancelJob` | Cancel a claimed job. |
| `POST` | `/api/v1/rayflow.v1.JobService/YieldJob` | Yield a claimed job and defer the node. |
| `POST` | `/api/v1/rayflow.v1.JobService/SucceedJob` | Complete a claimed job successfully. |
| `POST` | `/api/v1/rayflow.v1.JobService/FailJob` | Report a claimed job failure. |
| `POST` | `/api/v1/rayflow.v1.JobService/TerminateJob` | Terminate a claimed job. |
| `POST` | `/api/v1/rayflow.v1.JobService/PrepareJobArtifact` | Prepare a job's result catalog and return its upload signature; body has `job_id`, `agent_id`, and `size`. |
| `POST` | `/api/v1/rayflow.v1.JobService/CommitJobArtifact` | Acknowledge the uploaded result and return `catalog_uuid` and `catalog`. |
| `POST` | `/api/v1/rayflow.v1.JobService/PrepareOutput` | Create or reset an output catalog and return its upload signature. |
| `POST` | `/api/v1/rayflow.v1.JobService/CommitOutput` | Acknowledge the output and return the published `file_uuid` and `catalog`. |
| `POST` | `/api/v1/rayflow.v1.JobService/PresignInput` | Return a signed download URL for a declared input. |
| `POST` | `/api/v1/rayflow.v1.RunService/DownloadRunFile` | Return a signed download URL for a succeeded declared input or output. |
| `POST` | `/api/v1/rayflow.v1.RunService/PresignJobArtifact` | Return a signed download URL for `result.json` or `usage.json`. |
| `POST` | `/api/v1/rayflow.v1.UserService/ResolveUsers` | Resolve valid audit user IDs to display names for the console. |

The server exports `rayflow_http_requests_total` and
`rayflow_http_request_duration_seconds`, labeled by HTTP method, matched route
template, and response status. Route labels use templates rather than raw URLs,
so request IDs do not create unbounded metric cardinality.

The file-download response contains the complete `catalog`, `multipart`, and
`presigned` with `url`, `operation`, `headers`, and `expires_at`. The
browser or client must request the returned absolute URL exactly as provided,
including its query string, and include any returned headers. There is no
Rayflow `/files/content` proxy route; the server does not stream the object
itself.

Run commands and task events return the appended entry ID.
In Runtime, click **Upgrade** on a run or its detail page. Select a newer
published version and an eligible shared restart node, then confirm. The UI
uses the graph's shared-node calculation and the same node-state rules as rerun.
Every node is shared when both versions have the same graph structure. If there
is a unique fork point, its upstream ancestors are shared.
The request for `RunService/UpgradeRun` includes the new graph
version and the shared restart node.

```json
{
  "data_id": "30000000-0000-4000-8000-000000000001",
  "graph_id": "10000000-0000-4000-8000-000000000001",
  "version": "2",
  "node": "60000000-0000-4000-8000-000000000003"
}
```

The pilot applies the separate `Upgrade` command after the request is accepted.
It keeps the run UUID and data ID, changes its graph version, and reruns the
selected node using the same rules as ordinary rerun. The node must be in
`target.shared_nodes(&current)` and its latest status must be ready, succeeded,
failed, or terminated. The revision advances once and all descendant node runs,
plus the selected node's records from earlier revisions, are marked
`ineffective = 1`. Their historical statuses remain available, but
their results cannot satisfy dependencies until those nodes run again. New node
runs default to `ineffective = 0`. Ancestors and other branches remain unchanged.
`POST /api/v1/rayflow.v1.RunService/GetGraphState` and the state in `POST /api/v1/rayflow.v1.RunService/InspectRun` include only effective
node runs, choosing each node's latest effective revision at or before the run's
current revision. Invalidated history remains stored but is omitted from graph state.
`node_run.version`
records historical information and does not control command application.
If the node is not shared or the shared
set is empty, the command records `RAYFLOW_INVALID_UPGRADE_NODE` and leaves the
run unchanged. Ordinary rerun continues using the existing graph version.

Successful job actions return an empty message. Claim conflicts and terminal
state conflicts return `aborted` (HTTP 409). Missing runs, tasks, or nodes
return `not_found` (HTTP 404).

Collection endpoints return `{ "items": [...], "next_cursor": null }` and
accept `limit` (default 50, range 1–200) and `before` (a numeric row ID). Results
are ordered by descending ID. Pass a non-null `next_cursor` as `before` to read
the next page with the same filters. Job status values are `Scheduled`, `Polled`,
`Yielded`, `Succeeded`, `Failed`, and `Terminated`.

Graph and draft lists contain complete DAGs, including `id` (the graph UUID),
`name`, `version`, `node_count`, `nodes`, and `edges`. Numeric database row IDs
are used only for pagination cursors. Graph audit fields (`created_by`,
`created_at`, `updated_by`, and `updated_at`) are included in the serialized DAG;
older payloads that omit them are read with default values.
Run detail returns `{ "run": ..., "graph": ..., "node_runs": [...] }`.
The `run` record contains the run UUID, data ID, graph/version, and revision;
`node_runs` contains effective node-run records joined with their graph nodes.
`RunService/PresignJobArtifact` signs
`result.json` or `usage.json` from the latest job for the specified node-run
UUID. The response contains top-level `url`, `operation`, `headers`,
`expires_at`, and the complete `catalog` after the upload is committed,
or JSON `null` while the archive is unavailable.
Runtime fetches the JSON directly from the signed URL. The storage endpoint
must be reachable from the browser. For cross-origin downloads, configure the
storage bucket's CORS rules to allow `GET` from the console's origin, including
its scheme, host, and port.

To start a run with annotations, pass a map of string keys to string values.

```sh
curl http://127.0.0.1:8080/api/v1/rayflow.v1.RunService/StartRun \
  -H 'Content-Type: application/json' -H 'Connect-Protocol-Version: 1' \
  -d '{
    "dataId": "00000000-0000-0000-0000-000000000001",
    "graphId": "00000001-0000-0000-0000-000000000000",
    "nodes": [],
    "annotations": {"values": {"dataset": "filetest"}}
  }'
```

An empty `nodes` array starts graph roots. When `annotations` is supplied, the
server saves a config and queues `Start` with its UUID. All jobs for that run
reference the attached config. `graph_state` returns the run revision, graph
edges, and each node's current state.

### Graph drafts

Send this ProtoJSON request to `GraphService/WriteGraphDraft`.

```json
{
    "graph_id": "00000001-0000-0000-0000-000000000000",
    "actor": "editor",
    "graph": {
      "id": "00000001-0000-0000-0000-000000000000",
      "name": "example",
      "version": "0",
      "nodes": [{
        "id": "00000000-0000-0000-0000-000000000002",
        "name": "task",
        "node_type": "script",
        "inputs": [],
        "outputs": []
      }],
      "edges": []
    }
}
```

Draft reads and writes return the DAG in the `graph` field. Drafts may be
temporarily invalid while they are being edited. `POST /api/v1/rayflow.v1.GraphService/PublishGraphDraft`
accepts `graph_id` and an optional `actor`, validates the graph (including the cycle
and single-root rules), assigns the next version, and returns the immutable
published DAG in the `graph` field. The version is the maximum published version for that
graph UUID plus one, starting at 1. The draft's version is ignored when allocating
the published version. Publishing does not delete the draft.

## Long polling and claims

`JobService/PollJobs` takes the following ProtoJSON request.

```json
{
  "agent_id": "12345678-1234-4234-8234-123456789abc",
  "batch": 64,
  "resources": { "cpu_cores": 4, "memory_bytes": "4294967296" },
  "active_jobs": [],
  "wait_ms": "30000"
}
```

`batch` must be between 1 and 1000. `wait_ms` is optional and must be between
zero and `poll_timeout`; `0` performs an immediate poll. When omitted or null,
the server chooses a random wait in the half-open range
`[poll_timeout / 2, poll_timeout)`. The response includes a `jobs` array of
claimed jobs with a UUID `id`, pinned graph version and node, effective `config`,
`required_cpu_millicores`, byte requirements, and `expired_at`.

When no jobs are available, the server retries short, independent database
transactions at `poll_retry_interval` until the deadline. It never holds a
database transaction or lock while sleeping. If `active_jobs` is nonempty, the
server returns after one attempt so lease acknowledgements and lost claims are
not delayed. Keep one outstanding poll per agent ID and set client, proxy, and
server timeouts above the long-poll wait plus request-processing time.

Advertise each GPU in `gpu_devices` with its `cdi_device` name and total
`memory_bytes`. The server selects a device with sufficient free memory and
returns its name in `assigned_gpu_cde_device` on the claimed job. Redelivery
retains the original device.

Jobs are delivered at least once, so agents must tolerate redelivery. Active
job IDs are excluded from delivery and do not renew their expiry. Job expiry
comes from the dispatched job’s `lease_ms` snapshot.

Terminal job actions accept `{ "job_id": "...", "agent_id": "..." }` and append
the corresponding job result. Repeating a terminal action does not append a
duplicate event. A yielded job releases its claim and moves the node to
`Pending`; `POST /api/v1/rayflow.v1.RunService/ResumeRun` creates the next task.

### Agent instances

Each poll attempt upserts the agent UUID, total resource budget, GPU inventory,
reported active-job count, and database timestamps into `agent_instance` inside the
same transaction that claims and loads jobs. A failed attempt rolls back both
the observation and job changes. Internal idle retries start fresh transactions
and refresh the observation; retry sleeps occur after transactions finish.

An agent is online until twice `poll_timeout` plus 60 seconds after its last
poll (two minutes with the default settings). Offline rows remain available for
inspection. This is an observation of polling, not a container health check or
scheduling eligibility rule. Existing agents appear after their next poll;
there is no separate heartbeat or notification service.

## Agent workdir

The agent keeps durable job metadata below `workdir`. Each job has an isolated
directory; `job.json` is the source used to restore the job after a restart:

```text
{WORKDIR}/{job-uuid}/job.json
{WORKDIR}/{job-uuid}/lock
{WORKDIR}/{job-uuid}/container.json
{WORKDIR}/{job-uuid}/usage/checkpoint.jsonl
{WORKDIR}/{job-uuid}/result.json
{WORKDIR}/{job-uuid}/usage.json
{WORKDIR}/{job-uuid}/completion.json
{WORKDIR}/{job-uuid}/result.json.upload
{WORKDIR}/{job-uuid}/usage.json.upload
{WORKDIR}/{job-uuid}/cleanup-ready.json
{WORKDIR}/{job-uuid}/pid
{WORKDIR}/{job-uuid}/runtime/started_at
{WORKDIR}/{job-uuid}/graph.json
{WORKDIR}/.agent.lock
{WORKDIR}/.agent-owner.json
```

`container.json`, `result.json`, `pid`, and `runtime/started_at` are written only
when the corresponding state is available. There is no persisted `node.json` or
container stdout file in this directory. The agent writes JSON atomically,
persists results before reporting them, and retains job metadata for recovery.
The `lock` file is held with an exclusive OS lock while a job is being
coordinated. On startup, `JobManager` discovers existing directories and
reconnects to containers by their persisted IDs or their Docker job names.
It resumes pending terminal reports and uploads. Keep this directory across
agent restarts.

The usage monitor consumes each running Linux Docker container's live stats
stream. Each job runs one container once. The monitor appends observations to
the job's `usage/checkpoint.jsonl` file.
If checkpoint writes fail, the agent retries on a timer and retains at most
the 32 newest unflushed observations per job. The lifecycle monitor saves
`result.json` at container exit. The usage monitor gives the stats stream a
bounded window to drain, flushes the final samples, and aggregates the saved
checkpoints outside the job lock. It writes a `JobUsage` record to `usage.json`,
including an empty record when no samples were available. After a restart,
the monitor can aggregate the saved checkpoints or load a summary embedded in
an older result.

- Total CPU is the latest available cumulative CPU time, in nanoseconds, up
  to the last CPU sample. A reset or conflicting counters at the same
  timestamp make this total unavailable.
  Peak CPU is the highest average between adjacent valid samples, rounded
  down to millicores (1000 millicores is one core).
- Peak memory and working set are the highest sampled byte values. Each
  memory total is an estimated integral in byte-seconds, calculated by
  averaging adjacent samples and multiplying by the time between them.
  The summary includes the milliseconds covered by each integral. Intervals
  with missing endpoints or longer than 15 seconds are skipped. No memory
  use is inferred before the first sample or after the last.
- P50, P90, P95, and P99 are included as `cpu_millicores_percentiles`,
  `memory_usage_bytes_percentiles`, and `memory_working_set_bytes_percentiles`.
  Each object has `p50`, `p90`, `p95`, and `p99` fields. CPU uses the valid
  interval rates used for its peak; memory uses the valid measurements at each
  distinct timestamp. Values use the nearest rank: sort the observations and
  select rank `ceil(percentile * count / 100)`, starting at rank one. Samples
  have equal weight regardless of interval duration. Missing or conflicting
  measurements are excluded, and reset-crossing CPU intervals are excluded.
  A single memory observation supplies all four memory percentiles; CPU needs
  two observations forming a valid interval. A metric without valid observations
  omits its percentile object. The metrics are stored under `summary` in
  `usage.json`.

Short jobs and jobs with unavailable statistics can finish without a summary.
Peaks reflect the recorded samples and can miss brief spikes.

The lifecycle monitor validates and commits required outputs before reporting
success. Pending output uploads delay completion. The manager records
the terminal action and the server acknowledgment in `completion.json`.
It archives the final `result.json` and `usage.json` through
`/api/v1/rayflow.v1.JobService/PrepareJobArtifact`, the returned presigned PUT, and
`/api/v1/rayflow.v1.JobService/CommitJobArtifact`. The archive uploads retry independently of job
completion. The agent shares four concurrent archive uploads across both files
and delays retries on failure. A server response indicating that storage is
disabled pauses archive requests for 30 seconds. The manager writes each
`.upload` receipt after the server confirms the expected catalog UUID.
The usage monitor removes the stopped container after saving `usage.json`.
Periodic cleanup removes checkpoints, staged inputs and outputs, and metadata
once the terminal acknowledgment and both archive receipts are present. It
also removes the job's asset links.
`cleanup-ready.json` lets cleanup resume after an interruption.

Migration 24 generalizes `job_result` to `job_artifact` and retains existing
catalog associations under `result.json`. Polling records ownership in the
claim transaction, and the assignment survives expiry and terminal settlement
for late uploads. For an older terminal job whose result owner is unknown,
preparation returns `RAYFLOW_JOB_RESULT_OWNER_UNKNOWN`. The agent retains local
files whose uploads lack a receipt. Object keys are
`/<prefix>/jobs/<job_uuid>/<filename>`.

The agent also holds a process-wide lock for the entire `workdir`. Start an
upgraded binary only after the previous process has exited, using the same
agent UUID, `workdir`, `data_dir`, and `asset_dir`. The new process acquires
the lock, reconnects to persisted containers, retries durable results, and
resumes active jobs. The owner JSON is diagnostic metadata; the OS lock is the
authority, so a stale owner file after a crash does not block recovery. Running
containers and unacknowledged results remain available during this handoff.
If a persisted container ID no longer exists, recovery fails closed instead of
creating a second container for the same job.

## Agent inputs and outputs

The manager keeps metadata under `<workdir>/<job_uuid>`. Inputs, outputs, and
per-job transfer markers live under `<data_dir>/<job_uuid>`. Jobs with declared
assets receive their own hard links under `<asset_dir>/jobs/<job_uuid>`, backed
by the shared cache under `<asset_dir>/cache`. Each job has isolated staging
paths, including resumed jobs that share a run or node-run. Artifact data
stays available for upload retries until the cleanup sweep.

Declare each output as `File` or `Directory` on the producer node and bind
downstream inputs to that producer and output. In containers, read from
`$RAYFLOW_INPUT_DIR/<input.output.name>` and write to
`$RAYFLOW_OUTPUT_DIR/<output.name>` (respectively `/data/inputs` and
`/data/outputs`). Directory outputs contain any number of files and include an
internal `.rayflow-directory.json` manifest. The agent downloads every declared
input before execution and uploads outputs before reporting success, with
durable checkpoints for retries.

Docker jobs receive the job directory as a read-only `/rayflow` mount. The
container can read `/rayflow/job.json` and the pinned `/rayflow/graph.json`;
`RAYFLOW_JOB_FILE` and `RAYFLOW_GRAPH_FILE` point to those paths. Inputs and
outputs remain mounted separately at `/data/inputs` and `/data/outputs`.

### Run a Lua script from a shared asset

Build the runner image from the repository root and make it available to each
agent that will execute the task.

```sh
docker build -f examples/runlua/Dockerfile -t rayflow-runlua:local .
```

Upload `transform.lua` through **Assets** and add that version to the node as
an asset with `transform.lua` as its mount path. Set the node's Docker config:

```json
{
  "image": "rayflow-runlua:local",
  "command": ["/data/assets/transform.lua", "daily"]
}
```

`runlua` executes the first argument as a Lua 5.4 source file. Remaining
arguments are available as `arg[1]`, `arg[2]`, and top-level varargs. The
runner exposes the mounted metadata as `rayflow.job`, `rayflow.graph`, and
`rayflow.node`. It provides these helpers for declared files:

| Lua function | Behavior |
| --- | --- |
| `rayflow.input_path(name[, member])` | Resolve a staged input or a member of a directory input. A missing input raises an error. |
| `rayflow.list_input(name)` | Read a directory input's manifest entries. |
| `rayflow.output_path(name[, member])` | Resolve an output and create any required parent directories. |
| `rayflow.asset_path(name)` | Resolve a staged shared asset relative to `RAYFLOW_ASSET_DIR`. |

Scripts can open those paths with Lua's `io.open`. Rayflow mounts asset and
input directories read-only. An uncaught Lua error exits nonzero. The job
container provides the same runtime isolation as for other Docker tasks.

See [Shared assets](catalog.md#shared-assets) for the upload and download APIs.

Configure the server's S3-compatible storage before running nodes with artifacts.
See [Catalog and object storage](catalog.md#job-artifact-api) for
configuration, endpoints, key format, directory manifests, and local retention.

## Database changes

For a new database, apply `rayflow.sql` directly. Existing deployments must be
migrated before restarting binaries when schema changes are introduced. The
current schema includes versioned graph rows, editable graph drafts,
`run.version` and `run.revision`, pinned node configuration, resource requirements, agent
claims, persisted job expiry, and `agent_instance` observations. Create the
`agent_instance` table using its definition in `rayflow.sql` before running the
updated server; polling now writes this table. No existing rows need backfilling.

If a migration is needed, inspect the current `rayflow.sql` and apply an
equivalent `ALTER TABLE` using a backup and a maintenance window. Do not assume
that an old table name or status value is compatible with the current models.

Migration 9 removes `version` and `revision` from `run_config`, including its
revision uniqueness index. Run annotation rows and job references are preserved.
Execution version and revision live on `run`.

Migration 10 adds the catalog `uploaded` acknowledgement, initially false for
both new and existing records. Job upload commit sets it true; job downloads
require it. See [upload acknowledgement](catalog.md#metadata-operations) for
handling previously stored objects.

Migration 11 changes catalog URLs to `VARCHAR(750)` and adds the unique
`(url, deleted_at)` key for the schema that existed at that migration step.
Before upgrading, resolve any URLs longer than 750 characters or duplicate
URL/deletion pairs while preserving catalog UUIDs and file references. The
migration does not merge or delete records. Upload preparation now creates or
reuses the catalog by its generated key; only commit requires the returned
catalog UUID. Deploy matching server and agent binaries.

Migrations 12 and 13 remove `deleted_at` from catalog and file metadata. Catalog
URLs become unique across all rows, and file catalog references remain unique;
filenames are scoped to their node-run ownership. Resolve historical duplicates
before upgrading. Rows are preserved, and retained historical rows become
readable.

Migrations 14–16 align the authentication tables with the SQL conventions and
add auto-incrementing numeric primary IDs. The former `auth_user.id` becomes
unique `user_id`, preserving existing sessions and audit identities. Token and
state hashes retain unique keys. Apply migrations before deploying matching
server binaries.

Migration 25 makes `run_config.run_id` nullable and unique. A config starts
unattached and gains its run UUID when `Start` applies. For runs with several
legacy snapshots, the row with the highest numeric ID stays attached. Older
rows keep their UUIDs and annotations so jobs can still read their pinned
snapshots. Apply the migration with `./init-db.sh` before starting the updated
server and pilot.
