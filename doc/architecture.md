# Architecture

Rayflow is a DAG-based task runtime. A graph describes nodes and directed edges;
a run persists the execution state of those nodes. Commands, logical tasks, and
job results are append-only records. The pilot applies them to runtime state and
dispatches logical tasks as jobs.

- `core` defines graph and execution models, polling, dispatch, and job types.
- `api` defines the shared HTTP requests and responses, including core DAG requests and responses.
- `workflow` validates workflows and agent inventories.
- `coordinator` provides MySQL-backed leader election.
- `catalog` manages artifact metadata and storage.
- `server` exposes the HTTP API and claims jobs for agents.
- `autopilot` contains the navigator, actuator, and thruster log consumers and owns the command log and result models.
- `pilot` runs those consumers while holding the leader lease.
- `agent` polls for jobs, executes containers, and reports results.

```mermaid
flowchart LR
    results[Job result log] --> navigator[Navigator]
    navigator --> commands[Command log]
    commands --> actuator[Actuator]
    actuator --> outcomes[Command results]
    actuator --> tasks[Task log]
    tasks --> thruster[Thruster]
    thruster --> jobs[Scheduled jobs]
    jobs --> server[Server]
    server -->|POST /jobs/poll| agent[Agent]
    agent -->|Report outcome| server
    server --> results
```

The server registers and locks the agent, accounts for active claims, and
selects scheduled jobs by priority and resource tier in one transaction. In each
leader-held pass, the navigator turns current job results into commands. The
actuator applies commands and records their outcomes. The thruster dispatches
ready tasks as jobs. Each cursor advances in the transaction that commits its
stage's outputs. Successful command results have empty error fields.

Standby pilots do no work until the
current leader's lease expires or is released.

## State Machine

A task is emitted when a node is created or transitions to `Ready`. The pilot
activates a ready task as `Running` without emitting another task.

```mermaid
stateDiagram-v2
    [*] --> Ready: new task
    Ready --> Running: Run
    Running --> Pending: yield
    Ready --> Pending: yield
    Pending --> Ready: Resume (new task)
    Running --> Succeeded: succeed
    Pending --> Succeeded: succeed
    Running --> Failed: fail
    Pending --> Failed: fail
    Running --> Terminated: terminate / cancel
    Pending --> Terminated: terminate / cancel
    Succeeded --> Ready: rerun
    Failed --> Ready: rerun
    Terminated --> Ready: rerun
```

`Pending` is a deferral. `Resume` creates a fresh task in the same node run and
revision; the old job remains terminal as `Yielded`. `Rerun` advances the node
revision.

## Persistence Boundaries

The database stores graph versions, editable graph drafts, runs, node runs,
configurations, jobs, and the three append-only logs. Toasty models are the
source of truth; `rayflow.sql` mirrors the model schema for direct provisioning.

Transactions cover command effects and acknowledgements, task dispatch, job
claims and results, and pilot timeout handling.
