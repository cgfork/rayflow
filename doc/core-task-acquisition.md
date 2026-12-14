# Efficient task acquisition in Rayflow core

Design proposal for [`crates/core`](../crates/core) at `2cb7117`.

Keep one ordered dispatcher for the task log. Let agents compete for **prepared jobs**
in short MySQL transactions. This keeps graph and configuration work out of agent
polls and lets different agents claim work concurrently. The existing binaries use
[`crates/scheduler`](../crates/scheduler), so adopting core in the server is a separate
integration decision. This proposal assumes the current [agent protocol](usage.md#long-polling-and-claims)
and MySQL 8 with InnoDB.

## Review findings

| Priority | Evidence in core | Effect |
| --- | --- | --- |
| P0 | [`schedule`](../crates/core/src/scheduler/mysql.rs#L288) ends in `todo!()`. | `cargo test -p core --locked --offline` fails with E0282 at line 291. There is no working core claim path to benchmark. |
| P0 | [Dispatch](../crates/core/src/scheduler/mysql.rs#L110) selects JSON and omits the three resource fields. The [job schema](../crates/core/core.sql#L110) defaults them to zero, lacks a pinned lease duration and permits duplicate task IDs. | The scheduler cannot reliably enforce capacity or recover a replayed dispatch. |
| P0 | [Reclaim](../crates/core/src/scheduler/mysql.rs#L245) fetches all owned `Polled` jobs, calls `get()` on a deferred task without including it, then issues a node-run lookup inside the loop. | An unloaded relation panics. The query also admits expired jobs and would cost one extra read per job once the relation is loaded. |
| P1 | [Task polling](../crates/core/src/execution/mysql.rs#L750) already uses an ordered primary-key range. [Acknowledgement](../crates/core/src/poll.rs#L148) loads the cursor, reads it again in `save`, then writes it. | A 64-task contiguous batch can spend 192 cursor statements on acknowledgements alone. |
| P1 | [Cancellation and settlement](../crates/core/src/scheduler/mysql.rs#L306) map cancellation to success and issue separate status and result writes on a generic executor. | With autocommit, a failed result insert can leave the job terminal without an event. |

## 1. Prepare one job per task

Use a leader-protected transaction per bounded batch. Keep the existing keyset
read and [gap planner](../crates/core/src/poll.rs#L86). Agents never read or
advance the shared task offset.

1. Load the planned prefix, then batch-load node runs, run annotations and named
   configurations by their distinct keys. Evaluate overrides in deterministic
   name order with `default` as fallback. Compile each distinct CEL expression
   once per batch. Validate merged settings at publication and again for legacy
   records. Require positive CPU, memory and a representable positive timeout.
   Use zero GPU bytes for CPU-only jobs.
2. Guard the exact `task.node_run_id` against invalidation and require `Ready`.
   Reject a superseded task if a newer task exists for that same node run.
   Transition it to `Running` and insert a `Scheduled` job with the effective JSON,
   numeric requirements and `lease_ms`. Never emit a second task here. On replay,
   recognize an existing job by **task UUID** before testing readiness.
   [Resume](../crates/core/src/execution/mysql.rs#L371) creates a new task on the
   same node run, so a unique node-run constraint would suppress valid work.
3. Add a batch acknowledgement operation that accepts only a verified, contiguous
   processed prefix from the plan. Persist its last offset and pending gap state
   once under the same lock. The existing single-offset `ack(last)` can decline
   a jump. Commit job creation, node transitions and cursor state together.
   Roll back on transient failure. Record an explicit disposition for superseded
   tasks and surface malformed data for repair before advancing past it.

An auto-increment gap can outlive the default ten-second timeout. A later commit
below the cursor would then be invisible to ordinary polling. Record skipped
ranges transactionally and reconcile them in bounded pages using the same
idempotent dispatch path. Retire a range only when earlier writers are known to
have finished. Test both late commits and permanent rollback gaps.

## 2. Acquire jobs in one short transaction per attempt

Extend [`JobScheduler`](../crates/core/src/scheduler/mod.rs#L26) with a bounded
request carrying agent identity, total capacity, active job IDs, batch limit and
optional GPU choices. Return owned assignments, optional GPU offers and a scan
continuation. Use one shared implementation for scheduling and recovery.

1. **Serialize by agent.** Upsert and lock the unique `agent_instance.uuid` row
   before the first consistent read. Page through that agent's outstanding
   `Polled` reservations by ID, projecting only identity, timing and resource
   fields. Use the one-pass logic in
   [`available_resources`](../crates/core/src/scheduler/domain/mod.rs#L131) on
   trusted rows. Count each claim once, including claims outside the response
   limit and claims whose response was lost. Active IDs suppress redelivery.
   If this exhausts capacity, skip the new-job scan but still allow recovery.
2. **Recover first.** Return only inactive, unexpired assignments that still fit
   the advertised inventory. Keep their original device and reset expiry from
   the pinned lease under an owner, status and previous-expiry guard. Active jobs
   keep their expiry. A recovery listing can omit config, but an executable
   redelivery after a lost response needs the full payload.
3. **Scan a bounded window.** Read only IDs and resource columns for
   `status = 'Scheduled' AND id > ? ORDER BY id LIMIT ?`. Start experiments with
   64 rows per page and four pages per attempt. Filter in memory before locking.
   Limiting only the number of *matching* rows can still scan a large incompatible
   backlog. After exhausting the scan budget, continue from the last examined ID
   on the next attempt. Keep this hint in the polling service so retries across
   requests can advance. Wrap at a fixed high-water mark so continuous arrivals
   cannot hide earlier skipped jobs. This per-agent hint never acknowledges work.
4. **Claim the fitting subset.** Use primary-key lookups in ascending order with
   `FOR UPDATE SKIP LOCKED` for a small shortlist. Recheck current status and
   resource fit as the budget shrinks. Refill from later candidates if another
   agent wins the first locks, staying within the scan budget.
   Guard `Scheduled → Polled`, set owner,
   delivery time, expiry and device, and deduct capacity only on a successful
   update. Use Toasty for ordinary reads and writes. Isolate the locking SQL as in
   [the existing scheduler](../crates/scheduler/src/agent.rs#L553).
5. **Keep GPU selection with the agent.** Offer eligible GPU jobs without a lease.
   On confirmation, recheck the chosen device, aggregate GPU memory, CPU and RAM
   under the same claim rules. A stale choice loses the race cleanly. CPU agents
   can pass incompatible GPU work. Ordering is oldest eligible first within a
   window, with temporary skips under contention.
6. **Load payloads in batches.** Fetch only winning jobs and their tasks and node
   runs with eager loading or bounded `IN` queries. Preserve selection order.
   Commit before exposing assignments. Retry an empty poll outside the transaction,
   respecting the request deadline. Active-job reports and GPU confirmations
   return after one attempt.

Use one database time reference per attempt. Expired claims stay reserved until
settled and are never requeued. A bounded timeout sweep after the grace period
and agent completion must compete through the same guarded transition. Clear
ownership, preserve expiry and append one result with an explicit UUID in the same
transaction. Map cancellation to `Terminated` and `TaskAction::Cancel`.

## 3. Rollout and acceptance

1. **Establish correctness.** Implement the typed scheduling result and dispatch
   invariants first. Add a [core migration](../crates/core/src/bin/core-init-db.rs#L4)
   for `UNIQUE job(task_id)` and `lease_ms`, and update the Toasty model and
   [core schema](../crates/core/core.sql) together. Audit duplicates and backfill
   from validated snapshots before enforcing constraints. Flag ambiguous rows for
   repair. Use a separate core database as required by the initializer.
2. **Verify with independent MySQL connections.** Race two agents for one job,
   two polls for one agent, and completion against expiry. Simulate a rollback
   before acknowledgement, a lost response after commit, resume, a stale GPU
   choice and a queue with more than four pages of incompatible jobs. Require
   zero duplicate owners, excess reservations, lost committed tasks or duplicate
   terminal events. Verify that later fitting jobs are eventually acquired.
3. **Measure before tuning.** Compare 1, 16 and 64 concurrent agents at batch
   sizes 1, 16 and 64 on empty, homogeneous, mixed and heavily contended queues.
   Measure task-to-job and job-to-claim p50/p95/p99 separately, jobs per second,
   oldest eligible wait, rows examined per claim, SQL statements, lock waits,
   deadlocks and idle queries per second. Require one cursor write per ordinary
   batch and a fixed number of payload reads per page as batch size grows.
4. **Tune from query plans.** Check `EXPLAIN ANALYZE` on representative data.
   InnoDB already includes the primary key in the `status` secondary index.
   Test `(agent_id, status)` for reservations and `(status, expired_at)` for
   cleanup. Add indexes or group claim writes only where measurements justify
   their cost. Set latency targets from the first working baseline.
