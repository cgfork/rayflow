//! Converts terminal job results into run commands.

use std::time::Duration;

use crate::CommandEntry;
use jiff::Timestamp;
use rayflow_core::{
    execution::{
        Command, Status,
        db::{NodeRun, Run, Task},
    },
    poll,
    scheduler::db::{Job, JobResult, Status as JobStatus, TaskAction},
    toastyext::util::update_if,
};
use toasty::Transaction;
use uuid::Uuid;

const JOB_RESULT_LOG: &str = "job_result";

/// Expires overdue claims and translates a batch of job results into commands.
///
/// Each generated command uses the job result's UUID so the actuator can
/// check that the same task still owns the node when applying the command.
pub async fn tick(
    tx: &mut Transaction<'_>,
    batch: usize,
    config: poll::Config,
    job_timeout_gap: Duration,
) -> toasty::Result<usize> {
    expire_jobs(tx, batch, job_timeout_gap).await?;

    let state = poll::load(tx, JOB_RESULT_LOG).await?;
    let fields = JobResult::fields();
    let rows = JobResult::filter(fields.event_offset().gt(state.offset))
        .order_by(fields.event_offset().asc())
        .limit(batch)
        .exec(tx)
        .await?;
    let plan = poll::plan(
        rows,
        state,
        Timestamp::now(),
        |row| row.event_offset,
        config,
    );
    if plan.changed {
        poll::save(tx, JOB_RESULT_LOG, plan.state).await?;
    }
    let count = plan.rows.len();
    for result in plan.rows {
        if let Some(node) = current_target(tx, &result).await? {
            let id = node.node_id;
            let command = match result.action {
                TaskAction::Yield => Command::Pend { node: id },
                TaskAction::Succeed => Command::Succeed { node: id },
                TaskAction::Fail => Command::Fail { node: id },
                TaskAction::Cancel => Command::Cancel { node: id },
                TaskAction::Terminate => Command::Terminate { node: id },
            };
            CommandEntry::append_with_id(tx, result.id, node.data_id, node.graph_id, command)
                .await?;
        }
        poll::ack(tx, JOB_RESULT_LOG, result.event_offset, config).await?;
    }
    Ok(count)
}

pub(crate) async fn current_target(
    tx: &mut Transaction<'_>,
    result: &JobResult,
) -> toasty::Result<Option<NodeRun>> {
    let job = Job::get_by_uuid(tx, result.job_id).await?;
    let task = Task::get_by_id(tx, job.task_id).await?;
    let node = NodeRun::get_by_id(tx, task.node_run_id).await?;
    if node.ineffective != 0 || node.status != Status::Running.to_string() {
        return Ok(None);
    }

    let run = Run::get_by_uuid(tx, node.run_id).await?;
    if node.revision != run.revision {
        return Ok(None);
    }

    let latest = Task::filter_by_node_run_id(node.id)
        .order_by(Task::fields().task_offset().desc())
        .first()
        .exec(tx)
        .await?;
    Ok(latest.is_some_and(|row| row.id == task.id).then_some(node))
}

async fn expire_jobs(
    tx: &mut Transaction<'_>,
    batch: usize,
    job_timeout_gap: Duration,
) -> toasty::Result<()> {
    let now = Timestamp::now();
    let cutoff = now
        .checked_sub(job_timeout_gap)
        .map_err(|err| toasty::Error::from_args(format_args!("{err}")))?;
    let fields = Job::fields();
    let jobs = Job::filter(
        fields
            .status()
            .eq(JobStatus::Polled)
            .and(fields.expired_at().lt(Some(cutoff))),
    )
    .order_by(fields.id().asc())
    .limit(batch)
    .exec(tx)
    .await?;
    for job in jobs {
        let updated = update_if(
            tx,
            Job::filter_by_id(job.id)
                .update()
                .status(JobStatus::Failed)
                .agent_id(None)
                .polled_at(None)
                .updated_at(now),
            fields
                .status()
                .eq(JobStatus::Polled)
                .and(fields.expired_at().eq(job.expired_at)),
        )
        .await?;
        if updated != 0 {
            JobResult::create()
                .id(Uuid::new_v4())
                .job_id(job.uuid)
                .action(TaskAction::Fail)
                .created_at(now)
                .exec(tx)
                .await?;
        }
    }
    Ok(())
}
