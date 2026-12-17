//! Dispatches ready tasks as jobs.

use jiff::Timestamp;
use rayflow_core::{
    Poller, errors,
    execution::{
        Status,
        db::{NodeRun, Task},
    },
    poll,
    scheduler::{JobDispatcher, db::Job},
};
use toasty::Transaction;

/// Dispatches a batch of tasks and advances the task cursor in the transaction.
pub async fn tick(
    tx: &mut Transaction<'_>,
    batch: usize,
    config: poll::Config,
) -> Result<usize, errors::Error> {
    let tasks = <Transaction<'_> as Poller<Task>>::poll(tx, batch, config)
        .await?
        .collect::<Vec<_>>();
    let count = tasks.len();
    for task in tasks {
        let offset = task.task_offset;
        if let Some(node) = NodeRun::filter_by_id(task.node_run_id)
            .first()
            .exec(tx)
            .await?
            && node.ineffective == 0
            && node.status == Status::Ready.to_string()
        {
            if Job::filter_by_task_id(task.id)
                .first()
                .exec(tx)
                .await?
                .is_none()
            {
                tx.dispatch(task).await?;
            }
            NodeRun::filter_by_id(node.id)
                .update()
                .status(Status::Running.to_string())
                .updated_at(Timestamp::now())
                .exec(tx)
                .await?;
        }
        <Transaction<'_> as Poller<Task>>::ack(tx, offset, config).await?;
    }
    Ok(count)
}
