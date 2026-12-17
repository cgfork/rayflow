//! Applies run commands and records their results.

mod command;

pub use command::{CommandEntry, CommandResult};

use crate::navigator;
use jiff::Timestamp;
use rayflow_core::{
    Poller, errors,
    execution::{
        Command,
        db::{RunConfig, RunExecutor},
    },
    graph::{ForkPoint, GraphStore},
    poll,
    scheduler::db::JobResult,
    toastyext::SelectForUpdateExt,
};
use toasty::{Executor, Transaction};
use uuid::Uuid;

/// Applies a batch of commands, records their outcomes, and advances the cursor.
///
/// Successful commands use empty error fields. A permanent failure rolls back
/// the command's effects before recording the error. Storage errors leave the
/// batch available to retry when the caller rolls back the transaction.
pub async fn tick<G>(
    tx: &mut (impl Executor + Poller<CommandEntry, Err = toasty::Error>),
    graph_store: &mut G,
    batch: usize,
    config: poll::Config,
) -> Result<usize, errors::Error>
where
    G: GraphStore<Uuid, Err = errors::Error>,
    G::G: ForkPoint<GraphId = Uuid, NodeId = Uuid>,
{
    let entries = tx.poll(batch, config).await?.collect::<Vec<_>>();
    let count = entries.len();
    for entry in entries {
        let mut command_tx = tx.transaction().await?;
        let failure = if let Some(failure) = start_config_failure(&mut command_tx, &entry).await? {
            Some(failure)
        } else {
            match apply(&mut command_tx, graph_store, &entry).await {
                Ok(()) => None,
                Err(err @ (errors::Error::Toasty(_) | errors::Error::Json(_))) => return Err(err),
                Err(err) => Some((command_error_code(&err), err.to_string())),
            }
        };
        let (code, message) = match failure {
            Some(failure) => {
                command_tx.rollback().await?;
                failure
            }
            None => {
                command_tx.commit().await?;
                ("", String::new())
            }
        };

        CommandResult::create()
            .command_id(entry.id)
            .command_offset(entry.command_offset)
            .data_id(entry.data_id)
            .graph_id(entry.graph_id)
            .error_code(code)
            .error_message(message)
            .created_at(Timestamp::now())
            .exec(tx)
            .await?;
        tx.ack(entry.command_offset, config).await?;
    }
    Ok(count)
}

async fn start_config_failure(
    tx: &mut Transaction<'_>,
    entry: &CommandEntry,
) -> toasty::Result<Option<(&'static str, String)>> {
    let Command::Start {
        run_config_id: Some(id),
        ..
    } = entry.command.as_ref()
    else {
        return Ok(None);
    };
    let config = tx
        .select_for_update(RunConfig::filter_by_uuid(*id).first())
        .await?;
    Ok(match config {
        None => Some((
            "RAYFLOW_RUN_CONFIG_NOT_FOUND",
            format!("run config {id} not found"),
        )),
        Some(config) if config.run_id.is_some() => Some((
            "RAYFLOW_RUN_CONFIG_IN_USE",
            format!("run config {id} is already attached"),
        )),
        Some(_) => None,
    })
}

async fn apply<G>(
    tx: &mut Transaction<'_>,
    graph_store: &mut G,
    entry: &CommandEntry,
) -> Result<(), errors::Error>
where
    G: GraphStore<Uuid, Err = errors::Error>,
    G::G: ForkPoint<GraphId = Uuid, NodeId = Uuid>,
{
    // A queued result can outlive the task that produced it.
    if matches!(
        entry.command.as_ref(),
        Command::Pend { .. }
            | Command::Succeed { .. }
            | Command::Fail { .. }
            | Command::Cancel { .. }
            | Command::Terminate { .. },
    ) && let Some(result) = JobResult::filter_by_id(entry.id).first().exec(tx).await?
        && navigator::current_target(tx, &result).await?.is_none()
    {
        return Ok(());
    }

    let (data, graph) = (entry.data_id, entry.graph_id);
    match entry.command.as_ref() {
        Command::Start {
            nodes,
            run_config_id,
        } => {
            tx.start(data, graph, nodes, *run_config_id, graph_store)
                .await?
        }
        Command::Rerun { node } => tx.rerun(data, graph, *node, graph_store).await?,
        Command::Upgrade { version, node } => {
            tx.upgrade(data, graph, *version, *node, graph_store)
                .await?
        }
        Command::Run { node } => tx.run(data, graph, *node).await?,
        Command::Resume { node } => tx.resume(data, graph, *node).await?,
        Command::Pend { node } => tx.pend(data, graph, *node).await?,
        Command::Succeed { node } => tx.succeed(data, graph, *node, graph_store).await?,
        Command::Fail { node } => tx.fail(data, graph, *node).await?,
        Command::Cancel { node } | Command::Terminate { node } => {
            tx.terminate(data, graph, *node).await?
        }
    };
    Ok(())
}

fn command_error_code(error: &errors::Error) -> &'static str {
    use errors::{Error, ExecutionError, GraphError};
    match error {
        Error::AlreadyStarted => "RAYFLOW_RUN_ALREADY_STARTED",
        Error::Graph {
            kind: GraphError::NotFound,
            ..
        } => "RAYFLOW_GRAPH_NOT_FOUND",
        Error::Execution {
            kind: ExecutionError::NotFound,
            ..
        } => "RAYFLOW_RUN_NOT_FOUND",
        Error::Execution {
            kind: ExecutionError::NodeNotFound(_),
            ..
        } => "RAYFLOW_NODE_RUN_NOT_FOUND",
        Error::Execution {
            kind: ExecutionError::Upgrade(..),
            ..
        } => "RAYFLOW_INVALID_UPGRADE_NODE",
        Error::Execution {
            kind: ExecutionError::Unexpected { .. },
            ..
        } => "RAYFLOW_INVALID_TRANSITION",
        _ => "RAYFLOW_COMMAND_FAILED",
    }
}
