//! Leader-protected application of commands, tasks, and job results.

use std::{future::Future, time::Duration};

use autopilot::{actuator, navigator, thruster};
use coordinator::TransactionalLeaderElection;
use rayflow_core::{
    errors,
    graph::{ForkPoint, GraphStore},
    poll,
};
use toasty::{Db, Transaction};
use tokio::time::{MissedTickBehavior, interval};
use uuid::Uuid;

/// Error returned by a pilot pass.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Core database or execution error.
    #[error(transparent)]
    Core(#[from] errors::Error),
    /// Database operation failed.
    #[error(transparent)]
    Database(#[from] toasty::Error),
    /// Leader election returned an error.
    #[error("leader election: {0}")]
    Leader(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Number of entries processed in one pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Step {
    /// Commands consumed.
    pub commands: usize,
    /// Tasks consumed.
    pub tasks: usize,
    /// Job results consumed.
    pub events: usize,
}

/// Consumes the execution logs while holding the leader lease.
pub struct Pilot<E = coordinator::mysql::MySqlLeaderElection, G = Db> {
    election: E,
    db: Db,
    graph: G,
    batch: usize,
    poll_interval: Duration,
    poll_config: poll::Config,
    job_timeout_gap: Duration,
}

impl<E> Pilot<E> {
    /// Creates a pilot using the database as its graph store.
    pub fn new(election: E, db: Db, batch: usize, poll_interval: Duration) -> Self {
        assert!(batch > 0 && !poll_interval.is_zero());
        Self {
            election,
            graph: db.clone(),
            db,
            batch,
            poll_interval,
            poll_config: Default::default(),
            job_timeout_gap: Duration::from_secs(10),
        }
    }
}

impl<E, G> Pilot<E, G> {
    /// Sets the configured grace period for expired jobs.
    pub fn with_job_timeout_gap(mut self, gap: Duration) -> Self {
        self.job_timeout_gap = gap;
        self
    }

    /// Sets the missing-offset timeout for all consumed logs.
    pub fn with_gap_timeout(mut self, gap: Duration) -> Self {
        self.poll_config.gap_timeout = gap;
        self
    }

    /// Overrides the published graph store.
    pub fn with_graph_store<S>(self, graph: S) -> Pilot<E, S> {
        Pilot {
            election: self.election,
            db: self.db,
            graph,
            batch: self.batch,
            poll_interval: self.poll_interval,
            poll_config: self.poll_config,
            job_timeout_gap: self.job_timeout_gap,
        }
    }

    /// Returns the leader-election handle.
    pub fn election(&self) -> &E {
        &self.election
    }
}

impl<E, G> Pilot<E, G>
where
    E: for<'tx> TransactionalLeaderElection<Transaction<'tx>>,
    G: GraphStore<Uuid, Err = errors::Error>,
    G::G: ForkPoint<GraphId = Uuid, NodeId = Uuid>,
{
    /// Returns whether this pilot holds leadership.
    pub async fn is_leader(&self) -> Result<bool, Error> {
        self.election
            .is_leader()
            .await
            .map_err(|err| Error::Leader(Box::new(err)))
    }

    /// Processes one bounded pass with the leader row locked through commit.
    pub async fn step(&mut self) -> Result<Step, Error> {
        let mut db = self.db.clone();
        let mut tx = db.transaction().await?;
        if !self
            .election
            .acquire_in(&mut tx)
            .await
            .map_err(|err| Error::Leader(Box::new(err)))?
        {
            tx.commit().await?;
            return Ok(Step::default());
        }
        let events =
            navigator::tick(&mut tx, self.batch, self.poll_config, self.job_timeout_gap).await?;
        let commands =
            actuator::tick(&mut tx, &mut self.graph, self.batch, self.poll_config).await?;
        let tasks = thruster::tick(&mut tx, self.batch, self.poll_config).await?;
        tx.commit().await?;
        Ok(Step {
            commands,
            tasks,
            events,
        })
    }

    /// Runs passes until shutdown and then releases the leader lease.
    pub async fn run<F: Future<Output = ()>>(&mut self, shutdown: F) -> Result<(), Error> {
        tokio::pin!(shutdown);
        let mut ticker = interval(self.poll_interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    self.election.resign().await.map_err(|err| Error::Leader(Box::new(err)))?;
                    return Ok(());
                }
                _ = ticker.tick() => {
                    if let Err(error) = self.step().await {
                        tracing::error!(%error, "rayflow pilot pass failed");
                    }
                }
            }
        }
    }
}
