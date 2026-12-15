//! Job assignments and execution outcomes reported by agents.
//!
pub mod db;
pub mod domain;
mod spec;

pub use spec::ResourceSpec;

use std::collections::HashMap;

use crate::Id;

/// A job's identifier and the payload an agent receives when scheduled.
pub struct Job<I, D> {
    pub id: I,
    pub job: D,
}

/// Assigns work to agents and records their execution outcomes.
///
/// `T` describes the scheduling target. Request work for that target through
/// [`schedule`](Self::schedule) or recover an existing assignment through
/// [`reclaim`](Self::reclaim). Report an outcome using the same target identity
/// and the [`Job::id`] returned with the assignment.
///
/// The SQL implementation identifies an agent by its UUID and accepts
/// outcome reports for jobs in the `Polled` state owned by that agent.
#[allow(async_fn_in_trait)]
pub trait JobScheduler<T> {
    /// Stable identifier of a job assignment, used in subsequent outcome reports.
    type JobId: Id;

    /// Execution payload paired with a job ID. It may borrow from the scheduler
    /// for the lifetime of the returned jobs.
    type JobData<'a>
    where
        Self: 'a;

    /// Error returned by job recovery, scheduling, or outcome reporting.
    type Err;

    /// Returns the jobs previously assigned to `target` that it can reclaim,
    /// keyed by job ID. An empty map means there are no reclaimable assignments.
    async fn reclaim(
        &mut self,
        target: &T,
    ) -> Result<HashMap<Self::JobId, Job<Self::JobId, Self::JobData<'_>>>, Self::Err>;

    /// Returns the jobs assigned to `target` in this scheduling pass.
    ///
    /// The SQL store claims up to 64 jobs from one group with the same priority and spec,
    /// favoring priority, capacity utilization, then the oldest queued job.
    /// For an `Agent` target, register and lock the agent in the calling
    /// transaction and populate its active jobs before scheduling. Claims
    /// made inside that transaction become visible when the caller commits it.
    ///
    /// An empty iterator means the pass produced no assignments. Consume or
    /// drop the iterator before calling another operation on the scheduler.
    async fn schedule(
        &mut self,
        target: &T,
    ) -> Result<impl Iterator<Item = Job<Self::JobId, Self::JobData<'_>>>, Self::Err>;

    /// Records successful completion of `job_id` by `target`.
    async fn succeed(&mut self, job_id: Self::JobId, target: &T) -> Result<(), Self::Err>;

    /// Reports cancellation of the assignment identified by `job_id` and `target`.
    async fn cancel(&mut self, job_id: Self::JobId, target: &T) -> Result<(), Self::Err>;

    /// Records an execution failure reported by `target` for `job_id`.
    async fn fail(&mut self, job_id: Self::JobId, target: &T) -> Result<(), Self::Err>;

    /// Records that `target` stopped executing `job_id` and reported termination.
    async fn terminate(&mut self, job_id: Self::JobId, target: &T) -> Result<(), Self::Err>;

    /// Records that `target` yielded `job_id`, ending the assignment so its
    /// node can be resumed later.
    async fn r#yield(&mut self, job_id: Self::JobId, target: &T) -> Result<(), Self::Err>;
}

/// Prepares a job from a logical task for later assignment by a [`JobScheduler`].
///
/// `T` is the task consumed by the dispatcher. The SQL implementation
/// resolves the node configuration using the run annotations and stores the
/// effective configuration, exact resource requirements, resource spec, and
/// positive lease duration on the new job. The spec rounds CPU, host memory,
/// and GPU memory up to their tiers. Invalid requirements fail dispatch before
/// a job is inserted.
#[allow(async_fn_in_trait)]
pub trait JobDispatcher<T> {
    /// Error returned while preparing or recording the job.
    type Err;

    /// Consumes `task` and makes its job available for scheduling.
    async fn dispatch(&mut self, task: T) -> Result<(), Self::Err>;
}

/// Marker trait for a backend that tracks agent registration and liveness.
pub trait AgentRegistry {}
