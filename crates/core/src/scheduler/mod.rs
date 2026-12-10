//! Job assignments and execution outcomes reported by agents.
//!
pub mod domain;
pub mod mysql;

use crate::Id;

/// A job's identifier and the payload an agent receives when scheduled.
pub struct Job<I, D> {
    pub id: I,
    pub job: D,
}

/// Assigns work to agents and records their execution outcomes.
///
/// An agent requests assignments with its UUID through [`schedule`](Self::schedule).
/// It reports an outcome using that same UUID and the [`Job::id`] returned with
/// the assignment. The scheduler chooses the payload and how to persist reports.
#[allow(async_fn_in_trait)]
pub trait JobScheduler<T> {
    /// Stable identifier of a job assignment, used in subsequent outcome reports.
    type JobId: Id;

    /// Execution payload paired with a job ID. It may borrow from the scheduler
    /// for the duration of the scheduling iterator.
    type JobData<'a>
    where
        Self: 'a;

    /// Error returned while assigning jobs or recording their outcomes.
    type Err;

    /// Returns the jobs assigned to `agent_id` in this scheduling pass.
    ///
    /// An empty iterator means the pass produced no assignments. Consume or
    /// drop the iterator before calling another operation on the scheduler.
    async fn schedule(
        &mut self,
        target: T,
    ) -> Result<impl Iterator<Item = Job<Self::JobId, Self::JobData<'_>>>, Self::Err>;

    /// Records that `agent_id` completed `job_id` successfully.
    async fn succeed(&mut self, job_id: Self::JobId, target: T) -> Result<(), Self::Err>;

    /// Records cancellation of the assignment identified by `job_id` and `agent_id`.
    async fn cancel(&mut self, job_id: Self::JobId, target: T) -> Result<(), Self::Err>;

    /// Records that `agent_id` reported an execution failure for `job_id`.
    async fn fail(&mut self, job_id: Self::JobId, target: T) -> Result<(), Self::Err>;

    /// Records that `agent_id` stopped execution of `job_id` and reported termination.
    async fn terminate(&mut self, job_id: Self::JobId, target: T) -> Result<(), Self::Err>;

    /// Records that `agent_id` yielded `job_id`, ending the assignment so its
    /// node can be resumed later.
    async fn r#yield(&mut self, job_id: Self::JobId, target: T) -> Result<(), Self::Err>;
}

#[allow(async_fn_in_trait)]
pub trait JobDispatcher<T> {
    type Err;
    async fn dispatch(&mut self, task: T) -> Result<(), Self::Err>;
}
