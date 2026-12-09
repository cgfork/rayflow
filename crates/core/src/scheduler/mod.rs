//! Job assignments and execution outcomes reported by agents.

use uuid::Uuid;

use crate::Id;

/// A job's identifier and the payload an agent receives when scheduled.
pub struct Job<I, D> {
    pub id: I,
    pub job: D,
}

/// Assigns jobs to agents and accepts outcome reports for each job.
#[allow(async_fn_in_trait)]
pub trait Scheduler {
    /// Identifies a scheduled job in subsequent outcome reports.
    type JobId: Id;
    /// Payload returned to the agent. It may borrow from the scheduler.
    type JobData<'a>
    where
        Self: 'a;
    /// Error returned while assigning jobs or recording their outcomes.
    type Err;

    /// Returns the jobs assigned to `agent_id` in this scheduling pass.
    async fn schedule(
        &mut self,
        agent_id: Uuid,
    ) -> Result<impl Iterator<Item = Job<Self::JobId, Self::JobData<'_>>>, Self::Err>;

    /// Records successful completion by the reporting agent.
    async fn succeed(&mut self, job_id: Self::JobId, agent_id: Uuid) -> Result<(), Self::Err>;

    /// Records cancellation of the agent's job.
    async fn cancel(&mut self, job_id: Self::JobId, agent_id: Uuid) -> Result<(), Self::Err>;

    /// Records execution failure reported by the agent.
    async fn fail(&mut self, job_id: Self::JobId, agent_id: Uuid) -> Result<(), Self::Err>;

    /// Records termination of the agent's job.
    async fn terminate(&mut self, job_id: Self::JobId, agent_id: Uuid) -> Result<(), Self::Err>;

    /// Records that the agent yielded the job so its node can be resumed later.
    async fn r#yield(&mut self, job_id: Self::JobId, agent_id: Uuid) -> Result<(), Self::Err>;
}
