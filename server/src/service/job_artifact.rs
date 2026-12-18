//! Storage and claim checks for job metadata archives.

use catalog::{PresignedUrl, model::Catalog};
use jiff::Timestamp;
use rayflow_core::scheduler::db::{Job, Status};
use toasty::{Executor, Transaction, schema::Model};
use uuid::Uuid;
use workflow::JobArtifactName;

use super::AppError;

#[derive(Debug, serde::Serialize)]
pub(crate) struct JobArtifactDownload {
    pub catalog: Catalog,
    #[serde(flatten)]
    pub presigned: PresignedUrl,
}

#[derive(Debug, toasty::Model)]
#[table = "job_artifact"]
#[unique(job_uuid, filename)]
pub(crate) struct JobArtifact {
    #[key]
    #[auto]
    pub id: u64,
    pub job_uuid: Uuid,
    #[column(type = varchar(255))]
    pub filename: String,
    pub agent_id: Uuid,
    #[unique]
    pub catalog_uuid: Option<Uuid>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

/// Record the successful delivery before the poll transaction commits.
pub(super) async fn record_assignment(
    tx: &mut Transaction<'_>,
    job_id: Uuid,
    agent_id: Uuid,
) -> Result<(), AppError> {
    let table = tx
        .schema()
        .table_for(JobArtifact::id())
        .name
        .replace('`', "``");
    // The owner and any prepared catalog must survive job redelivery.
    // Toasty does not express an atomic insert with a no-op on duplicate.
    toasty::sql::statement(format!(
        "INSERT INTO `{table}` (job_uuid, filename, agent_id, created_at, updated_at) \
         VALUES (?, ?, ?, CURRENT_TIMESTAMP(6), CURRENT_TIMESTAMP(6)) \
         ON DUPLICATE KEY UPDATE job_uuid = VALUES(job_uuid)",
    ))
    .bind(job_id)
    .bind(JobArtifactName::Result.as_str())
    .bind(agent_id)
    .exec(tx)
    .await?;
    Ok(())
}

pub(super) async fn lock_assignment(
    tx: &mut Transaction<'_>,
    job_id: Uuid,
    agent_id: Uuid,
) -> Result<Option<JobArtifact>, AppError> {
    let table = tx.schema().table_for(Job::id()).name.replace('`', "``");
    // Lock the job in the same order as poll, including before an artifact exists.
    let locked = toasty::sql::query(format!(
        "SELECT id FROM `{table}` WHERE uuid = ? FOR UPDATE"
    ))
    .bind(job_id)
    .column_types([toasty::stmt::Type::U64])
    .exec(&mut *tx)
    .await?;
    if locked.is_empty() {
        return Err(AppError::JobNotFound(job_id));
    }
    let job = Job::filter_by_uuid(job_id).get(&mut *tx).await?;
    if job.agent_id.is_some_and(|owner| owner != agent_id) {
        return Err(AppError::JobConflict(job_id));
    }
    let assignment =
        || JobArtifact::filter_by_job_uuid_and_filename(job_id, JobArtifactName::Result.as_str());
    if let Some(result) = assignment().first().exec(&mut *tx).await? {
        if result.agent_id == agent_id {
            return Ok(Some(result));
        }
        return Err(AppError::JobConflict(job_id));
    }
    if matches!(
        job.status,
        Status::Yielded | Status::Succeeded | Status::Failed | Status::Terminated
    ) && job.agent_id.is_none()
    {
        return Ok(None);
    }
    // An older server might have delivered the job without recording the
    // result owner. Only its current claim can establish ownership here.
    if job.status != Status::Polled || job.agent_id != Some(agent_id) {
        return Err(AppError::JobConflict(job_id));
    }
    record_assignment(tx, job_id, agent_id).await?;
    Ok(Some(assignment().get(tx).await?))
}

pub(super) async fn find_artifact(
    tx: &mut Transaction<'_>,
    assignment: JobArtifact,
    filename: JobArtifactName,
) -> Result<Option<JobArtifact>, AppError> {
    if filename == JobArtifactName::Result {
        return Ok(Some(assignment));
    }
    Ok(
        JobArtifact::filter_by_job_uuid_and_filename(assignment.job_uuid, filename.as_str())
            .first()
            .exec(tx)
            .await?,
    )
}

pub(super) async fn verify_assignment(
    tx: &mut Transaction<'_>,
    job_id: Uuid,
    agent_id: Uuid,
) -> Result<(), AppError> {
    let assignment =
        JobArtifact::filter_by_job_uuid_and_filename(job_id, JobArtifactName::Result.as_str())
            .first()
            .exec(tx)
            .await?;
    if assignment.is_some_and(|assignment| assignment.agent_id == agent_id) {
        Ok(())
    } else {
        Err(AppError::JobConflict(job_id))
    }
}
