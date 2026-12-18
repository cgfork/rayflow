use catalog::{Transfer, model::Catalog};
use connectrpc::{
    ConnectError, ErrorCode,
    client::{BoxFuture, ClientBody, ClientConfig, ClientTransport},
    http::{Request, Response},
};
use http_body_util::BodyExt;
use rayflow_api::connect::{CodecError, to_domain, v1};
use rayflow_core::graph::GraphStore;
use rayflow_core::graph::domain::dag::DAG;
use rayflow_core::pagination::{Page, PageRequest};
use rayflow_core::scheduler::domain::Job;
use reqwest::{StatusCode, header};
use uuid::Uuid;
use workflow::JobArtifactName;

use crate::{errors::Error, settings::Settings};

#[derive(Clone)]
pub struct Client {
    transport: HttpTransport,
    config: ClientConfig,
    settings: Settings,
}

pub(crate) struct AssetGrant {
    pub asset_id: Uuid,
    pub sha256: String,
    pub transfer: Transfer,
}

impl Client {
    /// Prepares the catalog for durable job metadata, including expired jobs.
    /// Returns `None` when the server has no object storage configured.
    /// Returns `ClaimLost` for terminal jobs with no recorded result owner.
    pub async fn prepare_job_artifact(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: JobArtifactName,
        size: u64,
    ) -> Result<Option<Transfer>, Error> {
        let response = self
            .jobs()
            .prepare_job_artifact(v1::PrepareJobArtifactRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                filename: Some(filename.as_str().into()),
                size,
                ..Default::default()
            })
            .await;
        match response {
            Err(error)
                if has_code(
                    &error,
                    ErrorCode::Unavailable,
                    "RAYFLOW_STORAGE_UNAVAILABLE",
                ) =>
            {
                Ok(None)
            }
            Err(error)
                if has_code(
                    &error,
                    ErrorCode::Aborted,
                    "RAYFLOW_JOB_RESULT_OWNER_UNKNOWN",
                ) =>
            {
                Err(Error::ClaimLost(job_id))
            }
            Err(error) => Err(error.into()),
            Ok(response) => Ok(Some(to_domain(&response.into_owned())?)),
        }
    }

    /// Publishes uploaded job metadata.
    pub async fn commit_job_artifact(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: JobArtifactName,
        catalog_uuid: Uuid,
    ) -> Result<(), Error> {
        let response = self
            .jobs()
            .commit_job_artifact(v1::CommitJobArtifactRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                filename: Some(filename.as_str().into()),
                catalog_uuid: catalog_uuid.to_string(),
                ..Default::default()
            })
            .await?
            .into_owned();
        let acknowledged = response
            .catalog_uuid
            .parse()
            .map_err(|_| CodecError::Shape("commit catalog UUID".into()))?;
        verify_catalog_uuid(catalog_uuid, acknowledged)?;
        verify_committed_catalog(catalog_uuid, response.catalog.as_option())
    }

    /// Prepares an output catalog and returns its ordinary upload signature.
    pub async fn prepare_upload(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: &str,
        size: u64,
        format: &str,
    ) -> Result<Transfer, Error> {
        let result = self
            .jobs()
            .prepare_output(v1::PrepareOutputRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                filename: filename.into(),
                size: Some(size),
                format: Some(format.into()),
                ..Default::default()
            })
            .await;
        Ok(to_domain(&claim_result(job_id, result)?.into_owned())?)
    }

    pub async fn commit_upload(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: &str,
        catalog_uuid: Uuid,
    ) -> Result<(), Error> {
        let result = self
            .jobs()
            .commit_output(v1::CommitOutputRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                filename: filename.into(),
                catalog_uuid: catalog_uuid.to_string(),
                ..Default::default()
            })
            .await;
        let response = claim_result(job_id, result)?.into_owned();
        response
            .file_uuid
            .parse::<Uuid>()
            .map_err(|_| CodecError::Shape("commit file UUID".into()))?;
        verify_committed_catalog(catalog_uuid, response.catalog.as_option())
    }

    pub async fn create_multipart_upload(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: &str,
        size: u64,
        format: &str,
    ) -> Result<Transfer, Error> {
        let result = self
            .jobs()
            .create_multipart_output(v1::CreateMultipartOutputRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                filename: filename.into(),
                size: Some(size),
                format: Some(format.into()),
                ..Default::default()
            })
            .await;
        Ok(to_domain(&claim_result(job_id, result)?.into_owned())?)
    }

    pub async fn upload_multipart_part(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: &str,
        catalog_uuid: Uuid,
        upload_id: &str,
        part_number: u32,
    ) -> Result<catalog::PresignedUrl, Error> {
        let result = self
            .jobs()
            .upload_multipart_output(v1::UploadMultipartOutputRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                filename: filename.into(),
                catalog_uuid: catalog_uuid.to_string(),
                upload_id: upload_id.into(),
                part_number,
                ..Default::default()
            })
            .await;
        Ok(to_domain(&claim_result(job_id, result)?.into_owned())?)
    }

    pub async fn complete_multipart_upload(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: &str,
        catalog_uuid: Uuid,
        upload_id: &str,
    ) -> Result<catalog::PresignedUrl, Error> {
        let result = self
            .jobs()
            .complete_multipart_output(v1::CompleteMultipartOutputRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                filename: filename.into(),
                catalog_uuid: catalog_uuid.to_string(),
                upload_id: upload_id.into(),
                ..Default::default()
            })
            .await;
        Ok(to_domain(&claim_result(job_id, result)?.into_owned())?)
    }

    pub async fn abort_multipart_upload(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: &str,
        catalog_uuid: Uuid,
        upload_id: &str,
    ) -> Result<catalog::PresignedUrl, Error> {
        let result = self
            .jobs()
            .abort_multipart_output(v1::AbortMultipartOutputRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                filename: filename.into(),
                catalog_uuid: catalog_uuid.to_string(),
                upload_id: upload_id.into(),
                ..Default::default()
            })
            .await;
        Ok(to_domain(&claim_result(job_id, result)?.into_owned())?)
    }

    pub async fn download_input(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: &str,
    ) -> Result<Option<Transfer>, Error> {
        let response = self
            .jobs()
            .presign_input(v1::PresignInputRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                filename: filename.into(),
                ..Default::default()
            })
            .await;
        match response {
            Err(error) if error.http_status() == StatusCode::NOT_FOUND => Ok(None),
            Err(error) => Err(error.into()),
            Ok(response) => Ok(Some(to_domain(&response.into_owned())?)),
        }
    }

    pub(crate) async fn download_asset(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: &str,
    ) -> Result<AssetGrant, Error> {
        let response = v1::AssetServiceClient::new(self.transport.clone(), self.config.clone())
            .presign_job_asset(v1::PresignJobAssetRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                filename: filename.into(),
                ..Default::default()
            })
            .await?
            .into_owned();
        let transfer = to_domain(&response)?;
        let asset_id = response
            .asset_id
            .parse()
            .map_err(|_| CodecError::Shape("download grant asset UUID".into()))?;
        Ok(AssetGrant {
            asset_id,
            sha256: response.sha256,
            transfer,
        })
    }

    pub fn new(settings: Settings) -> Result<Self, Error> {
        if settings.request_timeout.is_zero() {
            return Err(Error::Settings("request timeout must be positive"));
        }
        let mut headers = header::HeaderMap::new();
        if let Some(token) = &settings.auth_token {
            if token.is_empty() {
                return Err(Error::Settings("auth_token must not be empty"));
            }
            let mut value = header::HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| Error::Settings("auth_token must be a valid HTTP header"))?;
            value.set_sensitive(true);
            headers.insert(header::AUTHORIZATION, value);
        }
        let base = format!("{}/api/v1", settings.server_url.trim_end_matches('/'))
            .parse()
            .map_err(|_| Error::Settings("server_url must be a valid HTTP URI"))?;
        let config = ClientConfig::new(base)
            .with_default_timeout(settings.request_timeout)
            .with_default_headers(headers);
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(settings.request_timeout)
            .build()?;
        Ok(Self {
            transport: HttpTransport(http),
            config,
            settings,
        })
    }

    pub(crate) fn settings(&self) -> &Settings {
        &self.settings
    }

    fn jobs(&self) -> v1::JobServiceClient<HttpTransport> {
        v1::JobServiceClient::new(self.transport.clone(), self.config.clone())
    }

    pub async fn poll(&self, request: v1::PollJobsRequest) -> Result<Vec<Job>, Error> {
        let response = self.jobs().poll_jobs(request).await?;
        response
            .into_owned()
            .jobs
            .iter()
            .map(|job| to_domain(job).map_err(Error::from))
            .collect()
    }

    /// Reads a published graph, optionally selecting an exact version.
    pub async fn graph(&self, graph_id: Uuid, version: Option<u64>) -> Result<DAG, Error> {
        let response = v1::GraphServiceClient::new(self.transport.clone(), self.config.clone())
            .read_graph(v1::ReadGraphRequest {
                graph_id: graph_id.to_string(),
                version,
                ..Default::default()
            })
            .await?;
        Ok(to_domain(&response.into_owned())?)
    }

    pub async fn fail(&self, agent_id: Uuid, job_id: Uuid) -> Result<(), Error> {
        let response = self
            .jobs()
            .fail_job(v1::FailJobRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                ..Default::default()
            })
            .await;
        claim_result(job_id, response).map(|_| ())
    }

    /// Reports a yielded job so its node can be resumed later.
    pub async fn yield_job(&self, agent_id: Uuid, job_id: Uuid) -> Result<(), Error> {
        let response = self
            .jobs()
            .yield_job(v1::YieldJobRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                ..Default::default()
            })
            .await;
        claim_result(job_id, response).map(|_| ())
    }

    pub async fn succeed(&self, agent_id: Uuid, job_id: Uuid) -> Result<(), Error> {
        let response = self
            .jobs()
            .succeed_job(v1::SucceedJobRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                ..Default::default()
            })
            .await;
        claim_result(job_id, response).map(|_| ())
    }

    pub async fn terminate(&self, agent_id: Uuid, job_id: Uuid) -> Result<(), Error> {
        let response = self
            .jobs()
            .terminate_job(v1::TerminateJobRequest {
                job_id: job_id.to_string(),
                agent_id: agent_id.to_string(),
                ..Default::default()
            })
            .await;
        claim_result(job_id, response).map(|_| ())
    }
}

fn verify_catalog_uuid(expected: Uuid, actual: Uuid) -> Result<(), Error> {
    if actual != expected {
        return Err(Error::CatalogMismatch { expected, actual });
    }
    Ok(())
}

fn verify_committed_catalog(expected: Uuid, catalog: Option<&v1::Catalog>) -> Result<(), Error> {
    let catalog: Catalog =
        to_domain(catalog.ok_or_else(|| CodecError::Shape("commit catalog".into()))?)?;
    verify_catalog_uuid(expected, catalog.uuid)?;
    if !catalog.uploaded {
        return Err(Error::Artifact("committed catalog must be uploaded".into()));
    }
    Ok(())
}

fn has_code(error: &ConnectError, code: ErrorCode, business_code: &str) -> bool {
    error.code == code
        && error
            .response_headers()
            .get("rayflow-error-code")
            .is_some_and(|value| value == business_code)
}

fn claim_result<T>(job_id: Uuid, result: Result<T, ConnectError>) -> Result<T, Error> {
    match result {
        Err(error) if error.http_status() == StatusCode::CONFLICT => Err(Error::ClaimLost(job_id)),
        result => result.map_err(Error::from),
    }
}

/// Reuses the agent's HTTP settings with the generated Connect client.
#[derive(Clone)]
struct HttpTransport(reqwest::Client);

impl ClientTransport for HttpTransport {
    type ResponseBody = reqwest::Body;
    type Error = ConnectError;

    fn send(
        &self,
        request: Request<ClientBody>,
    ) -> BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>> {
        let client = self.0.clone();
        Box::pin(async move {
            let (parts, body) = request.into_parts();
            let bytes = body.collect().await?.to_bytes();
            let response = client
                .request(parts.method, parts.uri.to_string())
                .headers(parts.headers)
                .body(bytes)
                .send()
                .await
                .map_err(|error| ConnectError::unavailable_from_transport("agent RPC", error))?;
            let status = response.status();
            if status.is_redirection() {
                return Err(
                    ConnectError::unknown("unexpected RPC redirect").with_http_status(status)
                );
            }
            // Preserve the status of a proxy response that has no Connect error body.
            if let Err(error) = response.error_for_status_ref()
                && !response
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .is_some_and(|value| value.as_bytes().starts_with(b"application/json"))
            {
                return Err(
                    ConnectError::unknown("HTTP error without a Connect response")
                        .with_http_status(status)
                        .with_source(error),
                );
            }
            Ok(response.into())
        })
    }
}

impl GraphStore<Uuid> for Client {
    type G = DAG;
    type Err = Error;

    async fn graphs(
        &mut self,
        page: PageRequest,
        graph_id: Option<Uuid>,
    ) -> Result<Page<Self::G>, Error> {
        let response = v1::GraphServiceClient::new(self.transport.clone(), self.config.clone())
            .list_graphs(v1::ListGraphsRequest {
                graph_id: graph_id.map(|id| id.to_string()),
                before: page.before(),
                limit: Some(page.limit() as u32),
                ..Default::default()
            })
            .await?;
        Ok(to_domain(&response.into_owned())?)
    }

    async fn load(&mut self, graph_id: Uuid, version: Option<u64>) -> Result<Self::G, Error> {
        self.graph(graph_id, version).await
    }
}
