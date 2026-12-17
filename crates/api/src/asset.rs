//! Asset library and job-scoped asset downloads.

use catalog::{PresignedUrl, model::Catalog};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::run::Transfer;

#[derive(Debug, Serialize, Deserialize)]
pub struct AssetDescriptor {
    pub asset_id: Uuid,
    pub name: String,
    pub version: u64,
    pub size: u64,
    pub format: String,
    pub sha256: String,
    pub created_by: String,
    pub created_at: Timestamp,
    pub published_at: Timestamp,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PublishedAsset {
    #[serde(flatten)]
    pub asset: AssetDescriptor,
    pub catalog: Catalog,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PrepareAssetRequest {
    pub name: String,
    pub version: u64,
    pub size: u64,
    pub format: String,
    pub sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum PrepareAssetResponse {
    Pending {
        asset_id: Uuid,
        upload_id: Uuid,
        upload: PresignedUrl,
        catalog: Catalog,
    },
    Published {
        #[serde(flatten)]
        asset: PublishedAsset,
    },
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CommitAssetRequest {
    pub upload_id: Uuid,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ImportAssetRequest {
    pub source_key: String,
    pub format: String,
    pub sha256: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PresignJobAssetRequest {
    pub job_id: Uuid,
    pub agent_id: Uuid,
    pub filename: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AssetTransfer {
    pub asset_id: Uuid,
    pub sha256: String,
    #[serde(flatten)]
    pub transfer: Transfer,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct AssetQuery {
    pub name: Option<String>,
}
