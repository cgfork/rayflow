mod legacy_graph;

use toasty::migration::{MigrationFile, MigrationReport, MigrationSet};
use url::Url;

pub const MIGRATIONS: MigrationSet = MigrationSet::new(&[
    MigrationFile::new(
        1,
        "initial_schema",
        include_str!("../migrations/0001_initial.sql"),
    ),
    MigrationFile::new(
        2,
        "legacy_job_defaults",
        include_str!("../migrations/0002_legacy_job_defaults.sql"),
    ),
    MigrationFile::new(
        3,
        "unique_run",
        include_str!("../migrations/0003_unique_run.sql"),
    ),
    MigrationFile::new(
        4,
        "command_result",
        include_str!("../migrations/0004_command_result.sql"),
    ),
    MigrationFile::new(
        5,
        "command_result_error_code",
        include_str!("../migrations/0005_command_result_error_code.sql"),
    ),
    MigrationFile::new(
        6,
        "node_run_ineffective",
        include_str!("../migrations/0006_node_run_ineffective.sql"),
    ),
    MigrationFile::new(
        7,
        "authentication",
        include_str!("../migrations/0007_authentication.sql"),
    ),
    MigrationFile::new(8, "catalog", include_str!("../migrations/0008_catalog.sql")),
    MigrationFile::new(
        9,
        "run_config_execution_fields",
        include_str!("../migrations/0009_run_config_execution_fields.sql"),
    ),
    MigrationFile::new(
        10,
        "catalog_uploaded",
        include_str!("../migrations/0010_catalog_uploaded.sql"),
    ),
    MigrationFile::new(
        11,
        "catalog_url",
        include_str!("../migrations/0011_catalog_url.sql"),
    ),
    MigrationFile::new(
        12,
        "catalog_remove_deleted_at",
        include_str!("../migrations/0012_catalog_remove_deleted_at.sql"),
    ),
    MigrationFile::new(
        13,
        "file_remove_deleted_at",
        include_str!("../migrations/0013_file_remove_deleted_at.sql"),
    ),
    MigrationFile::new(
        14,
        "auth_user",
        include_str!("../migrations/0014_auth_user.sql"),
    ),
    MigrationFile::new(
        15,
        "auth_session",
        include_str!("../migrations/0015_auth_session.sql"),
    ),
    MigrationFile::new(
        16,
        "auth_login_flow",
        include_str!("../migrations/0016_auth_login_flow.sql"),
    ),
    MigrationFile::new(
        17,
        "catalog_key",
        include_str!("../migrations/0017_catalog_key.sql"),
    ),
    MigrationFile::new(
        18,
        "file_fullpath",
        include_str!("../migrations/0018_file_fullpath.sql"),
    ),
    MigrationFile::new(
        19,
        "node_run_uuid",
        include_str!("../migrations/0019_node_run_uuid.sql"),
    ),
    MigrationFile::new(
        20,
        "file_node_run",
        include_str!("../migrations/0020_file_node_run.sql"),
    ),
    MigrationFile::new(
        21,
        "file_catalog_key",
        include_str!("../migrations/0021_file_catalog_key.sql"),
    ),
    MigrationFile::new(
        22,
        "uuid_references",
        include_str!("../migrations/0022_uuid_references.sql"),
    ),
    MigrationFile::new(
        23,
        "job_result",
        include_str!("../migrations/0023_job_result.sql"),
    ),
    MigrationFile::new(
        24,
        "job_artifact",
        include_str!("../migrations/0024_job_artifact.sql"),
    ),
    MigrationFile::new(
        25,
        "unique_run_config",
        include_str!("../migrations/0025_unique_run_config.sql"),
    ),
    MigrationFile::new(
        26,
        "named_node_config",
        include_str!("../migrations/0026_named_node_config.sql"),
    ),
    MigrationFile::new(27, "asset", include_str!("../migrations/0027_asset.sql")),
    MigrationFile::new(
        28,
        "asset_promotion",
        include_str!("../migrations/0028_asset_promotion.sql"),
    ),
    MigrationFile::new(
        29,
        "gpu_memory",
        include_str!("../migrations/0029_gpu_memory.sql"),
    ),
    MigrationFile::new(
        30,
        "gpu_devices",
        include_str!("../migrations/0030_gpu_devices.sql"),
    ),
    MigrationFile::new(
        31,
        "remove_required_gpu_cdi_device",
        include_str!("../migrations/0031_remove_required_gpu_cdi_device.sql"),
    ),
    MigrationFile::new(
        32,
        "core_jobs",
        include_str!("../migrations/0032_core_jobs.sql"),
    ),
]);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(
        "database_url must be a mysql:// URL with a database name of 1–64 letters, digits, underscores, or hyphens"
    )]
    InvalidDatabaseUrl,
    #[error(transparent)]
    Database(#[from] toasty::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    InvalidLegacyData(String),
}

pub async fn initialize(database_url: &str) -> Result<MigrationReport, Error> {
    let mut url = Url::parse(database_url).map_err(|_| Error::InvalidDatabaseUrl)?;
    let name = url.path().strip_prefix('/').unwrap_or_default().to_owned();
    if url.scheme() != "mysql"
        || url.host_str().is_none()
        || url.fragment().is_some()
        || name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return Err(Error::InvalidDatabaseUrl);
    }

    url.set_path("/information_schema");
    let mut admin = toasty::Db::builder()
        .models(crate::models())
        .connect(url.as_str())
        .await?;
    // Toasty migrations require a database; database creation has no model operation.
    toasty::sql::statement(format!(
        "CREATE DATABASE IF NOT EXISTS `{name}` CHARACTER SET utf8mb4"
    ))
    .exec(&mut admin)
    .await?;
    let db = toasty::Db::builder()
        .models(crate::models())
        .connect(database_url)
        .await?;
    let report = MIGRATIONS.apply(&db).await?;
    let mut db = db;
    let pending = toasty::sql::query(
        "SELECT id FROM task_event WHERE id > COALESCE((SELECT `offset` FROM poll_offset WHERE name = 'task_event'), 0) LIMIT 1",
    ).exec(&mut db).await?;
    let dryrun = toasty::sql::query(
        "SELECT id FROM command_entry WHERE JSON_CONTAINS_PATH(command, 'one', '$.Dryrun') AND id > COALESCE((SELECT `offset` FROM poll_offset WHERE name = 'command_entry'), 0) LIMIT 1",
    ).exec(&mut db).await?;
    if !pending.is_empty() || !dryrun.is_empty() {
        return Err(Error::InvalidLegacyData(
            "Drain legacy task events and Dryrun commands before switching to core".into(),
        ));
    }
    convert_workflow_data(&mut db).await?;
    Ok(report)
}

async fn convert_workflow_data(db: &mut toasty::Db) -> Result<(), Error> {
    use rayflow_core::{
        graph::db::{DraftGraph, Graph},
        scheduler::{
            ResourceSpec,
            db::{Job, Status},
        },
        toastyext::util::columns,
    };
    use toasty::{Json, stmt::Type};

    let mut tx = db.transaction().await?;
    for row in Graph::all().exec(&mut tx).await? {
        if is_legacy_graph(row.graph.as_ref()) {
            let graph = legacy_graph::convert(row.graph.0)?;
            Graph::filter_by_id(row.id)
                .update()
                .graph(Json(graph))
                .updated_at(row.updated_at)
                .exec(&mut tx)
                .await?;
        }
    }
    for row in DraftGraph::all().exec(&mut tx).await? {
        if is_legacy_graph(row.graph.as_ref()) {
            let graph = legacy_graph::convert(row.graph.0)?;
            DraftGraph::filter_by_id(row.id)
                .update()
                .graph(Json(graph))
                .updated_at(row.updated_at)
                .exec(&mut tx)
                .await?;
        }
    }
    // Retain the old config IDs and audit fields. Core's config now contains the
    // original requirements, while the SQL-only legacy columns are ignored.
    toasty::sql::statement(
        "UPDATE node_config SET config = JSON_SET(config, '$.cpu_millicores', required_cpu_cores * 1000,          '$.memory_bytes', required_memory_bytes, '$.gpu_memory_bytes', NULLIF(required_gpu_memory_bytes, 0)),          updated_at = updated_at WHERE NOT JSON_CONTAINS_PATH(config, 'one', '$.cpu_millicores')",
    ).exec(&mut tx).await?;

    let rows = toasty::sql::query(
        "SELECT j.id, j.required_cpu_cores * 1000, n.config, n.lease FROM job j          LEFT JOIN node_config n ON n.uuid = j.node_config_id WHERE j.spec = ''",
    ).column_types([Type::U64, Type::U64, Type::String, Type::U64]).exec(&mut tx).await?;
    for row in rows {
        let [id, cpu, config, lease] = columns(row)?;
        let cpu = u64::try_from(cpu)?;
        let job = Job::get_by_id(&mut tx, u64::try_from(id)?).await?;
        let mut config = match config {
            toasty::stmt::Value::Null => serde_json::Value::Null,
            value => serde_json::from_str(&String::try_from(value)?)?,
        };
        let lease = match lease {
            toasty::stmt::Value::Null => 0,
            value => u64::try_from(value)?,
        };
        if let Some(config) = config.as_object_mut() {
            config.insert("cpu_millicores".into(), serde_json::json!(cpu));
            config.insert(
                "memory_bytes".into(),
                serde_json::json!(job.required_memory_bytes),
            );
            config.insert(
                "gpu_memory_bytes".into(),
                serde_json::json!(
                    (job.required_gpu_memory_bytes > 0).then_some(job.required_gpu_memory_bytes)
                ),
            );
        }
        if matches!(job.status, Status::Scheduled | Status::Polled)
            && (lease == 0
                || serde_json::from_value::<rayflow_core::graph::domain::DockerSettings>(
                    config.clone(),
                )
                .is_err())
        {
            return Err(Error::InvalidLegacyData(format!(
                "Job {} has no valid pinned resource configuration and lease",
                job.uuid
            )));
        }
        Job::filter_by_id(job.id)
            .update()
            .spec(
                ResourceSpec::new(
                    cpu,
                    job.required_memory_bytes,
                    job.required_gpu_memory_bytes,
                )
                .to_string(),
            )
            .config(config)
            .lease_ms(lease)
            .required_cpu_millicores(cpu)
            .updated_at(job.updated_at)
            .exec(&mut tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

fn is_legacy_graph(graph: &serde_json::Value) -> bool {
    graph["nodes"].as_array().is_some_and(|nodes| {
        nodes.iter().any(|node| {
            node["settings"].get("resource").is_some()
                || ["inputs", "outputs", "assets"].iter().any(|field| {
                    node[field].as_array().is_some_and(|ports| {
                        ports.iter().any(|port| port.get("file_name").is_some())
                    })
                })
        })
    })
}
