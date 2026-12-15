use toasty::migration::{MigrationFile, MigrationSet};
use url::Url;

#[cfg(feature = "mysql")]
const MIGRATIONS: MigrationSet = MigrationSet::new(&[
    MigrationFile::new(
        1,
        "core_initial",
        include_str!("../../migrations/0001_initial.sql"),
    ),
    MigrationFile::new(
        2,
        "job_config",
        include_str!("../../migrations/0002_job_config.sql"),
    ),
    MigrationFile::new(
        3,
        "sync_mysql_models",
        include_str!("../../migrations/0003_sync_mysql_models.sql"),
    ),
    MigrationFile::new(
        4,
        "job_requirements",
        include_str!("../../migrations/0004_job_requirements.sql"),
    ),
    MigrationFile::new(
        5,
        "resource_profile",
        include_str!("../../migrations/0005_resource_profile.sql"),
    ),
]);

#[cfg(feature = "pg")]
const MIGRATIONS: MigrationSet = MigrationSet::new(&[MigrationFile::new(
    1,
    "core_pg_initial",
    include_str!("../../migrations/pg/0001_initial.sql"),
)]);

#[cfg(feature = "mysql")]
const INVALID_DATABASE_URL: &str = "DATABASE_URL must be a mysql:// URL with a database name of 1–64 letters, digits, underscores, or hyphens";

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(initialize())
}

async fn initialize() -> Result<(), Box<dyn std::error::Error>> {
    let database_url = std::env::var("DATABASE_URL")?;
    #[cfg(feature = "mysql")]
    let db = prepare_mysql(&database_url).await?;
    #[cfg(feature = "pg")]
    let db = prepare_pg(&database_url).await?;
    let report = MIGRATIONS.apply(&db).await?;
    println!(
        "Core database migrations complete ({} applied, {} skipped)",
        report.applied(),
        report.skipped(),
    );
    Ok(())
}

#[cfg(feature = "pg")]
async fn prepare_pg(database_url: &str) -> Result<toasty::Db, Box<dyn std::error::Error>> {
    const INVALID_URL: &str = "DATABASE_URL must be a postgres:// or postgresql:// URL";
    let url = Url::parse(database_url).map_err(|_| INVALID_URL)?;
    if !matches!(url.scheme(), "postgres" | "postgresql") || url.fragment().is_some() {
        return Err(INVALID_URL.into());
    }
    Ok(toasty::Db::builder()
        .models(core::models())
        .connect(database_url)
        .await?)
}

#[cfg(feature = "mysql")]
async fn prepare_mysql(database_url: &str) -> Result<toasty::Db, Box<dyn std::error::Error>> {
    let mut admin_url = Url::parse(database_url).map_err(|_| INVALID_DATABASE_URL)?;
    let name = admin_url.path().strip_prefix('/').unwrap_or_default();
    if admin_url.scheme() != "mysql"
        || admin_url.host_str().is_none()
        || admin_url.fragment().is_some()
        || name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return Err(INVALID_DATABASE_URL.into());
    }

    // Toasty needs an existing database to connect before it can run migrations.
    let create_database = format!("CREATE DATABASE IF NOT EXISTS `{name}` CHARACTER SET utf8mb4");
    admin_url.set_path("/information_schema");
    let mut admin = toasty::Db::builder().connect(admin_url.as_str()).await?;
    toasty::sql::statement(create_database)
        .exec(&mut admin)
        .await?;

    let mut db = toasty::Db::builder()
        .models(core::models())
        .connect(database_url)
        .await?;

    // The server uses the same table names and Toasty migration IDs.
    let server_columns = toasty::sql::query(
        "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'job' AND COLUMN_NAME = 'run_id'",
    )
    .exec(&mut db)
    .await?;
    if !server_columns.is_empty() {
        return Err(
            "DATABASE_URL points to a Rayflow server database. Use a separate database for core."
                .into(),
        );
    }

    Ok(db)
}
