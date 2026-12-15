#[cfg(all(feature = "mysql", not(feature = "pg")))]
mod mysql;
#[cfg(feature = "pg")]
mod postgresql;

#[cfg(all(feature = "mysql", not(feature = "pg")))]
use mysql as backend;
#[cfg(feature = "pg")]
use postgresql as backend;

pub(super) async fn initialize() -> Result<(), Box<dyn std::error::Error>> {
    let database_url = std::env::var("DATABASE_URL")?;
    let mut db = backend::prepare(&database_url).await?;
    let schema = backend::CURRENT_SCHEMA;
    let legacy_jobs = toasty::sql::query(format!(
        "SELECT 1 FROM information_schema.tables \
         WHERE table_schema = {schema} AND table_name = 'job' \
         AND NOT EXISTS (SELECT 1 FROM information_schema.columns \
             WHERE table_schema = {schema} AND table_name = 'job' AND column_name = 'spec')"
    ))
    .exec(&mut db)
    .await?;
    if !legacy_jobs.is_empty() {
        return Err("The existing core job schema uses an older format. Initialize a fresh core database for resource specs.".into());
    }
    let report = backend::MIGRATIONS.apply(&db).await?;
    println!(
        "Core database migrations complete ({} applied, {} skipped)",
        report.applied(),
        report.skipped(),
    );
    Ok(())
}
