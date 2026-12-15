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
    let db = backend::prepare(&database_url).await?;
    let report = backend::MIGRATIONS.apply(&db).await?;
    println!(
        "Core database migrations complete ({} applied, {} skipped)",
        report.applied(),
        report.skipped(),
    );
    Ok(())
}
