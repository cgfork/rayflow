use toasty::migration::{MigrationFile, MigrationSet};
use url::Url;

pub(super) const MIGRATIONS: MigrationSet = MigrationSet::new(&[
    MigrationFile::new(
        1,
        "core_pg_initial",
        include_str!("../../../../migrations/pg/0001_initial.sql"),
    ),
    MigrationFile::new(
        2,
        "scheduled_profile_index",
        include_str!("../../../../migrations/pg/0002_scheduled_profile_index.sql"),
    ),
]);

pub(super) async fn prepare(database_url: &str) -> Result<toasty::Db, Box<dyn std::error::Error>> {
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
