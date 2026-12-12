//! The provider that registers the database manager and refreshes a test's database.

use super::{DatabaseManager, Migrations, SchemaDumps, migrations, seeders};
use crate::Result;
use crate::container::ContainerInternals as _;
use crate::container::Registrar;
use crate::foundation::ServiceProvider;
#[cfg(feature = "database-custom")]
use laravel_database::db::DriversInternals as _;

pub(crate) struct DatabaseServiceProvider;

impl ServiceProvider for DatabaseServiceProvider {
    fn register(&self, app: &mut Registrar) {
        let manager = DatabaseManager::new(&app.config().database, &app.config().app.base_path);
        #[cfg(feature = "database-custom")]
        app.database().attach(&manager);
        app.instance(manager);
        app.part(crate::model::Factories::default());
    }

    async fn boot(&self, app: &crate::container::Container) -> Result<()> {
        if app.built::<migrations::refresh::RefreshDatabase>().is_none() {
            return Ok(());
        }
        let manager = app.resolve::<DatabaseManager>().await?;
        let migrations = app.resolve::<Migrations>().await?;
        let dumps = app.resolve::<SchemaDumps>().await?;
        let seed = app.built::<seeders::SeedOnce>().map(|seed| seed.0);
        migrations::refresh::refresh(&manager, &migrations, &dumps, seed).await
    }
}
