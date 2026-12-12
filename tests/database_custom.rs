//! A package can implement this driver using only the facade crate.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use laravel::Application;
use laravel::config::database::ConnectionConfig;
use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::db::custom::{self, Operation, Row, Statement, Transaction};
use laravel::db::{self, DatabaseError, DatabaseManager, ErrorKind, ServerError, Value};
use laravel::foundation::ServiceProvider;

#[derive(Debug, Default)]
struct Events {
    factories: Vec<String>,
    opens: usize,
    closes: usize,
    commands: Vec<Transaction>,
    statements: Vec<(String, Vec<Value<'static>>, bool)>,
}

type Recorder = Arc<Mutex<Events>>;

struct Package(Recorder);

impl ServiceProvider for Package {
    fn config(&self, config: &mut Config, _: &Env) {
        for (name, id) in [("primary", 1_i64), ("reporting", 2)] {
            config.database.add_connection(
                name,
                ConnectionConfig::custom("recording").settings(id).max_connections(1),
            );
        }
    }

    fn register(&self, app: &mut Registrar) {
        let events = self.0.clone();
        app.database().extend("Recording", move |definition| {
            events.lock().unwrap().factories.push(definition.name().to_owned());
            Ok(Recording(*definition.settings::<i64>()?, events.clone()))
        });
    }
}

struct Recording(i64, Recorder);

impl custom::Driver for Recording {
    type Connection = Self;
    const PLACEHOLDER: custom::Placeholder = custom::Placeholder::ColonNumbered;

    async fn connect(&self) -> Result<Self, DatabaseError> {
        self.1.lock().unwrap().opens += 1;
        Ok(Self(self.0, self.1.clone()))
    }
}

impl Recording {
    fn record(&self, statement: Statement<'_>) {
        self.1.lock().unwrap().statements.push((
            statement.sql.to_owned(),
            statement.bindings.to_vec(),
            statement.in_transaction,
        ));
    }
}

impl custom::Connection for Recording {
    fn query<'a>(&'a mut self, statement: Statement<'a>) -> Operation<'a, Vec<Row>> {
        Box::pin(async move {
            self.record(statement);
            Ok(vec![match statement.sql {
                "select id" => Row::new([("id", self.0.into())]),
                "select values" => Row::new([
                    ("n", u64::MAX.into()),
                    ("n", 123_i32.into()),
                    ("blob", Value::Binary(Some((&[0, 1, 255][..]).into()))),
                ]),
                _ => Row::new(
                    statement
                        .bindings
                        .iter()
                        .cloned()
                        .enumerate()
                        .map(|(i, value)| (format!("c{i}"), value)),
                ),
            }])
        })
    }

    fn execute<'a>(&'a mut self, statement: Statement<'a>) -> Operation<'a, u64> {
        Box::pin(async move {
            self.record(statement);
            if statement.sql == "duplicate" {
                let mut error = ServerError::new(ErrorKind::UniqueViolation, "duplicate key");
                error.code = Some("23505".into());
                return Err(DatabaseError::Database(error));
            }
            Ok(3)
        })
    }

    fn transaction(&mut self, command: Transaction) -> Operation<'_, ()> {
        Box::pin(async move {
            self.1.lock().unwrap().commands.push(command);
            Ok(())
        })
    }

    fn ping(&mut self) -> Operation<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            self.1.lock().unwrap().closes += 1;
        })
    }
}

fn application(events: &Recorder) -> Application {
    let events = events.clone();
    Application::configure()
        .replace_env(Env::default())
        .with_env("DB_CONNECTION", "primary")
        .with_providers(move |providers| {
            providers.add(Package(events));
        })
        .create()
}

#[tokio::test]
async fn a_package_can_supply_the_default_and_several_named_connections() -> laravel::Result<()> {
    let events = Recorder::default();
    let app = application(&events);
    app.scope(async || {
        let primary = db::default_connection()?;
        assert_eq!(primary.name(), "primary");
        assert_eq!(primary.driver(), db::Driver::Custom("recording"));
        assert_eq!(primary.driver_name(), "recording");
        assert!(events.lock().unwrap().factories.is_empty());
        let text = "it's a binding, not SQL";
        let empty = None::<i64>;
        let row = db::query!("select {text}, {empty}").select_one().await?.unwrap();
        assert_eq!(row.try_get::<String>("c0")?, text);
        assert_eq!(row.try_get::<Option<i64>>("c1")?, None);
        assert!(row.try_get::<String>("c1").is_err());
        assert!(row.try_get::<String>("missing").is_err());
        assert_eq!(db::query!("select id").scalar::<i64>().await?, Some(1));
        let reporting = db::connection("reporting")?;
        assert_eq!(reporting.query("select id").scalar::<i64>().await?, Some(2));
        let id = 7_i64;
        let result = db::query!("update widgets set label = {text} where id = {id}")
            .statement()
            .await?;
        assert_eq!(result.rows_affected(), 3);
        let events = events.lock().unwrap();
        assert_eq!(events.factories, ["primary", "reporting"]);
        assert_eq!(events.opens, 2);
        assert_eq!(
            events.statements[0],
            ("select :1, :2".into(), vec![text.into(), empty.into()], false)
        );
        assert_eq!(
            events.statements[3],
            (
                "update widgets set label = :1 where id = :2".into(),
                vec![text.into(), id.into()],
                false
            )
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn typed_rows_preserve_names_order_and_unsigned_ranges() -> laravel::Result<()> {
    let app = application(&Recorder::default());
    let connection = app.resolve::<DatabaseManager>().await.default_connection()?;
    let rows = connection.query("select values").select().await?;
    assert_eq!(rows[0].column_names(), ["n", "n", "blob"]);
    assert_eq!(rows[0].try_get::<u64>("n")?, u64::MAX);
    assert!(rows[0].try_get::<i64>(0).is_err());
    assert_eq!(rows[0].try_get::<i32>(1)?, 123);
    assert_eq!(rows[0].try_get::<Vec<u8>>(2)?, [0, 1, 255]);
    assert!(rows[0].try_get::<i64>(3).is_err());
    Ok(())
}

#[tokio::test]
async fn nested_transactions_and_dropped_savepoints_use_the_same_session() -> laravel::Result<()> {
    let events = Recorder::default();
    let app = application(&events);
    app.scope(async || {
        db::transaction(async |tx| {
            tx.begin().await?.commit().await?;
            tx.begin().await?.rollback().await?;
            drop(tx.begin().await?);
            db::query!(tx, "update unprepared").unprepared().await?;
            assert_eq!(db::query!("update widgets").update().await?, 3);
            Ok(())
        })
        .await?;
        db::begin().await?.rollback().await?;
        assert_eq!(db::query!("select id").scalar::<i64>().await?, Some(1));
        let events = events.lock().unwrap();
        assert_eq!(events.opens, 1);
        assert_eq!(
            events.commands,
            [
                Transaction::Begin,
                Transaction::Savepoint(1),
                Transaction::Release(1),
                Transaction::Savepoint(1),
                Transaction::RollbackTo(1),
                Transaction::Savepoint(1),
                Transaction::RollbackTo(1),
                Transaction::Commit,
                Transaction::Begin,
                Transaction::Rollback,
            ]
        );
        assert!(events.statements[0].2, "unprepared writes must stay in the transaction");
        assert!(events.statements[1].2);
        assert!(!events.statements[2].2);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn shutdown_waits_for_a_checked_out_session() -> laravel::Result<()> {
    let events = Recorder::default();
    let app = application(&events);
    let manager = app.resolve::<DatabaseManager>().await;
    let connection = manager.default_connection()?;
    let tx = connection.begin().await?;
    let mut closing = Box::pin(manager.shutdown());
    assert!(futures_util::poll!(&mut closing).is_pending());
    tx.rollback().await?;
    tokio::time::timeout(Duration::from_secs(2), closing).await?;
    assert_eq!(events.lock().unwrap().closes, 1);
    assert!(connection.query("select id").select().await.is_err());
    Ok(())
}

#[tokio::test]
async fn applications_have_independent_registries_and_driver_errors_keep_their_kind() -> laravel::Result<()> {
    let first = Recorder::default();
    let second = Recorder::default();
    let a = application(&first);
    let b = application(&second);
    let connection = a.resolve::<DatabaseManager>().await.default_connection()?;
    let error = connection.query("duplicate").insert().await.unwrap_err();
    assert!(db::is_unique_violation(&error));
    assert_eq!(first.lock().unwrap().opens, 1);
    assert_eq!(second.lock().unwrap().opens, 0);
    let other = b.resolve::<DatabaseManager>().await.default_connection()?;
    other.query("select id").select().await?;
    assert_eq!(second.lock().unwrap().opens, 1);
    Ok(())
}

#[tokio::test]
async fn unsupported_operations_fail_before_sending_sql() -> laravel::Result<()> {
    let events = Recorder::default();
    let app = application(&events);
    app.scope(async || {
        let connection = db::default_connection()?;
        assert!(
            db::table("widgets")
                .to_sql()
                .unwrap_err()
                .to_string()
                .contains("no SQL dialect")
        );
        assert!(connection.schema().has_table("widgets").await.is_err());
        assert!(connection.schema().drop("widgets").await.is_err());
        assert!(connection.server_version().await.is_err());
        assert!(connection.escape("value").is_err());
        assert_eq!(events.lock().unwrap().opens, 0);
        Ok(())
    })
    .await
}

#[test]
fn invalid_registrations_and_missing_drivers_fail_at_startup() {
    for name in ["sqlite", "POSTGRESQL", "mysql", "mariadb", "recording", ""] {
        let error = Application::configure()
            .replace_env(Env::default())
            .with_providers(|providers| {
                providers.add(Package(Recorder::default()));
            })
            .with_services(move |app| {
                app.database().extend(name, |_| Ok(Recording(0, Recorder::default())));
            })
            .try_create()
            .unwrap_err();
        assert!(error.to_string().contains("database driver"), "{error}");
    }
    let error = Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config
                .database
                .add_connection("missing", ConnectionConfig::custom("absent").settings(()));
        })
        .try_create()
        .unwrap_err();
    assert!(error.to_string().contains("unregistered driver `absent`"), "{error}");
}

#[tokio::test]
async fn dynamic_connections_cannot_fall_back_or_leak_settings() -> laravel::Result<()> {
    let app = application(&Recorder::default());
    let manager = app.resolve::<DatabaseManager>().await;
    assert!(
        manager
            .connect(ConnectionConfig::custom("absent").settings(()))
            .is_err()
    );
    let config = ConnectionConfig::custom("recording").settings("secret");
    assert!(!format!("{config:?}").contains("secret"));
    let connection = manager.connect(config)?;
    let error = connection.query("select id").select().await.unwrap_err();
    assert!(error.to_string().contains("on-demand"), "{error}");
    assert!(!error.to_string().contains("secret"));
    Ok(())
}

#[tokio::test]
async fn a_pool_initializes_each_new_session_and_reuses_idle_sessions() -> laravel::Result<()> {
    let events = Recorder::default();
    let app = application(&events);
    let manager = app.resolve::<DatabaseManager>().await;
    let config = ConnectionConfig::custom("recording")
        .settings(4_i64)
        .initialize("set session")
        .max_connections(1);
    manager.add_connection("late", config);
    let connection = manager.connection("late")?;
    for _ in 0..2 {
        assert_eq!(connection.query("select id").scalar::<i64>().await?, Some(4));
    }
    connection.disconnect();
    assert_eq!(connection.query("select id").scalar::<i64>().await?, Some(4));
    let events = events.lock().unwrap();
    assert_eq!(events.opens, 2);
    assert_eq!(
        events
            .statements
            .iter()
            .map(|(sql, _, _)| sql.as_str())
            .collect::<Vec<_>>(),
        ["set session", "select id", "select id", "set session", "select id"]
    );
    Ok(())
}

#[tokio::test]
async fn the_acquire_timeout_covers_opening_a_session() -> laravel::Result<()> {
    struct Slow;

    impl custom::Driver for Slow {
        type Connection = Recording;

        async fn connect(&self) -> Result<Recording, DatabaseError> {
            std::future::pending().await
        }
    }

    let app = Application::configure()
        .replace_env(Env::default())
        .with_services(|app| {
            app.database().extend("slow", |_| Ok(Slow));
        })
        .create();
    let manager = app.resolve::<DatabaseManager>().await;
    let config = ConnectionConfig::custom("slow")
        .settings(())
        .acquire_timeout(Duration::from_millis(20));
    let connection = manager.connect(config)?;
    let error = tokio::time::timeout(Duration::from_secs(2), connection.query("select id").select())
        .await?
        .unwrap_err();
    assert!(
        matches!(error.downcast_ref::<DatabaseError>(), Some(DatabaseError::PoolTimedOut)),
        "{error:?}"
    );
    Ok(())
}
