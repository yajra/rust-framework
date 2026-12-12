//! SQL drivers supplied by packages. The application selects a named connection, and
//! Laravel pools the physical sessions that its driver opens.
mod row;

use std::fmt;
use std::sync::{Arc, OnceLock};

use futures_util::future::BoxFuture;

pub use super::transaction::TransactionCommand as Transaction;
use super::{DatabaseError, DatabaseManager, Value};
use crate::config::DriverSettings;
use crate::config::database::{ConnectionConfig, Database, Source};
pub use row::Row;

/// The placeholder written for each bound value in `db::query!`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum Placeholder {
    /// An unnumbered question mark, `?`.
    #[default]
    QuestionMark,
    /// Numbered from `$1`.
    DollarNumbered,
    /// Numbered from `:1`.
    ColonNumbered,
}

/// A factory for physical sessions. Laravel builds one driver per pool on first use.
/// Opening a connection must be safe to cancel when the pool's acquire timeout expires.
pub trait Driver: Send + Sync + 'static {
    /// A single session, which Laravel checks out exclusively.
    type Connection: Connection;
    /// The placeholders used in SQL templates.
    const PLACEHOLDER: Placeholder = Placeholder::QuestionMark;

    /// Open a fresh session, outside a transaction.
    fn connect(&self) -> impl Future<Output = Result<Self::Connection, DatabaseError>> + Send;
}

/// A boxed driver operation borrowing a session.
pub type Operation<'a, T> = BoxFuture<'a, Result<T, DatabaseError>>;

/// A statement with its parameters kept separate from its SQL.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub struct Statement<'a> {
    /// SQL with driver-specific placeholders.
    pub sql: &'a str,
    /// Bindings in placeholder order, including typed NULLs.
    pub bindings: &'a [Value<'static>],
    /// Fractional digits for temporal values.
    pub time_precision: u8,
    /// Whether the caller only needs the first row. The driver can stop reading
    /// after that row if the session is ready to accept another statement.
    pub first_only: bool,
    /// Whether the driver may cache the statement.
    pub persistent: bool,
    /// Whether the session is in a Laravel transaction.
    pub in_transaction: bool,
}

impl fmt::Debug for Statement<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Statement")
            .field("bindings", &self.bindings.len())
            .finish_non_exhaustive()
    }
}

/// A physical database session. A dropped session must release its resources and
/// discard uncommitted changes even if an operation was cancelled before `close`.
pub trait Connection: Send + 'static {
    /// Read rows, preserving column order and SQL NULLs.
    fn query<'a>(&'a mut self, statement: Statement<'a>) -> Operation<'a, Vec<Row>>;

    /// Execute a statement and return the number of affected rows.
    fn execute<'a>(&'a mut self, statement: Statement<'a>) -> Operation<'a, u64>;

    /// Apply a transaction operation to this session.
    fn transaction(&mut self, command: Transaction) -> Operation<'_, ()>;

    /// Check an idle session before reuse.
    fn ping(&mut self) -> Operation<'_, ()>;

    /// Whether this session is already known to be unusable.
    fn is_closed(&self) -> bool {
        false
    }

    /// Gracefully close a retired session. By default, drop it.
    fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move { drop(self) })
    }
}

/// The named connection whose pool is being created.
pub struct ConnectionDefinition<'a> {
    name: &'a str,
    settings: &'a DriverSettings,
}

impl fmt::Debug for ConnectionDefinition<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionDefinition")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl ConnectionDefinition<'_> {
    /// The connection name, which may differ from the driver name.
    #[must_use]
    pub const fn name(&self) -> &str {
        self.name
    }

    /// Read the settings supplied to this connection.
    ///
    /// # Errors
    ///
    /// Returns an error naming the connection if its settings have a different type.
    pub fn settings<T: 'static>(&self) -> crate::Result<&T> {
        DriverSettings::downcast(Some(self.settings), format_args!("database connection `{}`", self.name))
    }
}

type Open = dyn Fn() -> Operation<'static, Box<dyn Connection>> + Send + Sync;

#[derive(Clone)]
pub(crate) struct Connector {
    pub(super) name: &'static str,
    open: Arc<Open>,
}

impl Connector {
    fn new<D: Driver>(name: &'static str, driver: D) -> Self {
        let driver = Arc::new(driver);
        Self {
            name,
            open: Arc::new(move || {
                let driver = Arc::clone(&driver);
                Box::pin(async move { Ok(Box::new(driver.connect().await?) as Box<dyn Connection>) })
            }),
        }
    }

    pub(super) fn connect(&self) -> Operation<'static, Box<dyn Connection>> {
        (self.open)()
    }
}

impl fmt::Debug for Connector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Connector").field(&self.name).finish()
    }
}

struct Factory {
    name: &'static str,
    placeholder: Placeholder,
    build: Box<dyn Fn(ConnectionDefinition<'_>) -> crate::Result<Connector> + Send + Sync>,
}

#[derive(Default)]
struct Factories(Vec<Factory>);

impl Factories {
    fn get(&self, name: &str) -> Option<&Factory> {
        self.0.iter().find(|factory| factory.name.eq_ignore_ascii_case(name))
    }
}

/// SQL drivers registered on one application's registrar.
#[derive(Default)]
pub struct Drivers {
    factories: Factories,
    registry: Registry,
    error: Option<String>,
}

impl fmt::Debug for Drivers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set()
            .entries(self.factories.0.iter().map(|driver| driver.name))
            .finish()
    }
}

impl Drivers {
    /// Register a driver under the case-insensitive `name`. The factory runs once per pool, on first use.
    /// Duplicate names and names reserved for built-in drivers fail application startup.
    pub fn extend<D, F>(&mut self, name: &'static str, factory: F) -> &mut Self
    where
        D: Driver,
        F: Fn(ConnectionDefinition<'_>) -> crate::Result<D> + Send + Sync + 'static,
    {
        if name.is_empty() || name.trim() != name {
            self.error = Some("database driver names must be nonempty and have no surrounding whitespace".into());
            return self;
        }
        if ["postgres", "postgresql", "mysql", "mariadb", "sqlite"]
            .iter()
            .any(|key| key.eq_ignore_ascii_case(name))
            || self.factories.get(name).is_some()
        {
            self.error = Some(format!("database driver `{name}` is already registered"));
            return self;
        }
        self.factories.0.push(Factory {
            name,
            placeholder: D::PLACEHOLDER,
            build: Box::new(move |definition| Ok(Connector::new(name, factory(definition)?))),
        });
        self
    }

    /// Share the application's registry before other providers register.
    #[doc(hidden)]
    pub fn attach(&mut self, manager: &DatabaseManager) {
        self.registry = manager.drivers.clone();
    }

    /// Publish the completed set of factories after all providers have registered.
    #[doc(hidden)]
    pub fn register(self, config: &Database) -> Result<(), String> {
        if let Some(error) = self.error {
            return Err(error);
        }
        for (name, connection) in &config.connections {
            if let Source::Custom { driver, .. } = &connection.source {
                if self.factories.get(driver).is_none() {
                    return Err(format!(
                        "database connection `{name}` uses unregistered driver `{driver}`"
                    ));
                }
                validate_options(connection).map_err(|message| format!("database connection `{name}` {message}"))?;
            }
        }
        self.registry
            .0
            .set(self.factories)
            .map_err(|_| "database drivers were already registered".to_owned())
    }
}

fn validate_options(config: &ConnectionConfig) -> Result<(), &'static str> {
    if config.read.is_some() || config.write.is_some() || config.password_provider.is_some() {
        return Err("uses a package driver that does not support endpoint overrides or password providers");
    }
    Ok(())
}

// The manager is bound before package providers run. Entries keep the same registry
// across disconnects without holding a reference back to the application.
#[derive(Clone, Default)]
pub(super) struct Registry(Arc<OnceLock<Factories>>);

impl Registry {
    fn factory(&self, driver: &str) -> crate::Result<&Factory> {
        self.0
            .get()
            .and_then(|factories| factories.get(driver))
            .ok_or_else(|| crate::error::fail(format!("database driver `{driver}` isn't registered")))
    }

    pub(super) fn validate(&self, driver: super::Driver) -> crate::Result<()> {
        if let super::Driver::Custom(name) = driver {
            self.factory(name)?;
        }
        Ok(())
    }

    pub(super) fn placeholder(&self, name: &str) -> crate::Result<Placeholder> {
        Ok(self.factory(name)?.placeholder)
    }

    pub(super) fn connector(&self, entry: &super::Entry) -> crate::Result<Connector> {
        let Source::Custom { driver, settings } = &entry.config.source else {
            return Err(crate::error::fail("expected a package database configuration"));
        };
        validate_options(&entry.config).map_err(crate::error::fail)?;
        (self.factory(driver)?.build)(ConnectionDefinition {
            name: &entry.name,
            settings,
        })
    }
}
