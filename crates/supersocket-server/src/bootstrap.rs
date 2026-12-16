mod host;

use std::{
    any::Any,
    fmt,
    path::Path,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use tokio_util::sync::CancellationToken;

use crate::{
    BoxFuture, ConfigError, Error, ListenAddr, Server, ServerBuilder, ServerOptions, ServerStatus,
    SessionState,
    config::{ConfigSource, ServerConfig, utf8_env_vars},
    server::{Admission, SharedListeners},
};

pub use host::ServerHost;

/// Why a set of configured servers could not be built or started.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BootstrapError {
    /// Reading or validating the updated configuration failed.
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// The task reading or preparing the file did not finish successfully.
    #[error("the configuration task failed: {0}")]
    Reader(#[from] tokio::task::JoinError),

    /// Host-wide draining or shutdown has begun.
    #[error("the host no longer accepts updates")]
    Closed,

    /// Another update is in progress, or a newer file was processed during this read.
    #[error("another host update is in progress, retry after it finishes")]
    Busy,

    /// An instance with this name is already registered.
    #[error("server `{0}` already exists")]
    DuplicateName(String),

    /// The instance requested for an update does not exist.
    #[error("server `{0}` does not exist")]
    UnknownServer(String),

    /// The application panicked while editing a copy of an instance's configuration.
    #[error("the configuration callback for server `{name}` panicked")]
    UpdatePanicked {
        /// The original instance name.
        name: String,
    },

    /// A registered server type was empty or whitespace.
    #[error("a registered server type cannot be blank")]
    EmptyType,

    /// Two factories were registered for the same type.
    #[error("server type `{0}` was registered more than once")]
    DuplicateType(String),

    /// No factory was registered for this instance's type.
    #[error("server `{name}` uses unregistered type `{server_type}`")]
    UnknownType {
        /// The configured instance name.
        name: String,
        /// The missing registration.
        server_type: String,
    },

    /// Application code panicked while constructing a server.
    #[error("the factory for server `{name}` panicked")]
    FactoryPanicked {
        /// The configured instance name.
        name: String,
    },

    /// A builder rejected the instance's options or could not prepare its listeners.
    #[error("cannot build server `{name}`: {source}")]
    Build {
        /// The configured instance name.
        name: String,
        /// The error returned by [`ServerBuilder::build`].
        source: Error,
    },

    /// A server could not start. Newly started peers are rolled back.
    #[error("cannot start server `{name}`: {source}")]
    Start {
        /// The configured instance name.
        name: String,
        /// The error returned by [`Server::start_async`].
        source: Error,
    },
}

type Factory =
    Box<dyn Fn(ServerOptions, Arc<Admission>) -> Result<Box<dyn DynServer>, Error> + Send + Sync>;

/// Starts named servers from one TOML or JSON file. The application registers the available
/// server types and the file selects a type and supplies [`ServerOptions`] for each instance.
///
/// ```json
/// {
///   "servers": [{
///     "name": "public",
///     "server_type": "echo",
///     "listeners": [{ "address": "127.0.0.1:4040" }]
///   }]
/// }
/// ```
///
/// ```no_run
/// use supersocket_proto::LineFilter;
/// use supersocket_server::{Bootstrap, Server, shutdown_signal};
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let host = Bootstrap::load_default()?
///     .register("echo", || {
///         Server::builder(LineFilter::default).on_package(async |session, package| {
///             session.send(format!("{}\r\n", package.text)).await?;
///             Ok(())
///         })
///     })
///     .start()
///     .await?;
///
/// for server in host.servers() {
///     println!("{} listens on {:?}", server.name(), server.addresses());
/// }
/// let signal = shutdown_signal().await;
/// host.shutdown().await;
/// signal?;
/// # Ok(())
/// # }
/// ```
pub struct Bootstrap {
    source: ConfigSource,
    contents: String,
    interval: Duration,
    servers: Vec<ServerConfig>,
    factories: Vec<(String, Factory)>,
}

impl fmt::Debug for Bootstrap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bootstrap")
            .field("server_count", &self.servers.len())
            .field("factory_count", &self.factories.len())
            .finish()
    }
}

impl Bootstrap {
    /// Loads `servers.json` from the current working directory.
    pub fn load_default() -> Result<Self, ConfigError> {
        Self::load("servers.json")
    }

    /// Loads a `servers` array. Every entry requires a unique `name` and a
    /// `server_type`. Override individual fields with environment variables such as
    /// `SUPERSOCKET__SERVERS__0__LISTENERS__0__ADDRESS=127.0.0.1:4041`.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let vars = utf8_env_vars("SUPERSOCKET", std::env::vars_os())?;
        Self::load_with_env(path, "SUPERSOCKET", vars)
    }

    /// Like [`load`](Self::load), applying the given variables as in
    /// [`ServerOptions::load_with_env`]. Pass an empty list to ignore the environment.
    pub fn load_with_env(
        path: impl AsRef<Path>,
        prefix: &str,
        vars: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, ConfigError> {
        let source = ConfigSource::new(path.as_ref(), prefix, vars)?;
        let contents = source.read()?;
        let servers = source.parse(&contents)?;
        Ok(Self {
            source,
            contents,
            interval: Duration::from_secs(1),
            servers,
            factories: Vec::new(),
        })
    }

    /// Sets how often the host checks for file changes. The default is one second.
    /// Use [`Duration::ZERO`] for manual [reloads](ServerHost::reload) only.
    /// Environment overrides are captured at load time and reapplied on every reload.
    pub fn reload_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Registers a factory for a case-sensitive `server_type`. The factory supplies a fresh
    /// builder with the application's filter, handlers and services for each matching instance.
    /// [`ServerBuilder::options`] then replaces its options, including TCP and Unix listeners,
    /// with the entry from the file. Custom [`ServerBuilder::listener_factory`] registrations
    /// remain in effect.
    pub fn register<P: Send + 'static, S: SessionState>(
        mut self,
        server_type: impl Into<String>,
        factory: impl Fn() -> ServerBuilder<P, S> + Send + Sync + 'static,
    ) -> Self {
        self.factories.push((
            server_type.into(),
            Box::new(move |options, admission| {
                let server = factory().options(options).build()?;
                Ok(Box::new(server.with_admission(admission)))
            }),
        ));
        self
    }

    /// Checks all registrations and builds every instance before starting any of them.
    /// Starts in file order on the current Tokio runtime, waiting for each server's startup
    /// hooks. Returns the live [`ServerHost`] without waiting for a shutdown signal.
    ///
    /// A startup error waits for cleanup. Cancelling startup requests cleanup in the
    /// background, just like dropping a running host.
    pub async fn start(self) -> Result<ServerHost, BootstrapError> {
        ServerHost::start(self).await
    }
}

/// A named server in a [`ServerHost`]. A replacement accepts new connections while its
/// [`draining`](Self::draining) predecessors serve their existing connections.
#[derive(Debug)]
pub struct HostedServer {
    server_type: String,
    addresses: Vec<ListenAddr>,
    listeners: SharedListeners,
    inner: Box<dyn DynServer>,
    admission: Arc<Admission>,
    // Only the current instance owns this index. Drain tasks keep their own instances alive.
    draining: Mutex<Vec<Weak<HostedServer>>>,
}

impl HostedServer {
    fn config(&self) -> ServerConfig {
        ServerConfig {
            server_type: self.server_type.clone(),
            options: self.options().clone(),
        }
    }

    /// The unique instance name from the file.
    pub fn name(&self) -> &str {
        &self.options().name
    }

    /// The registered type used to build this instance.
    pub fn server_type(&self) -> &str {
        &self.server_type
    }

    /// Options at the time this instance was built, including environment overrides.
    /// Use [`ServerInfo::current_options`](crate::ServerInfo::current_options) from an existing
    /// session to see changes made after this instance was replaced.
    pub fn options(&self) -> &ServerOptions {
        self.inner.options()
    }

    /// Addresses reported at startup, including the actual ports chosen for port zero.
    pub fn addresses(&self) -> &[ListenAddr] {
        &self.addresses
    }

    /// The server's current lifecycle state.
    pub fn status(&self) -> ServerStatus {
        self.inner.status()
    }

    /// Connected sessions, including those still served by older instances.
    pub fn session_count(&self) -> usize {
        self.inner.session_count()
            + self
                .draining()
                .iter()
                .map(|server| server.inner.session_count())
                .sum::<usize>()
    }

    /// Older instances still finishing their connections or shutdown hooks. The list is flat,
    /// including across multiple updates or a rename. Stopped instances are omitted.
    pub fn draining(&self) -> Vec<Arc<HostedServer>> {
        self.draining
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|server| server.status() != ServerStatus::Stopped)
            .collect()
    }

    /// Borrows the underlying server if both package type `P` and session state `S` match.
    /// [`Server::info`] exposes only this instance's typed sessions and application services.
    /// Use [`draining`](Self::draining) to access the sessions of earlier instances.
    pub fn as_server<P: 'static, S: 'static>(&self) -> Option<&Server<P, S>> {
        self.inner.as_any().downcast_ref()
    }

    /// Stops accepting connections while continuing to serve existing sessions.
    pub fn stop_accepting(&self) {
        self.inner.stop_accepting();
    }

    /// Closes sessions and waits for shutdown, including older instances still draining.
    pub async fn shutdown(&self) {
        host::shutdown_all([self]).await;
    }
}

// Only the lifecycle is common to all servers. Session operations stay on the typed Server.
trait DynServer: fmt::Debug + Send + Sync {
    fn as_any(&self) -> &dyn Any;
    fn options(&self) -> &ServerOptions;
    fn status(&self) -> ServerStatus;
    fn session_count(&self) -> usize;
    fn start<'a>(
        &'a self,
        available: &'a mut SharedListeners,
        activate: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(Vec<ListenAddr>, SharedListeners), Error>>;
    fn stop_accepting(&self);
    fn retire(&self);
    fn wait_drained(&self) -> BoxFuture<'_, ()>;
    fn shutdown(&self) -> BoxFuture<'_, ()>;
}

impl<P: Send + 'static, S: SessionState> DynServer for Server<P, S> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn options(&self) -> &ServerOptions {
        self.info().options()
    }

    fn status(&self) -> ServerStatus {
        Server::status(self)
    }

    fn session_count(&self) -> usize {
        self.info().session_count()
    }

    fn start<'a>(
        &'a self,
        available: &'a mut SharedListeners,
        activate: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(Vec<ListenAddr>, SharedListeners), Error>> {
        Box::pin(self.start_hosted(available, activate))
    }

    fn stop_accepting(&self) {
        Server::stop_accepting(self);
    }

    fn retire(&self) {
        Server::retire(self);
    }

    fn wait_drained(&self) -> BoxFuture<'_, ()> {
        Box::pin(Server::wait_drained(self))
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(Server::shutdown(self))
    }
}

#[cfg(test)]
mod tests {
    use supersocket_proto::{LineFilter, TextPackage};

    use super::*;
    use crate::ListenOptions;

    fn bootstrap(types: &[&str]) -> Bootstrap {
        let servers = types
            .iter()
            .enumerate()
            .map(|(index, kind)| ServerConfig {
                server_type: (*kind).into(),
                options: ServerOptions {
                    name: format!("server-{index}"),
                    ..ServerOptions::default()
                },
            })
            .collect();

        Bootstrap {
            source: ConfigSource::new(Path::new("servers.json"), "APP", []).unwrap(),
            contents: String::new(),
            interval: Duration::ZERO,
            servers,
            factories: Vec::new(),
        }
    }

    fn unexpected_factory() -> ServerBuilder<TextPackage> {
        panic!("factory must not run until all types have been checked");
    }

    #[tokio::test]
    async fn shutting_down_interrupts_an_unfinished_addition() {
        let started = std::sync::Arc::new(tokio::sync::Notify::new());
        let signal = started.clone();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        let initial = r#"{"servers":[{"name":"first","server_type":"echo"}]}"#;
        std::fs::write(&path, initial).unwrap();
        let host = Bootstrap::load_with_env(&path, "APP", [])
            .unwrap()
            .reload_interval(std::time::Duration::ZERO)
            .register("echo", || Server::builder(LineFilter::default))
            .register("slow", move || {
                let signal = signal.clone();
                Server::builder(LineFilter::default).on_started(move |_| {
                    signal.notify_one();
                    std::future::pending()
                })
            })
            .start()
            .await
            .unwrap();

        let (addition, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(host.add("slow", ServerOptions::default()), async {
                started.notified().await;
                host.shutdown().await;
            })
        })
        .await
        .unwrap();

        assert!(matches!(addition, Err(BootstrapError::Closed)));
        assert_eq!(std::fs::read_to_string(path).unwrap(), initial);
        assert_eq!(host.servers().len(), 1);
        assert_eq!(host.servers()[0].status(), ServerStatus::Stopped);
    }

    #[tokio::test]
    async fn checks_registrations_and_references_before_building() {
        let duplicate = bootstrap(&["echo"])
            .register("echo", unexpected_factory)
            .register("echo", unexpected_factory);
        let blank = bootstrap(&["echo"])
            .register("echo", unexpected_factory)
            .register(" ", unexpected_factory);
        let unknown = bootstrap(&["echo", "other"]).register("echo", unexpected_factory);

        assert!(matches!(
            duplicate.start().await,
            Err(BootstrapError::DuplicateType(kind)) if kind == "echo"
        ));
        assert!(matches!(
            blank.start().await,
            Err(BootstrapError::EmptyType)
        ));
        assert!(matches!(
            unknown.start().await,
            Err(BootstrapError::UnknownType { name, server_type })
                if name == "server-1" && server_type == "other"
        ));
    }

    #[tokio::test]
    async fn factory_panics_and_build_errors_identify_the_instance() {
        let panics = bootstrap(&["echo"]).register("echo", unexpected_factory);
        let mut invalid =
            bootstrap(&["echo", "echo"]).register("echo", || Server::builder(LineFilter::default));
        invalid.servers[1]
            .options
            .listeners
            .push(ListenOptions::new("no-port"));

        assert!(matches!(
            panics.start().await,
            Err(BootstrapError::FactoryPanicked { name }) if name == "server-0"
        ));
        assert!(matches!(
            invalid.start().await,
            Err(BootstrapError::Build { name, source: Error::InvalidAddress { .. } })
                if name == "server-1"
        ));
    }
}
