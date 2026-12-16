use std::{any::Any, collections::HashMap, fmt, future::poll_fn, path::Path, task::Poll};

use supersocket_connection::catch_panic_sync;
use tokio::runtime::Handle;

use crate::{
    BoxFuture, ConfigError, Error, ListenAddr, Server, ServerBuilder, ServerOptions, ServerStatus,
    SessionState,
    config::{ServerConfig, load_servers, utf8_env_vars},
};

/// Why a set of configured servers could not be built or started.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BootstrapError {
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

    /// A server could not start. The other instances have been shut down.
    #[error("cannot start server `{name}`: {source}")]
    Start {
        /// The configured instance name.
        name: String,
        /// The error returned by [`Server::start_async`].
        source: Error,
    },
}

type Factory = Box<dyn Fn(ServerOptions) -> Result<Box<dyn DynServer>, Error> + Send + Sync>;

/// Starts named servers from one TOML or JSON file. The application registers the available
/// server types and the file selects a type and supplies [`ServerOptions`] for each instance.
///
/// ```toml
/// [[servers]]
/// name = "public"
/// server_type = "echo"
/// listeners = [{ address = "127.0.0.1:4040" }]
/// ```
///
/// ```no_run
/// use supersocket_proto::LineFilter;
/// use supersocket_server::{Bootstrap, Server, shutdown_signal};
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let host = Bootstrap::load("servers.toml")?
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
    /// Loads a non-empty `servers` array. Every entry requires a unique `name` and a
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
        Ok(Self {
            servers: load_servers(path.as_ref(), prefix, vars)?,
            factories: Vec::new(),
        })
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
            Box::new(move |options| Ok(Box::new(factory().options(options).build()?))),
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
        let mut host = ServerHost {
            servers: self.build()?,
            runtime: Handle::current(),
        };

        for server in &mut host.servers {
            match server.inner.start().await {
                Ok(addresses) => server.addresses = addresses,
                Err(source) => {
                    let name = server.name().to_owned();
                    host.shutdown().await;
                    return Err(BootstrapError::Start { name, source });
                }
            }
        }

        Ok(host)
    }

    fn build(self) -> Result<Vec<HostedServer>, BootstrapError> {
        let mut factories = HashMap::with_capacity(self.factories.len());
        for (kind, factory) in self.factories {
            if kind.trim().is_empty() {
                return Err(BootstrapError::EmptyType);
            }

            if factories.insert(kind.clone(), factory).is_some() {
                return Err(BootstrapError::DuplicateType(kind));
            }
        }

        for config in &self.servers {
            if !factories.contains_key(&config.server_type) {
                return Err(BootstrapError::UnknownType {
                    name: config.options.name.clone(),
                    server_type: config.server_type.clone(),
                });
            }
        }

        let mut servers = Vec::with_capacity(self.servers.len());
        for config in self.servers {
            let factory = &factories[&config.server_type];
            let name = config.options.name.clone();
            let inner = match catch_panic_sync(|| factory(config.options)) {
                Ok(Ok(server)) => server,
                Ok(Err(source)) => return Err(BootstrapError::Build { name, source }),
                Err(_) => return Err(BootstrapError::FactoryPanicked { name }),
            };

            servers.push(HostedServer {
                server_type: config.server_type,
                addresses: Vec::new(),
                inner,
            });
        }

        Ok(servers)
    }
}

/// Owns the servers started by [`Bootstrap::start`]. Keep the host alive while serving.
/// Dropping it requests shutdown on the original runtime. Await [`shutdown`](Self::shutdown)
/// before leaving the runtime to ensure sessions close and shutdown hooks finish.
#[derive(Debug)]
#[must_use = "dropping the host requests shutdown of its servers"]
pub struct ServerHost {
    servers: Vec<HostedServer>,
    runtime: Handle,
}

impl ServerHost {
    /// The configured instances, in file order, including any already stopped.
    pub fn servers(&self) -> &[HostedServer] {
        &self.servers
    }

    /// Looks up an instance by its exact configured name.
    pub fn get(&self, name: &str) -> Option<&HostedServer> {
        self.servers.iter().find(|server| server.name() == name)
    }

    /// Asks every listener to stop accepting connections while existing sessions continue.
    pub fn stop_accepting(&self) {
        for server in &self.servers {
            server.stop_accepting();
        }
    }

    /// Shuts down all instances concurrently and waits for their sessions and shutdown hooks.
    /// This can be called repeatedly, including after shutting down individual instances.
    pub async fn shutdown(&self) {
        // Poll every shutdown before waiting so a slow hook cannot keep other listeners open.
        let mut pending: Vec<_> = self.servers.iter().map(|s| s.inner.shutdown()).collect();
        poll_fn(|cx| {
            pending.retain_mut(|shutdown| shutdown.as_mut().poll(cx).is_pending());
            if pending.is_empty() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }
}

impl Drop for ServerHost {
    fn drop(&mut self) {
        for server in self.servers.drain(..) {
            if matches!(server.status(), ServerStatus::Idle | ServerStatus::Stopped) {
                continue;
            }

            server.stop_accepting();
            self.runtime.spawn(async move { server.shutdown().await });
        }
    }
}

/// A named server in a [`ServerHost`]. Operations affect only this instance.
#[derive(Debug)]
pub struct HostedServer {
    server_type: String,
    addresses: Vec<ListenAddr>,
    inner: Box<dyn DynServer>,
}

impl HostedServer {
    /// The unique instance name from the file.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// The registered type used to build this instance.
    pub fn server_type(&self) -> &str {
        &self.server_type
    }

    /// Addresses reported at startup, including the actual ports chosen for port zero.
    pub fn addresses(&self) -> &[ListenAddr] {
        &self.addresses
    }

    /// The server's current lifecycle state.
    pub fn status(&self) -> ServerStatus {
        self.inner.status()
    }

    /// The current number of connected sessions.
    pub fn session_count(&self) -> usize {
        self.inner.session_count()
    }

    /// Borrows the underlying server if both package type `P` and session state `S` match.
    /// Use [`Server::info`] on the result to access typed sessions and application services.
    pub fn as_server<P: 'static, S: 'static>(&self) -> Option<&Server<P, S>> {
        self.inner.as_any().downcast_ref()
    }

    /// Stops accepting connections while continuing to serve existing sessions.
    pub fn stop_accepting(&self) {
        self.inner.stop_accepting();
    }

    /// Closes sessions and waits for shutdown to finish.
    pub async fn shutdown(&self) {
        self.inner.shutdown().await;
    }
}

// Only the lifecycle is common to all servers. Session operations stay on the typed Server.
trait DynServer: fmt::Debug + Send + Sync {
    fn as_any(&self) -> &dyn Any;
    fn name(&self) -> &str;
    fn status(&self) -> ServerStatus;
    fn session_count(&self) -> usize;
    fn start(&self) -> BoxFuture<'_, Result<Vec<ListenAddr>, Error>>;
    fn stop_accepting(&self);
    fn shutdown(&self) -> BoxFuture<'_, ()>;
}

impl<P: Send + 'static, S: SessionState> DynServer for Server<P, S> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.info().name()
    }

    fn status(&self) -> ServerStatus {
        Server::status(self)
    }

    fn session_count(&self) -> usize {
        self.info().session_count()
    }

    fn start(&self) -> BoxFuture<'_, Result<Vec<ListenAddr>, Error>> {
        Box::pin(self.start_async())
    }

    fn stop_accepting(&self) {
        Server::stop_accepting(self);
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
            servers,
            factories: Vec::new(),
        }
    }

    fn unexpected_factory() -> ServerBuilder<TextPackage> {
        panic!("factory must not run until all types have been checked");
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
