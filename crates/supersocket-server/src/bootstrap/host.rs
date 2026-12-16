use std::{
    collections::HashMap,
    fmt,
    future::poll_fn,
    sync::{Arc, RwLock},
    task::Poll,
    time::Duration,
};

use supersocket_connection::catch_panic_sync;
use tokio::{
    runtime::Handle,
    sync::{Mutex, MutexGuard},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use super::{Bootstrap, BootstrapError, Factory, HostedServer, SharedListeners};
use crate::{
    ConfigError, ServerOptions, ServerStatus,
    config::{ConfigChange, ConfigSource, PreparedWrite, ServerConfig},
};

/// Owns the servers started by [`Bootstrap::start`]. Keep the host alive while serving.
/// Dropping it requests shutdown on the original runtime. Await [`shutdown`](Self::shutdown)
/// before leaving the runtime to ensure sessions close and shutdown hooks finish.
///
/// Run updates on the original Tokio runtime. Concurrent changes return
/// [`BootstrapError::Busy`] so a lifecycle callback cannot wait for its own update.
/// Callbacks must not wait for the host itself to shut down.
#[must_use = "dropping the host requests shutdown of its servers"]
pub struct ServerHost {
    state: Arc<State>,
}

struct State {
    factories: HashMap<String, Factory>,
    source: Arc<ConfigSource>,
    // Serialize updates through shutdown of retired instances. Readers only need the snapshot.
    contents: Mutex<Arc<String>>,
    servers: RwLock<Vec<Arc<HostedServer>>>,
    closed: CancellationToken,
    tasks: TaskTracker,
    runtime: Handle,
}

enum Update<'a> {
    Initial,
    Reload,
    Save {
        contents: &'a mut Arc<String>,
        write: PreparedWrite,
    },
}

impl fmt::Debug for ServerHost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerHost")
            .field("servers", &self.servers())
            .finish()
    }
}

impl ServerHost {
    pub(super) async fn start(bootstrap: Bootstrap) -> Result<Self, BootstrapError> {
        let mut factories = HashMap::with_capacity(bootstrap.factories.len());
        for (kind, factory) in bootstrap.factories {
            if kind.trim().is_empty() {
                return Err(BootstrapError::EmptyType);
            }

            if factories.insert(kind.clone(), factory).is_some() {
                return Err(BootstrapError::DuplicateType(kind));
            }
        }

        let state = Arc::new(State {
            factories,
            source: Arc::new(bootstrap.source),
            contents: Mutex::new(Arc::new(bootstrap.contents)),
            servers: RwLock::new(Vec::new()),
            closed: CancellationToken::new(),
            tasks: TaskTracker::new(),
            runtime: Handle::current(),
        });
        state.publish(bootstrap.servers, Update::Initial).await?;
        if !bootstrap.interval.is_zero() {
            state.tasks.spawn(state.clone().watch(bootstrap.interval));
        }

        Ok(Self { state })
    }

    /// A snapshot in configuration order. New instances are appended to the file.
    /// Retained handles still refer to the original instance after replacement or removal.
    pub fn servers(&self) -> Vec<Arc<HostedServer>> {
        self.state.servers.read().unwrap().clone()
    }

    /// Looks up the current instance by its exact name.
    pub fn get(&self, name: &str) -> Option<Arc<HostedServer>> {
        self.state
            .servers
            .read()
            .unwrap()
            .iter()
            .find(|server| server.name() == name)
            .cloned()
    }

    /// Reads the original file again, even if its contents have not changed.
    /// Unchanged instances keep their connections.
    /// Changed and removed instances shut down after all replacements have started successfully.
    pub async fn reload(&self) -> Result<(), BootstrapError> {
        self.state.reload(true).await
    }

    /// Starts one instance of a registered type and appends it to the original configuration.
    /// Its name must be new. If startup or saving fails the instance is rolled back.
    pub async fn add(
        &self,
        server_type: impl Into<String>,
        options: ServerOptions,
    ) -> Result<Arc<HostedServer>, BootstrapError> {
        let mut contents = self.state.begin_update()?;
        if options.name.trim().is_empty() {
            return Err(ConfigError::Invalid("server name cannot be blank".into()).into());
        }

        if self.get(&options.name).is_some() {
            return Err(BootstrapError::DuplicateName(options.name));
        }

        let config = ServerConfig {
            server_type: server_type.into(),
            options,
        };
        self.state
            .save(&mut contents, ConfigChange::Add(&config))
            .await?;
        Ok(self
            .get(&config.options.name)
            .expect("the new server was published"))
    }

    /// Removes an instance from the original configuration and waits for shutdown.
    /// Returns false if the name was absent. If saving fails the instance keeps running.
    pub async fn remove(&self, name: &str) -> Result<bool, BootstrapError> {
        let mut contents = self.state.begin_update()?;
        let Some(index) = self
            .servers()
            .iter()
            .position(|server| server.name() == name)
        else {
            return Ok(false);
        };

        self.state
            .save(&mut contents, ConfigChange::Remove(index))
            .await?;
        Ok(true)
    }

    /// Freezes updates and stops all listeners. Existing sessions continue.
    pub fn stop_accepting(&self) {
        self.state.closed.cancel();
        for server in self.servers() {
            server.stop_accepting();
        }
    }

    /// Stops watching, cancels pending startup and awaits all servers and their shutdown hooks.
    /// Safe to call repeatedly, including after shutting down individual instances.
    pub async fn shutdown(&self) {
        self.state.closed.cancel();
        let servers = self.servers();
        let finish_updates = async {
            // A cancelled update may schedule cleanup before releasing its lock.
            drop(self.state.contents.lock().await);
            self.state.tasks.close();
            self.state.tasks.wait().await;
        };
        tokio::join!(finish_updates, shutdown_all(&servers));
    }
}

impl Drop for ServerHost {
    fn drop(&mut self) {
        self.state.closed.cancel();
        self.state.cleanup(self.servers());
    }
}

impl State {
    fn begin_update(&self) -> Result<MutexGuard<'_, Arc<String>>, BootstrapError> {
        self.ensure_open()?;
        self.contents.try_lock().map_err(|_| BootstrapError::Busy)
    }

    fn ensure_open(&self) -> Result<(), BootstrapError> {
        if self.closed.is_cancelled() {
            return Err(BootstrapError::Closed);
        }

        Ok(())
    }

    fn configs(&self) -> Vec<ServerConfig> {
        self.servers
            .read()
            .unwrap()
            .iter()
            .map(|server| ServerConfig {
                server_type: server.server_type.clone(),
                options: server.inner.options().clone(),
            })
            .collect()
    }

    async fn save(
        &self,
        contents: &mut Arc<String>,
        change: ConfigChange<'_>,
    ) -> Result<(), BootstrapError> {
        let mut desired = self.configs();

        // The watcher also remembers rejected edits. Never save over one of those.
        if self.source.parse(contents)? != desired {
            return Err(
                ConfigError::Invalid("reload a valid configuration before saving".into()).into(),
            );
        }

        match &change {
            ConfigChange::Add(server) => desired.push((*server).clone()),
            ConfigChange::Remove(index) => {
                desired.remove(*index);
            }
        }

        let replacement = self.source.render_change(contents, change)?;
        let source = self.source.clone();
        let previous = contents.clone();
        let (desired, write) = tokio::task::spawn_blocking(move || {
            // Index-based environment overrides must not move onto a different instance.
            // This also catches runtime-only settings, e.g. an in-memory TLS configuration.
            if source.parse(&replacement)? != desired {
                return Err(ConfigError::Invalid(
                    "the file and its environment overrides cannot represent the requested servers"
                        .into(),
                ));
            }

            let write = source.prepare_write(previous, replacement)?;
            Ok((desired, write))
        })
        .await??;

        self.publish(desired, Update::Save { contents, write })
            .await?
            .shutdown()
            .await;
        Ok(())
    }

    async fn watch(self: Arc<Self>, interval: Duration) {
        let mut failed = false;
        loop {
            tokio::select! {
                biased;
                () = self.closed.cancelled() => return,
                () = tokio::time::sleep(interval) => {}
            }

            match self.reload(false).await {
                Ok(()) => failed = false,
                Err(BootstrapError::Closed) => return,
                Err(BootstrapError::Busy) => continue,
                Err(_) if failed => {}
                Err(_) => {
                    // A parser error may contain file contents. Keep the automatic log generic.
                    tracing::warn!(
                        "server configuration reload failed, keeping the current servers"
                    );
                    failed = true;
                }
            }
        }
    }

    async fn reload(&self, force: bool) -> Result<(), BootstrapError> {
        // Keep a manual reload exclusive through the read. A poll releases its slot so that
        // it cannot queue behind a save and apply the old file after that save commits.
        let guard = self.begin_update()?;
        let previous = guard.clone();
        let reserved = force.then_some(guard);
        let source = self.source.clone();
        let seen = previous.clone();
        let update = tokio::task::spawn_blocking(move || {
            let text = source.read()?;
            if !force && *seen == text {
                return Ok::<_, ConfigError>(None);
            }

            let servers = source.parse(&text);
            Ok(Some((text, servers)))
        })
        .await??;
        let Some((text, servers)) = update else {
            return Ok(());
        };

        let mut contents = match reserved {
            Some(guard) => guard,
            None => {
                let guard = self.begin_update()?;
                if !Arc::ptr_eq(&previous, &guard) {
                    return Err(BootstrapError::Busy);
                }

                guard
            }
        };

        let result = match servers {
            Ok(servers) => self.publish(servers, Update::Reload).await,
            Err(error) => Err(error.into()),
        };

        // Record this edit before awaiting retirement, even on failure. The watcher must
        // not repeatedly run application hooks for the same rejected file.
        *contents = Arc::new(text);
        let mut retired = result?;
        retired.shutdown().await;
        tracing::info!("server configuration reloaded");
        Ok(())
    }

    /// Publishes the new snapshot and returns the instances that still need to shut down.
    async fn publish(
        &self,
        configs: Vec<ServerConfig>,
        update: Update<'_>,
    ) -> Result<Batch<'_>, BootstrapError> {
        self.ensure_open()?;
        for config in &configs {
            if !self.factories.contains_key(&config.server_type) {
                return Err(BootstrapError::UnknownType {
                    name: config.options.name.clone(),
                    server_type: config.server_type.clone(),
                });
            }
        }

        let current = self.servers.read().unwrap().clone();
        let mut retiring: HashMap<_, _> = current.iter().map(|s| (s.name(), s)).collect();
        let mut slots = Vec::with_capacity(configs.len());
        let mut batch = Batch {
            state: self,
            servers: Vec::new(),
        };
        for config in configs {
            let name = &config.options.name;
            if let Some(old) = retiring.get(name.as_str()) {
                if old.server_type == config.server_type && old.inner.options() == &config.options {
                    slots.push(Some(Arc::clone(old)));
                    retiring.remove(name.as_str());
                    continue;
                }
            }

            let factory = &self.factories[&config.server_type];
            let name = config.options.name.clone();
            let inner = match catch_panic_sync(|| factory(config.options)) {
                Ok(Ok(server)) => server,
                Ok(Err(source)) => return Err(BootstrapError::Build { name, source }),
                Err(_) => return Err(BootstrapError::FactoryPanicked { name }),
            };

            slots.push(None);
            batch.servers.push(Arc::new(HostedServer {
                server_type: config.server_type,
                addresses: Vec::new(),
                listeners: SharedListeners::default(),
                inner,
            }));
        }

        let mut available = SharedListeners::default();
        for server in retiring.values() {
            available.extend(&server.listeners);
        }

        // Only initial startup accepts before hooks finish. During a reload the old owners
        // keep accepting until every prospective replacement is ready.
        let activate = CancellationToken::new();
        if matches!(update, Update::Initial) {
            activate.cancel();
        }

        if let Err(error) = batch.start(&mut available, &activate).await {
            batch.shutdown().await;
            return Err(error);
        }

        // Commit the prepared file, watcher snapshot and live instances together. No yield
        // between these operations, even if the caller cancels the update.
        let publish = || -> Result<(), BootstrapError> {
            let mut live = self.servers.write().unwrap();
            self.ensure_open()?;
            if let Update::Save { contents, write } = update {
                *contents = Arc::new(write.commit()?);
            }

            let mut started = batch.servers.drain(..);
            *live = slots
                .into_iter()
                .map(|slot| {
                    slot.unwrap_or_else(|| {
                        started.next().expect("one new instance per vacant slot")
                    })
                })
                .collect();
            Ok(())
        };
        if let Err(error) = publish() {
            batch.shutdown().await;
            return Err(error);
        }

        batch.servers.extend(retiring.into_values().cloned());
        for server in &batch.servers {
            server.stop_accepting();
        }

        activate.cancel();
        Ok(batch)
    }

    fn cleanup(&self, servers: Vec<Arc<HostedServer>>) {
        for server in servers {
            if matches!(server.status(), ServerStatus::Idle | ServerStatus::Stopped) {
                continue;
            }

            server.stop_accepting();
            let tracked = self.tasks.token();
            self.runtime.spawn(async move {
                server.shutdown().await;
                drop(tracked);
            });
        }
    }
}

// If the caller cancels before publication the new servers need cleanup. After publication
// that responsibility switches to the retired servers.
struct Batch<'a> {
    state: &'a State,
    servers: Vec<Arc<HostedServer>>,
}

impl Batch<'_> {
    async fn start(
        &mut self,
        available: &mut SharedListeners,
        activate: &CancellationToken,
    ) -> Result<(), BootstrapError> {
        for server in &mut self.servers {
            let server = Arc::get_mut(server).expect("unpublished instance");
            let (addresses, listeners) = tokio::select! {
                biased;
                () = self.state.closed.cancelled() => return Err(BootstrapError::Closed),
                result = server.inner.start(available, activate) => result.map_err(|source| {
                    BootstrapError::Start { name: server.name().to_owned(), source }
                })?,
            };
            server.addresses = addresses;
            server.listeners = listeners;
        }

        Ok(())
    }

    async fn shutdown(&mut self) {
        shutdown_all(&self.servers).await;
        self.servers.clear();
    }
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        self.state.cleanup(std::mem::take(&mut self.servers));
    }
}

async fn shutdown_all(servers: &[Arc<HostedServer>]) {
    let mut pending: Vec<_> = servers
        .iter()
        .map(|server| server.inner.shutdown())
        .collect();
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

#[cfg(test)]
mod tests {
    use std::{fs, sync::Arc, time::Duration};

    use supersocket_proto::LineFilter;
    use tokio::sync::Notify;

    use crate::{Bootstrap, Server};

    #[tokio::test]
    async fn a_hook_cannot_wait_for_its_own_host_update() {
        use std::sync::{OnceLock, Weak};

        let path =
            std::env::temp_dir().join(format!("supersocket-nested-{}.json", std::process::id()));
        fs::write(
            &path,
            r#"{"servers":[{"server_type":"echo","name":"first"}]}"#,
        )
        .unwrap();
        let owner = Arc::new(OnceLock::<Weak<super::ServerHost>>::new());
        let callback = owner.clone();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let host = Bootstrap::load_with_env(&path, "APP", [])
            .unwrap()
            .reload_interval(Duration::ZERO)
            .register("echo", move || {
                let callback = callback.clone();
                let tx = tx.clone();
                Server::builder(LineFilter::default).on_shutdown(move |_| {
                    let owner = callback.get().unwrap().upgrade().unwrap();
                    let tx = tx.clone();
                    async move { tx.send(owner.remove("other").await).unwrap() }
                })
            })
            .start()
            .await
            .unwrap();
        let host = Arc::new(host);
        owner.set(Arc::downgrade(&host)).unwrap();
        let removed = tokio::time::timeout(Duration::from_secs(2), host.remove("first")).await;
        fs::remove_file(path).unwrap();

        assert!(removed.unwrap().unwrap());
        assert!(matches!(
            rx.try_recv().unwrap(),
            Err(super::BootstrapError::Busy)
        ));
        host.shutdown().await;
    }

    #[tokio::test]
    async fn a_rejected_edit_is_only_retried_on_request_or_after_another_edit() {
        let path =
            std::env::temp_dir().join(format!("supersocket-retry-{}.toml", std::process::id()));
        fs::write(&path, "servers = []").unwrap();
        let host = Bootstrap::load_with_env(&path, "APP", [])
            .unwrap()
            .reload_interval(Duration::ZERO)
            .start()
            .await
            .unwrap();
        fs::write(&path, r#"servers = [{name="one", server_type="missing"}]"#).unwrap();

        assert!(host.state.reload(false).await.is_err());
        assert!(host.state.reload(false).await.is_ok());
        assert!(host.reload().await.is_err());
        fs::write(&path, "servers = []").unwrap();
        host.state.reload(false).await.unwrap();
        fs::remove_file(path).unwrap();
        host.shutdown().await;
    }

    #[tokio::test]
    async fn cancellation_during_retirement_keeps_the_new_file_snapshot() {
        let path =
            std::env::temp_dir().join(format!("supersocket-retire-{}.toml", std::process::id()));
        fs::write(
            &path,
            r#"servers = [{ name = "old", server_type = "echo" }]"#,
        )
        .unwrap();
        let closing = Arc::new(Notify::new());
        let finish = Arc::new(Notify::new());
        let (entered, resume) = (closing.clone(), finish.clone());
        let host = Bootstrap::load_with_env(&path, "APP", [])
            .unwrap()
            .reload_interval(Duration::ZERO)
            .register("echo", move || {
                let (entered, resume) = (entered.clone(), resume.clone());
                Server::builder(LineFilter::default).on_shutdown(move |_| {
                    entered.notify_one();
                    let resume = resume.clone();
                    async move { resume.notified().await }
                })
            })
            .start()
            .await
            .unwrap();

        let next = "servers = []";
        fs::write(&path, next).unwrap();
        tokio::select! {
            result = host.reload() => panic!("unexpected result {result:?}"),
            () = closing.notified() => {}
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("shutdown did not start"),
        }
        finish.notify_one();
        fs::remove_file(path).unwrap();
        host.shutdown().await;

        assert!(host.servers().is_empty());
        assert_eq!(host.state.contents.lock().await.as_str(), next);
    }
}
