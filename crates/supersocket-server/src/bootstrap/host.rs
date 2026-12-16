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
    server::Admission,
};

/// Owns the servers started by [`Bootstrap::start`]. Keep the host alive while serving.
/// Dropping it requests shutdown on the original runtime. Await [`shutdown`](Self::shutdown)
/// before leaving the runtime to ensure sessions close and shutdown hooks finish.
///
/// Run updates on the original Tokio runtime. Concurrent changes return
/// [`BootstrapError::Busy`] so a lifecycle callback cannot wait for its own update.
/// A session callback must not await removal of its own server or shutdown of the host.
/// Send that request to a separate management task and let the callback return.
#[must_use = "dropping the host requests shutdown of its servers"]
pub struct ServerHost {
    state: Arc<State>,
}

struct State {
    factories: HashMap<String, Factory>,
    source: Arc<ConfigSource>,
    // Serialize updates through shutdown of removed instances. Readers only need the snapshot.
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
        edited: Option<usize>,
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
        self.find(name).map(|(_, server)| server)
    }

    fn find(&self, name: &str) -> Option<(usize, Arc<HostedServer>)> {
        self.state
            .servers
            .read()
            .unwrap()
            .iter()
            .enumerate()
            .find(|(_, server)| server.name() == name)
            .map(|(index, server)| (index, server.clone()))
    }

    /// Reads the original file again, even if its contents have not changed.
    /// Instances with the same name keep existing connections and apply the same runtime
    /// settings as [`update`](Self::update). Names missing from the file are removed and
    /// their sessions close.
    pub async fn reload(&self) -> Result<(), BootstrapError> {
        self.state.reload(true).await
    }

    fn check_new_name(&self, name: &str) -> Result<(), BootstrapError> {
        if name.trim().is_empty() {
            return Err(ConfigError::Invalid("server name cannot be blank".into()).into());
        }

        if self.get(name).is_some() {
            return Err(BootstrapError::DuplicateName(name.to_owned()));
        }

        Ok(())
    }

    /// Starts one instance of a registered type and appends it to the original configuration.
    /// Its name must be new. If startup or saving fails the instance is rolled back.
    pub async fn add(
        &self,
        server_type: impl Into<String>,
        options: ServerOptions,
    ) -> Result<Arc<HostedServer>, BootstrapError> {
        let mut contents = self.state.begin_update()?;
        self.check_new_name(&options.name)?;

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

    /// Edits a copy of a named instance's effective configuration and saves the changes to
    /// the original JSON or TOML file. A rename keeps the instance's position in the file.
    ///
    /// Unchanged settings return the existing handle without writing or restarting. Otherwise
    /// new connections use the replacement. Existing sessions keep their transport, protocol
    /// and application handlers, including across a rename or a switch of registered type.
    /// They share the new connection limit, read limits, package scheduling, send limits and
    /// idle and close timeouts. A tighter limit or timeout may close a session that violates it.
    ///
    /// Use [`ServerInfo::current_options`](crate::ServerInfo::current_options) in a handler
    /// to read the latest settings. See [`HostedServer::draining`] for earlier instances.
    ///
    /// Validation, startup or save failures leave the previous instance running. Environment
    /// overrides remain in effect. An edit that conflicts with them is rejected.
    ///
    /// ```no_run
    /// # async fn example(host: &supersocket_server::ServerHost) -> Result<(), supersocket_server::BootstrapError> {
    /// let updated = host.update("first", |config| {
    ///     config.options.max_connections = Some(200);
    ///     config.options.idle_session_timeout = Some(std::time::Duration::from_secs(300));
    /// }).await?;
    /// assert_eq!(updated.options().max_connections, Some(200));
    /// # Ok(())
    /// # }
    /// ```
    pub async fn update(
        &self,
        name: &str,
        edit: impl FnOnce(&mut ServerConfig),
    ) -> Result<Arc<HostedServer>, BootstrapError> {
        let mut contents = self.state.begin_update()?;
        let (index, server) = self
            .find(name)
            .ok_or_else(|| BootstrapError::UnknownServer(name.to_owned()))?;

        let before = server.config();
        let mut after = before.clone();
        catch_panic_sync(|| edit(&mut after)).map_err(|_| BootstrapError::UpdatePanicked {
            name: name.to_owned(),
        })?;
        if after == before {
            return Ok(server);
        }

        if after.options.name != name {
            self.check_new_name(&after.options.name)?;
        }

        let change = ConfigChange::Update {
            index,
            before: &before,
            after: &after,
        };
        self.state.save(&mut contents, change).await?;
        Ok(self
            .get(&after.options.name)
            .expect("the updated server was published"))
    }

    /// Removes an instance from the original configuration and waits for shutdown.
    /// Returns false if the name was absent. If saving fails the instance keeps running.
    pub async fn remove(&self, name: &str) -> Result<bool, BootstrapError> {
        let mut contents = self.state.begin_update()?;
        let Some((index, _)) = self.find(name) else {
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
        tokio::join!(
            finish_updates,
            shutdown_all(servers.iter().map(Arc::as_ref))
        );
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
        let guard = self.contents.try_lock().map_err(|_| BootstrapError::Busy)?;
        if let Some(closing) = Admission::shutting_down() {
            let live = self.servers.read().unwrap();
            if live.iter().any(|s| Arc::ptr_eq(&s.admission, &closing)) {
                return Err(BootstrapError::Busy);
            }
        }

        Ok(guard)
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
            .map(|server| server.config())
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

        let mut edited = None;
        match &change {
            ConfigChange::Add(server) => desired.push((*server).clone()),
            ConfigChange::Update { index, after, .. } => {
                desired[*index] = (*after).clone();
                edited = Some(*index);
            }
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

        self.publish(
            desired,
            Update::Save {
                contents,
                write,
                edited,
            },
        )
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

    /// Publishes the new snapshot and returns removed instances for immediate shutdown.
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
        let mut removed: HashMap<_, _> = current.iter().map(|s| (s.name(), s)).collect();
        let mut replaced = Vec::new();
        let mut slots = Vec::with_capacity(configs.len());
        let mut batch = Batch {
            state: self,
            servers: Vec::new(),
            releasing: Vec::new(),
        };
        for (index, config) in configs.into_iter().enumerate() {
            // An API edit keeps the entry in place, even when it changes the name.
            // File reloads use names, so reordering cannot move sessions to another service.
            let previous_name = match &update {
                Update::Save {
                    edited: Some(i), ..
                } if *i == index => current[index].name(),
                _ => &config.options.name,
            };
            let previous = removed.remove(previous_name);
            if let Some(old) = previous {
                if old.server_type == config.server_type && old.options() == &config.options {
                    slots.push(Some(Arc::clone(old)));
                    continue;
                }

                replaced.push((index, old));
            }

            let factory = &self.factories[&config.server_type];
            let name = config.options.name.clone();
            let admission = previous
                .map(|old| old.admission.clone())
                .unwrap_or_else(|| Arc::new(Admission::new(&config.options)));
            let inner = match catch_panic_sync(|| factory(config.options, admission.clone())) {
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
                admission,
                draining: Default::default(),
            }));
        }

        let mut available = SharedListeners::default();
        for server in removed.values().chain(replaced.iter().map(|(_, old)| old)) {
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
            if let Update::Save {
                contents, write, ..
            } = update
            {
                *contents = Arc::new(write.commit()?);
            }

            let mut started = batch.servers.drain(..);
            let mut next: Vec<_> = slots
                .into_iter()
                .map(|slot| {
                    slot.unwrap_or_else(|| {
                        started.next().expect("one new instance per vacant slot")
                    })
                })
                .collect();
            for (index, old) in &replaced {
                // Transfer the flat index only after commit. A failed candidate must never
                // own (and hence shut down) connections belonging to the active instance.
                let mut earlier = std::mem::take(&mut *old.draining.lock().unwrap());
                earlier.retain(|server| server.strong_count() != 0);
                earlier.push(Arc::downgrade(old));
                let new = Arc::get_mut(&mut next[*index]).expect("unpublished replacement");
                *new.draining.get_mut().unwrap() = earlier;
                new.admission.publish(new.options());
                old.inner.retire();
            }

            *live = next;
            Ok(())
        };
        if let Err(error) = publish() {
            batch.shutdown().await;
            return Err(error);
        }

        for (_, old) in replaced {
            batch.releasing.push(old.clone());
            let server = old.clone();
            let tracked = self.tasks.token();
            self.runtime.spawn(async move {
                server.inner.wait_drained().await;
                server.inner.shutdown().await;
                drop(tracked);
            });
        }

        batch.servers.extend(removed.into_values().cloned());
        for server in &batch.servers {
            server.stop_accepting();
        }

        activate.cancel();
        Ok(batch)
    }

    fn cleanup(&self, servers: Vec<Arc<HostedServer>>) {
        for server in servers {
            if matches!(server.status(), ServerStatus::Idle | ServerStatus::Stopped)
                && server.draining().is_empty()
            {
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
// that responsibility switches to the removed servers. Replacements already have a task
// waiting for the old connections to finish, even if the caller cancels during handover.
struct Batch<'a> {
    state: &'a State,
    servers: Vec<Arc<HostedServer>>,
    releasing: Vec<Arc<HostedServer>>,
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
        // Release obsolete listening sockets before returning, independently of live sessions.
        for old in self.releasing.drain(..) {
            old.listeners.released().await;
        }

        shutdown_all(self.servers.iter().map(Arc::as_ref)).await;
        self.servers.clear();
    }
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        self.state.cleanup(std::mem::take(&mut self.servers));
    }
}

pub(super) async fn shutdown_all<'a>(servers: impl IntoIterator<Item = &'a HostedServer>) {
    let mut draining = Vec::new();
    let mut pending = Vec::new();
    for server in servers {
        draining.extend(server.draining());
        pending.push(server.inner.shutdown());
    }

    pending.extend(draining.iter().map(|server| server.inner.shutdown()));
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
    async fn existing_handles_see_only_committed_settings_across_updates() {
        use supersocket_proto::TextPackage;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        let initial =
            r#"{"servers":[{"name":"first","server_type":"echo","max_package_length":16}]}"#;
        fs::write(&path, initial).unwrap();
        let host = Bootstrap::load_with_env(&path, "APP", [])
            .unwrap()
            .reload_interval(Duration::ZERO)
            .register("echo", || Server::builder(LineFilter::default))
            .start()
            .await
            .unwrap();
        let first = host.get("first").unwrap();
        let info = first.as_server::<TextPackage, ()>().unwrap().info();
        let snapshot = info.current_options();
        assert!(!format!("{host:?}").contains("max_package_length"));

        let updated = host
            .update("first", |config| config.options.max_package_length = 64)
            .await
            .unwrap();
        assert_eq!(info.options().max_package_length, 16);
        assert_eq!(snapshot.max_package_length, 16);
        assert_eq!(info.current_options().as_ref(), updated.options());

        fs::write(&path, initial).unwrap();
        assert!(
            host.update("first", |config| config.options.max_package_length = 128)
                .await
                .is_err()
        );
        assert_eq!(info.current_options().max_package_length, 64);

        host.reload().await.unwrap();
        assert_eq!(info.current_options().max_package_length, 16);
        host.shutdown().await;
    }

    #[tokio::test]
    async fn update_releases_a_removed_listener_before_returning() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        fs::write(
            &path,
            r#"{"servers":[{"name":"first","server_type":"echo","listeners":[{"address":"127.0.0.1:0"}]}]}"#,
        )
        .unwrap();
        let host = Bootstrap::load_with_env(&path, "APP", [])
            .unwrap()
            .reload_interval(Duration::ZERO)
            .register("echo", || Server::builder(LineFilter::default))
            .start()
            .await
            .unwrap();
        let address = host.get("first").unwrap().addresses()[0].tcp().unwrap();

        host.update("first", |config| config.options.listeners.clear())
            .await
            .unwrap();

        let rebound = std::net::TcpListener::bind(address).unwrap();
        assert_eq!(rebound.local_addr().unwrap(), address);
        host.shutdown().await;
    }

    #[tokio::test]
    async fn previous_connections_count_towards_a_new_limit_and_keep_their_ids() {
        use supersocket_proto::TextPackage;
        use tokio::{io::AsyncReadExt, net::TcpStream, time::timeout};

        use crate::{ConnectionInfo, Error};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        fs::write(
            &path,
            r#"{"servers":[{"name":"first","server_type":"echo","listeners":[{"address":"127.0.0.1:0"}]}]}"#,
        )
        .unwrap();
        let host = Bootstrap::load_with_env(&path, "APP", [])
            .unwrap()
            .reload_interval(Duration::ZERO)
            .register("echo", || {
                Server::builder(LineFilter::default).on_connected(async |session| {
                    session.send(session.id().to_be_bytes()).await.unwrap();
                })
            })
            .start()
            .await
            .unwrap();
        let connect = |server: &super::HostedServer| {
            let (stream, peer) = tokio::io::duplex(64);
            server
                .as_server::<TextPackage, ()>()
                .unwrap()
                .serve_connection(stream, ConnectionInfo::default())?;
            Ok::<_, Error>(peer)
        };
        let mut original = connect(&host.get("first").unwrap()).unwrap();
        let first_id = original.read_u64().await.unwrap();

        let limited = host
            .update("first", |config| config.options.max_connections = Some(1))
            .await
            .unwrap();
        assert!(matches!(connect(&limited), Err(Error::ConnectionLimit)));
        let address = limited.addresses()[0].tcp().unwrap();
        let mut second = TcpStream::connect(address).await.unwrap();
        assert!(
            timeout(Duration::from_millis(50), second.readable())
                .await
                .is_err()
        );

        let expanded = host
            .update("first", |config| {
                config.options.listeners[0].address = address.to_string();
                config.options.max_connections = Some(2);
            })
            .await
            .unwrap();
        let wait = Duration::from_secs(5);
        let second_id = timeout(wait, second.read_u64()).await.unwrap().unwrap();
        assert_ne!(second_id, first_id);
        assert!(matches!(connect(&expanded), Err(Error::ConnectionLimit)));
        let mut third = TcpStream::connect(address).await.unwrap();
        assert!(
            timeout(Duration::from_millis(50), third.readable())
                .await
                .is_err()
        );

        drop(original);
        let third_id = timeout(wait, third.read_u64()).await.unwrap().unwrap();
        assert!(third_id > second_id);
        host.shutdown().await;
    }

    #[tokio::test]
    async fn failed_edit_leaves_the_instance_and_file_usable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        let initial = r#"{"servers":[{"name":"first","server_type":"echo"}]}"#;
        fs::write(&path, initial).unwrap();
        let host = Bootstrap::load_with_env(&path, "APP", [])
            .unwrap()
            .reload_interval(Duration::ZERO)
            .register("echo", || Server::builder(LineFilter::default))
            .start()
            .await
            .unwrap();
        let first = host.get("first").unwrap();

        let result = host
            .update("first", |config| {
                config.options.max_connections = Some(20);
                panic!("abandon edit");
            })
            .await;

        assert!(
            matches!(result, Err(super::BootstrapError::UpdatePanicked { name }) if name == "first")
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), initial);
        assert!(Arc::ptr_eq(&first, &host.get("first").unwrap()));
        let updated = host
            .update("first", |config| config.options.max_connections = Some(5))
            .await
            .unwrap();
        assert_eq!(updated.options().max_connections, Some(5));
        host.shutdown().await;
    }

    #[tokio::test]
    async fn cancelling_an_update_before_activation_preserves_the_original_server() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        let initial = r#"{"servers":[{"name":"first","server_type":"echo"}]}"#;
        fs::write(&path, initial).unwrap();
        let entered = Arc::new(Notify::new());
        let signal = entered.clone();
        let host = Bootstrap::load_with_env(&path, "APP", [])
            .unwrap()
            .reload_interval(Duration::ZERO)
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
        let first = host.get("first").unwrap();

        tokio::select! {
            result = host.update("first", |config| config.server_type = "slow".into()) => {
                panic!("update unexpectedly finished: {result:?}");
            }
            () = entered.notified() => {}
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("startup did not begin"),
        }

        assert!(Arc::ptr_eq(&first, &host.get("first").unwrap()));
        assert_eq!(first.status(), crate::ServerStatus::Running);
        assert_eq!(fs::read_to_string(&path).unwrap(), initial);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        host.shutdown().await;
    }

    #[tokio::test]
    async fn draining_shutdown_hook_cannot_remove_its_replacement() {
        use std::sync::{OnceLock, Weak};

        use supersocket_proto::TextPackage;
        use tokio::time::timeout;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        fs::write(
            &path,
            r#"{"servers":[{"name":"first","server_type":"echo"}]}"#,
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
                Server::builder(LineFilter::default).on_shutdown(move |info| {
                    let callback = callback.clone();
                    let tx = tx.clone();
                    async move {
                        if info.options().max_connections.is_none() {
                            let host = callback.get().unwrap().upgrade().unwrap();
                            tx.send(host.remove(info.name()).await).unwrap();
                        }
                    }
                })
            })
            .start()
            .await
            .unwrap();
        let host = Arc::new(host);
        owner.set(Arc::downgrade(&host)).unwrap();
        let (stream, client) = tokio::io::duplex(64);
        host.get("first")
            .unwrap()
            .as_server::<TextPackage, ()>()
            .unwrap()
            .serve_connection(stream, crate::ConnectionInfo::default())
            .unwrap();

        let updated = host
            .update("first", |config| config.options.max_connections = Some(10))
            .await
            .unwrap();
        let saved = fs::read_to_string(&path).unwrap();
        drop(client);
        let nested = timeout(Duration::from_secs(2), rx.recv()).await.unwrap();

        assert!(matches!(nested, Some(Err(super::BootstrapError::Busy))));
        assert!(Arc::ptr_eq(&updated, &host.get("first").unwrap()));
        assert_eq!(fs::read_to_string(&path).unwrap(), saved);
        host.shutdown().await;
    }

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
