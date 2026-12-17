//! Configuration-driven startup and operations on live servers.

mod common;

use std::{
    fs,
    net::TcpListener,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use common::{Client, WAIT, next_reason};
use supersocket::{
    Bootstrap, BootstrapError, CloseReason, CommandLineFilter, CommandPackage, ConfigError, Error,
    ErrorAction, LineFilter, ListenOptions, PackageError, PackageHandling, Server, ServerBuilder,
    ServerOptions, ServerStatus, TextPackage,
};
use tokio::{
    sync::{Barrier, Notify, mpsc, oneshot},
    task::JoinHandle,
    time::timeout,
};

const SINGLE: &str = r#"
    [[servers]]
    name = "first"
    server_type = "line"
    listeners = [{ address = "127.0.0.1:0" }]
"#;

struct ConfigFile(PathBuf);

impl ConfigFile {
    fn new(case: &str, config: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "supersocket-bootstrap-{}-{case}",
            std::process::id()
        ));
        fs::write(&path, config).unwrap();
        Self(path)
    }

    fn load(&self) -> Bootstrap {
        Bootstrap::load_with_env(&self.0, "SUPERSOCKET", [])
            .unwrap()
            .reload_interval(Duration::ZERO)
    }
}

impl Drop for ConfigFile {
    fn drop(&mut self) {
        fs::remove_file(&self.0).unwrap();
    }
}

fn echo() -> ServerBuilder<TextPackage> {
    Server::builder(LineFilter::default).on_package(async |session, package| {
        session.send(format!("{}\r\n", package.text)).await?;
        Ok(())
    })
}

fn commands() -> ServerBuilder<CommandPackage> {
    Server::builder(CommandLineFilter::default).on_package(async |session, package| {
        session.send(format!("{}\r\n", package.body)).await?;
        Ok(())
    })
}

fn line_options(name: &str) -> ServerOptions {
    ServerOptions {
        name: name.into(),
        listeners: vec![ListenOptions::new("127.0.0.1:0")],
        ..ServerOptions::default()
    }
}

async fn wait_until(ready: impl Fn() -> bool) {
    timeout(WAIT, async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

/// Peers that keep exchanging lines with their sessions, so that no session goes idle while the
/// test waits for something else. How long an update or a reload takes depends on the disk and on
/// the load of the machine, and that must not decide whether a session times out.
///
/// The exchanges run on a task of their own: an update blocks the thread that awaits it while it
/// replaces the file.
struct Active {
    done: oneshot::Sender<()>,
    task: JoinHandle<(Vec<Client>, Instant)>,
}

fn keep_active(mut peers: Vec<Client>) -> Active {
    let (done, mut stopped) = oneshot::channel();
    let task = tokio::spawn(async move {
        loop {
            let began = Instant::now();
            for peer in &mut peers {
                peer.send("active\r\n").await;
                assert_eq!(peer.line().await, "active");
            }

            // A test that fails drops the sender, which ends the task as well.
            tokio::select! {
                biased;
                _ = &mut stopped => return (peers, began),
                () = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
    });

    Active { done, task }
}

impl Active {
    /// Ends the exchanges and returns the peers with the time at which the last exchange began.
    /// Every session has been active since then.
    async fn stop(self) -> (Vec<Client>, Instant) {
        let _ = self.done.send(());
        self.task.await.unwrap()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn named_servers_remain_independently_usable_after_startup() {
    let file = ConfigFile::new(
        "live.toml",
        r#"
        [[servers]]
        name = "one"
        server_type = "echo"
        max_connections = 3
        listeners = [{ address = "127.0.0.1:0" }]

        [[servers]]
        name = "two"
        server_type = "echo"
        listeners = [{ address = "127.0.0.1:0" }]

        [[servers]]
        name = "admin"
        server_type = "commands"
        listeners = [{ address = "127.0.0.1:0" }]
    "#,
    );
    let bootstrap = file
        .load()
        .register("commands", commands)
        .register("echo", || {
            Server::builder(LineFilter::default).on_package(async |session, package| {
                session
                    .send(format!("{} {}\r\n", session.server().name(), package.text))
                    .await?;
                Ok(())
            })
        });

    let host = timeout(WAIT, bootstrap.start()).await.unwrap().unwrap();
    let servers = host.servers();
    let names: Vec<_> = servers.iter().map(|server| server.name()).collect();

    assert_eq!(names, ["one", "two", "admin"]);
    assert!(host.get("missing").is_none());

    let one = host.get("one").unwrap();
    let two = host.get("two").unwrap();
    let admin = host.get("admin").unwrap();
    assert_eq!(one.server_type(), "echo");
    assert_eq!(one.status(), ServerStatus::Running);
    assert!(one.as_server::<CommandPackage, ()>().is_none());

    let echo = one.as_server::<TextPackage, ()>().unwrap();
    assert_eq!(echo.info().options().max_connections, Some(3));

    let mut client = Client::connect(one.addresses()[0].tcp().unwrap()).await;
    client.send("hi\r\n").await;

    assert_eq!(client.line().await, "one hi");
    assert_eq!(one.session_count(), 1);
    assert_eq!(two.session_count(), 0);

    one.stop_accepting();
    assert_eq!(one.status(), ServerStatus::Draining);
    echo.info().sessions().all()[0]
        .send("push\r\n")
        .await
        .unwrap();
    assert_eq!(client.line().await, "push");

    timeout(WAIT, one.shutdown()).await.unwrap();
    client.expect_closed().await;
    assert_eq!(one.status(), ServerStatus::Stopped);

    let mut peer = Client::connect(two.addresses()[0].tcp().unwrap()).await;
    let mut control = Client::connect(admin.addresses()[0].tcp().unwrap()).await;
    peer.send("ok\r\n").await;
    control.send("ECHO online\r\n").await;
    assert_eq!(peer.line().await, "two ok");
    assert_eq!(control.line().await, "online");

    host.stop_accepting();
    assert_eq!(two.status(), ServerStatus::Draining);
    assert_eq!(admin.status(), ServerStatus::Draining);

    timeout(WAIT, host.shutdown()).await.unwrap();
    timeout(WAIT, host.shutdown()).await.unwrap();

    peer.expect_closed().await;
    control.expect_closed().await;
    assert!(
        host.servers()
            .iter()
            .all(|server| server.status() == ServerStatus::Stopped)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_bind_failure_finishes_rollback_before_returning() {
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = occupied.local_addr().unwrap();
    let (started, mut started_rx) = mpsc::unbounded_channel();
    let config = format!(
        r#"{SINGLE}
        [[servers]]
        name = "busy"
        server_type = "line"
        [[servers.listeners]]
        address = "{address}"
    "#
    );
    let file = ConfigFile::new("rollback.toml", &config);
    let bootstrap = file.load().register("line", move || {
        let started = started.clone();
        Server::builder(LineFilter::default).on_started(move |info| {
            started.send(info).unwrap();
            std::future::ready(())
        })
    });

    let error = timeout(WAIT, bootstrap.start()).await.unwrap().unwrap_err();

    assert!(
        matches!(error, BootstrapError::Start { ref name, source: Error::Bind { .. } } if name == "busy"),
        "{error}"
    );

    let first = started_rx.try_recv().unwrap();
    assert_eq!(first.name(), "first");
    assert_eq!(first.status(), ServerStatus::Stopped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_shutdown_hook_does_not_block_other_servers_from_stopping() {
    let both = Arc::new(Barrier::new(2));
    let config = format!("{SINGLE}{}", SINGLE.replace("first", "second"));
    let file = ConfigFile::new("shutdown.toml", &config);
    let host = file
        .load()
        .register("line", move || {
            let both = both.clone();
            Server::builder(LineFilter::default).on_shutdown(move |_| {
                let both = both.clone();
                async move {
                    both.wait().await;
                }
            })
        })
        .start()
        .await
        .unwrap();

    timeout(WAIT, host.shutdown()).await.unwrap();

    assert!(
        host.servers()
            .iter()
            .all(|server| server.status() == ServerStatus::Stopped)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelling_start_during_a_hook_shuts_down_the_active_listener() {
    let (entered, mut entered_rx) = mpsc::unbounded_channel();
    let (closed, mut closed_rx) = mpsc::unbounded_channel();
    let file = ConfigFile::new("cancel.toml", SINGLE);
    let bootstrap = file.load().register("line", move || {
        let entered = entered.clone();
        let closed = closed.clone();
        Server::builder(LineFilter::default)
            .on_started(move |_| {
                entered.send(()).unwrap();
                std::future::pending()
            })
            .on_shutdown(move |_| {
                closed.send(()).unwrap();
                std::future::ready(())
            })
    });

    // Poll startup first even if the hook has signalled already. Leaving select drops the wait.
    tokio::select! {
        biased;
        result = bootstrap.start() => panic!("startup returned before its hook: {result:?}"),
        signal = timeout(WAIT, entered_rx.recv()) => signal.unwrap().unwrap(),
    }

    timeout(WAIT, closed_rx.recv()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_the_host_releases_its_port() {
    let (closed, mut closed_rx) = mpsc::unbounded_channel();
    let file = ConfigFile::new("drop.toml", SINGLE);
    let host = file
        .load()
        .register("line", move || {
            let closed = closed.clone();
            Server::builder(LineFilter::default).on_shutdown(move |_| {
                closed.send(()).unwrap();
                std::future::ready(())
            })
        })
        .start()
        .await
        .unwrap();
    let address = host.get("first").unwrap().addresses()[0].tcp().unwrap();

    drop(host);

    timeout(WAIT, closed_rx.recv()).await.unwrap().unwrap();
    let rebound = TcpListener::bind(address).unwrap();
    assert_eq!(rebound.local_addr().unwrap(), address);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runtime_changes_persist_to_toml_and_shutdown_is_terminal() {
    let file = ConfigFile::new("runtime.toml", "servers = []");
    let host = file.load().register("line", echo).start().await.unwrap();
    let options = line_options("added");

    assert!(matches!(
        host.add("unknown", options.clone()).await,
        Err(BootstrapError::UnknownType { .. })
    ));
    let blank = ServerOptions {
        name: " ".into(),
        ..ServerOptions::default()
    };
    assert!(matches!(
        host.add("line", blank).await,
        Err(BootstrapError::Config(_))
    ));

    let added = host.add("line", options.clone()).await.unwrap();
    let saved = fs::read_to_string(&file.0).unwrap();

    assert!(saved.contains("added"), "{saved}");
    host.reload().await.unwrap();
    assert!(Arc::ptr_eq(&added, &host.get("added").unwrap()));

    let mut client = Client::connect(added.addresses()[0].tcp().unwrap()).await;
    client.send("added\r\n").await;

    assert_eq!(client.line().await, "added");
    assert!(matches!(
        host.add("line", options.clone()).await,
        Err(BootstrapError::DuplicateName(name)) if name == "added"
    ));
    assert_eq!(fs::read_to_string(&file.0).unwrap(), saved);
    assert!(host.remove("added").await.unwrap());

    client.expect_closed().await;
    assert!(host.get("added").is_none());
    assert_eq!(added.status(), ServerStatus::Stopped);
    assert!(!host.remove("added").await.unwrap());

    assert!(!fs::read_to_string(&file.0).unwrap().contains("added"));
    host.reload().await.unwrap();
    assert!(host.servers().is_empty());

    host.shutdown().await;
    host.shutdown().await;
    fs::write(&file.0, SINGLE).unwrap();
    assert!(matches!(
        host.add("line", options).await,
        Err(BootstrapError::Closed)
    ));
    assert!(matches!(host.reload().await, Err(BootstrapError::Closed)));
    assert!(host.servers().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_successful_update_replaces_the_server_on_its_port() {
    let initial = format!("{SINGLE}max_package_length = 8\n");
    let file = ConfigFile::new("same-port.toml", &initial);
    let host = file.load().register("line", echo).start().await.unwrap();
    let first = host.get("first").unwrap();
    let mut client = Client::connect(first.addresses()[0].tcp().unwrap()).await;
    client.send("before\r\n").await;
    assert_eq!(client.line().await, "before");

    let same = host
        .update("first", |config| config.options.max_connections = None)
        .await
        .unwrap();

    assert!(Arc::ptr_eq(&first, &same));
    assert_eq!(fs::read_to_string(&file.0).unwrap(), initial);

    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let failed = host
        .update("first", |config| {
            config.options.max_package_length = 3;
            config.options.listeners[0].address = occupied.local_addr().unwrap().to_string();
        })
        .await;

    assert!(matches!(
        failed,
        Err(BootstrapError::Start {
            source: Error::Bind { .. },
            ..
        })
    ));
    assert!(Arc::ptr_eq(&first, &host.get("first").unwrap()));
    assert_eq!(fs::read_to_string(&file.0).unwrap(), initial);
    client.send("after\r\n").await;
    assert_eq!(client.line().await, "after");

    let address = first.addresses()[0].tcp().unwrap();
    let update = host.update("first", |config| {
        config.options.listeners[0].address = address.to_string();
        config.options.max_connections = Some(17);
        config.options.max_package_length = 32;
        config.options.receive_buffer_size = 2;
    });
    let updated = timeout(WAIT, update).await.unwrap().unwrap();

    assert_eq!(first.status(), ServerStatus::Draining);
    client.send("still connected\r\n").await;
    assert_eq!(client.line().await, "still connected");
    assert_eq!(updated.addresses(), first.addresses());
    assert_eq!(updated.options().max_connections, Some(17));
    let mut peer = Client::connect(address).await;
    peer.send("new\r\n").await;
    assert_eq!(peer.line().await, "new");
    assert_eq!(updated.session_count(), 2);

    host.stop_accepting();
    client.send("drain\r\n").await;
    assert_eq!(client.line().await, "drain");
    timeout(WAIT, host.shutdown()).await.unwrap();
    client.expect_closed().await;
    peer.expect_closed().await;
    assert_eq!(first.status(), ServerStatus::Stopped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn existing_sessions_follow_idle_timeout_changes_across_updates_and_reload() {
    let file = ConfigFile::new("idle.toml", SINGLE);
    let (closed, mut reasons) = mpsc::unbounded_channel();
    let host = file
        .load()
        .register("line", move || {
            let closed = closed.clone();
            echo().on_closed(move |_, reason| {
                let _ = closed.send(reason);
                std::future::ready(())
            })
        })
        .start()
        .await
        .unwrap();
    let first = host.get("first").unwrap();
    let mut original = Client::connect(first.addresses()[0].tcp().unwrap()).await;
    original.send("first\r\n").await;
    assert_eq!(original.line().await, "first");

    // The timeout applies to a session from the moment the first update is committed until the
    // second one is. The sessions are kept active for that long, however slow the updates are,
    // so that only a timeout that outlives its removal can close them.
    let active = keep_active(vec![original]);
    let second = host
        .update("first", |config| {
            config.options.idle_session_timeout = Some(Duration::from_millis(300));
            config.options.clear_idle_session_interval = Duration::from_millis(20);
        })
        .await
        .unwrap();
    let mut newer = Client::connect(second.addresses()[0].tcp().unwrap()).await;
    newer.send("second\r\n").await;
    assert_eq!(newer.line().await, "second");

    let (mut peers, _) = active.stop().await;
    peers.push(newer);
    let active = keep_active(peers);
    host.update("first", |config| config.options.idle_session_timeout = None)
        .await
        .unwrap();
    let (mut peers, _) = active.stop().await;

    // Both sessions now stay idle for longer than the timeout that was removed.
    assert!(
        timeout(Duration::from_millis(450), reasons.recv())
            .await
            .is_err()
    );

    for peer in &mut peers {
        peer.send("alive\r\n").await;
        assert_eq!(peer.line().await, "alive");
    }

    let reloaded = format!(
        "{SINGLE}idle_session_timeout = \"300ms\"\nclear_idle_session_interval = \"10ms\"\n"
    );
    fs::write(&file.0, reloaded).unwrap();
    let active = keep_active(peers);
    host.reload().await.unwrap();
    let (mut peers, active_since) = active.stop().await;

    // The sessions were active until the reload was done, so however long the reload took, they
    // are closed no sooner than the reloaded timeout after that. A session records its activity
    // in whole milliseconds, which is the one allowed for here.
    for peer in &mut peers {
        peer.expect_closed().await;
        assert_eq!(next_reason(&mut reasons).await, CloseReason::Timeout);
        assert!(active_since.elapsed() + Duration::from_millis(1) >= Duration::from_millis(300));
    }

    host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn existing_session_uses_the_new_timeout_for_its_next_handler() {
    let file = ConfigFile::new("handling-timeout.toml", SINGLE);
    let host = file
        .load()
        .register("line", || {
            Server::builder(LineFilter::default)
                .on_package(async |session, package| {
                    if package.text == "slow" {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }

                    session.send(format!("{}\r\n", package.text)).await?;
                    Ok(())
                })
                .on_error(async |session, error| {
                    assert!(matches!(error, PackageError::Timeout(_)));
                    session.send("timed out\r\n").await.unwrap();
                    ErrorAction::Continue
                })
        })
        .start()
        .await
        .unwrap();
    let first = host.get("first").unwrap();
    let mut client = Client::connect(first.addresses()[0].tcp().unwrap()).await;
    client.send("before\r\n").await;
    assert_eq!(client.line().await, "before");

    host.update("first", |config| {
        config.options.package_handling_timeout = Duration::from_millis(50);
    })
    .await
    .unwrap();
    client.send("slow\r\nafter\r\n").await;

    assert_eq!(client.line().await, "timed out");
    assert_eq!(client.line().await, "after");
    host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_an_existing_session_uses_the_new_flush_deadline() {
    let file = ConfigFile::new("closing.toml", SINGLE);
    let host = file.load().register("line", echo).start().await.unwrap();
    let first = host.get("first").unwrap();
    let server = first.as_server::<TextPackage, ()>().unwrap();
    server
        .serve_connection(common::Stall, supersocket::ConnectionInfo::default())
        .unwrap();
    wait_until(|| first.session_count() == 1).await;
    let session = server.info().sessions().all().pop().unwrap();
    session.send("queued before update").await.unwrap();

    host.update("first", |config| {
        config.options.close_timeout = Duration::from_millis(30);
    })
    .await
    .unwrap();
    assert!(!session.is_closed());

    // The stalled transport cannot flush. The original deadline was five seconds.
    timeout(Duration::from_secs(2), host.shutdown())
        .await
        .expect("the previous instance kept its original flush deadline");
    assert_eq!(first.status(), ServerStatus::Stopped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn existing_session_applies_concurrency_changes_to_buffered_packages() {
    let file = ConfigFile::new("handling-concurrency.toml", SINGLE);
    let release = Arc::new(Notify::new());
    let resume = release.clone();
    let host = file
        .load()
        .register("line", move || {
            let resume = resume.clone();
            Server::builder(LineFilter::default).on_package(move |session, package| {
                let resume = resume.clone();
                async move {
                    if package.text == "hold" {
                        session.send("holding\r\n").await?;
                        resume.notified().await;
                    }

                    session.send(format!("{}\r\n", package.text)).await?;
                    Ok(())
                }
            })
        })
        .start()
        .await
        .unwrap();
    let first = host.get("first").unwrap();
    let mut client = Client::connect(first.addresses()[0].tcp().unwrap()).await;
    client.send("before\r\n").await;
    assert_eq!(client.line().await, "before");

    host.update("first", |config| {
        config.options.package_handling = PackageHandling::Concurrent { max_in_flight: 1 };
    })
    .await
    .unwrap();
    client.send("hold\r\nnext\r\n").await;
    assert_eq!(client.line().await, "holding");
    assert!(
        timeout(Duration::from_millis(50), client.line())
            .await
            .is_err()
    );

    host.update("first", |config| {
        config.options.package_handling = PackageHandling::Concurrent { max_in_flight: 2 };
    })
    .await
    .unwrap();

    assert_eq!(client.line().await, "next");
    release.notify_one();
    assert_eq!(client.line().await, "hold");

    client.send("hold\r\n").await;
    assert_eq!(client.line().await, "holding");
    host.update("first", |config| {
        config.options.package_handling = PackageHandling::Serial;
    })
    .await
    .unwrap();
    client.send("serial\r\n").await;
    assert!(
        timeout(Duration::from_millis(50), client.line())
            .await
            .is_err()
    );

    release.notify_one();
    assert_eq!(client.line().await, "hold");
    assert_eq!(client.line().await, "serial");
    host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_server_stops_after_its_last_peer_disconnects() {
    let config = format!("{SINGLE}idle_session_timeout = \"5m\"\n");
    let file = ConfigFile::new("drain.toml", &config);
    let host = file.load().register("line", echo).start().await.unwrap();
    let original = host.get("first").unwrap();
    let address = original.addresses()[0].tcp().unwrap();
    let mut left = Client::connect(address).await;
    let mut right = Client::connect(address).await;
    left.send("left\r\n").await;
    right.send("right\r\n").await;
    assert_eq!(left.line().await, "left");
    assert_eq!(right.line().await, "right");

    let update = host.update("first", |config| config.options.max_package_length = 512);
    let updated = timeout(WAIT, update).await.unwrap().unwrap();

    assert_eq!(updated.session_count(), 2);
    assert!(Arc::ptr_eq(&updated.draining()[0], &original));
    drop(left);
    wait_until(|| updated.session_count() == 1).await;
    right.send("still connected\r\n").await;
    assert_eq!(right.line().await, "still connected");
    assert_eq!(original.status(), ServerStatus::Draining);

    drop(right);
    wait_until(|| original.status() == ServerStatus::Stopped && updated.draining().is_empty())
        .await;
    assert_eq!(updated.session_count(), 0);
    assert_eq!(updated.status(), ServerStatus::Running);
    host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn json_update_renames_and_switches_type_without_restarting_siblings() {
    let file = ConfigFile::new(
        "update.json",
        r#"{"servers":[
        {"name":"first","server_type":"line","listeners":[{"address":"127.0.0.1:0"}]},
        {"name":"second","server_type":"line","listeners":[{"address":"127.0.0.1:0"}]}
    ]}"#,
    );
    let load = || {
        file.load()
            .register("line", echo)
            .register("commands", commands)
    };
    let host = load().start().await.unwrap();
    let first = host.get("first").unwrap();
    let mut client = Client::connect(first.addresses()[0].tcp().unwrap()).await;
    client.send("before\r\n").await;
    assert_eq!(client.line().await, "before");
    let second = host.get("second").unwrap();
    let mut peer = Client::connect(second.addresses()[0].tcp().unwrap()).await;
    peer.send("before\r\n").await;
    assert_eq!(peer.line().await, "before");

    let update = host.update("first", |config| {
        config.options.name = "renamed".into();
        config.server_type = "commands".into();
        config.options.max_connections = Some(17);
    });
    let updated = timeout(WAIT, update).await.unwrap().unwrap();
    timeout(WAIT, host.reload()).await.unwrap().unwrap();

    assert!(host.get("first").is_none());
    assert!(Arc::ptr_eq(&updated, &host.get("renamed").unwrap()));
    assert!(Arc::ptr_eq(&second, &host.get("second").unwrap()));
    let mut command_client = Client::connect(updated.addresses()[0].tcp().unwrap()).await;
    client.send("ECHO old\r\n").await;
    command_client.send("ECHO new\r\n").await;
    assert_eq!(client.line().await, "ECHO old");
    assert_eq!(command_client.line().await, "new");
    assert_eq!(updated.session_count(), 2);

    timeout(WAIT, updated.shutdown()).await.unwrap();
    client.expect_closed().await;
    command_client.expect_closed().await;
    peer.send("after\r\n").await;
    assert_eq!(peer.line().await, "after");
    host.shutdown().await;

    let restarted = load().start().await.unwrap();
    let servers = restarted.servers();
    assert_eq!(servers[0].name(), "renamed");
    assert_eq!(servers[0].server_type(), "commands");
    assert!(servers[0].as_server::<CommandPackage, ()>().is_some());
    assert_eq!(servers[0].options().max_connections, Some(17));
    assert_eq!(servers[1].name(), "second");
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn toml_update_preserves_an_overridden_listener_address_on_disk() {
    let file = ConfigFile::new("update.toml", SINGLE);
    let vars = [(
        "APP__SERVERS__0__LISTENERS__0__ADDRESS".into(),
        "localhost:0".into(),
    )];
    let host = Bootstrap::load_with_env(&file.0, "APP", vars)
        .unwrap()
        .reload_interval(Duration::ZERO)
        .register("line", echo)
        .start()
        .await
        .unwrap();

    let updated = host
        .update("first", |config| {
            config.options.listeners[0].no_delay = false
        })
        .await
        .unwrap();
    let saved = fs::read_to_string(&file.0).unwrap();
    let masked = host
        .update("first", |config| {
            config.options.listeners[0].address = "127.0.0.1:4444".into()
        })
        .await;

    assert!(matches!(masked, Err(BootstrapError::Config(_))));
    assert_eq!(fs::read_to_string(&file.0).unwrap(), saved);
    assert!(Arc::ptr_eq(&updated, &host.get("first").unwrap()));
    assert_eq!(updated.options().listeners[0].address, "localhost:0");
    host.shutdown().await;

    let restarted = file.load().register("line", echo).start().await.unwrap();
    let first = restarted.get("first").unwrap();
    let listener = &first.options().listeners[0];
    assert_eq!(listener.address, "127.0.0.1:0");
    assert!(!listener.no_delay);
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_updates_leave_the_instance_and_file_unchanged() {
    let initial = format!("{SINGLE}{}", SINGLE.replace("first", "second"));
    let file = ConfigFile::new("invalid-update.toml", &initial);
    let host = file.load().register("line", echo).start().await.unwrap();
    let first = host.get("first").unwrap();

    assert!(matches!(
        host.update("missing", |_| panic!("no matching instance")).await,
        Err(BootstrapError::UnknownServer(name)) if name == "missing"
    ));
    assert!(matches!(
        host.update("first", |config| config.options.name = "second".into()).await,
        Err(BootstrapError::DuplicateName(name)) if name == "second"
    ));
    assert!(matches!(
        host.update("first", |config| config.server_type = "missing".into())
            .await,
        Err(BootstrapError::UnknownType { .. })
    ));
    assert!(
        host.update("first", |config| config.options.max_connections = Some(0))
            .await
            .is_err()
    );

    assert_eq!(fs::read_to_string(&file.0).unwrap(), initial);
    assert!(Arc::ptr_eq(&first, &host.get("first").unwrap()));
    assert_eq!(first.status(), ServerStatus::Running);
    host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn json_changes_survive_restart_without_saving_environment_values() {
    let file = ConfigFile::new(
        "persist.json",
        r#"{"servers":[{"name":"first","server_type":"line","max_connections":4}]}"#,
    );
    let vars = [("APP__SERVERS__0__MAX_CONNECTIONS".into(), "7".into())];
    let host = Bootstrap::load_with_env(&file.0, "APP", vars)
        .unwrap()
        .reload_interval(Duration::ZERO)
        .register("line", echo)
        .start()
        .await
        .unwrap();
    let options = ServerOptions {
        idle_session_timeout: Some(Duration::from_millis(12_345)),
        ..line_options("second")
    };
    let original = host.get("first").unwrap();
    let first = original.as_server::<TextPackage, ()>().unwrap();
    assert_eq!(first.info().options().max_connections, Some(7));

    host.add("line", options.clone()).await.unwrap();

    // Removing the first entry would apply its positional override to the second.
    let before = fs::read_to_string(&file.0).unwrap();
    assert!(matches!(
        host.remove("first").await,
        Err(BootstrapError::Config(ConfigError::Invalid(_)))
    ));
    assert_eq!(fs::read_to_string(&file.0).unwrap(), before);
    assert!(Arc::ptr_eq(&original, &host.get("first").unwrap()));

    let saved = file.load();
    host.shutdown().await;
    let restarted = saved.register("line", echo).start().await.unwrap();

    let servers = restarted.servers();
    assert_eq!(servers.len(), 2);
    let first = servers[0].as_server::<TextPackage, ()>().unwrap();
    let second = servers[1].as_server::<TextPackage, ()>().unwrap();
    assert_eq!(first.info().options().max_connections, Some(4));
    assert_eq!(second.info().options(), &options);

    assert!(restarted.remove("first").await.unwrap());
    let saved = file.load();
    restarted.shutdown().await;
    let remaining = saved.register("line", echo).start().await.unwrap();

    assert_eq!(remaining.servers().len(), 1);
    assert!(remaining.get("second").is_some());
    remaining.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bind_and_write_failures_preserve_the_file_and_running_sessions() {
    let file = ConfigFile::new("failure.toml", SINGLE);
    let host = file.load().register("line", echo).start().await.unwrap();
    let first = host.get("first").unwrap();
    let mut client = Client::connect(first.addresses()[0].tcp().unwrap()).await;
    client.send("before\r\n").await;
    assert_eq!(client.line().await, "before");

    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let busy = ServerOptions {
        name: "busy".into(),
        listeners: vec![ListenOptions::new(
            occupied.local_addr().unwrap().to_string(),
        )],
        ..ServerOptions::default()
    };

    assert!(matches!(
        host.add("line", busy).await,
        Err(BootstrapError::Start {
            source: Error::Bind { .. },
            ..
        })
    ));
    assert_eq!(fs::read_to_string(&file.0).unwrap(), SINGLE);

    let permissions = fs::metadata(&file.0).unwrap().permissions();
    let mut readonly = permissions.clone();
    readonly.set_readonly(true);
    fs::set_permissions(&file.0, readonly).unwrap();
    let add = host.add("line", line_options("new")).await;
    let update = host
        .update("first", |config| config.options.max_connections = Some(2))
        .await;
    let remove = host.remove("first").await;
    fs::set_permissions(&file.0, permissions).unwrap();

    assert!(matches!(
        add,
        Err(BootstrapError::Config(ConfigError::Write { .. }))
    ));
    assert!(matches!(
        update,
        Err(BootstrapError::Config(ConfigError::Write { .. }))
    ));
    assert!(matches!(
        remove,
        Err(BootstrapError::Config(ConfigError::Write { .. }))
    ));
    assert_eq!(fs::read_to_string(&file.0).unwrap(), SINGLE);
    assert_eq!(host.servers().len(), 1);
    assert!(Arc::ptr_eq(&first, &host.get("first").unwrap()));
    client.send("still connected\r\n").await;
    assert_eq!(client.line().await, "still connected");
    host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn edits_during_startup_and_rejected_reloads_are_not_overwritten() {
    let file = ConfigFile::new("conflict.toml", SINGLE);
    let path = file.0.clone();
    let (entered, mut staged) = mpsc::unbounded_channel();
    let host = file
        .load()
        .register("line", echo)
        .register("editing", move || {
            let path = path.clone();
            let entered = entered.clone();
            echo().on_started(move |info| {
                entered.send(info).unwrap();
                fs::write(&path, SINGLE.replace("line", "unknown")).unwrap();
                std::future::ready(())
            })
        })
        .start()
        .await
        .unwrap();
    let first = host.get("first").unwrap();

    let result = host.add("editing", line_options("new")).await;

    assert!(matches!(
        result,
        Err(BootstrapError::Config(ConfigError::Changed(_)))
    ));
    assert_eq!(staged.try_recv().unwrap().status(), ServerStatus::Stopped);
    assert!(host.get("new").is_none());
    assert!(matches!(
        host.reload().await,
        Err(BootstrapError::UnknownType { .. })
    ));
    assert!(matches!(
        host.remove("first").await,
        Err(BootstrapError::Config(ConfigError::Invalid(_)))
    ));
    assert_eq!(
        fs::read_to_string(&file.0).unwrap(),
        SINGLE.replace("line", "unknown")
    );
    assert!(Arc::ptr_eq(&first, &host.get("first").unwrap()));
    host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn edited_json_preserves_connections_until_the_service_is_removed() {
    // The watcher can briefly hold the update lock during either manual operation.
    async fn retry_busy<T>(
        mut operation: impl AsyncFnMut() -> Result<T, BootstrapError>,
    ) -> Result<T, BootstrapError> {
        timeout(WAIT, async {
            loop {
                match operation().await {
                    Err(BootstrapError::Busy) => tokio::task::yield_now().await,
                    result => return result,
                }
            }
        })
        .await
        .expect("watcher did not release the update lock")
    }

    let first = r#"{"name":"first","server_type":"line","listeners":[{"address":"127.0.0.1:0"}]}"#;
    let second = first.replace("first", "second");
    let file = ConfigFile::new("watch.json", r#"{"servers":[]}"#);
    let host = file
        .load()
        .reload_interval(Duration::from_millis(10))
        .register("line", echo)
        .start()
        .await
        .unwrap();
    let original = retry_busy(|| host.add("line", line_options("first")))
        .await
        .unwrap();
    let mut client = Client::connect(original.addresses()[0].tcp().unwrap()).await;
    client.send("before\r\n").await;
    assert_eq!(client.line().await, "before");

    fs::write(&file.0, r#"{"servers":["#).unwrap();
    let invalid = retry_busy(|| host.reload()).await;
    assert!(
        matches!(invalid, Err(BootstrapError::Config(_))),
        "{invalid:?}"
    );
    assert!(Arc::ptr_eq(&original, &host.get("first").unwrap()));

    fs::write(&file.0, format!(r#"{{"servers":[{second},{first}]}}"#)).unwrap();
    wait_until(|| host.get("second").is_some()).await;

    let servers = host.servers();
    assert_eq!(servers[0].name(), "second");
    assert!(Arc::ptr_eq(&original, &servers[1]));
    client.send("after\r\n").await;
    assert_eq!(client.line().await, "after");
    let mut peer = Client::connect(servers[0].addresses()[0].tcp().unwrap()).await;
    peer.send("new\r\n").await;
    assert_eq!(peer.line().await, "new");

    let mut probe = Client::connect(original.addresses()[0].tcp().unwrap()).await;
    probe.send("long before reload\r\n").await;
    assert_eq!(probe.line().await, "long before reload");
    let changed = first.replace(
        r#""listeners""#,
        r#""max_connections":8,"max_package_length":16,"listeners""#,
    );
    fs::write(&file.0, format!(r#"{{"servers":[{second},{changed}]}}"#)).unwrap();
    wait_until(|| {
        original.status() != ServerStatus::Running
            && host.get("first").unwrap().options().max_connections == Some(8)
    })
    .await;

    client.send("after reload\r\n").await;
    assert_eq!(client.line().await, "after reload");
    probe.send("long after reload\r\n").await;
    probe.expect_closed().await;
    assert_eq!(original.status(), ServerStatus::Draining);
    assert!(Arc::ptr_eq(&servers[0], &host.get("second").unwrap()));

    fs::write(&file.0, r#"{"servers":[]}"#).unwrap();
    client.expect_closed().await;
    peer.expect_closed().await;
    assert!(host.servers().is_empty());
    host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_reload_preserves_the_old_port_then_changes_options_on_that_port() {
    let initial = format!("{SINGLE}max_connections = 7\nmax_package_length = 8\n");
    let file = ConfigFile::new("reload.toml", &initial);
    let host = file.load().register("line", echo).start().await.unwrap();
    let original = host.get("first").unwrap();
    let address = original.addresses()[0].tcp().unwrap();
    let replacement = initial.replace("127.0.0.1:0", &address.to_string());
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let busy = SINGLE
        .replace("first", "busy")
        .replace("127.0.0.1:0", &occupied.local_addr().unwrap().to_string());

    fs::write(&file.0, format!("{replacement}{busy}")).unwrap();
    let error = timeout(WAIT, host.reload()).await.unwrap().unwrap_err();

    assert!(
        matches!(error, BootstrapError::Start { name, source: Error::Bind { .. } } if name == "busy")
    );
    assert!(Arc::ptr_eq(&original, &host.get("first").unwrap()));
    assert!(host.get("busy").is_none());
    let mut client = Client::connect(address).await;
    client.send("old\r\n").await;
    assert_eq!(client.line().await, "old");

    fs::write(&file.0, &replacement).unwrap();
    timeout(WAIT, host.reload()).await.unwrap().unwrap();
    let middle = host.get("first").unwrap();
    let mut intermediate = Client::connect(address).await;
    intermediate.send("middle\r\n").await;
    assert_eq!(intermediate.line().await, "middle");

    fs::write(
        &file.0,
        replacement.replace("max_package_length = 8", "max_package_length = 32"),
    )
    .unwrap();
    timeout(WAIT, host.reload()).await.unwrap().unwrap();

    assert_eq!(original.status(), ServerStatus::Draining);
    assert_eq!(middle.status(), ServerStatus::Draining);
    client.send("still connected\r\n").await;
    intermediate.send("still connected\r\n").await;
    assert_eq!(client.line().await, "still connected");
    assert_eq!(intermediate.line().await, "still connected");
    let current = host.get("first").unwrap();
    assert_eq!(current.addresses(), original.addresses());
    assert_eq!(current.draining().len(), 2);
    let options = current
        .as_server::<TextPackage, ()>()
        .unwrap()
        .info()
        .options();
    assert_eq!(options.max_package_length, 32);
    assert_eq!(options.max_connections, Some(7));
    let mut peer = Client::connect(address).await;
    peer.send("new\r\n").await;
    assert_eq!(peer.line().await, "new");
    assert_eq!(current.session_count(), 3);
    peer.send("this package is larger than 32 bytes\r\n").await;
    peer.expect_closed().await;

    assert!(timeout(WAIT, host.remove("first")).await.unwrap().unwrap());
    client.expect_closed().await;
    intermediate.expect_closed().await;
    assert_eq!(original.status(), ServerStatus::Stopped);
    assert_eq!(middle.status(), ServerStatus::Stopped);
    host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_interrupts_a_pending_automatic_reload() {
    let file = ConfigFile::new("interrupt.toml", SINGLE);
    let (entered, mut starting) = mpsc::unbounded_channel();
    let host = file
        .load()
        .reload_interval(Duration::from_millis(10))
        .register("line", echo)
        .register("blocked", move || {
            let entered = entered.clone();
            echo().on_started(move |info| {
                entered.send(info).unwrap();
                std::future::pending()
            })
        })
        .start()
        .await
        .unwrap();
    let original = host.get("first").unwrap();

    fs::write(&file.0, SINGLE.replace("line", "blocked")).unwrap();
    let staged = timeout(WAIT, starting.recv()).await.unwrap().unwrap();
    assert!(Arc::ptr_eq(&original, &host.get("first").unwrap()));

    timeout(WAIT, host.shutdown()).await.unwrap();

    assert_eq!(original.status(), ServerStatus::Stopped);
    assert_eq!(staged.status(), ServerStatus::Stopped);
}
