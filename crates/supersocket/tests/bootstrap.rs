//! Configuration-driven startup and operations on live servers.

mod common;

use std::{fs, net::TcpListener, path::PathBuf, sync::Arc, time::Duration};

use common::{Client, WAIT};
use supersocket::{
    Bootstrap, BootstrapError, CommandLineFilter, CommandPackage, Error, LineFilter, ListenOptions,
    Server, ServerBuilder, ServerOptions, ServerStatus, TextPackage,
};
use tokio::{
    sync::{Barrier, mpsc},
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
        .register("commands", || {
            Server::builder(CommandLineFilter::default).on_package(async |session, package| {
                session.send(format!("{}\r\n", package.body)).await?;
                Ok(())
            })
        })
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
async fn runtime_changes_are_isolated_and_shutdown_is_terminal() {
    let file = ConfigFile::new("runtime.toml", "servers = []");
    let host = file.load().register("line", echo).start().await.unwrap();
    let options = ServerOptions {
        name: "added".into(),
        listeners: vec![ListenOptions::new("127.0.0.1:0")],
        ..ServerOptions::default()
    };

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
    let mut client = Client::connect(added.addresses()[0].tcp().unwrap()).await;
    client.send("added\r\n").await;

    assert_eq!(client.line().await, "added");
    assert!(matches!(
        host.add("line", options.clone()).await,
        Err(BootstrapError::DuplicateName(name)) if name == "added"
    ));
    assert!(Arc::ptr_eq(&added, &host.get("added").unwrap()));
    assert!(host.remove("added").await.unwrap());

    client.expect_closed().await;
    assert!(host.get("added").is_none());
    assert_eq!(added.status(), ServerStatus::Stopped);
    assert!(!host.remove("added").await.unwrap());

    let temporary = host.add("line", options.clone()).await.unwrap();
    host.reload().await.unwrap();
    assert_eq!(temporary.status(), ServerStatus::Stopped);
    assert!(host.servers().is_empty());
    assert_eq!(fs::read_to_string(&file.0).unwrap(), "servers = []");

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
async fn edited_json_adds_and_removes_servers_without_interrupting_unchanged_sessions() {
    let first = r#"{"name":"first","server_type":"line","listeners":[{"address":"127.0.0.1:0"}]}"#;
    let second = first.replace("first", "second");
    let file = ConfigFile::new("watch.json", &format!(r#"{{"servers":[{first}]}}"#));
    let host = file
        .load()
        .reload_interval(Duration::from_millis(10))
        .register("line", echo)
        .start()
        .await
        .unwrap();
    let original = host.get("first").unwrap();
    let mut client = Client::connect(original.addresses()[0].tcp().unwrap()).await;
    client.send("before\r\n").await;
    assert_eq!(client.line().await, "before");

    fs::write(&file.0, r#"{"servers":["#).unwrap();
    assert!(matches!(
        host.reload().await,
        Err(BootstrapError::Config(_))
    ));
    assert!(Arc::ptr_eq(&original, &host.get("first").unwrap()));

    fs::write(&file.0, format!(r#"{{"servers":[{second},{first}]}}"#)).unwrap();
    timeout(WAIT, async {
        while host.get("second").is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let servers = host.servers();
    assert_eq!(servers[0].name(), "second");
    assert!(Arc::ptr_eq(&original, &servers[1]));
    client.send("after\r\n").await;
    assert_eq!(client.line().await, "after");
    let mut peer = Client::connect(servers[0].addresses()[0].tcp().unwrap()).await;
    peer.send("new\r\n").await;
    assert_eq!(peer.line().await, "new");

    fs::write(&file.0, r#"{"servers":[]}"#).unwrap();
    client.expect_closed().await;
    peer.expect_closed().await;
    assert!(host.servers().is_empty());
    host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_reload_preserves_the_old_port_then_changes_options_on_that_port() {
    let file = ConfigFile::new("reload.toml", SINGLE);
    let vars = [("APP__SERVERS__0__MAX_CONNECTIONS".into(), "7".into())];
    let host = Bootstrap::load_with_env(&file.0, "APP", vars)
        .unwrap()
        .reload_interval(Duration::ZERO)
        .register("line", echo)
        .start()
        .await
        .unwrap();
    let original = host.get("first").unwrap();
    let address = original.addresses()[0].tcp().unwrap();
    let replacement = SINGLE.replace("127.0.0.1:0", &address.to_string());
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
    host.reload().await.unwrap();
    fs::write(&file.0, format!("{replacement}max_package_length = 512\n")).unwrap();
    host.reload().await.unwrap();

    client.expect_closed().await;
    assert_eq!(original.status(), ServerStatus::Stopped);
    let current = host.get("first").unwrap();
    assert_eq!(current.addresses(), original.addresses());
    let options = current
        .as_server::<TextPackage, ()>()
        .unwrap()
        .info()
        .options();
    assert_eq!(options.max_package_length, 512);
    assert_eq!(options.max_connections, Some(7));
    let mut client = Client::connect(address).await;
    client.send("new\r\n").await;
    assert_eq!(client.line().await, "new");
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
