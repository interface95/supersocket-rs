//! Configuration-driven startup and operations on live servers.

mod common;

use std::{fs, net::TcpListener, sync::Arc};

use common::{Client, WAIT};
use supersocket::{
    Bootstrap, BootstrapError, CommandLineFilter, CommandPackage, Error, LineFilter, Server,
    ServerStatus, TextPackage,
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

fn load(case: &str, config: &str) -> Bootstrap {
    let path = std::env::temp_dir().join(format!(
        "supersocket-bootstrap-{}-{case}.toml",
        std::process::id()
    ));
    fs::write(&path, config).unwrap();
    let result = Bootstrap::load_with_env(&path, "SUPERSOCKET", []);
    fs::remove_file(path).unwrap();
    result.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn named_servers_remain_independently_usable_after_startup() {
    let bootstrap = load(
        "live",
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
    )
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
    let names: Vec<_> = host.servers().iter().map(|server| server.name()).collect();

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
    let bootstrap = load("rollback", &config).register("line", move || {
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
    let host = load("shutdown", &config)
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
    let bootstrap = load("cancel", SINGLE).register("line", move || {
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
    let host = load("drop", SINGLE)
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
