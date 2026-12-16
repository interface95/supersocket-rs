//! Start named servers from the working directory's `servers.json` or an explicit file.
//! Edit the file to reload it. Console `add`, `update` and `remove` commands save to that file.
//!
//! ```sh
//! cargo run --example bootstrap --features config
//! cargo run --example bootstrap --features config -- servers.toml
//! ```
//!
//! Connect a client to port 4040, then type `send "first" hello` in the server console.
//! Try `update "first" max_connections 200` or `update "first" address 127.0.0.1:5050`.
//! `update "first" max_package_length 8192` changes the limit for existing clients as well.
//! Existing clients keep their connections. Use the current name to send to both old and new clients.

use std::io;

use supersocket::{BootstrapError, ListenOptions, ServerHost, prelude::*, shutdown_signal};
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bootstrap = match std::env::args_os().nth(1) {
        Some(path) => Bootstrap::load(path)?,
        None => Bootstrap::load_default()?,
    };
    let host = bootstrap
        .register("echo", || {
            Server::builder(LineFilter::default).on_package(async |session, package| {
                session.send(format!("{}\r\n", package.text)).await?;
                Ok(())
            })
        })
        .start()
        .await?;

    status(&host);
    println!("The add, update and remove commands save changes to the configuration file.");
    let result = console(&host).await;
    host.shutdown().await;
    result?;
    Ok(())
}

fn status(host: &ServerHost) {
    let servers = host.servers();
    if servers.is_empty() {
        println!("No servers");
    }

    for server in servers {
        let addresses = server
            .addresses()
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        let limit = server
            .options()
            .max_connections
            .map_or_else(|| "none".into(), |n| n.to_string());
        println!(
            "{} ({}) {}  sessions={}  max_connections={limit}  max_package_length={}  {}",
            server.name(),
            server.server_type(),
            server.status(),
            server.session_count(),
            server.options().max_package_length,
            addresses.join(", ")
        );
    }
}

async fn console(host: &ServerHost) -> io::Result<()> {
    // Keep blocking terminal reads off the runtime so a signal can always end the example.
    let (sender, mut input) = mpsc::channel(1);
    std::thread::spawn(move || {
        for line in io::stdin().lines() {
            if sender.blocking_send(line).is_err() {
                break;
            }
        }
    });

    println!("{HELP}");
    let signal = shutdown_signal();
    tokio::pin!(signal);
    loop {
        let line = tokio::select! {
            result = &mut signal => return result,
            Some(line) = input.recv() => line?,
        };
        if line == "quit" {
            return Ok(());
        }

        if let Err(error) = execute(host, &line).await {
            eprintln!("Command failed. {error}");
        }
    }
}

const HELP: &str = concat!(
    r#"status | reload | add "NAME" ADDRESS | remove NAME | send "NAME" MESSAGE | "#,
    r#"update "NAME" address HOST:PORT | update "NAME" max_connections N|none | "#,
    r#"update "NAME" max_package_length BYTES | "#,
    r#"update "NAME" name NEW NAME | drain NAME | stop NAME | quit"#,
);

async fn execute(host: &ServerHost, line: &str) -> Result<(), BootstrapError> {
    let (command, args) = line.split_once(' ').unwrap_or((line, ""));
    match command {
        "reload" => host.reload().await?,
        "add" => {
            let Some((name, address)) = parse_target(args) else {
                eprintln!("{HELP}");
                return Ok(());
            };

            let options = ServerOptions {
                name: name.into(),
                listeners: vec![ListenOptions::new(address)],
                ..ServerOptions::default()
            };
            host.add("echo", options).await?;
        }
        "update" => {
            let Some((name, change)) = parse_update(args) else {
                eprintln!("{HELP}");
                return Ok(());
            };

            host.update(name, |config| change.apply(&mut config.options))
                .await?;
        }
        "remove" => {
            if !host.remove(args).await? {
                eprintln!("Unknown server");
            }
        }
        "send" => {
            let (name, text) = parse_target(args).unwrap_or_default();
            let Some(server) = host.get(name) else {
                eprintln!("Check the server name and command. {HELP}");
                return Ok(());
            };

            let message = format!("{text}\r\n");
            let mut queued = 0;
            let mut total = 0;
            for instance in std::iter::once(&server).chain(&server.draining()) {
                let echo = instance
                    .as_server::<TextPackage, ()>()
                    .expect("registered echo");
                let sessions = echo.info().sessions().all();
                total += sessions.len();
                queued += sessions
                    .iter()
                    .filter(|s| s.try_send(&message).is_ok())
                    .count();
            }

            println!("Queued for {queued}/{total} sessions");
            return Ok(());
        }
        "drain" | "stop" => {
            let Some(server) = host.get(args) else {
                eprintln!("Unknown server");
                return Ok(());
            };

            if command == "drain" {
                server.stop_accepting();
            } else {
                server.shutdown().await;
            }

            return Ok(());
        }
        "status" => {}
        _ => {
            eprintln!("{HELP}");
            return Ok(());
        }
    }

    status(host);
    Ok(())
}

// A quoted target separates the entire name from the message, even for "first" and "first team".
fn parse_target(args: &str) -> Option<(&str, &str)> {
    let (name, rest) = args.strip_prefix('"')?.split_once('"')?;
    Some((name, rest.strip_prefix(' ')?))
}

enum Update<'a> {
    Address(&'a str),
    MaxConnections(Option<usize>),
    MaxPackageLength(usize),
    Name(&'a str),
}

fn parse_update(args: &str) -> Option<(&str, Update<'_>)> {
    let (name, edit) = parse_target(args)?;
    let (field, value) = edit.split_once(' ')?;
    let value = value.trim();
    if value.is_empty() {
        return None;
    }

    let change = match field {
        "address" => Update::Address(value),
        "max_connections" if value == "none" => Update::MaxConnections(None),
        "max_connections" => Update::MaxConnections(Some(value.parse().ok()?)),
        "max_package_length" => Update::MaxPackageLength(value.parse().ok()?),
        "name" => {
            let new_name = match value.strip_prefix('"') {
                Some(quoted) => quoted.strip_suffix('"')?,
                None => value,
            };
            if new_name.trim().is_empty() || new_name.contains('"') {
                return None;
            }

            Update::Name(new_name)
        }
        _ => return None,
    };
    Some((name, change))
}

impl Update<'_> {
    fn apply(self, options: &mut ServerOptions) {
        match self {
            Self::Address(address) => {
                let tcp = options
                    .listeners
                    .iter_mut()
                    .find(|listener| listener.path.is_none());
                if let Some(listener) = tcp {
                    listener.address = address.into();
                } else {
                    options.listeners.push(ListenOptions::new(address));
                }
            }
            Self::MaxConnections(limit) => options.max_connections = limit,
            Self::MaxPackageLength(bytes) => options.max_package_length = bytes,
            Self::Name(name) => options.name = name.into(),
        }
    }
}

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn send_reaches_current_and_draining_connections_once_after_rename() {
    use std::{fs, time::Duration};

    use tokio::time::timeout;

    async fn connect(host: &ServerHost, name: &str) -> common::Client {
        let server = host.get(name).unwrap();
        let mut client = common::Client::connect(server.addresses()[0].tcp().unwrap()).await;
        assert_eq!(client.line().await, "ready");
        client
    }

    let path = std::env::temp_dir().join(format!("ss-console-{}.json", std::process::id()));
    fs::write(&path, r#"{"servers":[]}"#).unwrap();
    let host = Bootstrap::load_with_env(&path, "APP", [])
        .unwrap()
        .reload_interval(Duration::ZERO)
        .register("echo", || {
            Server::builder(LineFilter::default)
                .on_connected(async |session| session.send("ready\r\n").await.unwrap())
        })
        .start()
        .await
        .unwrap();
    let run = async |line: &str| {
        timeout(common::WAIT, execute(&host, line))
            .await
            .unwrap()
            .unwrap();
    };

    run(r#"add "first" 127.0.0.1:0"#).await;
    let first = connect(&host, "first").await;
    run(r#"update "first" max_connections 3"#).await;
    let second = connect(&host, "first").await;
    run(r#"update "first" name "first team""#).await;
    fs::remove_file(path).unwrap();
    let third = connect(&host, "first team").await;
    let mut clients = [first, second, third];

    run(r#"send "first team" hello"#).await;

    assert_eq!(host.get("first team").unwrap().session_count(), 3);
    for client in &mut clients {
        assert_eq!(client.line().await, "hello");
    }

    run("stop first team").await;
    for client in &mut clients {
        client.expect_closed().await;
    }

    host.shutdown().await;
}

#[test]
fn console_does_not_send_to_a_prefix_of_the_instance_name() {
    assert_eq!(parse_target("first team hello"), None);
    assert_eq!(
        parse_target(r#""first team" hello"#),
        Some(("first team", "hello"))
    );
    assert_eq!(
        parse_target(r#""first" team hello"#),
        Some(("first", "team hello"))
    );
}

#[test]
fn renamed_instances_can_be_targeted_by_the_next_command() {
    let (_, rename) = parse_update(r#""first" name "first team""#).unwrap();
    let mut options = ServerOptions::default();
    rename.apply(&mut options);

    let (target, _) = parse_target(r#""first team" welcome"#).unwrap();
    assert_eq!(options.name, target);
    assert!(parse_update(r#""first" name "broken"#).is_none());
    assert!(parse_update(r#""first" name embedded"quote"#).is_none());
    assert!(parse_update(r#""first" name """#).is_none());
}

#[test]
fn address_update_preserves_unix_listeners_and_tcp_settings() {
    let mut tcp = ListenOptions::new("127.0.0.1:4040");
    tcp.no_delay = false;
    tcp.tls = Some(supersocket::TlsOptions::new("cert.pem", "local.pem"));
    let mut options = ServerOptions {
        listeners: vec![
            ListenOptions::unix("local.sock"),
            tcp,
            ListenOptions::new("127.0.0.1:4041"),
        ],
        ..ServerOptions::default()
    };
    let mut expected = options.clone();
    expected.listeners[1].address = "127.0.0.1:5050".into();

    let (name, change) = parse_update(r#""first team" address 127.0.0.1:5050"#).unwrap();
    change.apply(&mut options);

    assert_eq!(name, "first team");
    assert_eq!(options, expected);
}

#[test]
fn updates_can_add_a_listener_rename_and_clear_a_limit() {
    let mut options = ServerOptions::default();
    for args in [
        r#""first" address 127.0.0.1:0"#,
        r#""first" max_connections 5"#,
        r#""first" max_package_length 8192"#,
        r#""first" name new name"#,
    ] {
        parse_update(args).unwrap().1.apply(&mut options);
    }

    assert_eq!(options.listeners, [ListenOptions::new("127.0.0.1:0")]);
    assert_eq!(options.name, "new name");
    assert_eq!(options.max_connections, Some(5));
    assert_eq!(options.max_package_length, 8192);

    let (_, clear) = parse_update(r#""new name" max_connections none"#).unwrap();
    clear.apply(&mut options);

    assert_eq!(options.max_connections, None);
    assert!(parse_update(r#""first" max_connections abc"#).is_none());
    assert!(parse_update(r#""first" max_package_length -1"#).is_none());
    assert!(parse_update(r#""first" name "#).is_none());
    assert!(parse_update(r#""first" typo 42"#).is_none());
}
