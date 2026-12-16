//! Start named servers from a file and manage them while they serve clients.
//!
//! ```sh
//! cargo run --example bootstrap --features config
//! cargo run --example bootstrap --features config -- /path/to/servers.json
//! ```
//!
//! Connect a client to port 4040, then type `send "first" hello` in the server console.

use std::{io, path::PathBuf};

use supersocket::{ServerHost, prelude::*, shutdown_signal};
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/servers.toml"));
    let host = Bootstrap::load(path)?
        .register("echo", || {
            Server::builder(LineFilter::default).on_package(async |session, package| {
                session.send(format!("{}\r\n", package.text)).await?;
                Ok(())
            })
        })
        .start()
        .await?;

    status(&host);
    let result = console(&host).await;
    host.shutdown().await;
    result?;
    Ok(())
}

fn status(host: &ServerHost) {
    for server in host.servers() {
        let addresses = server
            .addresses()
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        println!(
            "{} ({}) {}  sessions={}  {}",
            server.name(),
            server.server_type(),
            server.status(),
            server.session_count(),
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

    const HELP: &str = r#"status | send "NAME" MESSAGE | drain NAME | stop NAME | quit"#;
    println!("{HELP}");
    let signal = shutdown_signal();
    tokio::pin!(signal);
    loop {
        let line = tokio::select! {
            result = &mut signal => return result,
            Some(line) = input.recv() => line?,
        };
        let (command, args) = line.split_once(' ').unwrap_or((&line, ""));
        let (name, text) = match command {
            "status" => {
                status(host);
                continue;
            }
            "quit" => return Ok(()),
            "send" => parse_send(args).unwrap_or_default(),
            _ => (args, ""),
        };
        let Some(server) = host.get(name) else {
            eprintln!("Check the server name and command. {HELP}");
            continue;
        };

        match command {
            "drain" => server.stop_accepting(),
            "stop" => server.shutdown().await,
            "send" => {
                let echo = server
                    .as_server::<TextPackage, ()>()
                    .expect("registered echo");
                let message = format!("{text}\r\n");
                let sessions = echo.info().sessions().all();
                let queued = sessions
                    .iter()
                    .filter(|s| s.try_send(&message).is_ok())
                    .count();
                println!("Queued for {queued}/{} sessions", sessions.len());
            }
            _ => eprintln!("Check the server name and command. {HELP}"),
        }
    }
}

// A quoted target separates the entire name from the message, even for "first" and "first team".
fn parse_send(args: &str) -> Option<(&str, &str)> {
    let (name, rest) = args.strip_prefix('"')?.split_once('"')?;
    Some((name, rest.strip_prefix(' ')?))
}

#[test]
fn console_does_not_send_to_a_prefix_of_the_instance_name() {
    assert_eq!(parse_send("first team hello"), None);
    assert_eq!(
        parse_send(r#""first team" hello"#),
        Some(("first team", "hello"))
    );
    assert_eq!(
        parse_send(r#""first" team hello"#),
        Some(("first", "team hello"))
    );
}
