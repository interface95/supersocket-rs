//! Discover commands from the modules linked into this server.
//!
//! ```sh
//! cargo run --example discovery_server --features command-discovery
//! printf 'PING\r\nECHO hello\r\n' | nc 127.0.0.1 4040
//! ```
//!
//! Only ECHO runs the filters. The server prints `enter outer`, `enter inner`,
//! `exit inner`, then `exit outer`. The client still receives `PONG` and `hello`.

use supersocket::prelude::*;

#[command]
struct Ping;

impl AsyncCommand<CommandPackage> for Ping {
    fn key(&self) -> String {
        "PING".into()
    }

    async fn execute(&self, session: &Session, _package: CommandPackage) -> HandlerResult {
        session.send("PONG\r\n").await?;
        Ok(())
    }
}

mod text {
    use supersocket::prelude::*;

    struct Trace(&'static str);

    impl CommandFilter<CommandPackage> for Trace {
        async fn on_executing(&self, _session: &Session, _package: &CommandPackage) -> bool {
            println!("enter {}", self.0);

            // Returning false here skips the remaining filters and the command.
            true
        }

        async fn on_executed(&self, _session: &Session, _key: &String, _result: &HandlerResult) {
            println!("exit {}", self.0);
        }
    }

    #[command(group = "text")]
    #[command_filter(Trace("outer"))]
    #[command_filter(Trace("inner"))]
    struct Echo;

    impl AsyncCommand<CommandPackage> for Echo {
        fn key(&self) -> String {
            "ECHO".into()
        }

        async fn execute(&self, session: &Session, package: CommandPackage) -> HandlerResult {
            session.send(format!("{}\r\n", package.body)).await?;
            Ok(())
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), supersocket::Error> {
    Server::builder(CommandLineFilter::default)
        .commands(|commands| {
            commands.discover().discover_group("text");
        })
        .listen("127.0.0.1:4040")
        .build()?
        .run()
        .await
}
