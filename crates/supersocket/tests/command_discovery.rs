//! Integration tests for attribute-based command discovery (`#[command]`).

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};

use common::{Client, start};
use supersocket::{Commands, KeyedPackage, prelude::*};

mod auth {
    use supersocket::prelude::*;

    #[derive(Clone)]
    struct LoggedIn;

    pub(super) struct RequireLogin;

    impl CommandFilter<CommandPackage> for RequireLogin {
        async fn on_executing(&self, session: &Session, _package: &CommandPackage) -> bool {
            let allowed = session.extensions().contains::<LoggedIn>();
            if !allowed {
                let _ = session.send("login first\r\n").await;
            }

            allowed
        }

        async fn on_executed(&self, session: &Session, key: &String, _result: &HandlerResult) {
            session.send(format!("checked {key}\r\n")).await.unwrap();
        }
    }

    #[command]
    pub(super) struct Login;

    impl AsyncCommand<CommandPackage> for Login {
        fn key(&self) -> String {
            "LOGIN".into()
        }

        async fn execute(&self, session: &Session, _package: CommandPackage) -> HandlerResult {
            session.extensions().insert(LoggedIn);
            session.send("welcome\r\n").await?;
            Ok(())
        }
    }
}

struct Trace(&'static str);

impl CommandFilter<CommandPackage> for Trace {
    async fn on_executing(&self, session: &Session, _package: &CommandPackage) -> bool {
        session.send(format!("enter {}\r\n", self.0)).await.unwrap();
        true
    }

    async fn on_executed(&self, session: &Session, key: &String, _result: &HandlerResult) {
        session
            .send(format!("exit {} {key}\r\n", self.0))
            .await
            .unwrap();
    }
}

mod grouped {
    use super::{Trace, auth::RequireLogin};
    use supersocket::prelude::*;

    #[command(group = "admin", key = "PRIVATE", filter = Trace("outer"))]
    #[command_filter(RequireLogin)]
    #[command_filter(Trace("inner"))]
    pub(super) struct Secret;

    impl AsyncCommand<CommandPackage> for Secret {
        fn key(&self) -> String {
            "SECRET".into()
        }

        async fn execute(&self, session: &Session, _package: CommandPackage) -> HandlerResult {
            session.send("42\r\n").await?;
            Ok(())
        }
    }
}

mod aliased {
    #![no_implicit_prelude]

    use ::std::{convert::From, format, result::Result::Ok, string::String};
    use ::supersocket as ss_facade;
    use ::supersocket::prelude::*;

    #[derive(::core::default::Default)]
    #[ss_facade::command(crate_path = ss_facade, key = "ECHO")]
    struct TupleEcho(usize);

    impl AsyncCommand<CommandPackage> for TupleEcho {
        fn key(&self) -> String {
            String::from("TUPLE_ECHO")
        }

        async fn execute(&self, session: &Session, package: CommandPackage) -> HandlerResult {
            session
                .send(format!("{}:{}\r\n", self.0, package.body))
                .await?;
            Ok(())
        }
    }
}

struct ManualMult;

impl AsyncCommand<CommandPackage> for ManualMult {
    fn key(&self) -> String {
        "MULT".into()
    }

    async fn execute(&self, session: &Session, package: CommandPackage) -> HandlerResult {
        let mut product = 1i64;
        for arg in package.args() {
            product *= arg.parse::<i64>()?;
        }

        session.send(format!("{product}\r\n")).await?;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ungrouped_discovery_mixes_with_manual_registration_and_excludes_named_groups() {
    let (server, address) = start(Server::builder(CommandLineFilter::default).commands(
        |commands| {
            commands
                .discover()
                .add(ManualMult)
                .on_unknown(async |session, package| {
                    session.send(format!("unknown {}\r\n", package.key)).await?;
                    Ok(())
                });
        },
    ));
    let mut client = Client::connect(address).await;

    client
        .send(b"LOGIN\r\nECHO hello\r\nMULT 4 5\r\nTUPLE_ECHO\r\nPRIVATE\r\n")
        .await;

    for expected in [
        "welcome",
        "0:hello",
        "20",
        "unknown TUPLE_ECHO",
        "unknown PRIVATE",
    ] {
        assert_eq!(client.line().await, expected);
    }

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_is_exact_and_preserves_stacked_filter_order_and_command_identity() {
    let (server, address) = start(Server::builder(CommandLineFilter::default).commands(
        |commands| {
            commands
                .discover_group("ADMIN")
                .discover_group("admin")
                .add(auth::Login);
            commands.filter_with(
                |context, _| {
                    if context.key() != "LOGIN" {
                        assert_eq!(context.key(), "PRIVATE");
                        assert_eq!(
                            context.command_type_id(),
                            std::any::TypeId::of::<grouped::Secret>()
                        );
                    }

                    Some(())
                },
                |_, _, _| {},
            );
            commands.on_unknown(async |session, package| {
                session.send(format!("unknown {}\r\n", package.key)).await?;
                Ok(())
            });
        },
    ));
    let mut client = Client::connect(address).await;

    client
        .send(b"PRIVATE\r\nLOGIN\r\nPRIVATE\r\nSECRET\r\nECHO\r\n")
        .await;

    for expected in [
        "enter outer",
        "login first",
        "exit outer PRIVATE",
        "welcome",
        "enter outer",
        "enter inner",
        "42",
        "exit inner PRIVATE",
        "checked PRIVATE",
        "exit outer PRIVATE",
        "unknown SECRET",
        "unknown ECHO",
    ] {
        assert_eq!(client.line().await, expected);
    }

    server.shutdown().await;
}

#[test]
#[should_panic(expected = "already registered")]
fn manual_and_discovered_keys_cannot_collide() {
    Commands::new().add(auth::Login).discover();
}

#[test]
#[should_panic(expected = "already registered")]
fn discovering_the_same_group_twice_detects_duplicate_keys() {
    Commands::<CommandPackage>::new()
        .discover_group("admin")
        .discover_group("admin");
}

mod typed {
    use super::*;

    #[derive(Default)]
    struct CounterState(AtomicUsize);

    impl SessionState for CounterState {}

    struct OpPackage(u16);

    impl KeyedPackage for OpPackage {
        type Key = u16;

        fn key(&self) -> &u16 {
            &self.0
        }
    }

    static CREATED: AtomicUsize = AtomicUsize::new(0);

    #[command(package = OpPackage, state = CounterState, key = 7, group = "ops")]
    struct Count {
        step: usize,
    }

    impl Default for Count {
        fn default() -> Self {
            CREATED.fetch_add(1, Ordering::SeqCst);
            Self { step: 2 }
        }
    }

    impl AsyncCommand<OpPackage, CounterState> for Count {
        fn key(&self) -> u16 {
            1
        }

        async fn execute(
            &self,
            session: &Session<CounterState>,
            _package: OpPackage,
        ) -> HandlerResult {
            let count = session.0.fetch_add(self.step, Ordering::SeqCst) + self.step;
            session.send(format!("{count}\r\n")).await?;
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn only_matching_packages_states_and_groups_construct_commands() {
        Commands::<CommandPackage, CounterState>::new().discover_group("ops");
        Commands::<OpPackage>::new().discover_group("ops");
        Commands::<OpPackage, CounterState>::new().discover();
        assert_eq!(CREATED.load(Ordering::SeqCst), 0);

        let (server, address) = start(
            Server::builder(LineFilter::default)
                .session::<CounterState>()
                .commands_with(
                    |line| Ok(line.text.parse().ok().map(OpPackage)),
                    |commands| {
                        commands.discover_group("ops");
                    },
                ),
        );
        let mut client = Client::connect(address).await;
        client.send(b"1\r\n7\r\n7\r\n").await;

        assert_eq!(client.line().await, "2");
        assert_eq!(client.line().await, "4");
        assert_eq!(CREATED.load(Ordering::SeqCst), 1);
        server.shutdown().await;
    }
}

#[cfg(feature = "json")]
mod json_discovery {
    use super::*;
    use supersocket::JsonCommand;

    #[command(json, filter = auth::RequireLogin)]
    #[command_filter(Trace("json"))]
    struct JsonPing;

    impl JsonCommand for JsonPing {
        type Value = Option<u32>;

        fn key(&self) -> String {
            "JSON_PING".into()
        }

        async fn execute(&self, session: &Session, sequence: Option<u32>) -> HandlerResult {
            session
                .send(format!("JSON_PONG {}\r\n", sequence.unwrap_or(0)))
                .await?;
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn json_discovery_decodes_the_command_body() {
        let (server, address) = start(Server::builder(CommandLineFilter::default).commands(
            |commands| {
                commands.discover();
            },
        ));
        let mut client = Client::connect(address).await;

        client
            .send(b"JSON_PING 3\r\nLOGIN\r\nJSON_PING 7\r\n")
            .await;
        assert_eq!(client.line().await, "login first");
        assert_eq!(client.line().await, "welcome");
        assert_eq!(client.line().await, "enter json");
        assert_eq!(client.line().await, "JSON_PONG 7");
        assert_eq!(client.line().await, "exit json JSON_PING");
        assert_eq!(client.line().await, "checked JSON_PING");

        server.shutdown().await;
    }
}

#[cfg(feature = "websocket")]
mod websocket_discovery {
    use futures_util::{SinkExt, StreamExt};
    use supersocket::{
        prelude::*,
        websocket::{WebSocketCommand, WebSocketServer, WebSocketSession, WebSocketState},
    };
    use tokio_tungstenite::{connect_async, tungstenite};

    #[derive(Clone)]
    struct WsLoggedIn;

    struct RequireWsLogin;

    impl CommandFilter<CommandPackage, WebSocketState<()>> for RequireWsLogin {
        async fn on_executing(
            &self,
            session: &Session<WebSocketState<()>>,
            _package: &CommandPackage,
        ) -> bool {
            let ok = session.extensions().contains::<WsLoggedIn>();
            if !ok {
                let ws = WebSocketSession::from(session.clone());
                let _ = ws.send_text("ws login first").await;
            }

            ok
        }
    }

    #[command(websocket)]
    struct WsLogin;

    impl WebSocketCommand<CommandPackage> for WsLogin {
        fn key(&self) -> String {
            "WS_LOGIN".into()
        }

        async fn execute(
            &self,
            session: &WebSocketSession,
            _package: CommandPackage,
        ) -> HandlerResult {
            session.session().extensions().insert(WsLoggedIn);
            session.send_text("ws welcome").await?;
            Ok(())
        }
    }

    #[command(websocket, group = "ws_admin", filter = RequireWsLogin)]
    struct WsSecret;

    impl WebSocketCommand<CommandPackage> for WsSecret {
        fn key(&self) -> String {
            "WS_SECRET".into()
        }

        async fn execute(
            &self,
            session: &WebSocketSession,
            _package: CommandPackage,
        ) -> HandlerResult {
            session.send_text("ws-42").await?;
            Ok(())
        }
    }

    struct RequireTarget;

    impl CommandFilter<CommandPackage, WebSocketState<()>> for RequireTarget {
        async fn on_executing(
            &self,
            session: &Session<WebSocketState<()>>,
            package: &CommandPackage,
        ) -> bool {
            if package.body.is_empty() {
                let ws = WebSocketSession::from(session.clone());
                ws.send_text("target required").await.unwrap();
                return false;
            }

            true
        }
    }

    #[command_filter(RequireWsLogin)]
    #[command(websocket, group = "ws_admin", key = "WS_KICK")]
    #[command_filter(RequireTarget)]
    struct WsKick;

    impl WebSocketCommand<CommandPackage> for WsKick {
        fn key(&self) -> String {
            "WS_KICK_RAW".into()
        }

        async fn execute(
            &self,
            session: &WebSocketSession,
            package: CommandPackage,
        ) -> HandlerResult {
            session
                .send_text(&format!("kicked {}", package.body))
                .await?;
            Ok(())
        }
    }

    #[cfg(feature = "json")]
    #[command(json, websocket, key = "PING")]
    struct PingJsonWs;

    #[cfg(feature = "json")]
    impl supersocket::websocket::JsonWebSocketCommand for PingJsonWs {
        type Value = u32;

        fn key(&self) -> String {
            "JSON_PING".into()
        }

        async fn execute(&self, session: &WebSocketSession, seq: u32) -> HandlerResult {
            session.send_text(&format!("pong {seq}")).await?;
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn websocket_discovery_adapts_filters_keys_and_json() {
        let server = WebSocketServer::builder()
            .commands(|commands| {
                commands.discover().discover_group("ws_admin").on_unknown(
                    async |session, package| {
                        session
                            .send_text(&format!("unknown {}", package.key))
                            .await?;
                        Ok(())
                    },
                );
            })
            .listen("127.0.0.1:0")
            .build()
            .unwrap();
        let address = server.start().unwrap()[0].tcp().unwrap();
        let (mut ws, _) = connect_async(format!("ws://{address}/")).await.unwrap();

        for (msg, expected) in [
            ("LOGIN", "unknown LOGIN"),
            ("WS_KICK", "ws login first"),
            ("WS_LOGIN", "ws welcome"),
            ("WS_SECRET", "ws-42"),
            ("WS_KICK", "target required"),
            ("WS_KICK user", "kicked user"),
            ("WS_KICK_RAW", "unknown WS_KICK_RAW"),
            #[cfg(feature = "json")]
            ("PING 7", "pong 7"),
        ] {
            ws.send(tungstenite::Message::text(msg)).await.unwrap();
            let reply = tokio::time::timeout(crate::common::WAIT, ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(reply.to_text().unwrap(), expected);
        }

        drop(ws);
        server.shutdown().await;
    }
}
