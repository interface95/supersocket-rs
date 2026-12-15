//! Connection creation after global and listener-specific stream layers.

mod common;

use std::{io, time::Duration};

use common::{Client, WAIT, start};
use supersocket::{
    BoxStream, ConnectionFactory, ConnectionInfo, ConnectionParts, ServerBuilder, StreamLayer,
    prelude::*,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::mpsc,
    time::timeout,
};

const LOCAL: &str = "127.0.0.1:0";

fn echo() -> ServerBuilder<TextPackage> {
    Server::builder(LineFilter::default).on_package(async |session, package| {
        session.send(format!("{}\r\n", package.text)).await?;
        Ok(())
    })
}

struct Banner(&'static [u8]);

impl StreamLayer for Banner {
    async fn wrap(&self, mut stream: BoxStream, _: &ConnectionInfo) -> io::Result<BoxStream> {
        stream.write_all(self.0).await?;
        Ok(stream)
    }
}

struct Prefix;

impl ConnectionFactory for Prefix {
    async fn create(
        &self,
        mut stream: BoxStream,
        info: &ConnectionInfo,
    ) -> io::Result<ConnectionParts> {
        stream
            .write_all(format!("{}\r\n", info.local_addr()).as_bytes())
            .await?;
        let (reader, writer) = tokio::io::split(stream);
        Ok(ConnectionParts::new(
            (&b"custom "[..]).chain(reader),
            writer,
        ))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listener_layers_and_factory_overrides_are_scoped_even_with_identical_addresses() {
    let server = echo()
        .listen_with(LOCAL, |setup| {
            setup
                .stream_layer(Banner(b"first "))
                .stream_layer(Banner(b"second "))
                .connection_factory(Prefix)
        })
        .listen(LOCAL)
        .stream_layer(Banner(b"global "))
        .connection_factory(|mut stream: BoxStream, _: &ConnectionInfo| async move {
            stream.write_all(b"default\r\n").await?;
            Ok(ConnectionParts::from_stream(stream))
        })
        .build()
        .unwrap();
    let addresses = server.start().unwrap();
    let local = addresses[0].tcp().unwrap();
    let mut custom = Client::connect(local).await;
    let mut plain = Client::connect(addresses[1].tcp().unwrap()).await;

    custom.send("one\r\n").await;
    plain.send("two\r\n").await;

    assert_eq!(custom.line().await, format!("global first second {local}"));
    assert_eq!(custom.line().await, "custom one");
    assert_eq!(plain.line().await, "global default");
    assert_eq!(plain.line().await, "two");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listener_layers_work_without_a_global_factory_or_layers() {
    let server = echo()
        .listen(LOCAL)
        .listen_with(LOCAL, |setup| setup.stream_layer(Banner(b"second ")))
        .build()
        .unwrap();
    let addresses = server.start().unwrap();
    let mut plain = Client::connect(addresses[0].tcp().unwrap()).await;
    let mut custom = Client::connect(addresses[1].tcp().unwrap()).await;

    plain.send("one\r\n").await;
    custom.send("two\r\n").await;

    assert_eq!(plain.line().await, "one");
    assert_eq!(custom.line().await, "second two");
    server.shutdown().await;
}

#[test]
fn a_listener_setup_cannot_silently_move_to_a_different_address() {
    let builder = echo()
        .listen_with(LOCAL, |setup| setup.connection_factory(Prefix))
        .listen("127.0.0.1:4040")
        .configure(|options| options.listeners.swap(0, 1));

    let result = builder.build();

    assert!(matches!(result, Err(supersocket::Error::InvalidOptions(_))));
}

#[tokio::test]
async fn configuring_existing_listeners_keeps_local_layers_and_skips_later_registrations() {
    let options = ServerOptions {
        listeners: vec![supersocket::ListenOptions {
            no_delay: false,
            ..supersocket::ListenOptions::new(LOCAL)
        }],
        ..ServerOptions::default()
    };
    let mut order = Vec::new();
    let server = echo()
        .options(options)
        .listen_with(LOCAL, |setup| setup.stream_layer(Banner(b"local ")))
        .configure_listeners(|options, setup| {
            order.push(options.no_delay);
            if options.no_delay {
                setup.stream_layer(Banner(b"extra "))
            } else {
                setup.stream_layer(Banner(b"options "))
            }
        })
        .listen(LOCAL)
        .build()
        .unwrap();

    let addresses = server.start().unwrap();

    assert_eq!(order, [false, true]);
    assert_eq!(addresses.len(), 3);
    for (address, expected) in addresses.iter().zip(["options ok", "local extra ok", "ok"]) {
        let mut client = Client::connect(address.tcp().unwrap()).await;
        client.send("ok\r\n").await;
        assert_eq!(client.line().await, expected);
    }

    server.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn unix_listener_can_select_its_own_factory_by_path() {
    let path = std::env::temp_dir().join(format!("ss-factory-{}.sock", std::process::id()));
    let server = echo()
        .listen_unix(&path)
        .configure_listeners(|options, setup| {
            assert_eq!(options.path.as_ref(), Some(&path));
            setup.connection_factory(Prefix)
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (reader, writer) = tokio::net::UnixStream::connect(&path)
        .await
        .unwrap()
        .into_split();
    let mut client = Client::new(reader, writer);

    client.send("test\r\n").await;

    assert_eq!(client.line().await, "0.0.0.0:0");
    assert_eq!(client.line().await, "custom test");
    server.shutdown().await;
}

#[tokio::test]
async fn replacing_listener_options_discards_old_setups() {
    let (server, address) = start(
        echo()
            .listen_with(LOCAL, |setup| setup.connection_factory(Prefix))
            .options(ServerOptions::default()),
    );
    let mut client = Client::connect(address).await;

    client.send("plain\r\n").await;

    assert_eq!(client.line().await, "plain");
    server.shutdown().await;
}

#[tokio::test]
async fn global_factory_accepts_handed_over_connections_with_independent_io() {
    let server = echo()
        .connection_factory(|stream: BoxStream, _: &ConnectionInfo| async move {
            Ok(ConnectionParts::new(&b"independent\r\n"[..], stream))
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (client, stream) = tokio::io::duplex(256);
    let (reader, writer) = tokio::io::split(client);
    let mut client = Client::new(reader, writer);

    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();

    assert_eq!(client.line().await, "independent");
    client.expect_closed().await;
    server.shutdown().await;
}

#[tokio::test]
async fn factory_sees_the_proxy_address_and_bytes_after_the_header() {
    let server = echo()
        .listen_with(LOCAL, |setup| {
            setup.connection_factory(|mut stream: BoxStream, info: &ConnectionInfo| {
                let remote = info.remote_addr();
                async move {
                    stream.write_all(format!("{remote} ").as_bytes()).await?;
                    Ok(ConnectionParts::from_stream(stream))
                }
            })
        })
        .configure(|options| options.listeners[0].proxy_protocol = true)
        .build()
        .unwrap();
    let address = server.start().unwrap()[0].tcp().unwrap();
    let mut client = Client::connect(address).await;

    client
        .send(b"PROXY TCP4 203.0.113.7 192.0.2.1 51000 4040\r\nhello\r\n")
        .await;

    assert_eq!(client.line().await, "203.0.113.7:51000 hello");
    server.shutdown().await;
}

#[cfg(feature = "tls")]
#[tokio::test]
async fn factory_receives_the_tls_stream_and_negotiated_connection_info() {
    let certificate = common::tls::TestCertificate::new("connection-factory");
    let server = echo()
        .configure(|options| options.listeners.push(certificate.listener()))
        .connection_factory(|mut stream: BoxStream, info: &ConnectionInfo| {
            let secure = info.is_secure() && info.tls_info().is_some();
            async move {
                stream
                    .write_all(format!("secure={secure} ").as_bytes())
                    .await?;
                Ok(ConnectionParts::from_stream(stream))
            }
        })
        .build()
        .unwrap();
    let address = server.start().unwrap()[0].tcp().unwrap();
    let (reader, writer) = tokio::io::split(certificate.connect(address).await);
    let mut client = Client::new(reader, writer);

    client.send("hello\r\n").await;

    assert_eq!(client.line().await, "secure=true hello");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_factory_calls_reject_before_registration_and_release_capacity() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let attempts = AtomicUsize::new(0);
    let (sender, mut connected) = mpsc::unbounded_channel();
    let (server, address) = start(
        echo()
            .configure(|options| options.max_connections = Some(1))
            .connection_factory(move |stream: BoxStream, _: &ConnectionInfo| {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                if attempt == 0 {
                    panic!("panic constructing the factory future");
                }

                async move {
                    match attempt {
                        1 => panic!("panic polling the factory future"),
                        2 => Err(io::ErrorKind::PermissionDenied.into()),
                        _ => Ok(ConnectionParts::from_stream(stream)),
                    }
                }
            })
            .on_connected(move |_| {
                sender.send(()).unwrap();
                std::future::ready(())
            }),
    );

    for _ in 0..3 {
        Client::connect(address).await.expect_closed().await;
    }

    let mut accepted = Client::connect(address).await;
    accepted.send("ok\r\n").await;

    assert_eq!(accepted.line().await, "ok");
    assert_eq!(connected.try_recv(), Ok(()));
    assert!(connected.try_recv().is_err());
    server.shutdown().await;
}

#[tokio::test]
async fn pending_factory_is_cancelled_by_handshake_deadline_or_shutdown() {
    for shutdown in [false, true] {
        let (sender, mut entered) = mpsc::unbounded_channel();
        let (server, address) = start(
            echo()
                .configure(|options| {
                    options.handshake_timeout = if shutdown {
                        WAIT * 4
                    } else {
                        Duration::from_millis(100)
                    }
                })
                .connection_factory(move |mut stream: BoxStream, _: &ConnectionInfo| {
                    let sender = sender.clone();
                    async move {
                        sender.send(()).unwrap();
                        stream.read_u8().await?;
                        Ok(ConnectionParts::from_stream(stream))
                    }
                }),
        );
        let mut client = Client::connect(address).await;
        timeout(WAIT, entered.recv()).await.unwrap().unwrap();

        if shutdown {
            timeout(WAIT, server.shutdown()).await.unwrap();
        }

        client.expect_closed().await;
        assert_eq!(server.info().session_count(), 0);
        server.shutdown().await;
    }
}
