//! Filter construction and protocol switches share one connection's state.

mod common;

use std::{
    any::Any,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use common::{Client, WAIT, start};
use supersocket::{
    BoxFilter, BoxStream, ConnectionInfo, ConnectionParts, FilterContext, FilterFactory,
    HandlerResult, LineFilter, Middleware, PackageHandlingScheduler, PackageTask, PipelineFilter,
    PipelineFilterExt, ProtocolError, Server, Session, SessionState, TerminatorFilter, TextPackage,
    bytes::BytesMut,
};
use tokio::{sync::mpsc, time::timeout};

struct Peer {
    port: u16,
    rounds: Arc<AtomicUsize>,
}

impl SessionState for Peer {}

#[derive(Default)]
struct AfterLogin {
    lines: LineFilter,
    rounds: Option<Arc<AtomicUsize>>,
}

impl PipelineFilter for AfterLogin {
    type Package = TextPackage;

    fn set_context(&mut self, state: &dyn Any) {
        self.rounds = Some(state.downcast_ref::<Peer>().unwrap().rounds.clone());
    }

    fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<TextPackage>, ProtocolError> {
        let Some(package) = self.lines.filter(buf)? else {
            return Ok(None);
        };

        let round = self.rounds.as_ref().unwrap().fetch_add(1, Ordering::SeqCst);
        Ok(Some(TextPackage {
            text: format!("{round} {}", package.text),
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_filter_sees_its_own_state_including_after_a_switch() {
    let builder = Server::builder_with_context(|ctx| {
        let peer = ctx.state::<Peer>().unwrap();
        assert!(ctx.session_id() > 0);
        assert_eq!(ctx.connection().remote_addr().port(), peer.port);
        assert!(ctx.state::<()>().is_none());
        peer.rounds.store(1, Ordering::SeqCst);
        LineFilter::default().then_switch_to(|| Box::new(AfterLogin::default()))
    })
    .session_with(|info| Peer {
        port: info.remote_addr().port(),
        rounds: Arc::default(),
    })
    .on_package(async |session, package| {
        session.send(format!("{}\r\n", package.text)).await?;
        Ok(())
    });
    let (server, address) = start(builder);
    let mut a = Client::connect(address).await;
    let mut b = Client::connect(address).await;

    a.send("login\r\na\r\nb\r\n").await;
    b.send("login\r\nc\r\n").await;

    assert_eq!(a.line().await, "login");
    assert_eq!(a.line().await, "1 a");
    assert_eq!(a.line().await, "2 b");
    assert_eq!(b.line().await, "login");
    assert_eq!(b.line().await, "1 c");
    server.shutdown().await;
}

struct FirstFails(AtomicUsize);

impl FilterFactory<TextPackage> for FirstFails {
    fn create(&self, ctx: FilterContext<'_>) -> BoxFilter<TextPackage> {
        assert!(ctx.state::<()>().is_some());
        assert_ne!(self.0.fetch_add(1, Ordering::SeqCst), 0);
        if ctx.connection().is_secure() {
            return Box::new(TerminatorFilter::new("##", TextPackage::decode));
        }

        Box::new(LineFilter::default())
    }
}

#[tokio::test]
async fn a_panicking_factory_does_not_publish_a_session_or_break_the_next_connection() {
    let (server, address) = start(
        Server::builder_with_factory(FirstFails(AtomicUsize::new(0)))
            .on_connected(async |session| {
                session.send("connected\r\n").await.unwrap();
            })
            .on_package(async |session, line| {
                session.send(format!("{}\r\n", line.text)).await?;
                Ok(())
            }),
    );

    let mut failed = Client::connect(address).await;
    failed.expect_closed().await;
    assert_eq!(server.info().session_count(), 0);

    let mut ok = Client::connect(address).await;
    assert_eq!(ok.line().await, "connected");
    ok.send("one\r\n").await;
    assert_eq!(ok.line().await, "one");

    let (peer, stream) = tokio::io::duplex(128);
    let (reader, writer) = tokio::io::split(peer);
    let mut secure = Client::new(reader, writer);
    server
        .serve_connection(stream, ConnectionInfo::default().secure(true))
        .unwrap();
    assert_eq!(secure.line().await, "connected");
    secure.send("two##").await;
    assert_eq!(secure.line().await, "two");
    server.shutdown().await;
}

struct Capture(Arc<Mutex<Option<Session>>>);

impl Middleware for Capture {
    async fn register_session(&self, session: &Session) -> bool {
        *self.0.lock().unwrap() = Some(session.clone());
        true
    }
}

struct Reject(mpsc::UnboundedSender<String>);

impl PackageHandlingScheduler<TextPackage> for Reject {
    async fn schedule(&self, task: PackageTask<'_, TextPackage>) -> HandlerResult {
        self.0.send(task.package().text.clone())?;
        Err("rejected".into())
    }
}

#[tokio::test]
async fn completing_a_handshake_during_decode_does_not_schedule_an_unpublished_session() {
    let pending = Arc::new(Mutex::new(None::<Session>));
    let capture = Capture(pending.clone());
    let (scheduled, mut observed) = mpsc::unbounded_channel();
    let builder = Server::builder_with_context(move |ctx| {
        let id = ctx.session_id();
        let pending = pending.clone();
        TerminatorFilter::new("\r\n", move |bytes| {
            if let Some(session) = pending.lock().unwrap().take() {
                assert_eq!(session.id(), id);
                session.complete_handshake();
            }

            TextPackage::decode(bytes)
        })
    })
    .connection_factory(|stream: BoxStream, _: &ConnectionInfo| async move {
        let (reader, writer) = tokio::io::split(stream);
        Ok(ConnectionParts::new(reader, writer))
    })
    .require_handshake()
    .middleware(capture)
    .on_connected(async |session| {
        assert!(session.bind_key("client"));
    })
    .package_handling_scheduler(Reject(scheduled))
    .on_package(async |session, package| {
        session.send(format!("{}\r\n", package.text)).await?;
        Ok(())
    });
    let (server, address) = start(builder);
    let mut client = Client::connect(address).await;

    client.send("upgrade\r\nnext\r\n").await;

    assert_eq!(
        timeout(WAIT, observed.recv()).await.unwrap().unwrap(),
        "next"
    );
    assert_eq!(client.line().await, "upgrade");
    assert!(server.info().sessions().get_by_key("client").is_some());
    server.shutdown().await;
    assert!(server.info().sessions().get_by_key("client").is_none());
}

#[tokio::test]
async fn shutdown_cancels_a_blocked_error_callback_after_scheduler_rejection() {
    let (scheduled, _observed) = mpsc::unbounded_channel();
    let (entered, mut errors) = mpsc::unbounded_channel();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .package_handling_scheduler(Reject(scheduled))
            .on_package(async |_, _| Ok(()))
            .on_error(move |_, _| {
                entered.send(()).unwrap();
                std::future::pending()
            }),
    );
    let mut client = Client::connect(address).await;

    client.send("reject\r\n").await;
    timeout(WAIT, errors.recv()).await.unwrap().unwrap();

    timeout(WAIT, server.shutdown()).await.unwrap();
    assert_eq!(server.info().session_count(), 0);
}
