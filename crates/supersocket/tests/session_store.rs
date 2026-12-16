//! Session publication, application identity and alternate stores.

mod common;

use std::{
    collections::BTreeMap,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex},
};

use common::{Client, WAIT, next_reason, start, track_close_reasons};
use supersocket::{ConnectionInfo, SessionStatus, SessionStore, prelude::*};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::mpsc,
    time::timeout,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn binding_is_exclusive_and_old_disconnects_do_not_unbind_a_replacement() {
    let (connected, mut sessions) = mpsc::unbounded_channel();
    let (builder, mut reasons) = track_close_reasons(
        Server::builder(LineFilter::default).on_connected(move |session| {
            connected.send(session).unwrap();
            std::future::ready(())
        }),
    );
    let (server, address) = start(builder);
    let container = server.info().sessions();
    let old_client = Client::connect(address).await;
    let old = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();
    let mut new_client = Client::connect(address).await;
    let new = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();

    assert_eq!(container.get_by_key("device"), None);
    assert!(!old.bind_key(""));
    assert!(old.bind_key("device"));
    assert_eq!(container.get_by_key("device").unwrap(), old);
    assert!(new.bind_key("alias"));
    assert!(new.bind_key("device"));
    assert!(!old.unbind_key());
    assert_eq!(container.get_by_key("alias"), None);
    assert_eq!(container.get(old.id()).unwrap(), old);

    drop(old_client);
    assert_eq!(next_reason(&mut reasons).await, CloseReason::RemoteClosed);
    assert!(!old.bind_key("device"));
    let active = container.get_by_key("device").unwrap();
    assert_eq!(active, new);
    active.send("push\r\n").await.unwrap();
    assert_eq!(new_client.line().await, "push");
    assert!(new.unbind_key());
    assert_eq!(container.get_by_key("device"), None);
    assert!(new.bind_key("device"));

    server.shutdown().await;
    assert_eq!(container.get_by_key("device"), None);
    assert_eq!(container.count(), 0);
}

#[derive(Clone, Copy)]
enum Action {
    Accept,
    Reject,
    Close,
    Panic,
}

#[derive(Default)]
struct Records {
    sessions: BTreeMap<u64, Session>,
    removed: Vec<u64>,
    during_insert: Vec<(usize, bool, usize)>,
    unbind_on_lookup: bool,
    panic_after_removal: bool,
    panic_after_visit: bool,
}

#[derive(Clone, Default)]
struct Store(Arc<Mutex<Records>>);

impl SessionStore<()> for Store {
    fn insert(&self, session: Session) -> bool {
        // A custom implementation can query the container without a framework lock.
        assert!(session.server().sessions().get(session.id()).is_none());
        assert!(!session.bind_key("too early"));
        let action = *session.connection_info().transport_key::<Action>().unwrap();
        if matches!(action, Action::Reject) {
            return false;
        }

        self.0
            .lock()
            .unwrap()
            .sessions
            .insert(session.id(), session.clone());
        // The backend has published its handle, but the server hasn't committed admission.
        let container = session.server().sessions();
        let visible = (
            container.count(),
            container.get(session.id()).is_some(),
            container.all().len(),
        );
        self.0.lock().unwrap().during_insert.push(visible);

        match action {
            Action::Close => session.close(CloseReason::LocalClosed),
            Action::Panic => panic!("after insert"),
            _ => {}
        }
        true
    }

    fn remove(&self, session: &Session) {
        let mut records = self.0.lock().unwrap();
        records.removed.push(session.id());
        records.sessions.remove(&session.id());
        if records.panic_after_removal {
            drop(records);
            panic!("after removal");
        }
    }

    fn get(&self, id: u64) -> Option<Session> {
        let records = self.0.lock().unwrap();
        let session = records.sessions.get(&id)?.clone();
        if records.unbind_on_lookup {
            session.unbind_key();
        }
        Some(session)
    }

    fn for_each(&self, f: &mut dyn FnMut(&Session)) {
        let records = self.0.lock().unwrap();
        records.sessions.values().for_each(f);
        if records.panic_after_visit {
            drop(records);
            panic!("after visiting");
        }
    }
}

#[tokio::test]
async fn visitors_propagate_panics_and_store_failures_do_not_return_partial_snapshots() {
    for custom in [false, true] {
        let (connected, mut sessions) = mpsc::unbounded_channel();
        let store = Store::default();
        let mut builder = Server::builder(LineFilter::default).on_connected(move |session| {
            connected.send(session).unwrap();
            std::future::ready(())
        });
        if custom {
            builder = builder.session_store(store.clone());
        }

        let server = builder.build().unwrap();
        server.start().unwrap();
        let (_peer, stream) = tokio::io::duplex(128);
        let connection = ConnectionInfo::default().with_transport_key(Action::Accept);
        server.serve_connection(stream, connection).unwrap();
        let session = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();
        let container = server.info().sessions();

        let found = container.find(|current| {
            // Check before get() so a lock regression fails instead of deadlocking the test.
            assert!(store.0.try_lock().is_ok(), "predicate held the store lock");
            container.get(current.id()).is_some()
        });
        assert_eq!(found, std::slice::from_ref(&session));

        let panic = catch_unwind(AssertUnwindSafe(|| {
            container.for_each(|_| panic!("visitor"));
        }))
        .unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"visitor"));
        let panic = catch_unwind(AssertUnwindSafe(|| {
            container.find(|_| panic!("predicate"));
        }))
        .unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"predicate"));
        assert_eq!(container.all(), [session]);

        if custom {
            store.0.lock().unwrap().panic_after_visit = true;
            assert!(container.all().is_empty());
            assert!(container.find(|_| true).is_empty());
        }

        server.shutdown().await;
        assert_eq!(container.count(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rejected_handshake_does_not_dispatch_buffered_application_data() {
    let store = Store::default();
    let (handled, mut messages) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .session_store(store.clone())
        .require_handshake()
        .on_package(move |session, package| {
            handled.send((package.text, session.status())).unwrap();
            session.complete_handshake();
            std::future::ready(Ok(()))
        })
        .build()
        .unwrap();
    server.start().unwrap();

    for action in [Action::Reject, Action::Close, Action::Panic] {
        let (mut peer, stream) = tokio::io::duplex(128);
        peer.write_all(b"login\r\napplication\r\n").await.unwrap();
        let connection = ConnectionInfo::default().with_transport_key(action);
        server.serve_connection(stream, connection).unwrap();

        let read = timeout(WAIT, peer.read(&mut [0; 16]))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read, 0);
        assert_eq!(
            messages.try_recv().unwrap(),
            ("login".to_owned(), SessionStatus::Connecting)
        );
        assert!(messages.try_recv().is_err());
    }

    server.shutdown().await;
    assert_eq!(store.0.lock().unwrap().removed.len(), 2);
    assert_eq!(store.0.lock().unwrap().during_insert, [(0, false, 0); 2]);
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alternate_store_participates_in_publication_queries_and_detach() {
    let store = Store::default();
    let (connected, mut sessions) = mpsc::unbounded_channel();
    let (builder, mut reasons) = track_close_reasons(
        Server::builder(LineFilter::default)
            .session_store(store.clone())
            .on_connected(move |session| {
                connected.send(session).unwrap();
                std::future::ready(())
            }),
    );
    let server = builder.build().unwrap();
    server.start().unwrap();
    let container = server.info().sessions();

    for action in [Action::Reject, Action::Close, Action::Panic] {
        let (mut peer, stream) = tokio::io::duplex(128);
        let connection = ConnectionInfo::default().with_transport_key(action);
        server.serve_connection(stream, connection).unwrap();
        let read = timeout(WAIT, peer.read(&mut [0; 16]))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read, 0);
    }

    assert!(sessions.try_recv().is_err());
    assert!(reasons.try_recv().is_err());
    assert_eq!(container.count(), 0);
    assert_eq!(store.0.lock().unwrap().removed.len(), 2);

    let (_peer, stream) = tokio::io::duplex(128);
    let connection = ConnectionInfo::default().with_transport_key(Action::Accept);
    server.serve_connection(stream, connection).unwrap();
    let session = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();
    assert_eq!(container.count(), 1);
    assert_eq!(container.all(), std::slice::from_ref(&session));
    assert_eq!(
        container.find(|s| s.id() == session.id()),
        std::slice::from_ref(&session)
    );
    assert!(session.bind_key("alice"));
    assert_eq!(container.get_by_key("alice").unwrap(), session);

    // The index cannot stay locked while a custom lookup runs. If the key changed
    // in the meantime, a caller must not receive a stale session.
    store.0.lock().unwrap().unbind_on_lookup = true;
    assert_eq!(container.get_by_key("alice"), None);
    assert!(!session.unbind_key());
    store.0.lock().unwrap().unbind_on_lookup = false;
    assert!(session.bind_key("alice"));

    // Even a faulty cleanup callback must not suppress close hooks or run twice.
    store.0.lock().unwrap().panic_after_removal = true;
    let detached = timeout(WAIT, session.detach().unwrap()).await.unwrap();
    assert!(detached.is_some());
    assert_eq!(next_reason(&mut reasons).await, CloseReason::Detached);
    server.shutdown().await;
    assert_eq!(store.0.lock().unwrap().removed.len(), 3);
    assert!(store.0.lock().unwrap().sessions.is_empty());
    assert!(container.get_by_key("alice").is_none());
    assert_eq!(container.count(), 0);
}
