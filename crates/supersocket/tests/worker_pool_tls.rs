//! Integration tests for TLS listeners running on a dedicated [`WorkerPool`].

mod common;

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use common::{Client, WAIT, tls::TestCertificate};
use supersocket::{WorkerPool, prelude::*};
use tokio::{io::AsyncReadExt, net::TcpStream, sync::mpsc, time::timeout};

const WORKER_PREFIX: &str = "supersocket-worker-";

fn current_thread_name() -> String {
    std::thread::current()
        .name()
        .unwrap_or("<unnamed>")
        .to_owned()
}

fn is_worker_thread(name: &str) -> bool {
    name.starts_with(WORKER_PREFIX)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_listener_sessions_run_on_workers() {
    let certificate = TestCertificate::new("worker-pool-echo");
    let pool = WorkerPool::new(3).unwrap();
    let listener = certificate.listener();
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .on_package(async |session, package| {
            assert!(session.tls_info().is_some());
            session
                .send(format!(
                    "{} secure={} {}\r\n",
                    package.text,
                    session.is_secure(),
                    current_thread_name()
                ))
                .await?;
            Ok(())
        })
        .configure(move |options| options.listeners.push(listener))
        .build()
        .unwrap();
    let address = server.start().unwrap()[0].tcp().unwrap();

    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut clients = Vec::with_capacity(6);
    for index in 0..6 {
        let (reader, writer) = tokio::io::split(certificate.connect(address).await);
        let mut client = Client::new(reader, writer);
        client.send(format!("tls-{index}\r\n")).await;
        let reply = client.line().await;
        let (prefix, worker) = reply.rsplit_once(' ').unwrap();
        assert_eq!(prefix, format!("tls-{index} secure=true"));
        assert!(
            is_worker_thread(worker),
            "expected TLS session {index} on a worker thread, got {worker:?}"
        );
        *counts.entry(worker.to_owned()).or_default() += 1;
        clients.push(client);
    }

    assert_eq!(counts.len(), 3, "expected all 3 workers used: {counts:?}");
    for worker_index in 0..3 {
        let name = format!("{WORKER_PREFIX}{worker_index}");
        assert_eq!(
            counts.get(&name).copied(),
            Some(2),
            "worker {name} should receive 2 TLS sessions: {counts:?}"
        );
    }

    drop(clients);
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_handshake_timeout_closes_silent_connection_on_worker() {
    let certificate = TestCertificate::new("worker-pool-timeout");
    let pool = WorkerPool::new(2).unwrap();
    let listener = certificate.listener();
    let limit = Duration::from_millis(200);
    let (connected_tx, mut connected_rx) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .configure(move |options| {
            options.handshake_timeout = limit;
            options.listeners.push(listener);
        })
        .on_connected(move |session| {
            let connected_tx = connected_tx.clone();
            async move {
                let _ = connected_tx.send(session.id());
            }
        })
        .on_package(async |session, package| {
            session
                .send(format!(
                    "{} secure={} {}\r\n",
                    package.text,
                    session.is_secure(),
                    current_thread_name()
                ))
                .await?;
            Ok(())
        })
        .build()
        .unwrap();
    let address = server.start().unwrap()[0].tcp().unwrap();

    // First verify a valid TLS session runs on a worker thread.
    let (reader, writer) = tokio::io::split(certificate.connect(address).await);
    let mut valid = Client::new(reader, writer);
    valid.send(b"hello\r\n").await;
    let reply = valid.line().await;
    let (prefix, worker) = reply.rsplit_once(' ').unwrap();
    let _connected_id = timeout(WAIT, connected_rx.recv()).await.unwrap().unwrap();

    assert_eq!(prefix, "hello secure=true");
    assert!(
        is_worker_thread(worker),
        "expected TLS session on a worker thread, got {worker:?}"
    );

    // Connected, but never starts the TLS handshake. Start timing before connect().
    let started = Instant::now();
    let mut silent = TcpStream::connect(address).await.unwrap();
    let mut rest = Vec::new();
    let _ = timeout(WAIT, silent.read_to_end(&mut rest))
        .await
        .expect("silent TLS connection stayed open past handshake_timeout");
    let elapsed = started.elapsed();

    assert!(elapsed >= limit, "closed too early: {elapsed:?}");
    assert!(
        connected_rx.try_recv().is_err(),
        "timed-out TLS handshake must not trigger on_connected"
    );

    drop(valid);
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}
