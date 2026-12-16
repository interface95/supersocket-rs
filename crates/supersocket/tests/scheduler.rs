//! Scheduling applies across sessions while the server owns timeouts and shutdown.

mod common;

use std::{cell::Cell, sync::Arc, time::Duration};

use common::{Client, WAIT, start};
use supersocket::{
    PackageHandling, PackageHandlingScheduler, PackageTask, TerminatorFilter, prelude::*,
};
use tokio::{
    sync::{Semaphore, mpsc},
    time::timeout,
};

struct Keyed {
    lanes: [Semaphore; 2],
    queued: mpsc::UnboundedSender<(u64, String)>,
}

impl PackageHandlingScheduler<TextPackage> for Keyed {
    async fn schedule(&self, task: PackageTask<'_, TextPackage>) -> HandlerResult {
        let key = usize::from(task.package().text.starts_with('B'));
        self.queued
            .send((task.session().id(), task.package().text.clone()))?;
        let _permit = self.lanes[key].acquire().await?;
        task.run().await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shared_scheduler_serializes_a_key_while_other_keys_progress() {
    let (queued, mut waiting) = mpsc::unbounded_channel();
    let (entered, mut running) = mpsc::unbounded_channel();
    let release = Arc::new(Semaphore::new(0));
    let permit = release.clone();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .package_handling_scheduler(Keyed {
                lanes: [Semaphore::new(1), Semaphore::new(1)],
                queued,
            })
            .on_package(move |_, line| {
                let permit = permit.clone();
                let entered = entered.clone();
                async move {
                    entered.send(line.text.clone())?;
                    if line.text == "A1" {
                        permit.acquire().await?.forget();
                    }

                    Ok(())
                }
            }),
    );
    let mut first = Client::connect(address).await;
    let mut second = Client::connect(address).await;
    let mut other = Client::connect(address).await;

    first.send("A1\r\n").await;
    let (first_id, first_text) = timeout(WAIT, waiting.recv()).await.unwrap().unwrap();
    assert_eq!(first_text, "A1");
    assert_eq!(timeout(WAIT, running.recv()).await.unwrap().unwrap(), "A1");
    second.send("A2\r\n").await;
    let (second_id, second_text) = timeout(WAIT, waiting.recv()).await.unwrap().unwrap();
    assert_eq!(second_text, "A2");
    assert_ne!(first_id, second_id);

    other.send("B1\r\n").await;
    assert_eq!(timeout(WAIT, running.recv()).await.unwrap().unwrap(), "B1");
    release.add_permits(1);
    assert_eq!(timeout(WAIT, running.recv()).await.unwrap().unwrap(), "A2");
    timeout(WAIT, server.shutdown()).await.unwrap();
}

struct Policy;

impl PackageHandlingScheduler<TextPackage> for Policy {
    fn schedule(
        &self,
        task: PackageTask<'_, TextPackage>,
    ) -> impl Future<Output = HandlerResult> + Send {
        assert_ne!(task.package().text, "panic");

        async move {
            match task.package().text.as_str() {
                "hello" => panic!("handshake entered the scheduler"),
                "skip" => Ok(()),
                "reject" => Err("rejected".into()),
                "delay" => std::future::pending().await,
                "close" => {
                    task.session().close(CloseReason::LocalClosed);
                    task.run().await
                }
                _ => task.run().await,
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handshakes_bypass_the_policy_and_failures_reach_the_error_callback() {
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .require_handshake()
            .package_handling_scheduler(Policy)
            .configure(|options| options.package_handling_timeout = Duration::from_millis(100))
            .on_package(async |session, package| {
                if package.text == "hello" {
                    session.complete_handshake();
                }

                if package.text == "fail" {
                    return Err("failed".into());
                }

                session.send(format!("{}\r\n", package.text)).await?;
                Ok(())
            })
            .on_error(async |session, error| {
                let message = match error {
                    PackageError::Timeout(_) => "timeout".to_owned(),
                    PackageError::Handler(error) => error.to_string(),
                    PackageError::Panicked(_) => "panic caught".to_owned(),
                    _ => unreachable!(),
                };
                session.send(format!("{message}\r\n")).await.unwrap();
                ErrorAction::Continue
            }),
    );
    let mut client = Client::connect(address).await;

    client
        .send("hello\r\nskip\r\nreject\r\ndelay\r\npanic\r\nfail\r\nok\r\nclose\r\n")
        .await;

    for expected in [
        "hello",
        "rejected",
        "timeout",
        "panic caught",
        "failed",
        "ok",
    ] {
        assert_eq!(client.line().await, expected);
    }

    client.expect_closed().await;
    server.shutdown().await;
}

struct Queue(mpsc::UnboundedSender<String>);

impl PackageHandlingScheduler<TextPackage> for Queue {
    async fn schedule(&self, task: PackageTask<'_, TextPackage>) -> HandlerResult {
        if task.package().text == "wait" {
            self.0.send("waiting".to_owned())?;
            return std::future::pending().await;
        }

        if task.package().text == "cancel" {
            // The scheduler may abandon its handler and then enter asynchronous cleanup.
            tokio::select! {
                biased;
                result = task.run() => result?,
                () = std::future::ready(()) => {}
            }
        } else {
            task.run().await?;
        }

        self.0.send("post".to_owned())?;
        std::future::pending().await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_cancels_waiting_tasks_and_drains_running_handlers() {
    let (events, mut observed) = mpsc::unbounded_channel();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .package_handling_scheduler(Queue(events.clone()))
            .configure(|options| {
                options.package_handling = PackageHandling::Concurrent { max_in_flight: 2 };
            })
            .on_package(move |session, package| {
                let events = events.clone();
                async move {
                    events.send(package.text)?;
                    session.closed().await;
                    tokio::task::yield_now().await;
                    events.send("finished".to_owned())?;
                    Ok(())
                }
            }),
    );
    let mut client = Client::connect(address).await;

    client.send("run\r\nwait\r\nextra\r\n").await;
    let mut started = [
        timeout(WAIT, observed.recv()).await.unwrap().unwrap(),
        timeout(WAIT, observed.recv()).await.unwrap().unwrap(),
    ];
    started.sort();
    assert_eq!(started, ["run", "waiting"]);

    timeout(WAIT, server.shutdown()).await.unwrap();
    assert_eq!(observed.try_recv().unwrap(), "finished");
    assert_eq!(observed.try_recv().unwrap(), "post");
    assert!(observed.try_recv().is_err());
}

#[tokio::test]
async fn shutdown_drops_blocked_post_processing_after_a_finished_or_cancelled_handler() {
    let (events, mut observed) = mpsc::unbounded_channel();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .package_handling_scheduler(Queue(events))
            .on_package(async |_, package| {
                if package.text == "cancel" {
                    return std::future::pending().await;
                }

                Ok(())
            }),
    );
    let mut client = Client::connect(address).await;
    let mut other = Client::connect(address).await;

    client.send("run\r\n").await;
    other.send("cancel\r\n").await;
    for _ in 0..2 {
        assert_eq!(
            timeout(WAIT, observed.recv()).await.unwrap().unwrap(),
            "post"
        );
    }

    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test]
async fn package_needs_neither_clone_nor_sync() {
    struct Limits(Semaphore);
    impl SessionState for Limits {}

    struct Pass;

    impl PackageHandlingScheduler<Cell<Vec<u8>>, Limits> for Pass {
        async fn schedule(&self, task: PackageTask<'_, Cell<Vec<u8>>, Limits>) -> HandlerResult {
            let _permit = task.session().0.acquire().await?;
            task.run().await
        }
    }

    let (server, address) = start(
        Server::builder(|| {
            TerminatorFilter::new(&b"\r\n"[..], |data| Ok(Cell::new(data.to_vec())))
        })
        .session_with(|_| Limits(Semaphore::new(1)))
        .package_handling_scheduler(Pass)
        .on_package(async |session, package| {
            session.send(package.into_inner()).await?;
            Ok(())
        }),
    );
    let mut client = Client::connect(address).await;

    client.send("test\r\n").await;

    assert_eq!(client.bytes(4).await, b"test");
    server.shutdown().await;
}

#[tokio::test]
async fn stopping_dispatch_during_admission_skips_the_handler() {
    struct Stop;

    impl PackageHandlingScheduler<TextPackage> for Stop {
        async fn schedule(&self, task: PackageTask<'_, TextPackage>) -> HandlerResult {
            task.session().stop_dispatching();
            task.run().await
        }
    }

    let (ran, mut called) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .package_handling_scheduler(Stop)
        .on_package(move |_, _| {
            ran.send(()).unwrap();
            std::future::ready(Ok(()))
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut peer, stream) = tokio::io::duplex(128);
    server
        .serve_connection(stream, supersocket::ConnectionInfo::default())
        .unwrap();

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    peer.write_all(b"tail\r\n").await.unwrap();
    peer.shutdown().await.unwrap();
    let mut reply = Vec::new();
    timeout(WAIT, peer.read_to_end(&mut reply))
        .await
        .unwrap()
        .unwrap();
    server.shutdown().await;
    assert!(called.try_recv().is_err());
}
