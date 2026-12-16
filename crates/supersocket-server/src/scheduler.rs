use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::atomic::{AtomicBool, Ordering},
    task::Poll,
};

use crate::{BoxFuture, HandlerResult, Session, SessionState, server::DynPackageHandler};

/// Schedules application packages across the sessions of a server.
///
/// Install one with [`ServerBuilder::package_handling_scheduler`](crate::ServerBuilder::package_handling_scheduler).
/// Handshake packages bypass the scheduler. [`PackageHandling`](crate::PackageHandling) still
/// controls how many packages of a single session may be scheduled at once. With concurrent
/// handling, tasks can reach the scheduler in any order.
///
/// Scheduling and running the handler share one package handling timeout. Closing a session
/// cancels pending admission and post-processing. An already running handler can finish within
/// the remaining timeout. Use guards for resources that should be released on cancellation.
///
/// ```
/// use supersocket_proto::{LineFilter, TextPackage};
/// use supersocket_server::{HandlerResult, PackageHandlingScheduler, PackageTask, Server};
/// use tokio::sync::Semaphore;
///
/// // All sessions share the same allowance of four active handlers.
/// struct SharedLimit(Semaphore);
///
/// impl PackageHandlingScheduler<TextPackage> for SharedLimit {
///     async fn schedule(&self, task: PackageTask<'_, TextPackage>) -> HandlerResult {
///         let _permit = self.0.acquire().await?;
///         task.run().await
///     }
/// }
///
/// let builder = Server::builder(LineFilter::default)
///     .package_handling_scheduler(SharedLimit(Semaphore::new(4)))
///     .on_package(async |session, line| {
///         session.send(line.text).await?;
///         Ok(())
///     });
/// ```
pub trait PackageHandlingScheduler<P, S = ()>: Send + Sync + 'static {
    /// Await [`PackageTask::run`] to execute the configured handler, or drop the task to skip it.
    /// Errors and panics use the same error callback as handler failures.
    fn schedule(&self, task: PackageTask<'_, P, S>) -> impl Future<Output = HandlerResult> + Send;
}

/// One application package awaiting admission to its handler.
///
/// The task borrows the server's handler and session. It can be run once and stays within the
/// server's timeout, panic and shutdown handling.
pub struct PackageTask<'a, P, S = ()> {
    session: &'a Session<S>,
    package: P,
    handler: &'a dyn DynPackageHandler<P, S>,
    running: &'a AtomicBool,
}

impl<'a, P, S> PackageTask<'a, P, S> {
    /// Session that received this package. A permit borrowed from its state can be held over
    /// [`run`](Self::run).
    pub fn session(&self) -> &'a Session<S> {
        self.session
    }

    /// Inspect the package before deciding when to run its handler.
    pub fn package(&self) -> &P {
        &self.package
    }

    /// Run the configured handler unless the session is closing or has stopped dispatching.
    pub async fn run(self) -> HandlerResult {
        if self.session.is_closed() || self.session.dispatch_stopped() {
            return Ok(());
        }

        self.running.store(true, Ordering::Relaxed);
        let _active = RunningHandler(self.running);
        self.handler.handle(self.session, self.package).await
    }
}

// A scheduler may cancel a handler itself and then wait on other work.
struct RunningHandler<'a>(&'a AtomicBool);

impl Drop for RunningHandler<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

pub(crate) trait DynPackageHandlingScheduler<P, S>: Send + Sync {
    fn schedule<'a>(&'a self, task: PackageTask<'a, P, S>) -> BoxFuture<'a, HandlerResult>;
}

impl<P: Send + 'static, S: SessionState, T: PackageHandlingScheduler<P, S>>
    DynPackageHandlingScheduler<P, S> for T
{
    fn schedule<'a>(&'a self, task: PackageTask<'a, P, S>) -> BoxFuture<'a, HandlerResult> {
        Box::pin(PackageHandlingScheduler::schedule(self, task))
    }
}

pub(crate) async fn dispatch<P: Send + 'static, S: SessionState>(
    scheduler: &dyn DynPackageHandlingScheduler<P, S>,
    session: &Session<S>,
    package: P,
    handler: &dyn DynPackageHandler<P, S>,
) -> HandlerResult {
    // The server polls the scheduler and its borrowed task together. No data is synchronized
    // through this flag. It just identifies when a handler needs to drain.
    let running = AtomicBool::new(false);
    let task = PackageTask {
        session,
        package,
        handler,
        running: &running,
    };
    let mut scheduled = pin!(async { scheduler.schedule(task).await });
    let mut closed = pin!(session.closed());
    poll_fn(|cx| {
        if !running.load(Ordering::Relaxed) && session.is_closed() {
            return Poll::Ready(Ok(()));
        }

        // One poll can finish the handler and immediately block on scheduler post-processing.
        match scheduled.as_mut().poll(cx) {
            Poll::Pending if !running.load(Ordering::Relaxed) => {
                closed.as_mut().poll(cx).map(|()| Ok(()))
            }
            result => result,
        }
    })
    .await
}
