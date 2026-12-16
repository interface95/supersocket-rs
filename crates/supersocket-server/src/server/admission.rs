//! Connection slots and session IDs survive a change of hosted server.

use std::sync::atomic::Ordering;
#[cfg(feature = "config")]
use std::sync::{Arc, Mutex, atomic::AtomicU64};

use tokio::sync::OwnedSemaphorePermit;
#[cfg(feature = "config")]
use tokio::sync::{Notify, watch};

#[cfg(feature = "config")]
use super::{ConnectionLimit, ServerOptions};
use super::{ServerInner, SessionState, run_hooks};

#[cfg(feature = "config")]
tokio::task_local! {
    static SHUTTING_DOWN: Arc<Admission>;
}

/// Held from admission through handshake, session and close callbacks.
pub(crate) enum Permit {
    Standalone {
        _permit: OwnedSemaphorePermit,
    },
    #[cfg(feature = "config")]
    Hosted(Arc<Admission>),
}

impl Permit {
    pub(super) fn standalone(permit: OwnedSemaphorePermit) -> Self {
        Self::Standalone { _permit: permit }
    }
}

// Every generation of one service shares the same committed options, including connections
// still draining, handshakes in progress and streams waiting for a slot.
#[cfg(feature = "config")]
pub(crate) struct Admission {
    pub(super) options: watch::Sender<Arc<ServerOptions>>,
    used: Mutex<usize>,
    released: Notify,
    last_id: AtomicU64,
}

// The watch sender's Debug output includes its current value, including environment overrides.
#[cfg(feature = "config")]
impl std::fmt::Debug for Admission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Admission")
            .field("used", &self.used)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "config")]
impl Admission {
    pub(crate) fn new(options: &ServerOptions) -> Self {
        Self {
            options: watch::Sender::new(Arc::new(options.clone())),
            used: Mutex::new(0),
            released: Notify::new(),
            last_id: AtomicU64::new(0),
        }
    }

    pub(crate) fn publish(&self, options: &ServerOptions) {
        self.options.send_replace(Arc::new(options.clone()));
        self.released.notify_waiters();
    }

    pub(crate) fn shutting_down() -> Option<Arc<Self>> {
        SHUTTING_DOWN.try_with(Arc::clone).ok()
    }

    pub(super) fn try_acquire(self: &Arc<Self>) -> Option<Permit> {
        let mut used = self.used.lock().unwrap();
        let options = self.options.borrow();
        if options.max_connections.is_some_and(|max| *used >= max) {
            return None;
        }

        *used += 1;
        Some(Permit::Hosted(self.clone()))
    }

    pub(super) async fn acquire(self: &Arc<Self>) -> Permit {
        loop {
            // Register before checking the count so a release between check and wait is seen.
            let released = self.released.notified();
            if let Some(permit) = self.try_acquire() {
                return permit;
            }

            released.await;
        }
    }
}

#[cfg(feature = "config")]
impl Drop for Permit {
    fn drop(&mut self) {
        if let Self::Hosted(admission) = self {
            *admission.used.lock().unwrap() -= 1;
            admission.released.notify_waiters();
        }
    }
}

impl<P, S> ServerInner<P, S> {
    pub(crate) fn next_session_id(&self) -> u64 {
        #[cfg(feature = "config")]
        if let ConnectionLimit::Hosted(admission) = &self.connection_limit {
            return admission
                .last_id
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(1);
        }

        self.next_session_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(super) async fn run_shutdown_hooks(&self)
    where
        S: SessionState,
    {
        let hooks = run_hooks(self.on_shutdown.iter().rev(), &self.info);

        // A replaced server finishes on its own task, long after the update lock was
        // released. Mark the actual hook task so it cannot remove its own replacement.
        #[cfg(feature = "config")]
        if let ConnectionLimit::Hosted(admission) = &self.connection_limit {
            return SHUTTING_DOWN.scope(admission.clone(), hooks).await;
        }

        hooks.await;
    }
}
