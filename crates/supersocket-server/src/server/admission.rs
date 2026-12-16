//! Connection slots and session IDs survive a change of hosted server.

use std::sync::atomic::Ordering;
#[cfg(feature = "config")]
use std::sync::{Arc, Mutex, atomic::AtomicU64};

#[cfg(feature = "config")]
use tokio::sync::Notify;
use tokio::sync::OwnedSemaphorePermit;

#[cfg(feature = "config")]
use super::ConnectionLimit;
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

// Even an unlimited server must count its connections: the next configuration can set a
// limit below the number already in use. A limit change and admission must be atomic.
#[cfg(feature = "config")]
#[derive(Debug, Default)]
struct Slots {
    used: usize,
    max: Option<usize>,
}

#[cfg(feature = "config")]
#[derive(Debug, Default)]
pub(crate) struct Admission {
    slots: Mutex<Slots>,
    released: Notify,
    last_id: AtomicU64,
}

#[cfg(feature = "config")]
impl Admission {
    pub(crate) fn new(max: Option<usize>) -> Self {
        Self {
            slots: Mutex::new(Slots { used: 0, max }),
            ..Self::default()
        }
    }

    pub(crate) fn set_max(&self, max: Option<usize>) {
        self.slots.lock().unwrap().max = max;
        self.released.notify_waiters();
    }

    pub(crate) fn shutting_down() -> Option<Arc<Self>> {
        SHUTTING_DOWN.try_with(Arc::clone).ok()
    }

    pub(super) fn try_acquire(self: &Arc<Self>) -> Option<Permit> {
        let mut slots = self.slots.lock().unwrap();
        if slots.max.is_some_and(|max| slots.used >= max) {
            return None;
        }

        slots.used += 1;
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
            admission.slots.lock().unwrap().used -= 1;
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
