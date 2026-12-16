use std::{
    collections::HashMap,
    fmt,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
};

use supersocket_connection::catch_panic_sync;

use super::{CloseReason, Session, SessionStatus};

/// Storage for one server's live sessions. Install with
/// [`ServerBuilder::session_store`](crate::ServerBuilder::session_store).
///
/// Calls are synchronous and may run concurrently. Keep them short, avoid blocking I/O, and
/// give each server its own store since session IDs are only unique within a server.
/// The framework tracks connected sessions and application keys independently of the store.
/// A session being inserted is hidden from container lookups and broadcasts until accepted.
///
/// ```
/// use std::{collections::BTreeMap, sync::RwLock};
/// use supersocket_server::{Session, SessionStore};
///
/// #[derive(Default)]
/// struct Ordered(RwLock<BTreeMap<u64, Session>>);
///
/// impl SessionStore for Ordered {
///     fn insert(&self, session: Session) -> bool {
///         self.0.write().unwrap().insert(session.id(), session);
///         true
///     }
///
///     fn remove(&self, session: &Session) {
///         self.0.write().unwrap().remove(&session.id());
///     }
///
///     fn get(&self, id: u64) -> Option<Session> {
///         self.0.read().unwrap().get(&id).cloned()
///     }
///
///     fn for_each(&self, f: &mut dyn FnMut(&Session)) {
///         self.0.read().unwrap().values().for_each(f);
///     }
/// }
/// ```
pub trait SessionStore<S = ()>: Send + Sync {
    /// Publishes a session after middleware and any handshake. It becomes connected when
    /// this returns `true`. Return `false` without retaining it to reject the connection.
    fn insert(&self, session: Session<S>) -> bool;

    /// Releases a previously inserted session, including rollback if it closed during
    /// insertion. Release the handle even if other cleanup fails, since it holds the server.
    fn remove(&self, session: &Session<S>);

    /// Looks up a session by its server-assigned ID.
    fn get(&self, id: u64) -> Option<Session<S>>;

    /// Visits each stored session once. The visitor must not call back into the store.
    fn for_each(&self, f: &mut dyn FnMut(&Session<S>));
}

enum Store<S> {
    Local(RwLock<HashMap<u64, Session<S>>>),
    Custom {
        store: Box<dyn SessionStore<S>>,
        published: AtomicUsize,
    },
}

/// Both directions change under one lock. An old connection must not release a newer binding.
#[derive(Default)]
struct Keys {
    by_key: HashMap<Arc<str>, u64>,
    by_id: HashMap<u64, Arc<str>>,
}

impl Keys {
    fn remove(&mut self, id: u64) -> bool {
        let Some(key) = self.by_id.remove(&id) else {
            return false;
        };

        self.by_key.remove(&key);
        true
    }
}

impl<S> Session<S> {
    /// Binds an application key after authentication. Each session has at most one key,
    /// and a new binding takes it over without closing the previous owner. The key is
    /// case-sensitive. Returns `false` for an empty key or a session that is not connected.
    ///
    /// Use [`SessionContainer::get_by_key`] to look up the current owner. The binding is
    /// released when the session closes or detaches.
    pub fn bind_key(&self, key: impl Into<Arc<str>>) -> bool {
        let key = key.into();
        if key.is_empty() {
            return false;
        }

        let keys = self.server().sessions().keys.get_or_init(Mutex::default);
        let mut keys = keys.lock().unwrap();
        if self.status() != SessionStatus::Connected {
            return false;
        }

        keys.remove(self.id());
        if let Some(previous) = keys.by_key.insert(key.clone(), self.id()) {
            keys.by_id.remove(&previous);
        }

        keys.by_id.insert(self.id(), key);
        true
    }

    /// Releases this session's application key. Returns whether it still owned a key.
    pub fn unbind_key(&self) -> bool {
        self.server()
            .sessions()
            .keys
            .get()
            .is_some_and(|keys| keys.lock().unwrap().remove(self.id()))
    }
}

/// The sessions of a server, available through [`ServerInfo::sessions`](crate::ServerInfo::sessions).
///
/// If a custom store panics, lookups report no match and snapshots are empty. Panics in
/// predicates and visitors propagate to their caller after releasing the store's locks.
pub struct SessionContainer<S> {
    store: Store<S>,
    keys: OnceLock<Mutex<Keys>>,
}

impl<S> Default for SessionContainer<S> {
    fn default() -> Self {
        Self {
            store: Store::Local(RwLock::default()),
            keys: OnceLock::new(),
        }
    }
}

impl<S> SessionContainer<S> {
    /// Creates a container backed by a custom store.
    pub fn with_store(store: impl SessionStore<S> + 'static) -> Self {
        Self {
            store: Store::Custom {
                store: Box::new(store),
                published: AtomicUsize::new(0),
            },
            keys: OnceLock::new(),
        }
    }

    /// The session with the given id.
    pub fn get(&self, id: u64) -> Option<Session<S>> {
        match &self.store {
            Store::Local(sessions) => sessions.read().unwrap().get(&id).cloned(),
            Store::Custom { store, .. } => store_call(|| store.get(id))
                .filter(|session| session.inner.connected.load(Ordering::Acquire)),
        }
    }

    /// Looks up the connected owner of an application key set with [`Session::bind_key`].
    pub fn get_by_key(&self, key: &str) -> Option<Session<S>> {
        let keys = self.keys.get()?;
        let id = *keys.lock().unwrap().by_key.get(key)?;

        // A custom store can call back into the server. Recheck ownership after the lookup.
        let session = self.get(id)?;
        if session.is_closed() || keys.lock().unwrap().by_key.get(key) != Some(&id) {
            return None;
        }

        Some(session)
    }

    /// Number of connected sessions.
    pub fn count(&self) -> usize {
        match &self.store {
            Store::Local(sessions) => sessions.read().unwrap().len(),
            Store::Custom { published, .. } => published.load(Ordering::Acquire),
        }
    }

    /// A snapshot of the sessions matching `criteria`. The predicate runs after releasing the
    /// store's locks and can look up other sessions in this container.
    pub fn find(&self, criteria: impl Fn(&Session<S>) -> bool) -> Vec<Session<S>> {
        let mut sessions = self.all();
        sessions.retain(criteria);
        sessions
    }

    /// For internal scans such as idle cleanup. Never call user code in the predicate.
    pub(crate) fn find_locked(&self, criteria: impl Fn(&Session<S>) -> bool) -> Vec<Session<S>> {
        let mut matches = Vec::new();
        let complete = self.visit(|session| {
            if criteria(session) {
                matches.push(session.clone());
            }
        });
        if !complete {
            return Vec::new();
        }

        matches
    }

    /// A snapshot of all sessions.
    #[inline]
    pub fn all(&self) -> Vec<Session<S>> {
        match &self.store {
            Store::Local(sessions) => sessions.read().unwrap().values().cloned().collect(),
            Store::Custom { .. } => self.find_locked(|_| true),
        }
    }

    /// Runs `f` on every session without taking a snapshot. `f` runs while the container is
    /// locked, so it must be quick, must not wait, and must not call back into the container
    /// (such as [`get`](Self::get), [`find`](Self::find) or [`all`](Self::all)), which would
    /// deadlock. Sending through a session is fine: for broadcasts, pair it with
    /// [`Session::try_send`], which skips sessions whose send buffer is full. For anything that
    /// needs to look sessions up, take a snapshot with [`all`](Self::all) or [`find`](Self::find)
    /// first.
    pub fn for_each(&self, f: impl FnMut(&Session<S>)) {
        self.visit(f);
    }

    fn visit(&self, mut f: impl FnMut(&Session<S>)) -> bool {
        let store = match &self.store {
            Store::Local(sessions) => {
                sessions.read().unwrap().values().for_each(f);
                return true;
            }
            Store::Custom { store, .. } => store,
        };

        // A visitor panic belongs to the caller. Do not unwind through a custom store's
        // locks or mistake it for a failed store operation.
        let mut visitor_panic = None;
        let complete = store_call(|| {
            store.for_each(&mut |session| {
                if visitor_panic.is_some() || !session.inner.connected.load(Ordering::Acquire) {
                    return;
                }

                visitor_panic = catch_unwind(AssertUnwindSafe(|| f(session))).err();
            });
            true
        });
        if let Some(payload) = visitor_panic {
            resume_unwind(payload);
        }

        complete
    }

    pub(crate) fn try_add(&self, session: &Session<S>) -> bool {
        let (store, published) = match &self.store {
            Store::Local(sessions) => {
                // A broadcast may have held the read lock while the session was cancelled.
                let mut sessions = sessions.write().unwrap();
                if session.is_closed() {
                    return false;
                }

                session.mark_connected();
                sessions.insert(session.id(), session.clone());
                return true;
            }
            Store::Custom { store, published } => (store, published),
        };

        if session.is_closed() {
            return false;
        }

        match catch_panic_sync(|| store.insert(session.clone())) {
            Ok(true) if session.is_closed() => {
                store_call(|| store.remove(session));
                false
            }
            Ok(true) => {
                // Commit before any connected callbacks. Readers that observe the new count
                // also observe the session's connected flag.
                session.mark_connected();
                published.fetch_add(1, Ordering::Release);
                true
            }
            Ok(false) => {
                session.close(CloseReason::Rejected);
                false
            }
            Err(_) => {
                tracing::error!("session store panicked during insertion");
                session.close(CloseReason::InternalError);
                if store_call(|| store.get(session.id())).as_ref() == Some(session) {
                    store_call(|| store.remove(session));
                }
                false
            }
        }
    }

    pub(crate) fn remove(&self, session: &Session<S>) {
        // Both the normal close path and the drop guard call this.
        if !session.inner.connected.swap(false, Ordering::AcqRel) {
            return;
        }

        match &self.store {
            Store::Local(sessions) => {
                sessions.write().unwrap().remove(&session.id());
            }
            Store::Custom { store, published } => {
                published.fetch_sub(1, Ordering::Release);
                store_call(|| store.remove(session));
            }
        }
        session.unbind_key();
    }
}

fn store_call<T: Default>(call: impl FnOnce() -> T) -> T {
    catch_panic_sync(call).unwrap_or_else(|_| {
        tracing::error!("session store panicked");
        T::default()
    })
}

impl<S> fmt::Debug for SessionContainer<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionContainer")
            .field("count", &self.count())
            .finish()
    }
}
