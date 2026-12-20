use std::{
    any::{Any, TypeId},
    collections::HashMap,
    fmt::{self, Debug},
    future::Future,
    hash::Hash,
    marker::PhantomData,
    sync::Arc,
};

use supersocket_connection::catch_panic;
use supersocket_proto::{CommandPackage, ProtocolError};

use crate::{
    BoxFuture, HandlerResult,
    server::{DynPackageHandler, ServerBuilder},
    session::{Session, SessionState},
};

/// A package that names the command that should handle it.
pub trait KeyedPackage: Send + 'static {
    /// The type of the key.
    type Key: Eq + Hash + Clone + Debug + Send + Sync + 'static;

    /// The key of this package.
    fn key(&self) -> &Self::Key;
}

impl KeyedPackage for CommandPackage {
    type Key = String;

    #[inline]
    fn key(&self) -> &String {
        &self.key
    }
}

/// Handles the packages whose key equals [`key`](Self::key).
///
/// ```
/// use supersocket_proto::CommandPackage;
/// use supersocket_server::{AsyncCommand, HandlerResult, Session};
///
/// struct Add;
///
/// impl AsyncCommand<CommandPackage> for Add {
///     fn key(&self) -> String {
///         "ADD".into()
///     }
///
///     async fn execute(&self, session: &Session, package: CommandPackage) -> HandlerResult {
///         let mut sum = 0i64;
///         for arg in package.args() {
///             sum += arg.parse::<i64>()?;
///         }
///         session.send(format!("{sum}\r\n")).await?;
///         Ok(())
///     }
/// }
/// ```
pub trait AsyncCommand<P: KeyedPackage, S = ()>: Send + Sync + 'static {
    /// The key of the packages this command handles.
    fn key(&self) -> P::Key;

    /// Handles one package.
    fn execute(
        &self,
        session: &Session<S>,
        package: P,
    ) -> impl Future<Output = HandlerResult> + Send;

    #[doc(hidden)]
    fn __command_identity(&self) -> (&(dyn Any + Send + Sync), TypeId, &'static str)
    where
        Self: Sized,
    {
        (self, TypeId::of::<Self>(), std::any::type_name::<Self>())
    }
}

/// Runs code before and after commands, for logging, authorization or metrics.
///
/// Register it for every command with [`Commands::filter`] or for one command with
/// [`AsyncCommandExt::with_filter`].
pub trait CommandFilter<P: KeyedPackage, S = ()>: Send + Sync + 'static {
    /// Called before the command runs. Returning `false` skips the command and the filters
    /// after this one.
    fn on_executing(
        &self,
        _session: &Session<S>,
        _package: &P,
    ) -> impl Future<Output = bool> + Send {
        async { true }
    }

    /// Called after the command ran, with its result.
    fn on_executed(
        &self,
        _session: &Session<S>,
        _key: &P::Key,
        _result: &HandlerResult,
    ) -> impl Future<Output = ()> + Send {
        async {}
    }
}

/// Per-invocation command metadata passed to contextual command filters, like SuperSocket's
/// `CommandExecutingContext`.
///
/// Exposes the session and the underlying registered command's key, type and instance even when
/// wrapped in per-command filters.
pub struct CommandContext<'a, P: KeyedPackage, S = ()> {
    session: &'a Session<S>,
    key: &'a P::Key,
    command: &'a (dyn Any + Send + Sync),
    command_type_id: TypeId,
    command_name: &'static str,
}

impl<P: KeyedPackage, S> Clone for CommandContext<'_, P, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<P: KeyedPackage, S> Copy for CommandContext<'_, P, S> {}

impl<P: KeyedPackage, S> fmt::Debug for CommandContext<'_, P, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandContext")
            .field("session", &self.session.id())
            .field("key", &self.key)
            .field("command_name", &self.command_name)
            .finish()
    }
}

impl<'a, P: KeyedPackage, S> CommandContext<'a, P, S> {
    fn from_command<C: AsyncCommand<P, S>>(
        session: &'a Session<S>,
        key: &'a P::Key,
        command: &'a C,
    ) -> Self {
        let (raw, command_type_id, command_name) = command.__command_identity();
        Self {
            session,
            key,
            command: raw,
            command_type_id,
            command_name,
        }
    }

    fn from_dyn(
        session: &'a Session<S>,
        key: &'a P::Key,
        command: &'a dyn DynCommand<P, S>,
    ) -> Self {
        let (raw, command_type_id, command_name) = command.command_identity();
        Self {
            session,
            key,
            command: raw,
            command_type_id,
            command_name,
        }
    }

    /// The session executing the command.
    pub fn session(&self) -> &'a Session<S> {
        self.session
    }

    /// The key under which the matched command was registered.
    pub fn key(&self) -> &'a P::Key {
        self.key
    }

    /// The concrete Rust type name of the registered command, unwrapped past per-command filters.
    pub fn command_name(&self) -> &'static str {
        self.command_name
    }

    /// The [`TypeId`] of the registered command, unwrapped past per-command filters.
    pub fn command_type_id(&self) -> TypeId {
        self.command_type_id
    }

    /// Downcasts the registered command to its concrete type `C`, unwrapped past per-command
    /// filters.
    pub fn command<C: Any>(&self) -> Option<&'a C> {
        self.command.downcast_ref()
    }
}

/// Opt-in command filter that pairs per-invocation state projected from `&P` before execution with
/// the post-execution result, without requiring `P: Clone`.
///
/// Register globally with [`Commands::filter_with_context`] or around a single command with
/// [`AsyncCommandExt::with_context_filter`].
pub trait CommandContextFilter<P: KeyedPackage, S = ()>: Send + Sync + 'static {
    /// Per-invocation state paired between pre- and post-execution hooks, such as a request
    /// identifier projected from `&P` or a start timestamp.
    type State: Send + 'static;

    /// Projects per-invocation state from `package` before the command takes ownership of it.
    fn project(&self, context: CommandContext<'_, P, S>, package: &P) -> Self::State;

    /// Called before the command runs, with mutable access to the projected `state`. Returning
    /// `false` skips the command and the filters after this one.
    fn on_executing(
        &self,
        _context: CommandContext<'_, P, S>,
        _package: &P,
        _state: &mut Self::State,
    ) -> impl Future<Output = bool> + Send {
        async { true }
    }

    /// Called after the command ran, with the paired `state` and the command's `result`.
    fn on_executed(
        &self,
        _context: CommandContext<'_, P, S>,
        _state: Self::State,
        _result: &HandlerResult,
    ) -> impl Future<Output = ()> + Send {
        async {}
    }
}

/// A closure-backed contextual command filter created by [`Commands::filter_with`] or
/// [`AsyncCommandExt::with_projected_filter`].
pub struct FnContextFilter<Pj, Post, T> {
    project: Pj,
    on_executed: Post,
    _state: PhantomData<fn() -> T>,
}

impl<P, S, T, Pj, Post> CommandContextFilter<P, S> for FnContextFilter<Pj, Post, T>
where
    P: KeyedPackage,
    S: SessionState,
    T: Send + 'static,
    Pj: Fn(CommandContext<'_, P, S>, &P) -> Option<T> + Send + Sync + 'static,
    Post: Fn(CommandContext<'_, P, S>, T, &HandlerResult) + Send + Sync + 'static,
{
    type State = Option<T>;

    fn project(&self, context: CommandContext<'_, P, S>, package: &P) -> Option<T> {
        (self.project)(context, package)
    }

    fn on_executing(
        &self,
        _context: CommandContext<'_, P, S>,
        _package: &P,
        state: &mut Option<T>,
    ) -> impl Future<Output = bool> + Send {
        let allowed = state.is_some();
        async move { allowed }
    }

    fn on_executed(
        &self,
        context: CommandContext<'_, P, S>,
        state: Option<T>,
        result: &HandlerResult,
    ) -> impl Future<Output = ()> + Send {
        if let Some(state) = state {
            (self.on_executed)(context, state, result);
        }

        async {}
    }
}

/// Extension methods for [`AsyncCommand`].
pub trait AsyncCommandExt<P: KeyedPackage, S>: AsyncCommand<P, S> + Sized {
    /// Runs `filter` around this command only.
    fn with_filter<F: CommandFilter<P, S>>(self, filter: F) -> Filtered<Self, F, P::Key> {
        Filtered {
            key: self.key(),
            command: self,
            filter,
        }
    }

    /// Runs a contextual `filter` with paired per-invocation state around this command only.
    fn with_context_filter<F: CommandContextFilter<P, S>>(
        self,
        filter: F,
    ) -> ContextFiltered<Self, F, P::Key> {
        ContextFiltered {
            key: self.key(),
            command: self,
            filter,
        }
    }

    /// Runs `project` before this command (returning `None` to skip execution) and `on_executed`
    /// after it with the paired state and result.
    fn with_projected_filter<T, Pj, Post>(
        self,
        project: Pj,
        on_executed: Post,
    ) -> ContextFiltered<Self, FnContextFilter<Pj, Post, T>, P::Key>
    where
        S: SessionState,
        T: Send + 'static,
        Pj: Fn(CommandContext<'_, P, S>, &P) -> Option<T> + Send + Sync + 'static,
        Post: Fn(CommandContext<'_, P, S>, T, &HandlerResult) + Send + Sync + 'static,
    {
        self.with_context_filter(FnContextFilter {
            project,
            on_executed,
            _state: PhantomData,
        })
    }
}

impl<P: KeyedPackage, S, C: AsyncCommand<P, S>> AsyncCommandExt<P, S> for C {}

/// A command with a filter of its own, created by [`AsyncCommandExt::with_filter`].
pub struct Filtered<C, F, K> {
    command: C,
    filter: F,
    /// The command's key, asked for once instead of for every package.
    key: K,
}

impl<P, S, C, F> AsyncCommand<P, S> for Filtered<C, F, P::Key>
where
    P: KeyedPackage,
    S: SessionState,
    C: AsyncCommand<P, S>,
    F: CommandFilter<P, S>,
{
    fn key(&self) -> P::Key {
        self.key.clone()
    }

    async fn execute(&self, session: &Session<S>, package: P) -> HandlerResult {
        if !self.filter.on_executing(session, &package).await {
            return Ok(());
        }
        let result = self.command.execute(session, package).await;
        self.filter.on_executed(session, &self.key, &result).await;
        result
    }

    #[doc(hidden)]
    fn __command_identity(&self) -> (&(dyn Any + Send + Sync), TypeId, &'static str) {
        self.command.__command_identity()
    }
}

/// A command wrapped in a contextual filter with paired per-invocation state, created by
/// [`AsyncCommandExt::with_context_filter`].
pub struct ContextFiltered<C, F, K> {
    command: C,
    filter: F,
    key: K,
}

impl<P, S, C, F> AsyncCommand<P, S> for ContextFiltered<C, F, P::Key>
where
    P: KeyedPackage,
    S: SessionState,
    C: AsyncCommand<P, S>,
    F: CommandContextFilter<P, S>,
{
    fn key(&self) -> P::Key {
        self.key.clone()
    }

    async fn execute(&self, session: &Session<S>, package: P) -> HandlerResult {
        let context = CommandContext::from_command(session, &self.key, &self.command);
        let mut state = self.filter.project(context, &package);
        if !self
            .filter
            .on_executing(context, &package, &mut state)
            .await
        {
            return Ok(());
        }

        let outcome = catch_panic(async { self.command.execute(session, package).await }).await;
        let (result, panic) = command_outcome(outcome);
        let post =
            catch_panic(async { self.filter.on_executed(context, state, &result).await }).await;
        finish_command(result, panic.or_else(|| post.err()))
    }

    #[doc(hidden)]
    fn __command_identity(&self) -> (&(dyn Any + Send + Sync), TypeId, &'static str) {
        self.command.__command_identity()
    }
}

// A paired post-filter sees an error during unwinding. Preserve the original
// panic for the server's normal panic boundary after the post-filters finish.
fn command_outcome(outcome: Result<HandlerResult, String>) -> (HandlerResult, Option<String>) {
    match outcome {
        Ok(result) => (result, None),
        Err(panic) => (Err(panic.clone().into()), Some(panic)),
    }
}

fn finish_command(result: HandlerResult, panic: Option<String>) -> HandlerResult {
    if let Some(message) = panic {
        std::panic::resume_unwind(Box::new(message));
    }
    result
}

trait DynCommand<P, S>: Send + Sync {
    fn command_identity(&self) -> (&(dyn Any + Send + Sync), TypeId, &'static str);
    fn execute<'a>(&'a self, session: &'a Session<S>, package: P) -> BoxFuture<'a, HandlerResult>;
}

impl<P: KeyedPackage, S: SessionState, C: AsyncCommand<P, S>> DynCommand<P, S> for C {
    fn command_identity(&self) -> (&(dyn Any + Send + Sync), TypeId, &'static str) {
        AsyncCommand::__command_identity(self)
    }

    fn execute<'a>(&'a self, session: &'a Session<S>, package: P) -> BoxFuture<'a, HandlerResult> {
        Box::pin(AsyncCommand::execute(self, session, package))
    }
}

type BoxFilterState = Box<dyn Any + Send>;

trait DynCommandFilter<P: KeyedPackage, S>: Send + Sync {
    fn on_executing<'a>(&'a self, session: &'a Session<S>, package: &'a P) -> BoxFuture<'a, bool>;
    fn on_executed<'a>(
        &'a self,
        session: &'a Session<S>,
        key: &'a P::Key,
        result: &'a HandlerResult,
    ) -> BoxFuture<'a, ()>;
    fn project_state(
        &self,
        context: CommandContext<'_, P, S>,
        package: &P,
    ) -> Option<BoxFilterState>;
    fn on_executing_context<'a>(
        &'a self,
        context: CommandContext<'a, P, S>,
        package: &'a P,
        state: &'a mut Option<BoxFilterState>,
    ) -> BoxFuture<'a, bool>;
    fn on_executed_context<'a>(
        &'a self,
        context: CommandContext<'a, P, S>,
        state: Option<BoxFilterState>,
        result: &'a HandlerResult,
    ) -> BoxFuture<'a, ()>;
}

struct LegacyFilterEntry<F>(F);

impl<P: KeyedPackage, S: SessionState, F: CommandFilter<P, S>> DynCommandFilter<P, S>
    for LegacyFilterEntry<F>
{
    fn on_executing<'a>(&'a self, session: &'a Session<S>, package: &'a P) -> BoxFuture<'a, bool> {
        Box::pin(CommandFilter::on_executing(&self.0, session, package))
    }

    fn on_executed<'a>(
        &'a self,
        session: &'a Session<S>,
        key: &'a P::Key,
        result: &'a HandlerResult,
    ) -> BoxFuture<'a, ()> {
        Box::pin(CommandFilter::on_executed(&self.0, session, key, result))
    }

    fn project_state(
        &self,
        _context: CommandContext<'_, P, S>,
        _package: &P,
    ) -> Option<BoxFilterState> {
        None
    }

    fn on_executing_context<'a>(
        &'a self,
        context: CommandContext<'a, P, S>,
        package: &'a P,
        _state: &'a mut Option<BoxFilterState>,
    ) -> BoxFuture<'a, bool> {
        Box::pin(CommandFilter::on_executing(
            &self.0,
            context.session,
            package,
        ))
    }

    fn on_executed_context<'a>(
        &'a self,
        context: CommandContext<'a, P, S>,
        _state: Option<BoxFilterState>,
        result: &'a HandlerResult,
    ) -> BoxFuture<'a, ()> {
        Box::pin(CommandFilter::on_executed(
            &self.0,
            context.session,
            context.key,
            result,
        ))
    }
}

struct ContextFilterEntry<F>(F);

impl<P: KeyedPackage, S: SessionState, F: CommandContextFilter<P, S>> DynCommandFilter<P, S>
    for ContextFilterEntry<F>
{
    fn on_executing<'a>(
        &'a self,
        _session: &'a Session<S>,
        _package: &'a P,
    ) -> BoxFuture<'a, bool> {
        unreachable!("context filters always run through run_filtered_with_context")
    }

    fn on_executed<'a>(
        &'a self,
        _session: &'a Session<S>,
        _key: &'a P::Key,
        _result: &'a HandlerResult,
    ) -> BoxFuture<'a, ()> {
        unreachable!("context filters always run through run_filtered_with_context")
    }

    fn project_state(
        &self,
        context: CommandContext<'_, P, S>,
        package: &P,
    ) -> Option<BoxFilterState> {
        Some(Box::new(self.0.project(context, package)))
    }

    fn on_executing_context<'a>(
        &'a self,
        context: CommandContext<'a, P, S>,
        package: &'a P,
        state: &'a mut Option<BoxFilterState>,
    ) -> BoxFuture<'a, bool> {
        let state = state
            .as_mut()
            .expect("projected context filter state")
            .downcast_mut::<F::State>()
            .expect("matching context filter state type");
        Box::pin(self.0.on_executing(context, package, state))
    }

    fn on_executed_context<'a>(
        &'a self,
        context: CommandContext<'a, P, S>,
        state: Option<BoxFilterState>,
        result: &'a HandlerResult,
    ) -> BoxFuture<'a, ()> {
        let state = *state
            .expect("paired context filter state")
            .downcast::<F::State>()
            .expect("matching context filter state type");
        Box::pin(self.0.on_executed(context, state, result))
    }
}

type BoxCommand<P, S> = Box<dyn DynCommand<P, S>>;
type UnknownHandler<P, S> =
    Arc<dyn Fn(Session<S>, P) -> BoxFuture<'static, HandlerResult> + Send + Sync>;

/// Static registration entry submitted by `#[command]` for runtime command discovery.
#[cfg(feature = "command-discovery")]
#[doc(hidden)]
pub struct Registration {
    /// Optional group name selected with [`Commands::discover_group`].
    pub group: Option<&'static str>,
    /// Callback that downcasts the target registry before constructing and registering commands.
    pub register: fn(&mut dyn Any),
}

#[cfg(feature = "command-discovery")]
inventory::collect!(Registration);

/// Runs all collected [`Registration`] callbacks matching `group` against `target`.
#[cfg(feature = "command-discovery")]
#[doc(hidden)]
pub fn discover_commands(target: &mut dyn Any, group: Option<&str>) {
    for registration in inventory::iter::<Registration> {
        if registration.group == group {
            (registration.register)(target);
        }
    }
}

/// The commands of a server, set up in [`ServerBuilder::commands`].
pub struct Commands<P: KeyedPackage, S = ()> {
    entries: Vec<(P::Key, BoxCommand<P, S>)>,
    index: Option<HashMap<P::Key, usize>>,
    filters: Vec<Box<dyn DynCommandFilter<P, S>>>,
    has_context_filters: bool,
    unknown: Option<UnknownHandler<P, S>>,
}

impl<P: KeyedPackage, S: SessionState> Commands<P, S> {
    const LINEAR_LIMIT: usize = 8;

    /// An empty set of commands, to dispatch packages to yourself with
    /// [`dispatch`](Self::dispatch); [`ServerBuilder::commands`] sets one up as a server's
    /// package handler.
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            index: None,
            filters: Vec::new(),
            has_context_filters: false,
            unknown: None,
        }
    }

    #[inline]
    fn get(&self, key: &P::Key) -> Option<(&P::Key, &dyn DynCommand<P, S>)> {
        if let Some(index) = &self.index {
            let &slot = index.get(key)?;
            let (registered_key, command) = &self.entries[slot];
            return Some((registered_key, command.as_ref()));
        }

        self.entries
            .iter()
            .find(|(k, _)| k == key)
            .map(|(k, cmd)| (k, cmd.as_ref()))
    }

    fn insert_command(&mut self, key: P::Key, command: impl AsyncCommand<P, S>) -> &mut Self {
        if self.get(&key).is_some() {
            panic!("a command with key {key:?} is already registered");
        }

        let slot = self.entries.len();
        if let Some(index) = &mut self.index {
            index.insert(key.clone(), slot);
        } else if slot == Self::LINEAR_LIMIT {
            let mut map = HashMap::with_capacity(Self::LINEAR_LIMIT + 1);
            for (existing_slot, (existing_key, _)) in self.entries.iter().enumerate() {
                map.insert(existing_key.clone(), existing_slot);
            }

            map.insert(key.clone(), slot);
            self.index = Some(map);
        }

        self.entries.push((key, Box::new(command)));
        self
    }

    /// Adds a command.
    ///
    /// # Panics
    ///
    /// Panics if a command with the same key was already added.
    pub fn add(&mut self, command: impl AsyncCommand<P, S>) -> &mut Self {
        let key = command.key();
        self.insert_command(key, command)
    }

    /// Registers every ungrouped command discovered for this exact `(P, S)` pair.
    ///
    /// Commands annotated with a `group` are skipped; use [`discover_group`](Self::discover_group)
    /// to load a named group.
    ///
    /// # Panics
    ///
    /// Panics if a discovered command collides with a key that is already registered.
    #[cfg(feature = "command-discovery")]
    pub fn discover(&mut self) -> &mut Self {
        discover_commands(self, None);
        self
    }

    /// Registers every command in `group` discovered for this exact `(P, S)` pair.
    ///
    /// Ungrouped commands and commands in other groups are skipped.
    ///
    /// # Panics
    ///
    /// Panics if a discovered command collides with a key that is already registered.
    #[cfg(feature = "command-discovery")]
    pub fn discover_group(&mut self, group: &str) -> &mut Self {
        discover_commands(self, Some(group));
        self
    }

    /// Adds a command wrapped in a per-command `filter`.
    #[cfg(feature = "command-discovery")]
    #[doc(hidden)]
    pub fn add_filtered(
        &mut self,
        command: impl AsyncCommand<P, S>,
        filter: impl CommandFilter<P, S>,
    ) -> &mut Self {
        self.add(command.with_filter(filter))
    }

    /// Adds a command under an explicit registration `key` instead of [`AsyncCommand::key`].
    #[cfg(feature = "command-discovery")]
    #[doc(hidden)]
    pub fn add_with_key(&mut self, command: impl AsyncCommand<P, S>, key: P::Key) -> &mut Self {
        self.insert_command(key, command)
    }

    /// Adds a command wrapped in a per-command `filter` under an explicit registration `key`.
    #[cfg(feature = "command-discovery")]
    #[doc(hidden)]
    pub fn add_filtered_with_key(
        &mut self,
        command: impl AsyncCommand<P, S>,
        filter: impl CommandFilter<P, S>,
        key: P::Key,
    ) -> &mut Self {
        let command = self.wrap_filter(command, filter, Some(&key));
        self.insert_command(key, command)
    }

    /// Wraps one layer of a discovered command, preserving its registration key at every layer.
    #[cfg(feature = "command-discovery")]
    #[doc(hidden)]
    pub fn wrap_filter<C, F>(
        &self,
        command: C,
        filter: F,
        key: Option<&P::Key>,
    ) -> Filtered<C, F, P::Key>
    where
        C: AsyncCommand<P, S>,
        F: CommandFilter<P, S>,
    {
        Filtered {
            key: key.cloned().unwrap_or_else(|| command.key()),
            command,
            filter,
        }
    }

    /// Adds a filter that runs around every command. Filters run in the order they were added
    /// before the command, and in reverse order after it.
    pub fn filter(&mut self, filter: impl CommandFilter<P, S>) -> &mut Self {
        self.filters.push(Box::new(LegacyFilterEntry(filter)));
        self
    }

    /// Adds an opt-in contextual filter that pairs per-invocation state projected from `&P` with
    /// the post-execution result and registered command identity. Filters run in registration
    /// order before the command, and in reverse order after it.
    pub fn filter_with_context(&mut self, filter: impl CommandContextFilter<P, S>) -> &mut Self {
        self.has_context_filters = true;
        self.filters.push(Box::new(ContextFilterEntry(filter)));
        self
    }

    /// Adds a closure-based contextual filter around every command. `project` extracts per-call
    /// state from `&P` before execution (returning `None` skips the command and subsequent
    /// filters), and `on_executed` receives that paired state with the command's result.
    pub fn filter_with<T, Pj, Post>(&mut self, project: Pj, on_executed: Post) -> &mut Self
    where
        T: Send + 'static,
        Pj: Fn(CommandContext<'_, P, S>, &P) -> Option<T> + Send + Sync + 'static,
        Post: Fn(CommandContext<'_, P, S>, T, &HandlerResult) + Send + Sync + 'static,
    {
        self.filter_with_context(FnContextFilter {
            project,
            on_executed,
            _state: PhantomData,
        })
    }

    /// Handles packages whose key matches no command. Without it they are ignored.
    pub fn on_unknown<F, Fut>(&mut self, handler: F) -> &mut Self
    where
        F: Fn(Session<S>, P) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.unknown = Some(Arc::new(move |session, package| {
            Box::pin(handler(session, package))
        }));
        self
    }

    /// Runs the command registered for the package's key, with the filters around it, or the
    /// unknown handler if there is no such command.
    pub async fn dispatch(&self, session: Session<S>, package: P) -> HandlerResult {
        let Some((key, command)) = self.get(package.key()) else {
            return match &self.unknown {
                Some(handler) => handler(session, package).await,
                None => {
                    tracing::debug!(key = ?package.key(), "no command for key");
                    Ok(())
                }
            };
        };

        if self.filters.is_empty() {
            return command.execute(&session, package).await;
        }

        if self.has_context_filters {
            return self
                .run_filtered_with_context(&session, package, key, command)
                .await;
        }

        self.run_filtered(&session, package, key, command).await
    }

    async fn run_filtered(
        &self,
        session: &Session<S>,
        package: P,
        key: &P::Key,
        command: &dyn DynCommand<P, S>,
    ) -> HandlerResult {
        for filter in &self.filters {
            if !filter.on_executing(session, &package).await {
                return Ok(());
            }
        }

        let result = command.execute(session, package).await;
        for filter in self.filters.iter().rev() {
            filter.on_executed(session, key, &result).await;
        }

        result
    }

    async fn run_filtered_with_context(
        &self,
        session: &Session<S>,
        package: P,
        key: &P::Key,
        command: &dyn DynCommand<P, S>,
    ) -> HandlerResult {
        let context = CommandContext::from_dyn(session, key, command);
        let mut states = Vec::with_capacity(self.filters.len());
        let outcome = catch_panic(async {
            for filter in &self.filters {
                let mut state = filter.project_state(context, &package);
                if !filter
                    .on_executing_context(context, &package, &mut state)
                    .await
                {
                    return None;
                }
                states.push(state);
            }
            Some(command.execute(session, package).await)
        })
        .await;
        let Some(outcome) = outcome.transpose() else {
            return Ok(());
        };
        let (result, mut panic) = command_outcome(outcome);
        for (filter, state) in self.filters.iter().zip(states).rev() {
            let post =
                catch_panic(async { filter.on_executed_context(context, state, &result).await })
                    .await;
            if let Err(error) = post {
                panic.get_or_insert(error);
            }
        }
        finish_command(result, panic)
    }
}

impl<P: KeyedPackage, S: SessionState> DynPackageHandler<P, S> for Commands<P, S> {
    fn handle<'a>(&'a self, session: &'a Session<S>, package: P) -> BoxFuture<'a, HandlerResult> {
        let Some((key, command)) = self.get(package.key()) else {
            return match &self.unknown {
                Some(handler) => handler(session.clone(), package),
                None => {
                    tracing::debug!(key = ?package.key(), "no command for key");
                    Box::pin(std::future::ready(Ok(())))
                }
            };
        };

        if self.filters.is_empty() {
            return command.execute(session, package);
        }

        // Pick the future before boxing so ordinary filters never reserve context storage.
        if self.has_context_filters {
            return Box::pin(self.run_filtered_with_context(session, package, key, command));
        }

        Box::pin(self.run_filtered(session, package, key, command))
    }
}

impl<P: KeyedPackage, S: SessionState> ServerBuilder<P, S> {
    /// Dispatches each package to the command registered for its key. This becomes the package
    /// handler, replacing one set with [`on_package`](Self::on_package).
    pub fn commands(self, configure: impl FnOnce(&mut Commands<P, S>)) -> Self {
        let mut commands = Commands::new();
        configure(&mut commands);
        self.set_package_handler(Box::new(commands))
    }
}

impl<P: Send + 'static, S: SessionState> ServerBuilder<P, S> {
    /// Dispatches each package to a command once `mapper` has turned it into a package of type
    /// `K` that names its command, like SuperSocket's `UseCommand` with an `IPackageMapper`: for
    /// example the text of a [`TextPackage`](supersocket_proto::TextPackage) read as a command
    /// line, or JSON decoded into a type of your own. `Ok(None)` skips a package, and an error is
    /// handled like one from a handler. This becomes the package handler, replacing one set with
    /// [`on_package`](Self::on_package).
    ///
    /// ```
    /// use supersocket_proto::{CommandPackage, LineFilter, bytes::Bytes};
    /// use supersocket_server::Server;
    ///
    /// // Lines such as "ADD 1 2" dispatched as command lines.
    /// let builder = Server::builder(LineFilter::default).commands_with(
    ///     |line| CommandPackage::decode(Bytes::from(line.text)).map(Some),
    ///     |commands| {
    ///         commands.on_unknown(async |session, package| {
    ///             session.send(format!("unknown command {}\r\n", package.key)).await?;
    ///             Ok(())
    ///         });
    ///     },
    /// );
    /// ```
    pub fn commands_with<K, M>(self, mapper: M, configure: impl FnOnce(&mut Commands<K, S>)) -> Self
    where
        K: KeyedPackage,
        M: Fn(P) -> Result<Option<K>, ProtocolError> + Send + Sync + 'static,
    {
        let mut commands = Commands::new();
        configure(&mut commands);
        self.set_package_handler(Box::new(MappedCommands { commands, mapper }))
    }
}

/// Commands fed through a package mapper; see [`ServerBuilder::commands_with`].
struct MappedCommands<K: KeyedPackage, S, M> {
    commands: Commands<K, S>,
    mapper: M,
}

impl<P, K, S, M> DynPackageHandler<P, S> for MappedCommands<K, S, M>
where
    P: Send + 'static,
    K: KeyedPackage,
    S: SessionState,
    M: Fn(P) -> Result<Option<K>, ProtocolError> + Send + Sync + 'static,
{
    fn handle<'a>(&'a self, session: &'a Session<S>, package: P) -> BoxFuture<'a, HandlerResult> {
        match (self.mapper)(package) {
            Ok(Some(mapped)) => self.commands.handle(session, mapped),
            Ok(None) => Box::pin(std::future::ready(Ok(()))),
            Err(error) => Box::pin(std::future::ready(Err(error.into()))),
        }
    }
}

impl<P: KeyedPackage, S: SessionState> Default for Commands<P, S> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        any::TypeId,
        hash::{Hash, Hasher},
        io,
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    };

    use bytes::BytesMut;
    use supersocket_proto::PipelineFilter;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, duplex},
        sync::Notify,
        time::timeout,
    };

    use super::{
        AsyncCommand, AsyncCommandExt, CommandContext, CommandContextFilter, CommandFilter,
        KeyedPackage,
    };
    use crate::{ConnectionInfo, ErrorAction, HandlerResult, PackageHandling, Server, Session};

    #[derive(Clone, Debug)]
    struct CaseFoldKey(String);

    impl PartialEq for CaseFoldKey {
        fn eq(&self, other: &Self) -> bool {
            self.0.eq_ignore_ascii_case(&other.0)
        }
    }

    impl Eq for CaseFoldKey {}

    impl Hash for CaseFoldKey {
        fn hash<H: Hasher>(&self, state: &mut H) {
            for byte in self.0.bytes() {
                byte.to_ascii_uppercase().hash(state);
            }
        }
    }

    // Intentionally does NOT implement Clone.
    struct NonClonePackage {
        key: CaseFoldKey,
        request_id: String,
        action: String,
    }

    impl KeyedPackage for NonClonePackage {
        type Key = CaseFoldKey;

        fn key(&self) -> &Self::Key {
            &self.key
        }
    }

    #[derive(Default)]
    struct NonCloneLineFilter;

    impl PipelineFilter for NonCloneLineFilter {
        type Package = NonClonePackage;

        fn filter(
            &mut self,
            buf: &mut BytesMut,
        ) -> Result<Option<NonClonePackage>, supersocket_proto::ProtocolError> {
            let Some(pos) = buf.iter().position(|&b| b == b'\n') else {
                return Ok(None);
            };
            let line = buf.split_to(pos + 1);
            let text = std::str::from_utf8(&line[..pos])?.trim_end_matches('\r');
            let mut parts = text.splitn(3, ' ');
            let key = CaseFoldKey(parts.next().unwrap_or("").to_owned());
            let request_id = parts.next().unwrap_or("").to_owned();
            let action = parts.next().unwrap_or("").to_owned();
            Ok(Some(NonClonePackage {
                key,
                request_id,
                action,
            }))
        }
    }

    struct TraceCommand {
        tag: &'static str,
        hold_r1: Arc<Notify>,
        r1_entered: Arc<Notify>,
    }

    impl AsyncCommand<NonClonePackage> for TraceCommand {
        fn key(&self) -> CaseFoldKey {
            CaseFoldKey("TRACE".into())
        }

        async fn execute(&self, session: &Session, package: NonClonePackage) -> HandlerResult {
            if package.request_id == "r1" {
                self.r1_entered.notify_one();
                self.hold_r1.notified().await;
            }
            if package.action == "fail" {
                return Err(io::Error::other("boom").into());
            }

            session
                .send(format!("ok:{}:{}\n", self.tag, package.request_id))
                .await?;
            Ok(())
        }
    }

    struct LegacyOuter(Arc<Mutex<Vec<String>>>);

    impl CommandFilter<NonClonePackage> for LegacyOuter {
        async fn on_executing(&self, _session: &Session, package: &NonClonePackage) -> bool {
            self.0
                .lock()
                .unwrap()
                .push(format!("legacy-pre:{}", package.request_id));
            package.action != "block-global"
        }

        async fn on_executed(&self, _session: &Session, key: &CaseFoldKey, result: &HandlerResult) {
            self.0
                .lock()
                .unwrap()
                .push(format!("legacy-post:{}:{}", key.0, result.is_ok()));
        }
    }

    struct GlobalAudit(Arc<Mutex<Vec<String>>>);

    impl CommandContextFilter<NonClonePackage> for GlobalAudit {
        type State = (String, Instant, &'static str);

        fn project(
            &self,
            context: CommandContext<'_, NonClonePackage>,
            package: &NonClonePackage,
        ) -> Self::State {
            (
                package.request_id.clone(),
                Instant::now(),
                context
                    .command::<TraceCommand>()
                    .map_or("missing", |cmd| cmd.tag),
            )
        }

        async fn on_executing(
            &self,
            context: CommandContext<'_, NonClonePackage>,
            package: &NonClonePackage,
            state: &mut Self::State,
        ) -> bool {
            assert_eq!(context.key().0, "TRACE");
            assert_eq!(context.command_type_id(), TypeId::of::<TraceCommand>());
            assert!(context.command_name().ends_with("TraceCommand"));
            self.0
                .lock()
                .unwrap()
                .push(format!("global-pre:{}:{}", state.0, package.key.0));
            true
        }

        async fn on_executed(
            &self,
            context: CommandContext<'_, NonClonePackage>,
            (request_id, started_at, tag): Self::State,
            result: &HandlerResult,
        ) {
            let _elapsed = started_at.elapsed();
            assert_eq!(context.key().0, "TRACE");
            assert_eq!(
                context.command::<TraceCommand>().map(|cmd| cmd.tag),
                Some("v1")
            );
            self.0.lock().unwrap().push(format!(
                "global-post:{request_id}:{}:{tag}:ok={}",
                context.key().0,
                result.is_ok()
            ));
        }
    }

    struct PerCommandContextGate(Arc<Mutex<Vec<String>>>);

    impl CommandContextFilter<NonClonePackage> for PerCommandContextGate {
        type State = (String, &'static str);

        fn project(
            &self,
            _context: CommandContext<'_, NonClonePackage>,
            package: &NonClonePackage,
        ) -> Self::State {
            (package.request_id.clone(), "projected")
        }

        async fn on_executing(
            &self,
            context: CommandContext<'_, NonClonePackage>,
            package: &NonClonePackage,
            state: &mut Self::State,
        ) -> bool {
            tokio::task::yield_now().await;
            assert_eq!(context.key().0, "TRACE");
            assert_eq!(context.command_type_id(), TypeId::of::<TraceCommand>());
            state.1 = "mutated";
            if package.action == "deny-local" {
                self.0
                    .lock()
                    .unwrap()
                    .push(format!("local-denied:{}", state.0));
                return false;
            }

            self.0
                .lock()
                .unwrap()
                .push(format!("local-pre:{}:{}", state.0, state.1));
            true
        }

        async fn on_executed(
            &self,
            context: CommandContext<'_, NonClonePackage>,
            (request_id, phase): Self::State,
            result: &HandlerResult,
        ) {
            assert_eq!(
                context.command::<TraceCommand>().map(|cmd| cmd.tag),
                Some("v1")
            );
            self.0.lock().unwrap().push(format!(
                "local-post:{request_id}:{phase}:ok={}",
                result.is_ok()
            ));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn context_filters_pair_non_clone_invocations_and_unwrap_command_identity() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let hold_r1 = Arc::new(Notify::new());
        let r1_entered = Arc::new(Notify::new());
        let cmd = TraceCommand {
            tag: "v1",
            hold_r1: hold_r1.clone(),
            r1_entered: r1_entered.clone(),
        }
        .with_filter(LegacyOuter(events.clone()))
        .with_context_filter(PerCommandContextGate(events.clone()));

        let log = events.clone();
        let server = Server::builder(NonCloneLineFilter::default)
            .configure(|options| {
                options.package_handling = PackageHandling::Concurrent { max_in_flight: 4 };
            })
            .commands(move |commands| {
                commands
                    .add(cmd)
                    .filter(LegacyOuter(log.clone()))
                    .filter_with_context(GlobalAudit(log));
            })
            .on_error(async |_, _| ErrorAction::Continue)
            .build()
            .unwrap();
        server.start().unwrap();

        let (mut peer, stream) = duplex(1024);
        server
            .serve_connection(stream, ConnectionInfo::default())
            .unwrap();

        // Send r1 (held) with lowercase key, then r2 (fails immediately while r1 is in flight),
        // plus a globally blocked and a locally denied invocation.
        peer.write_all(b"trace r1 ok\n").await.unwrap();
        timeout(Duration::from_secs(3), r1_entered.notified())
            .await
            .unwrap();

        peer.write_all(b"TrAcE r2 fail\ntrace r3 block-global\ntrace r4 deny-local\n")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        hold_r1.notify_one();

        let mut reply = vec![0u8; 9];
        timeout(Duration::from_secs(3), peer.read_exact(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&reply, b"ok:v1:r1\n");

        drop(peer);
        server.shutdown().await;

        let recorded = events.lock().unwrap().clone();
        assert!(
            recorded.contains(&"global-pre:r1:trace".to_owned()),
            "{recorded:?}"
        );
        assert!(
            recorded.contains(&"global-pre:r2:TrAcE".to_owned()),
            "{recorded:?}"
        );
        assert!(
            recorded.contains(&"local-post:r2:mutated:ok=false".to_owned()),
            "{recorded:?}"
        );
        assert!(
            recorded.contains(&"global-post:r2:TRACE:v1:ok=false".to_owned()),
            "{recorded:?}"
        );
        assert!(
            recorded.contains(&"local-post:r1:mutated:ok=true".to_owned()),
            "{recorded:?}"
        );
        assert!(
            recorded.contains(&"global-post:r1:TRACE:v1:ok=true".to_owned()),
            "{recorded:?}"
        );
        // r2 finished while r1 was still blocked in execute.
        let r2_post = recorded
            .iter()
            .position(|item| item == "global-post:r2:TRACE:v1:ok=false")
            .unwrap();
        let r1_post = recorded
            .iter()
            .position(|item| item == "global-post:r1:TRACE:v1:ok=true")
            .unwrap();
        assert!(r2_post < r1_post, "{recorded:?}");

        // r3 was rejected by the first global filter, so inner filters and post hooks did not run.
        assert!(!recorded.iter().any(|item| item.contains("global-pre:r3")));
        assert!(!recorded.iter().any(|item| item.contains("global-post:r3")));

        // r4 was denied by the per-command context filter: its local post hook did not run,
        // while outer global filters saw Ok(()).
        assert!(
            recorded.contains(&"local-denied:r4".to_owned()),
            "{recorded:?}"
        );
        assert!(
            !recorded
                .iter()
                .any(|item| item.starts_with("local-post:r4"))
        );
        assert!(
            recorded.contains(&"global-post:r4:TRACE:v1:ok=true".to_owned()),
            "{recorded:?}"
        );
    }

    #[test]
    fn duplicate_key_keeps_the_first_command() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        let command = |tag| TraceCommand {
            tag,
            hold_r1: Arc::default(),
            r1_entered: Arc::default(),
        };
        let mut commands = super::Commands::new();
        commands.add(command("first"));

        let duplicate = catch_unwind(AssertUnwindSafe(|| {
            commands.add(command("second"));
        }));

        assert!(duplicate.is_err());
        let (_, registered) = commands.get(&CaseFoldKey("trace".into())).unwrap();
        let (instance, _, _) = registered.command_identity();
        assert_eq!(
            instance.downcast_ref::<TraceCommand>().unwrap().tag,
            "first"
        );
    }

    struct NumberedCommand(usize);

    impl AsyncCommand<supersocket_proto::CommandPackage> for NumberedCommand {
        fn key(&self) -> String {
            format!("CMD{}", self.0)
        }

        async fn execute(
            &self,
            session: &Session,
            package: supersocket_proto::CommandPackage,
        ) -> HandlerResult {
            session
                .send(format!("{}:{}\r\n", self.0, package.body))
                .await?;
            Ok(())
        }
    }

    #[tokio::test]
    async fn dispatches_small_linear_and_large_indexed_command_tables() {
        for count in [5usize, 8, 12] {
            let mut manual = super::Commands::new();
            for index in 0..count {
                assert_eq!(
                    manual.index.is_some(),
                    index > super::Commands::<supersocket_proto::CommandPackage>::LINEAR_LIMIT
                );
                manual.add(NumberedCommand(index));
            }

            assert_eq!(
                manual.index.is_some(),
                count > super::Commands::<supersocket_proto::CommandPackage>::LINEAR_LIMIT
            );
            manual.on_unknown(async |session, package| {
                session.send(format!("?:{}\r\n", package.key)).await?;
                Ok(())
            });
            let manual = Arc::new(manual);

            let handler_server = Server::builder(supersocket_proto::CommandLineFilter::default)
                .commands(|commands| {
                    for index in 0..count {
                        commands.add(NumberedCommand(index));
                    }

                    commands.on_unknown(async |session, package| {
                        session.send(format!("?:{}\r\n", package.key)).await?;
                        Ok(())
                    });
                })
                .build()
                .unwrap();
            handler_server.start().unwrap();

            let dispatch_table = manual.clone();
            let dispatch_server = Server::builder(supersocket_proto::CommandLineFilter::default)
                .on_package(move |session, package| {
                    let table = dispatch_table.clone();
                    async move { table.dispatch(session, package).await }
                })
                .build()
                .unwrap();
            dispatch_server.start().unwrap();

            for server in [&handler_server, &dispatch_server] {
                let (mut peer, stream) = duplex(2048);
                server
                    .serve_connection(stream, ConnectionInfo::default())
                    .unwrap();

                let mut input = String::new();
                let mut expected = String::new();
                for index in (0..count).rev() {
                    input.push_str(&format!("CMD{index} v{index}\r\n"));
                    expected.push_str(&format!("{index}:v{index}\r\n"));
                }

                input.push_str("MISSING x\r\n");
                expected.push_str("?:MISSING\r\n");

                peer.write_all(input.as_bytes()).await.unwrap();
                let mut reply = vec![0u8; expected.len()];
                timeout(Duration::from_secs(3), peer.read_exact(&mut reply))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(reply, expected.as_bytes());
                drop(peer);
            }

            handler_server.shutdown().await;
            dispatch_server.shutdown().await;
        }
    }

    #[test]
    fn duplicate_command_keys_panic_in_linear_and_indexed_tables() {
        for count in [3usize, 8, 12] {
            let mut commands = super::Commands::<supersocket_proto::CommandPackage>::new();
            for index in 0..count {
                commands.add(NumberedCommand(index));
            }

            assert_eq!(
                commands.index.is_some(),
                count > super::Commands::<supersocket_proto::CommandPackage>::LINEAR_LIMIT
            );

            for duplicate in [0, count - 1] {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    commands.add(NumberedCommand(duplicate));
                }));
                let panic = result.expect_err("duplicate command key should panic");
                let message = panic
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| panic.downcast_ref::<&str>().copied())
                    .unwrap_or("");
                assert!(message.contains("already registered"), "{message}");
            }
        }
    }
}
