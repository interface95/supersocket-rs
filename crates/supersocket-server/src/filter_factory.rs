use std::any::Any;

use supersocket_proto::{BoxFilter, PipelineFilter};

use crate::{ConnectionInfo, SessionState};

/// Connection details available to a [`FilterFactory`] before the session is published.
/// The state is borrowed only while constructing the filter.
#[derive(Clone, Copy)]
pub struct FilterContext<'a> {
    pub(crate) session_id: u64,
    pub(crate) connection: &'a ConnectionInfo,
    pub(crate) state: &'a dyn Any,
}

impl<'a> FilterContext<'a> {
    /// The server's ID for the new session.
    pub fn session_id(&self) -> u64 {
        self.session_id
    }

    /// Connection metadata after transport setup, including PROXY and TLS when enabled.
    pub fn connection(&self) -> &'a ConnectionInfo {
        self.connection
    }

    /// The state created by [`session_with`](crate::ServerBuilder::session_with), if its
    /// type is `S`. Servers without custom state use `()`.
    pub fn state<S: SessionState>(&self) -> Option<&'a S> {
        self.state.downcast_ref()
    }
}

/// Creates one pipeline filter per connection. Use [`Server::builder_with_factory`](crate::Server::builder_with_factory)
/// to select between different filter types producing the same package, or
/// [`Server::builder_with_context`](crate::Server::builder_with_context) for a closure.
pub trait FilterFactory<P>: Send + Sync + 'static {
    /// Builds the initial filter. The server calls [`PipelineFilter::set_context`] on
    /// this filter and any replacement filters with the same per-session state.
    fn create(&self, context: FilterContext<'_>) -> BoxFilter<P>;
}

impl<P, F, M> FilterFactory<P> for M
where
    M: Fn(FilterContext<'_>) -> F + Send + Sync + 'static,
    F: PipelineFilter<Package = P>,
{
    fn create(&self, context: FilterContext<'_>) -> BoxFilter<P> {
        Box::new(self(context))
    }
}
