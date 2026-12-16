//! Bound TCP and Unix sockets may pass to a replacement without closing the listening port.

use std::{
    collections::HashMap,
    sync::{Arc, Weak},
};

use tokio_util::sync::CancellationToken;

#[cfg(unix)]
use super::unix_socket_id;
use super::{Bound, Endpoint};
use crate::{Error, ListenAddr, Server, SessionState};

// Only listener tasks keep the sockets alive. Retained management handles cannot delay release.
#[derive(Debug, Default)]
pub(crate) struct SharedListeners {
    sockets: HashMap<ListenAddr, (Weak<Bound>, Weak<Endpoint>)>,
}

impl SharedListeners {
    pub(crate) fn extend(&mut self, previous: &Self) {
        for (address, (socket, endpoint)) in &previous.sockets {
            // A manually stopped instance may still be listed after another took its port.
            if socket.strong_count() != 0 {
                self.sockets
                    .insert(address.clone(), (socket.clone(), endpoint.clone()));
            }
        }
    }

    fn bind(&mut self, endpoint: &Endpoint) -> Result<Arc<Bound>, Error> {
        let address = endpoint.addr();

        // Each socket can pass to just one replacement, including when an instance is renamed.
        let previous = self
            .sockets
            .remove(&address)
            .and_then(|(bound, owner)| Some((bound.upgrade()?, owner.upgrade()?)));
        let Some((bound, owner)) = previous else {
            return endpoint.bind().map(Arc::new);
        };

        #[cfg(unix)]
        if let Bound::Unix { path, file_id, .. } = &*bound {
            if unix_socket_id(path).ok() != Some(*file_id) {
                return Err(Error::InvalidOptions(format!(
                    "socket path {address} has changed"
                )));
            }
        }

        let old = &owner.options;
        let new = &endpoint.options;
        if old.backlog != new.backlog
            || (matches!(&*bound, Bound::Tcp(_))
                && (old.socket_send_buffer_size != new.socket_send_buffer_size
                    || old.socket_receive_buffer_size != new.socket_receive_buffer_size))
        {
            return Err(Error::InvalidOptions(format!(
                "changing backlog or socket buffer sizes requires rebinding {address}"
            )));
        }

        Ok(bound)
    }
}

impl<P: Send + 'static, S: SessionState> Server<P, S> {
    pub(crate) async fn start_hosted(
        &self,
        available: &mut SharedListeners,
        activate: &CancellationToken,
    ) -> Result<(Vec<ListenAddr>, SharedListeners), Error> {
        let mut listeners = SharedListeners::default();
        let addresses = self.start_with(
            |endpoint| {
                let bound = available.bind(endpoint)?;
                listeners.sockets.insert(
                    bound.local_addr()?,
                    (Arc::downgrade(&bound), Arc::downgrade(endpoint)),
                );
                Ok(bound)
            },
            Some(activate),
        )?;
        self.wait_for_startup().await?;
        Ok((addresses, listeners))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use supersocket_proto::{LineFilter, TextPackage};
    use tokio::{io::AsyncReadExt, net::TcpStream, time::timeout};

    use super::*;

    const WAIT: Duration = Duration::from_secs(5);

    fn tcp(address: impl ToString, greeting: u8) -> Server<TextPackage> {
        Server::builder(LineFilter::default)
            .listen(address)
            .on_connected(move |session| async move { session.send([greeting]).await.unwrap() })
            .build()
            .unwrap()
    }

    async fn greeting(address: std::net::SocketAddr) -> u8 {
        let mut client = TcpStream::connect(address).await.unwrap();
        timeout(WAIT, client.read_u8()).await.unwrap().unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn hosted_tcp_handover_preserves_the_owner_until_commit() {
        let ready = CancellationToken::new();
        ready.cancel();
        let old = tcp("127.0.0.1:0", 1);
        let (addresses, previous) = old
            .start_hosted(&mut SharedListeners::default(), &ready)
            .await
            .unwrap();
        let addr = addresses[0].tcp().unwrap();
        let activate = CancellationToken::new();
        let mut available = SharedListeners::default();
        available.extend(&previous);

        let staged = tcp(addr, 2);
        staged
            .start_hosted(&mut available, &activate)
            .await
            .unwrap();
        assert_eq!(greeting(addr).await, 1);
        let duplicate = tcp(addr, 3);
        assert!(matches!(
            duplicate.start_hosted(&mut available, &activate).await,
            Err(Error::Bind { .. })
        ));
        timeout(WAIT, staged.shutdown()).await.unwrap();
        assert_eq!(greeting(addr).await, 1);

        available.extend(&previous);
        let replacement = tcp(addr, 4);
        let (actual, retained) = replacement
            .start_hosted(&mut available, &activate)
            .await
            .unwrap();
        old.stop_accepting();
        activate.cancel();
        old.shutdown().await;

        assert_eq!(actual, addresses);
        assert_eq!(greeting(addr).await, 4);
        replacement.shutdown().await;

        available.extend(&retained);
        assert!(available.sockets.is_empty());
    }

    #[tokio::test]
    async fn hosted_tcp_does_not_ignore_bind_only_changes() {
        let ready = CancellationToken::new();
        ready.cancel();
        let old = tcp("127.0.0.1:0", 1);
        let (addresses, previous) = old
            .start_hosted(&mut SharedListeners::default(), &ready)
            .await
            .unwrap();
        let addr = addresses[0].tcp().unwrap();

        for change in [
            |options: &mut crate::ListenOptions| options.backlog += 1,
            |options: &mut crate::ListenOptions| options.socket_send_buffer_size = Some(8192),
            |options: &mut crate::ListenOptions| options.socket_receive_buffer_size = Some(8192),
        ] {
            let mut available = SharedListeners::default();
            available.extend(&previous);
            let new = Server::builder(LineFilter::default)
                .listen(addr)
                .configure(|options| change(&mut options.listeners[0]))
                .build()
                .unwrap();

            let result = new.start_hosted(&mut available, &ready).await;

            assert!(matches!(result, Err(Error::InvalidOptions(_))));
        }

        assert_eq!(greeting(addr).await, 1);
        old.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn hosted_unix_handover_checks_file_identity() {
        let path = std::env::temp_dir().join(format!("ss-host-{}.sock", std::process::id()));
        let server = || {
            Server::builder(LineFilter::default)
                .listen_unix(&path)
                .build()
                .unwrap()
        };
        let ready = CancellationToken::new();
        ready.cancel();
        let old = server();
        let (_, mut available) = old
            .start_hosted(&mut SharedListeners::default(), &ready)
            .await
            .unwrap();
        let file_id = unix_socket_id(&path).unwrap();

        let activate = CancellationToken::new();
        let next = server();
        let (_, mut shared) = next.start_hosted(&mut available, &activate).await.unwrap();
        old.stop_accepting();
        activate.cancel();
        old.shutdown().await;
        assert_eq!(unix_socket_id(&path).unwrap(), file_id);

        std::fs::remove_file(&path).unwrap();
        let foreign = std::os::unix::net::UnixListener::bind(&path).unwrap();
        assert!(server().start_hosted(&mut shared, &ready).await.is_err());
        next.shutdown().await;
        assert!(path.exists());
        drop(foreign);
        std::fs::remove_file(path).unwrap();
    }
}
