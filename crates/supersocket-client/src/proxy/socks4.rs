use std::{
    io,
    net::{IpAddr, Ipv4Addr},
};

use bytes::Bytes;
use supersocket_proto::FixedSizeFilter;

use super::{ProxyConnection, ProxyConnector, refused};
use crate::{Connection, Endpoint, ToEndpoint};

/// Connects through a SOCKS4 proxy. Host names are sent to the proxy with SOCKS4a; IPv6 targets
/// are not supported by the protocol. SuperSocket declares a `Socks4Connector` but leaves it
/// unimplemented; this one follows its other proxy connectors.
#[derive(Debug, Clone)]
pub struct Socks4Connector {
    proxy: Endpoint,
    user_id: String,
}

impl Socks4Connector {
    /// A connector for the proxy at `proxy`, such as `"proxy.example:1080"`.
    pub fn new(proxy: impl ToEndpoint) -> io::Result<Self> {
        Ok(Self {
            proxy: proxy.to_endpoint()?,
            user_id: String::new(),
        })
    }

    /// The user id sent to the proxy. Default: empty. Connecting rejects embedded NUL bytes.
    pub fn user_id(mut self, user_id: impl Into<String>) -> Self {
        self.user_id = user_id.into();
        self
    }

    /// Validates both NUL-terminated fields. A host name uses SOCKS4a instead of an address.
    fn address(&self, target: &Endpoint) -> io::Result<Option<Ipv4Addr>> {
        if self.user_id.contains('\0') || target.host().contains('\0') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SOCKS4 user IDs and host names must not contain NUL",
            ));
        }

        match target.ip() {
            Some(IpAddr::V4(ip)) => Ok(Some(ip)),
            Some(IpAddr::V6(_)) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SOCKS4 does not support IPv6 targets",
            )),
            None => Ok(None),
        }
    }

    /// The connect request for `target`.
    fn request(&self, target: &Endpoint) -> io::Result<Vec<u8>> {
        let ip = self.address(target)?;
        let host_len = if ip.is_none() {
            target.host().len() + 1
        } else {
            0
        };
        let mut request = Vec::with_capacity(9 + self.user_id.len() + host_len);
        request.extend([4, 1]);
        request.extend(target.port().to_be_bytes());

        // SOCKS4a: 0.0.0.1 tells the proxy to resolve the name following the user id.
        request.extend(ip.map_or([0, 0, 0, 1], |ip| ip.octets()));
        request.extend_from_slice(self.user_id.as_bytes());
        request.push(0);
        if ip.is_none() {
            request.extend_from_slice(target.host().as_bytes());
            request.push(0);
        }

        Ok(request)
    }
}

impl ProxyConnector for Socks4Connector {
    fn proxy_endpoint(&self) -> &Endpoint {
        &self.proxy
    }

    fn validate_target(&self, target: &Endpoint) -> io::Result<()> {
        self.address(target).map(|_| ())
    }

    async fn connect_proxy(
        &self,
        target: &Endpoint,
        connection: Connection,
    ) -> io::Result<Connection> {
        let request = self.request(target)?;
        // The reply is 8 bytes: version, status, then a port and an address to ignore.
        let reply_filter = FixedSizeFilter::new(8, |reply: Bytes| Ok(reply[1]));
        let mut connection = ProxyConnection::new(connection, reply_filter);
        connection.send(&request).await?;
        handle_response(connection.receive().await?)?;
        Ok(connection.detach())
    }
}

/// Checks the status of the reply.
fn handle_response(status: u8) -> io::Result<()> {
    match status {
        0x5a => Ok(()),
        0x5b => Err(refused("the SOCKS4 proxy rejected the request".into())),
        0x5c | 0x5d => Err(refused(
            "the SOCKS4 proxy could not verify the user id".into(),
        )),
        code => Err(refused(format!(
            "the SOCKS4 proxy replied with unknown code {code:#04x}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_addresses_and_names_after_validation() {
        let connector = Socks4Connector::new("127.0.0.1:1")
            .unwrap()
            .user_id("alice");
        let ip = Endpoint::new("10.0.0.1", 8080);
        let host = Endpoint::new("server", 8080);

        connector.validate_target(&ip).unwrap();
        connector.validate_target(&host).unwrap();

        assert_eq!(
            connector.request(&ip).unwrap(),
            b"\x04\x01\x1f\x90\x0a\0\0\x01alice\0"
        );
        assert_eq!(
            connector.request(&host).unwrap(),
            b"\x04\x01\x1f\x90\0\0\0\x01alice\0server\0"
        );
    }
}
