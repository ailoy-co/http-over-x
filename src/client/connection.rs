//! How a client reaches the server: one HTTP/2 request at a time, over TCP to a base URL
//! ([`tcp`]) or over a child's stdin and stdout ([`stdio`]). A request and its response pass
//! through as they are, extensions too, so a request that upgrades its stream, such as a
//! WebSocket's extended CONNECT, is one like any other. What a transport needs of its own is
//! here, such as TCP's credentials ([`credentials`]); what every request carries over either is
//! [`Client`](super::Client)'s.

mod credentials;
#[cfg(not(target_arch = "wasm32"))]
mod stdio;
mod tcp;

use http::HeaderMap;

pub use self::credentials::TOKEN_REFUSED;
#[cfg(not(target_arch = "wasm32"))]
use self::stdio::Stdio;
use self::tcp::Tcp;
use crate::{Auth, Body, Error};

/// The server, over one transport, which no one but this module tells apart.
pub(super) struct Connection(Transport);

/// A transport. In a browser, only TCP.
enum Transport {
    Tcp(Tcp),
    #[cfg(not(target_arch = "wasm32"))]
    Stdio(Stdio),
}

impl Connection {
    /// The server `command` starts, over its stdin and stdout. Must be called inside a tokio
    /// runtime.
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) fn spawn(command: impl Into<tokio::process::Command>) -> std::io::Result<Self> {
        Stdio::spawn(command).map(|stdio| Connection(Transport::Stdio(stdio)))
    }

    /// The server at `url`, sent `auth` and `headers` with every request.
    pub(super) fn connect(url: &str, auth: Auth, headers: HeaderMap) -> Result<Self, Error> {
        Tcp::connect(url, auth, headers).map(|tcp| Connection(Transport::Tcp(tcp)))
    }

    /// The server at the other end of `io`, as over stdio: one served in this process. Must be
    /// called inside a tokio runtime.
    #[cfg(all(feature = "server", not(target_arch = "wasm32")))]
    pub(super) fn over<T>(io: T) -> Self
    where
        T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static,
    {
        Connection(Transport::Stdio(Stdio::over(io, None)))
    }

    /// Send `auth` from now on. Over stdio, where none is sent, nothing changes.
    pub(super) fn set_auth(&self, auth: Auth) -> Result<(), Error> {
        match &self.0 {
            Transport::Tcp(tcp) => tcp.set_auth(auth),
            #[cfg(not(target_arch = "wasm32"))]
            Transport::Stdio(_) => Ok(()),
        }
    }

    /// Send `headers` from now on. Over stdio, where none are sent, nothing changes.
    pub(super) fn set_headers(&self, headers: HeaderMap) {
        match &self.0 {
            Transport::Tcp(tcp) => tcp.set_headers(headers),
            #[cfg(not(target_arch = "wasm32"))]
            Transport::Stdio(_) => {}
        }
    }

    /// Send `request`, whose URI is a path under the server's base. An `Err` says why no
    /// response came.
    pub(super) async fn send(
        &self,
        request: http::Request<Body>,
    ) -> Result<http::Response<Body>, Error> {
        match &self.0 {
            Transport::Tcp(tcp) => tcp.send(request).await,
            #[cfg(not(target_arch = "wasm32"))]
            Transport::Stdio(stdio) => stdio.send(request).await,
        }
    }

    /// Whether a connection that breaks is made anew by the next request: over TCP. Over stdio,
    /// the one connection is the server's process, and gone with it.
    pub(super) fn reconnects(&self) -> bool {
        matches!(self.0, Transport::Tcp(_))
    }

    /// Whether a token refused is printed anew: a [`Token::Command`](crate::Token::Command)'s.
    pub(super) fn renews(&self) -> bool {
        match &self.0 {
            Transport::Tcp(tcp) => tcp.credentials.renews(),
            #[cfg(not(target_arch = "wasm32"))]
            Transport::Stdio(_) => false,
        }
    }

    /// End it: over stdio, close the server's stdin, and kill it if it has not exited within
    /// five seconds. Over TCP there is nothing to end.
    pub(super) async fn close(self) {
        #[cfg(not(target_arch = "wasm32"))]
        if let Transport::Stdio(stdio) = self.0 {
            stdio.close().await;
        }
    }
}
