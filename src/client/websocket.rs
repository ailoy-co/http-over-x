//! A WebSocket to an endpoint: over TCP, a connection of its own, upgraded from HTTP/1.1
//! (RFC 6455), as servers and proxies between take it; over stdio, one stream of the HTTP/2
//! connection, opened with an extended CONNECT (RFC 8441).

use std::{
    pin::Pin,
    task::{Context, Poll, ready},
};

use bytes::Bytes;
use futures_util::{Sink, Stream};
use http::{HeaderMap, HeaderValue, Method, StatusCode, Version, header};
use hyper_util::rt::TokioIo;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        self,
        handshake::{client::generate_key, derive_accept_key},
        protocol::{CloseFrame, Role, frame::coding::CloseCode},
    },
};

use super::{Body, Client, full};
use crate::{Error, error::refused};

/// A message of a WebSocket. A ping is answered, and a pong taken, as the WebSocket is read:
/// neither is one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    Binary(Bytes),
    Text(String),
    /// The other end's closing, or the closing sent: its code and why, where it says.
    Close(Option<Close>),
}

/// Why a WebSocket closes: its status code (RFC 6455, section 7.4) and its reason.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Close {
    pub code: u16,
    pub reason: String,
}

/// A WebSocket to an endpoint, opened by [`Client::websocket`]: the messages it is sent as a
/// [`Stream`], and those to send as a [`Sink`]. Dropped, its connection closes over TCP; over
/// stdio, its stream is reset, and the connection goes on.
pub struct WebSocket {
    socket: WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>,
    /// The subprotocol the server answered.
    protocol: Option<HeaderValue>,
    /// Whether the other end's close has been read: what fails after it, such as the answer
    /// to it on a stream the other end has let go of, is the end.
    closed: bool,
}

impl WebSocket {
    /// Open a WebSocket to `path` through `client`, as [`Client::websocket`] says.
    pub(super) async fn open(
        client: &Client,
        path: &str,
        headers: HeaderMap,
        protocol: Option<&str>,
    ) -> Result<WebSocket, Error> {
        // Over HTTP/1.1, the key the server answers with its accepting.
        let key = client.transport.websocket_over_http1().then(generate_key);
        let mut request = Self::opening(path, protocol, key.as_deref())?;
        for (name, value) in &headers {
            request.headers_mut().insert(name, value.clone());
        }
        let response = client.send(request).await?;
        let status = response.status();
        let opened = match key {
            Some(_) => status == StatusCode::SWITCHING_PROTOCOLS,
            None => status.is_success(),
        };
        if !opened && !status.is_success() {
            return Err(refused(response).await);
        }
        if !opened {
            return Err(Error::Transport(format!(
                "the WebSocket failed to open: the server answered {status}, not 101"
            )));
        }
        if let Some(key) = key {
            let accepted = response
                .headers()
                .get(header::SEC_WEBSOCKET_ACCEPT)
                .is_some_and(|accept| accept == derive_accept_key(key.as_bytes()).as_str());
            if !accepted {
                return Err(Error::Transport(
                    "the WebSocket failed to open: the server did not accept its key".into(),
                ));
            }
        }
        let protocol = response
            .headers()
            .get(header::SEC_WEBSOCKET_PROTOCOL)
            .cloned();
        let upgraded = hyper::upgrade::on(response)
            .await
            .map_err(|e| Error::Transport(format!("the WebSocket failed to open: {e}")))?;
        let socket =
            WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Client, None).await;
        Ok(WebSocket {
            socket,
            protocol,
            closed: false,
        })
    }

    /// The subprotocol the server chose of those offered, if it named one.
    pub fn protocol(&self) -> Option<&str> {
        self.protocol.as_ref()?.to_str().ok()
    }

    /// The request that opens a WebSocket to `path`, offering `protocol` as its subprotocol
    /// where there is one: with `key`, a `GET` that upgrades its HTTP/1.1 connection; without, an
    /// extended CONNECT that opens a stream of the HTTP/2 one.
    fn opening(
        path: &str,
        protocol: Option<&str>,
        key: Option<&str>,
    ) -> Result<http::Request<Body>, Error> {
        let request = http::Request::builder()
            .uri(format!("/{}", path.trim_start_matches('/')))
            .header(header::SEC_WEBSOCKET_VERSION, "13");
        let mut request = match key {
            Some(key) => request
                .method(Method::GET)
                .version(Version::HTTP_11)
                .header(header::CONNECTION, "Upgrade")
                .header(header::UPGRADE, "websocket")
                .header(header::SEC_WEBSOCKET_KEY, key),
            None => request
                .method(Method::CONNECT)
                .version(Version::HTTP_2)
                .extension(hyper::ext::Protocol::from_static("websocket")),
        };
        if let Some(protocol) = protocol {
            let protocol = HeaderValue::from_str(protocol)
                .map_err(|_| Error::Client(format!("not a subprotocol: {protocol:?}")))?;
            request = request.header(header::SEC_WEBSOCKET_PROTOCOL, protocol);
        }
        request
            .body(full(Bytes::new()))
            .map_err(|e| Error::Client(format!("{path}: {e}")))
    }

    /// `error` of the WebSocket, as a request's.
    fn failed(error: tungstenite::Error) -> Error {
        match error {
            tungstenite::Error::ConnectionClosed | tungstenite::Error::AlreadyClosed => {
                Error::Transport("the WebSocket is closed".into())
            }
            error => Error::Transport(format!("the WebSocket failed: {error}")),
        }
    }
}

impl Message {
    /// What `frame`, read, is: none for a ping or a pong.
    fn read(frame: tungstenite::Message) -> Option<Message> {
        Some(match frame {
            tungstenite::Message::Binary(bytes) => Message::Binary(bytes),
            tungstenite::Message::Text(text) => Message::Text(text.as_str().to_owned()),
            tungstenite::Message::Close(frame) => Message::Close(frame.map(|frame| Close {
                code: frame.code.into(),
                reason: frame.reason.as_str().to_owned(),
            })),
            tungstenite::Message::Ping(_)
            | tungstenite::Message::Pong(_)
            | tungstenite::Message::Frame(_) => return None,
        })
    }

    /// The frame the message is sent as.
    fn frame(self) -> tungstenite::Message {
        match self {
            Message::Binary(bytes) => tungstenite::Message::Binary(bytes),
            Message::Text(text) => tungstenite::Message::Text(text.into()),
            Message::Close(close) => tungstenite::Message::Close(close.map(|close| CloseFrame {
                code: CloseCode::from(close.code),
                reason: close.reason.into(),
            })),
        }
    }
}

impl Stream for WebSocket {
    type Item = Result<Message, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            let frame = match ready!(Pin::new(&mut self.socket).poll_next(cx)) {
                None => return Poll::Ready(None),
                Some(Err(_)) if self.closed => return Poll::Ready(None),
                Some(Err(e)) => return Poll::Ready(Some(Err(Self::failed(e)))),
                Some(Ok(frame)) => frame,
            };
            self.closed |= frame.is_close();
            if let Some(message) = Message::read(frame) {
                return Poll::Ready(Some(Ok(message)));
            }
        }
    }
}

impl Sink<Message> for WebSocket {
    type Error = Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        Pin::new(&mut self.socket)
            .poll_ready(cx)
            .map_err(Self::failed)
    }

    fn start_send(mut self: Pin<&mut Self>, message: Message) -> Result<(), Error> {
        Pin::new(&mut self.socket)
            .start_send(message.frame())
            .map_err(Self::failed)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        Pin::new(&mut self.socket)
            .poll_flush(cx)
            .map_err(Self::failed)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        Pin::new(&mut self.socket)
            .poll_close(cx)
            .map_err(Self::failed)
    }
}
