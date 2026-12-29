# http-over-x

One HTTP client for a server that is in the same process, a child process, or at a URL.

You write one [axum](https://docs.rs/axum) router and one set of client calls. Where the server runs changes one line at each end:

| Where the server is | Server | Client |
| --- | --- | --- |
| [In the same process](#in-the-same-process) | nothing to run | `Client::embed(router)` |
| [A child process](#a-child-process) | `serve_stdio(router, stdin, stdout)` | `Client::spawn(command)` |
| [At a URL](#at-a-url) | `serve_tcp(router, listener)` | `Client::connect(url, auth)` |

The chapters below all use this router and this request:

```rust
use axum::{Json, Router, routing::post};
use serde_json::{Value, json};

async fn start(Json(args): Json<Value>) -> Json<Value> {
    Json(json!({"id": "j1", "cmd": args["cmd"]}))
}

fn router() -> Router {
    Router::new().route("/jobs", post(start))
}
```

```rust
let job: Value = client.post("/jobs", HeaderMap::new(), &json!({"cmd": ["ls"]})).await?;
```

## In the same process

There is no server to run. The client serves the router itself, over an in-memory pipe. This is how a test reaches its server.

```rust
use http_over_x::Client;

let client = Client::embed(router());
```

`embed` needs the `server` feature. No credentials are sent.

## A child process

The server is its own binary, and it answers over its stdin and stdout:

```rust
use http_over_x::serve_stdio;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    serve_stdio(router(), tokio::io::stdin(), tokio::io::stdout()).await
}
```

The client starts that binary and talks to it:

```rust
use http_over_x::Client;
use std::process::Command;

let client = Client::spawn(Command::new("my-server"))?;
```

The server's stdout is the connection, so its logs go to stderr. No credentials are sent, since the client started the server. Dropping the client kills the server.

## At a URL

The server listens on a socket:

```rust
use http_over_x::serve_tcp;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
    serve_tcp(router(), listener).await // or axum::serve(listener, router()).await
}
```

The client connects to its base URL, with the credentials to send on every request:

```rust
use http_over_x::{Auth, Client};

let client = Client::connect("http://127.0.0.1:8080", Auth::None)?;
```

An `Auth` is one of:

- `Auth::bearer(token)`: a bearer token.
- `Auth::command(program, args)`: a bearer token that a command prints. The command runs again when the token runs out or the server refuses it.
- `Auth::basic(username, password)`: `Authorization: Basic`.
- `Auth::mtls(cert, key)`: a client certificate, in mutual TLS.

`serve_tcp` serves in the clear, and the client refuses to send a token or a password in the clear to another machine. For clients elsewhere, `serve_tls` (the `tls` feature) serves the same router over TLS, with the server's certificate and key in PEM files:

```rust
use http_over_x::{Tls, serve_tls};

// Any client:
serve_tls(router(), listener, &Tls::new("server.pem", "server.key")).await
// Only clients showing a certificate this authority signed, in mutual TLS:
serve_tls(router(), listener, &Tls::new("server.pem", "server.key").client_ca("clients-ca.pem")).await
```

Neither `serve_tcp` nor `serve_tls` checks a token or a password. That is the router's job, as a layer.

## Requests

A request is a path under the server's base, with JSON in and JSON out, and the headers it carries. Any type that `serde` reads or writes works as a body. These calls are the same over all three:

```rust
let job: Value = client.post("/jobs", HeaderMap::new(), &json!({"cmd": ["ls"]})).await?;
let job: Value = client.get("/jobs/j1", HeaderMap::new()).await?;
client.delete("/jobs/j1", HeaderMap::new()).await?;
```

- **Retries.** A `429` or a `503` is sent again after its `Retry-After`, for thirty seconds at most, and only where a second sending is safe.
- **Refusals.** A status outside `2xx` is an `Error::Status` with the server's `code` and `message`.

On the server, extractors, state, layers and middleware work as they do in any axum app. `from_body` reads a JSON body as a handler's args, and its error names the member that was wrong in plain words, such as `cmd: a list, not "ls"`.

axum is not required. `embed`, `serve_stdio` and `serve_tcp` take any `tower::Service` from a request to a response, and a plain function serves through `tower::service_fn`. The requests, responses and headers are the `http` crate's, re-exported as `http_over_x::http`.

## Streaming (SSE)

A server streams to a client over server-sent events: numbered events, each JSON, which a client reads as they come and reads on from after the last it got when the stream breaks. A long-running job's output is one.

The server keeps the events in an `sse::Log` and answers a request for them with its stream, from after the `Last-Event-ID` the request names:

```rust
use std::sync::Arc;

use axum::{body::Body, extract::State, http::{HeaderMap, header::CONTENT_TYPE}, response::IntoResponse};
use http_over_x::sse;
use serde_json::{Value, json};

async fn events(State(log): State<Arc<sse::Log<Value>>>, headers: HeaderMap) -> impl IntoResponse {
    let stream = Body::from_stream(log.events(&headers));
    ([(CONTENT_TYPE, "text/event-stream")], stream)
}

// Keeps 1000 events, then one `truncated` in place of the rest.
let log = sse::Log::new(1000, json!({"truncated": {}}));
let router = Router::new().route("/jobs/j1/events", get(events)).with_state(log.clone());

// As the job runs:
log.push(json!({"stdout": "hello"}));
// The last event: every reader's stream ends after it.
log.end(json!({"end": {"code": 0}}), || ());
```

The client reads them as `sse::Event`s, each its `id` and its `data`:

```rust
use futures_util::StreamExt;

let events = sse::events::<Value, _, _>(&client, "/jobs/j1/events".into(), HeaderMap::new(), None, |_| async { Ok(false) });
let mut events = std::pin::pin!(events);
while let Some(event) = events.next().await {
    let event = event?;
    println!("{}: {}", event.id, event.data);
}
```

Over TCP, a stream whose connection breaks is opened again after the last event read. Where the server ends the stream, the last argument says whether there is more to read: it is given the last event of that response, or `None`, and answers whether to ask again. `|_| async { Ok(false) }` reads one stream to its end; a job's log asks again until its `end` event, and where a response sent nothing, while the job runs. The fourth argument starts a read after a given event.

`sse::read` reads the events of one response that is already open.

## WebSockets

Over TCP, a WebSocket is a connection of its own, upgraded from HTTP/1.1 (RFC 6455), as most servers and proxies take it. Over stdio, where there is one connection, it is a stream of the HTTP/2 connection, opened with an extended CONNECT (RFC 8441). Either way it carries the headers given, and the credentials every request does. The server's route takes any method, since over stdio the opening is a `CONNECT`, not a `GET`:

```rust
use axum::{extract::ws::WebSocketUpgrade, routing::any};

let router = Router::new().route("/echo", any(|upgrade: WebSocketUpgrade| async move {
    upgrade.on_upgrade(|mut socket| async move {
        while let Some(Ok(message)) = socket.recv().await {
            let _ = socket.send(message).await;
        }
    })
}));
```

```rust
use futures_util::{SinkExt, StreamExt};
use http_over_x::websocket::Message;

let mut socket = client.websocket("/echo", HeaderMap::new(), None).await?;
socket.send(Message::Binary("hi".into())).await?;
let echoed = socket.next().await;
```

The last argument is the subprotocol to offer, or several separated by commas, and `socket.protocol()` is the one the server chose.

Over TCP, any WebSocket server works, `axum::serve` too. `serve_stdio` enables extended CONNECT. Not in a browser yet.

## Files (WebDAV)

A server serves files under a path over WebDAV, and a client reads and writes them. Both ends are the `webdav` feature.

The server implements `webdav::Filesystem` over wherever its files are. Here, a directory on disk:

```rust
use std::{io, path::PathBuf};

use bytes::Bytes;
use http_over_x::webdav::{Entry, Filesystem, Meta};
use tokio::{fs, io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt}};

struct Disk(PathBuf);

fn meta(m: std::fs::Metadata) -> Meta {
    Meta { is_dir: m.is_dir(), size: m.len(), modified: m.modified().ok(), etag: None }
}

impl Filesystem for Disk {
    async fn stat(&self, path: &str) -> io::Result<Meta> {
        Ok(meta(fs::metadata(self.0.join(path)).await?))
    }
    async fn read_dir(&self, path: &str) -> io::Result<Vec<Entry>> {
        let mut dir = fs::read_dir(self.0.join(path)).await?;
        let mut entries = Vec::new();
        while let Some(entry) = dir.next_entry().await? {
            let name = entry.file_name().to_string_lossy().into_owned();
            entries.push(Entry { name, meta: meta(entry.metadata().await?) });
        }
        Ok(entries)
    }
    async fn read(&self, path: &str, offset: u64, len: u64) -> io::Result<Bytes> {
        let mut file = fs::File::open(self.0.join(path)).await?;
        file.seek(io::SeekFrom::Start(offset)).await?;
        let mut read = Vec::new();
        file.take(len).read_to_end(&mut read).await?;
        Ok(read.into())
    }
    async fn create(&self, path: &str) -> io::Result<()> {
        fs::File::create(self.0.join(path)).await.map(drop)
    }
    async fn write(&self, path: &str, offset: u64, data: Bytes) -> io::Result<()> {
        let mut file = fs::OpenOptions::new().write(true).open(self.0.join(path)).await?;
        file.seek(io::SeekFrom::Start(offset)).await?;
        file.write_all(&data).await
    }
    async fn create_dir(&self, path: &str) -> io::Result<()> {
        fs::create_dir(self.0.join(path)).await
    }
    async fn remove_file(&self, path: &str) -> io::Result<()> {
        fs::remove_file(self.0.join(path)).await
    }
    async fn remove_dir(&self, path: &str) -> io::Result<()> {
        fs::remove_dir(self.0.join(path)).await
    }
    async fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        fs::rename(self.0.join(from), self.0.join(to)).await
    }
    async fn copy(&self, from: &str, to: &str) -> io::Result<()> {
        fs::copy(self.0.join(from), self.0.join(to)).await.map(drop)
    }
}
```

A path is relative to the files' root, `/`-separated, and the root is `""`. A failure is an `io::Error`, whose kind is answered as WebDAV does: `NotFound` is a `404`, `AlreadyExists` a `405` or `412`, `PermissionDenied` a `403`, and so on.

Each request under the files' path goes to `webdav::serve`, with the path and the filesystem:

```rust
use axum::{extract::Request, routing::any};
use http_over_x::webdav;

async fn files(request: Request) -> impl IntoResponse {
    webdav::serve("/files", Disk("/srv/files".into()), request).await
}

let router = Router::new().route("/files", any(files)).route("/files/{*path}", any(files));
```

`serve` does the rest:

- A `PUT` lands whole. It is written beside its path under a hidden name and renamed over the path once all of it has arrived, or removed if it does not.
- A write with `If-Match` or `If-None-Match` is checked again as it lands, so of two that named one file only one lands. Where more than one server writes the files, `Filesystem::write_lock` holds them for the check.
- A path with `.` or `..`, or outside the files' path, is refused before the filesystem sees it, and so is a `DELETE` or `MOVE` of the root.
- A `PATCH`, or a `PUT` with `Content-Range`, is refused: a file is written whole. A directory is listed with `PROPFIND`, not `GET`.

The client asks for the files at the same path, with the headers to send on each request:

```rust
let files = client.webdav("/files", HeaderMap::new());
files.create_dir_all("notes/2026").await?;
files.write("notes/2026/a.txt", "hello", None).await?;
let text = files.read_text("notes/2026/a.txt").await?;
let entries = files.read_dir("notes").await?;

// Only over the file read: refused with a `412` if another write landed first.
let etag = files.stat("notes/2026/a.txt").await?.etag;
files.write("notes/2026/a.txt", "hello again", etag.as_deref()).await?;
```

`stat`, `exists`, `is_file`, `is_dir`, `read`, `remove`, `rename` and `copy` are the rest.

## The protocol

The two ends share a few conventions, and a server on this crate follows them:

| | |
| --- | --- |
| HTTP | HTTP/2, over TCP and stdio alike: agreed on as TLS opens over `https`, and spoken from the first byte (prior knowledge) over `http` and stdio. Over TCP, an event stream and a WebSocket go on HTTP/1.1 (below). |
| WebSockets | Over TCP, an HTTP/1.1 `Upgrade` (RFC 6455) on a connection of its own. Over stdio, an extended CONNECT (RFC 8441) on the HTTP/2 connection. |
| Bodies | JSON, in and out. |
| Refusals | The status, with `{"error": {"code": "...", "message": "..."}}`. Other members of `error` reach the client as they are. |
| Refused for now | `429` and `503`, with `Retry-After` in seconds. A `429` whose `code` is `quota` with a `reason` other than `requests` is not sent again. A `503` whose `code` is `capacity` says nothing of the request was done. |
| Authentication | Over TCP, `Authorization: Bearer <token>`, `Authorization: Basic <credentials>`, or the client's certificate in mutual TLS. Over stdio, none: the client started the server. |
| Events | A `text/event-stream` of JSON events, each with an `id` counted from `1`. A reader sends `Last-Event-ID` to read on. Over TCP, each on an HTTP/1.1 connection of its own, so that one held open takes none of the HTTP/2 connection's streams. |
| Files | WebDAV (RFC 4918) class 1 under a path, each file written whole by `PUT`. |

## Status

The crate is new, and its API may change.

## License

Apache-2.0. See [LICENSE](LICENSE).
