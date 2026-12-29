//! Both ends together: what a client and a server share, each test run once over TCP and once
//! over an in-memory HTTP/2 connection as stdio serves one. What only one transport has, such
//! as the credentials sent over TCP, is tested where it is written.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU32, Ordering::SeqCst},
};

use ::http::{
    HeaderMap, HeaderName, HeaderValue, Method, StatusCode,
    header::{ACCEPT, CONTENT_TYPE, RETRY_AFTER},
};
use axum::{
    Json, Router,
    extract::{Path, State},
    response::IntoResponse as _,
    routing::{any, get, post, put},
};
use futures_util::StreamExt as _;
use rstest::rstest;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use bytes::Bytes;

use crate::{Auth, Client, Error, full, segments, serve_tcp, sse, webdav};

/// A transport a test's router is served over, and its client asks over.
#[derive(Clone, Copy)]
enum Over {
    Tcp,
    Stdio,
}

use Over::{Stdio, Tcp};

impl Over {
    /// A client of `router`, served over this transport: on this machine's loopback, or over
    /// an in-memory pipe as a spawned server's stdin and stdout are.
    async fn client(self, router: Router) -> Client {
        match self {
            Tcp => {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}/", listener.local_addr().unwrap());
                tokio::spawn(serve_tcp(router, listener));
                Client::connect(&url, Auth::None).unwrap()
            }
            Stdio => Client::embed(router),
        }
    }
}

/// An entry of the tests' logs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[allow(dead_code)]
enum Line {
    Stdout(String),
    End { code: i32 },
}
/// GET, POST, PUT, PATCH and DELETE carry JSON there and back.
#[rstest]
#[tokio::test]
async fn json_methods(#[values(Tcp, Stdio)] over: Over) {
    let echo = |method: Method, body: axum::body::Bytes| async move {
        let sent = serde_json::from_slice::<Value>(&body).ok();
        Json(json!({"method": method.as_str(), "sent": sent}))
    };
    let client = over.client(Router::new().route("/echo", any(echo))).await;
    let sent = json!({"cmd": ["ls", "-l"]});
    assert_eq!(
        client
            .get::<Value>("/echo", HeaderMap::new())
            .await
            .unwrap(),
        json!({"method": "GET", "sent": null})
    );
    assert_eq!(
        client
            .post::<Value>("/echo", HeaderMap::new(), &sent)
            .await
            .unwrap(),
        json!({"method": "POST", "sent": sent})
    );
    assert_eq!(
        client
            .put::<Value>("/echo", HeaderMap::new(), &sent)
            .await
            .unwrap(),
        json!({"method": "PUT", "sent": sent})
    );
    assert_eq!(
        client
            .patch::<Value>("/echo", HeaderMap::new(), &sent)
            .await
            .unwrap(),
        json!({"method": "PATCH", "sent": sent})
    );
    client
        .post_empty("/echo", HeaderMap::new(), &sent)
        .await
        .unwrap();
    client.delete("/echo", HeaderMap::new()).await.unwrap();
    client.close().await;
}
/// A non-2xx answer becomes `Error::Status` with the server's `code` and `message`.
#[rstest]
#[tokio::test]
async fn error_response(#[values(Tcp, Stdio)] over: Over) {
    let router = Router::new().route(
        "/volumes/{name}",
        get(|| async {
            let body = json!({"error": {"code": "not_found", "message": "none"}});
            (StatusCode::NOT_FOUND, Json(body))
        }),
    );
    let client = over.client(router).await;
    let error = client
        .get::<String>("/volumes/nothing", HeaderMap::new())
        .await
        .unwrap_err();
    let Error::Status(404, message, _) = &error else {
        panic!("not a 404: {error:?}");
    };
    assert_eq!(message, "not_found: none");
    assert_eq!(error.code(), Some("not_found"));
}
/// A request's headers are sent with it, and with no other.
#[rstest]
#[tokio::test]
async fn headers(#[values(Tcp, Stdio)] over: Over) {
    let project = HeaderName::from_static("x-project");
    let named = project.clone();
    let router = Router::new().route(
        "/project",
        get(move |headers: HeaderMap| async move {
            let named = headers.get(named).map(|v| v.to_str().unwrap().to_owned());
            Json(named)
        }),
    );
    let client = over.client(router).await;
    let demo = HeaderMap::from_iter([(project, HeaderValue::from_static("demo"))]);
    let asked = client.get::<Option<String>>("/project", demo).await;
    assert_eq!(asked.unwrap().as_deref(), Some("demo"));
    let asked = client
        .get::<Option<String>>("/project", HeaderMap::new())
        .await;
    assert_eq!(asked.unwrap(), None);
}
/// A path's segments are percent-encoded on the way and arrive decoded, with the query.
#[rstest]
#[tokio::test]
async fn path_and_query(#[values(Tcp, Stdio)] over: Over) {
    let echo = |Path(path): Path<String>, uri: ::http::Uri| async move {
        Json(json!({"path": path, "query": uri.query()}))
    };
    let client = over
        .client(Router::new().route("/files/{*path}", get(echo)))
        .await;
    let path = format!("/files/{}?depth=1", segments("dir/a b#한글.txt"));
    assert_eq!(
        client.get::<Value>(&path, HeaderMap::new()).await.unwrap(),
        json!({"path": "dir/a b#한글.txt", "query": "depth=1"})
    );
}

/// A body of a few megabytes, far past any buffer on the way, arrives whole in both
/// directions.
#[rstest]
#[tokio::test]
async fn large_body(#[values(Tcp, Stdio)] over: Over) {
    let echo = |body: axum::body::Bytes| async move { body };
    let router = Router::new()
        .route("/echo", post(echo))
        .layer(axum::extract::DefaultBodyLimit::disable());
    let client = over.client(router).await;
    let sent = "0123456789abcdef".repeat(256 * 1024);
    let echoed = client
        .post::<String>("/echo", HeaderMap::new(), &sent)
        .await
        .unwrap();
    assert!(echoed == sent, "{} bytes of {}", echoed.len(), sent.len());
}

/// Requests sent at once are in flight together, not one after another, and each gets its
/// own answer.
#[rstest]
#[tokio::test]
async fn concurrent_requests(#[values(Tcp, Stdio)] over: Over) {
    let in_flight = Arc::new((AtomicU32::new(0), AtomicU32::new(0)));
    let slow = |State(in_flight): State<Arc<(AtomicU32, AtomicU32)>>, Path(n): Path<u32>| async move {
        let (now, most) = &*in_flight;
        most.fetch_max(now.fetch_add(1, SeqCst) + 1, SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        now.fetch_sub(1, SeqCst);
        Json(n)
    };
    let router = Router::new()
        .route("/slow/{n}", get(slow))
        .with_state(in_flight.clone());
    let client = &over.client(router).await;
    let answers = futures_util::future::join_all((0..16u32).map(|n| async move {
        client
            .get::<u32>(&format!("/slow/{n}"), HeaderMap::new())
            .await
    }))
    .await;
    for (n, answer) in (0..16u32).zip(answers) {
        assert_eq!(answer.unwrap(), n);
    }
    assert!(in_flight.1.load(SeqCst) > 1, "one at a time");
}

/// A 401 or a 403 is an error with its status, from `send` too.
#[rstest]
#[tokio::test]
async fn unauthorized(#[values(Tcp, Stdio)] over: Over) {
    let router = Router::new()
        .route("/401", get(|| async { StatusCode::UNAUTHORIZED }))
        .route("/403", get(|| async { StatusCode::FORBIDDEN }));
    let client = over.client(router).await;
    for status in [401, 403] {
        let path = format!("/{status}");
        let error = client
            .get::<Value>(&path, HeaderMap::new())
            .await
            .unwrap_err();
        assert_eq!(error.status(), Some(status), "{error:?}");
        let request = ::http::Request::get(&path).body(full("")).unwrap();
        let error = client.send(request).await.unwrap_err();
        assert_eq!(error.status(), Some(status), "{error:?}");
    }
}

/// Whether a job's log goes on after `last`, the last event a response sent: not after its
/// `end`, and where the response sent none, while the job at `job` runs.
fn job_goes_on<'a>(
    client: &'a Client,
    job: &'a str,
) -> impl FnMut(Option<&sse::Event<Line>>) -> futures_util::future::BoxFuture<'a, Result<bool, Error>>
+ Send
+ 'a {
    move |last| {
        let ended = last.map(|event| matches!(event.data, Line::End { .. }));
        Box::pin(async move {
            match ended {
                Some(ended) => Ok(!ended),
                None => {
                    let job: Value = client.get(job, HeaderMap::new()).await?;
                    Ok(job["running"] == true)
                }
            }
        })
    }
}

/// Events kept by `sse::Log` are read by `sse::events` one by one as they are pushed, to the
/// last; and from after a given one.
#[rstest]
#[tokio::test]
async fn event_stream(#[values(Tcp, Stdio)] over: Over) {
    let log = sse::Log::new(100, Line::Stdout("...".into()));
    let events = |State(log): State<Arc<sse::Log<Line>>>, headers: HeaderMap| async move {
        (
            [(CONTENT_TYPE, "text/event-stream")],
            axum::body::Body::from_stream(log.events(&headers)),
        )
    };
    let router = Router::new()
        .route("/jobs/j/events", get(events))
        .with_state(log.clone());
    let client = over.client(router).await;

    log.push(Line::Stdout("a".into()));
    let read_once = |_: Option<&sse::Event<Line>>| async { Ok(false) };
    let mut entries = std::pin::pin!(sse::events::<Line, _, _>(
        &client,
        "/jobs/j/events".into(),
        HeaderMap::new(),
        None,
        read_once,
    ));
    let first = entries.next().await.unwrap().unwrap();
    assert_eq!((first.id, first.data), (1, Line::Stdout("a".into())));
    // Written while the stream is open.
    log.push(Line::Stdout("b".into()));
    let second = entries.next().await.unwrap().unwrap();
    assert_eq!((second.id, second.data), (2, Line::Stdout("b".into())));
    log.end(Line::End { code: 0 }, || ());
    let last = entries.next().await.unwrap().unwrap();
    assert_eq!((last.id, last.data), (3, Line::End { code: 0 }));
    assert!(entries.next().await.is_none());

    let after_1 = sse::events::<Line, _, _>(
        &client,
        "/jobs/j/events".into(),
        HeaderMap::new(),
        Some(1),
        read_once,
    );
    let ids: Vec<_> = after_1.map(|entry| entry.unwrap().id).collect().await;
    assert_eq!(ids, [2, 3]);
}

/// Over TCP, an event stream held open leaves the requests beside it unhindered, however few
/// streams the server lets an HTTP/2 connection have at once: here one. So does one asked for
/// beside another type, as a request answered either way asks.
#[rstest]
#[tokio::test]
async fn event_stream_takes_no_stream_of_the_requests(
    #[values("text/event-stream", "text/event-stream, application/json")] accept: &str,
) {
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        server::conn::auto,
        service::TowerToHyperService,
    };

    let log = sse::Log::new(100, Line::Stdout("...".into()));
    let events = |State(log): State<Arc<sse::Log<Line>>>, headers: HeaderMap| async move {
        (
            [(CONTENT_TYPE, "text/event-stream")],
            axum::body::Body::from_stream(log.events(&headers)),
        )
    };
    let router = Router::new()
        .route("/jobs/j/events", get(events))
        .route("/ping", get(|| async { Json(true) }))
        .with_state(log.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let service = TowerToHyperService::new(router.clone());
            tokio::spawn(async move {
                let mut builder = auto::Builder::new(TokioExecutor::new());
                builder.http2().max_concurrent_streams(1);
                let _ = builder
                    .serve_connection_with_upgrades(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    let client = Client::connect(&url, Auth::None).unwrap();

    log.push(Line::Stdout("a".into()));
    let mut asked = HeaderMap::new();
    asked.insert(ACCEPT, accept.parse().unwrap());
    let mut entries = std::pin::pin!(sse::events::<Line, _, _>(
        &client,
        "/jobs/j/events".into(),
        asked,
        None,
        |_: Option<&sse::Event<Line>>| async { Ok(false) },
    ));
    let first = entries.next().await.unwrap().unwrap();
    assert_eq!(first.data, Line::Stdout("a".into()));
    for _ in 0..2 {
        let pinged = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            client.get::<bool>("/ping", HeaderMap::new()),
        )
        .await;
        assert!(matches!(pinged, Ok(Ok(true))), "{pinged:?}");
    }
}

/// A 503 or a 429 is retried, after `Retry-After` or a backoff, until the request succeeds.
#[rstest]
#[tokio::test]
async fn retry_until_ok(#[values(Tcp, Stdio)] over: Over) {
    let asked = Arc::new(AtomicU32::new(0));
    let read = |State(asked): State<Arc<AtomicU32>>| async move {
        match asked.fetch_add(1, SeqCst) {
            0 => (
                StatusCode::SERVICE_UNAVAILABLE,
                [(CONTENT_TYPE, "text/html")],
                "<html>503</html>",
            )
                .into_response(),
            1 => (
                StatusCode::TOO_MANY_REQUESTS,
                [(RETRY_AFTER, "1")],
                Json(json!({"error": {
                    "code": "quota", "message": "slow down", "reason": "requests",
                }})),
            )
                .into_response(),
            _ => Json("read").into_response(),
        }
    };
    let written = |State(asked): State<Arc<AtomicU32>>| async move {
        match asked.fetch_add(1, SeqCst) {
            0 => (
                StatusCode::SERVICE_UNAVAILABLE,
                [(RETRY_AFTER, "1")],
                Json(json!({"error": {"code": "unavailable", "message": "not now"}})),
            )
                .into_response(),
            _ => Json("written").into_response(),
        }
    };
    let router = Router::new()
        .route("/read", get(read))
        .route("/written", put(written))
        .with_state(asked.clone());
    let client = over.client(router).await;
    assert_eq!(
        client
            .get::<String>("/read", HeaderMap::new())
            .await
            .unwrap(),
        "read"
    );
    assert_eq!(asked.swap(0, SeqCst), 3);
    // A `PUT` makes nothing a second sending makes again.
    let written = client
        .put::<String>("/written", HeaderMap::new(), &json!({}))
        .await;
    assert_eq!(written.unwrap(), "written");
    assert_eq!(asked.swap(0, SeqCst), 2);
}
/// A 429 for a quota that waiting does not free (not the request rate) is returned at once.
#[rstest]
#[tokio::test]
async fn no_retry_on_quota(#[values(Tcp, Stdio)] over: Over) {
    let asked = Arc::new(AtomicU32::new(0));
    let quota = |State(asked): State<Arc<AtomicU32>>| async move {
        asked.fetch_add(1, SeqCst);
        (
            StatusCode::TOO_MANY_REQUESTS,
            [(RETRY_AFTER, "30")],
            Json(json!({"error": {
                "code": "quota", "message": "3 sandboxes open", "reason": "sandboxes",
            }})),
        )
    };
    let router = Router::new()
        .route("/quota", get(quota))
        .with_state(asked.clone());
    let client = over.client(router).await;
    let error = client
        .get::<String>("/quota", HeaderMap::new())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Status(429, _, _)), "{error:?}");
    assert_eq!(error.code(), Some("quota"));
    assert_eq!(asked.load(SeqCst), 1);
}
/// A POST answered 503 is retried only when the code is `capacity` (nothing was done);
/// any other 503 may have come after the work started.
#[rstest]
#[tokio::test]
async fn post_retried_only_on_capacity(#[values(Tcp, Stdio)] over: Over) {
    let asked = Arc::new(AtomicU32::new(0));
    let made = |State(asked): State<Arc<AtomicU32>>| async move {
        asked.fetch_add(1, SeqCst);
        (
            StatusCode::SERVICE_UNAVAILABLE,
            [(RETRY_AFTER, "1")],
            Json(json!({"error": {"code": "unavailable", "message": "its machine went away"}})),
        )
    };
    let room = |State(asked): State<Arc<AtomicU32>>| async move {
        match asked.fetch_add(1, SeqCst) {
            0 => (
                StatusCode::SERVICE_UNAVAILABLE,
                [(RETRY_AFTER, "1")],
                Json(json!({"error": {"code": "capacity", "message": "no room yet"}})),
            )
                .into_response(),
            _ => Json("made").into_response(),
        }
    };
    let router = Router::new()
        .route("/made", post(made))
        .route("/room", post(room))
        .with_state(asked.clone());
    let client = over.client(router).await;
    let error = client
        .post::<String>("/made", HeaderMap::new(), &json!({}))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Status(503, _, _)), "{error:?}");
    assert_eq!(asked.swap(0, SeqCst), 1, "made once at most");
    let made = client
        .post::<String>("/room", HeaderMap::new(), &json!({}))
        .await;
    assert_eq!(made.unwrap(), "made");
    assert_eq!(asked.swap(0, SeqCst), 2, "nothing made: sent again");
}
/// After a 503 that says nothing of what was done, only repeatable requests are retried:
/// not a MOVE, not a conditional PUT; a DELETE is, and a 404 on its retry counts as done.
/// `capacity` retries any method.
#[rstest]
#[tokio::test]
async fn retry_only_if_repeatable(#[values(Tcp, Stdio)] over: Over) {
    let asked = Arc::new(AtomicU32::new(0));
    // A proxy's page, which says nothing of what was done.
    let page = (
        StatusCode::SERVICE_UNAVAILABLE,
        [("content-type", "text/html")],
        "<html>503</html>",
    );
    let always = move |State(asked): State<Arc<AtomicU32>>| async move {
        asked.fetch_add(1, SeqCst);
        page
    };
    let gone = move |State(asked): State<Arc<AtomicU32>>| async move {
        match asked.fetch_add(1, SeqCst) {
            0 => page.into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        }
    };
    let room = |State(asked): State<Arc<AtomicU32>>| async move {
        match asked.fetch_add(1, SeqCst) {
            0 => (
                StatusCode::SERVICE_UNAVAILABLE,
                [(RETRY_AFTER, "1")],
                Json(json!({"error": {"code": "capacity", "message": "no room yet"}})),
            )
                .into_response(),
            _ => StatusCode::CREATED.into_response(),
        }
    };
    let router = Router::new()
        .route("/always", any(always))
        .route("/gone", any(gone))
        .route("/room", any(room))
        .with_state(asked.clone());
    let client = over.client(router).await;

    let moved = ::http::Request::builder()
        .method("MOVE")
        .uri("/always")
        .header("Destination", "/to");
    let answered = client.send(moved.body(full("")).unwrap()).await.unwrap();
    assert_eq!(answered.status(), 503);
    assert_eq!(asked.swap(0, SeqCst), 1, "a MOVE goes once");

    let conditional = ::http::Request::put("/always").header("If-None-Match", "*");
    let answered = client
        .send(conditional.body(full("")).unwrap())
        .await
        .unwrap();
    assert_eq!(answered.status(), 503);
    assert_eq!(asked.swap(0, SeqCst), 1, "a PUT with a condition goes once");

    client.delete("/gone", HeaderMap::new()).await.unwrap();
    assert_eq!(asked.swap(0, SeqCst), 2, "a DELETE goes again");

    let moved = ::http::Request::builder()
        .method("MOVE")
        .uri("/room")
        .header("Destination", "/to");
    let answered = client.send(moved.body(full("")).unwrap()).await.unwrap();
    assert_eq!(answered.status(), 201);
    assert_eq!(asked.swap(0, SeqCst), 2, "nothing done: sent again");
}
/// An event stream cut mid-way: over TCP the client reconnects with `Last-Event-ID`, past a
/// proxy's 502, and reads to the end; over stdio the cut is an error at once.
#[rstest]
#[tokio::test]
async fn events_resume_after_disconnect(#[values(Tcp, Stdio)] over: Over) {
    // The `Last-Event-ID` of each request.
    let asked = Arc::new(Mutex::new(Vec::new()));
    let log = |State(asked): State<Arc<Mutex<Vec<Option<String>>>>>, headers: HeaderMap| async move {
        let after = headers
            .get("last-event-id")
            .map(|v| v.to_str().unwrap().to_owned());
        let opened = {
            let mut asked = asked.lock().unwrap();
            asked.push(after);
            asked.len()
        };
        let sse = [(CONTENT_TYPE, "text/event-stream")];
        match opened {
            1 => {
                let sent = "id: 1\ndata: {\"stdout\":\"a\"}\n\nid: 2\ndata: {\"stdout\":\"b\"}\n\n";
                // Cut a moment after what was sent, once that has reached the client.
                let cut = futures_util::stream::once(async {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    Err(std::io::Error::other("cut"))
                });
                let body = futures_util::stream::iter([Ok(sent)]).chain(cut);
                (sse, axum::body::Body::from_stream(body)).into_response()
            }
            2 => (
                StatusCode::BAD_GATEWAY,
                [(CONTENT_TYPE, "text/html")],
                "<html><body><h1>502 Bad Gateway</h1></body></html>",
            )
                .into_response(),
            _ => (
                sse,
                "id: 3\ndata: {\"stdout\":\"c\"}\n\nid: 4\ndata: {\"end\":{\"code\":0}}\n\n",
            )
                .into_response(),
        }
    };
    let router = Router::new()
        .route("/log", get(log))
        .with_state(asked.clone());
    let client = over.client(router).await;
    let read: Vec<_> = sse::events(
        &client,
        "/log".into(),
        HeaderMap::new(),
        None,
        job_goes_on(&client, "/job"),
    )
    .map(|entry| entry.map(|entry| entry.id))
    .collect()
    .await;
    let again = Some("2".to_owned());
    match over {
        Tcp => {
            assert!(matches!(read[..], [Ok(1), Ok(2), Ok(3), Ok(4)]), "{read:?}");
            assert_eq!(*asked.lock().unwrap(), [None, again.clone(), again]);
        }
        Stdio => {
            assert!(
                matches!(read[..], [Ok(1), Ok(2), Err(Error::Transport(_))]),
                "{read:?}"
            );
            assert_eq!(*asked.lock().unwrap(), [None]);
        }
    }
}
/// An event stream the server closes is opened again after the last event read where `reopen`
/// says there is more: a job's log closed before its `end` reads on, ends with the job's 404 if
/// the job was removed, waits while the job runs, and stops at once if the log had ended.
#[rstest]
#[tokio::test]
async fn events_reopen_after_early_end(#[values(Tcp, Stdio)] over: Over) {
    // Each request for a log: its job, and the `Last-Event-ID` it came with.
    let asked = Arc::new(Mutex::new(Vec::new()));
    let events = |State(asked): State<Arc<Mutex<Vec<String>>>>,
                  Path(job): Path<String>,
                  headers: HeaderMap| async move {
        let after = headers
            .get("last-event-id")
            .map_or("-", |v| v.to_str().unwrap());
        let opened = {
            let mut asked = asked.lock().unwrap();
            asked.push(format!("{job} after {after}"));
            asked.iter().filter(|a| a.starts_with(&job)).count()
        };
        let sse = [(CONTENT_TYPE, "text/event-stream")];
        let a = "id: 1\ndata: {\"stdout\":\"a\"}\n\n";
        let b = "id: 2\ndata: {\"stdout\":\"b\"}\n\n";
        let end = "id: 3\ndata: {\"end\":{\"code\":0}}\n\n";
        match (job.as_str(), opened) {
            ("cut", 1) => (sse, [a, b].concat()).into_response(),
            ("cut", _) => (sse, end).into_response(),
            ("removed", 1) => (sse, a).into_response(),
            ("waiting", 1) | ("ended", _) => (sse, "").into_response(),
            ("waiting", _) => (sse, [a, b, end].concat()).into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        }
    };
    let job = |Path(job): Path<String>| async move {
        match job.as_str() {
            "removed" => StatusCode::NOT_FOUND.into_response(),
            _ => Json(json!({"id": job, "running": job == "waiting"})).into_response(),
        }
    };
    let router = Router::new()
        .route("/jobs/{job}", get(job))
        .route("/jobs/{job}/events", get(events))
        .with_state(asked.clone());
    let client = over.client(router).await;

    // Each job's log, read from after an entry or from its start: the ids it gave, or the
    // status it ended with.
    for (job, after, read) in [
        ("cut", None, vec![Ok(1), Ok(2), Ok(3)]),
        ("removed", None, vec![Ok(1), Err(Some(404))]),
        ("waiting", None, vec![Ok(1), Ok(2), Ok(3)]),
        ("ended", Some(3), vec![]),
    ] {
        let at = format!("/jobs/{job}");
        let entries: Vec<_> = sse::events(
            &client,
            format!("{at}/events"),
            HeaderMap::new(),
            after,
            job_goes_on(&client, &at),
        )
        .map(|entry| entry.map(|entry| entry.id).map_err(|e| e.status()))
        .collect()
        .await;
        assert_eq!(entries, read, "{job}");
    }
    assert_eq!(
        *asked.lock().unwrap(),
        [
            "cut after -",
            "cut after 2",
            "removed after -",
            "removed after 1",
            "waiting after -",
            "waiting after -",
            "ended after 3",
        ]
    );
}

/// A WebSocket carries messages both ways, with the subprotocol offered and the headers given:
/// over TCP, a connection of its own upgraded from HTTP/1.1, and over stdio, a stream of the
/// HTTP/2 connection. The server closing it ends its stream.
#[rstest]
#[tokio::test]
async fn websocket(#[values(Tcp, Stdio)] over: Over) {
    use axum::extract::ws::{Message as Ws, WebSocketUpgrade};
    use futures_util::SinkExt as _;

    use crate::websocket::{Close, Message};

    let echo = |version: ::http::Version, upgrade: WebSocketUpgrade, headers: HeaderMap| async move {
        let project = headers["x-project"].to_str().unwrap().to_owned();
        upgrade
            .protocols(["tcp"])
            .on_upgrade(move |mut socket| async move {
                let protocol = socket.protocol().map(|p| p.to_str().unwrap().to_owned());
                let said = format!("{project} {version:?} {}", protocol.unwrap_or_default());
                socket.send(Ws::Text(said.into())).await.unwrap();
                while let Some(Ok(Ws::Binary(bytes))) = socket.recv().await {
                    if bytes.is_empty() {
                        break;
                    }
                    socket.send(Ws::Binary(bytes)).await.unwrap();
                }
                let close = axum::extract::ws::CloseFrame {
                    code: 1000,
                    reason: "done".into(),
                };
                let _ = socket.send(Ws::Close(Some(close))).await;
            })
    };
    let version = match over {
        Tcp => "HTTP/1.1",
        Stdio => "HTTP/2.0",
    };
    // Over stdio, an extended CONNECT is a CONNECT, not a GET.
    let client = over.client(Router::new().route("/echo", any(echo))).await;
    let project = HeaderMap::from_iter([(
        HeaderName::from_static("x-project"),
        HeaderValue::from_static("p"),
    )]);

    let mut socket = client
        .websocket("/echo", project.clone(), Some("tcp"))
        .await
        .unwrap();
    assert_eq!(socket.protocol(), Some("tcp"));
    let said = socket.next().await.unwrap().unwrap();
    assert_eq!(said, Message::Text(format!("p {version} tcp")));
    socket.send(Message::Binary("hi".into())).await.unwrap();
    assert_eq!(
        socket.next().await.unwrap().unwrap(),
        Message::Binary("hi".into())
    );
    socket.send(Message::Binary("".into())).await.unwrap();
    let close = Close {
        code: 1000,
        reason: "done".into(),
    };
    assert_eq!(
        socket.next().await.unwrap().unwrap(),
        Message::Close(Some(close))
    );
    let after = socket.next().await;
    assert!(after.is_none(), "{after:?}");

    // Of several offered, the one the server takes; none where it takes none of them.
    for (offered, chosen) in [("tcp.v2, tcp", Some("tcp")), ("tcp.v2", None)] {
        let mut socket = client
            .websocket("/echo", project.clone(), Some(offered))
            .await
            .unwrap();
        assert_eq!(socket.protocol(), chosen);
        let said = socket.next().await.unwrap().unwrap();
        let chosen = chosen.unwrap_or_default();
        assert_eq!(said, Message::Text(format!("p {version} {chosen}")));
    }

    // Two at once: over TCP, a connection each; over stdio, on the one connection.
    let mut first = client
        .websocket("/echo", project.clone(), None)
        .await
        .unwrap();
    let mut second = client
        .websocket("/echo", project.clone(), None)
        .await
        .unwrap();
    for socket in [&mut first, &mut second] {
        assert_eq!(
            socket.next().await.unwrap().unwrap(),
            Message::Text(format!("p {version} "))
        );
    }
    second.send(Message::Binary("2".into())).await.unwrap();
    first.send(Message::Binary("1".into())).await.unwrap();
    assert_eq!(
        first.next().await.unwrap().unwrap(),
        Message::Binary("1".into())
    );
    assert_eq!(
        second.next().await.unwrap().unwrap(),
        Message::Binary("2".into())
    );
}

/// A WebSocket the server refuses is the refusal, with its status and code, as a request's.
#[rstest]
#[tokio::test]
async fn websocket_refused(#[values(Tcp, Stdio)] over: Over) {
    let refuse = || async {
        let body = json!({"error": {"code": "not_found", "message": "no such port"}});
        (StatusCode::NOT_FOUND, Json(body))
    };
    let router = Router::new()
        .route("/gone", any(refuse))
        .route("/401", any(|| async { StatusCode::UNAUTHORIZED }));
    let client = over.client(router).await;
    let Err(refused) = client.websocket("/gone", HeaderMap::new(), None).await else {
        panic!("opened");
    };
    assert_eq!(refused.status(), Some(404));
    assert_eq!(refused.code(), Some("not_found"));
    let Err(refused) = client.websocket("/401", HeaderMap::new(), None).await else {
        panic!("opened");
    };
    assert_eq!(refused.status(), Some(401));
}

/// Files kept in memory, served over WebDAV: each file's tag is the write that made it.
#[derive(Clone, Default)]
struct Memory(Arc<Mutex<Nodes>>);

#[derive(Default)]
struct Nodes {
    /// Every file and directory but the root, by path.
    nodes: std::collections::BTreeMap<String, Node>,
    writes: u64,
}

enum Node {
    Dir,
    File { data: Vec<u8>, write: u64 },
}

impl Nodes {
    fn meta(&self, path: &str) -> std::io::Result<webdav::Meta> {
        let (is_dir, size, etag) = match self.nodes.get(path) {
            _ if path.is_empty() => (true, 0, None),
            Some(Node::Dir) => (true, 0, None),
            Some(Node::File { data, write }) => (false, data.len(), Some(format!("\"{write}\""))),
            None => return Err(std::io::ErrorKind::NotFound.into()),
        };
        Ok(webdav::Meta {
            is_dir,
            size: size as u64,
            modified: None,
            etag,
        })
    }

    /// That the directory `path` would go in is there.
    fn parent_of(&self, path: &str) -> std::io::Result<()> {
        let parent = path.rsplit_once('/').map_or("", |(dir, _)| dir);
        match self.meta(parent)?.is_dir {
            true => Ok(()),
            false => Err(std::io::ErrorKind::NotADirectory.into()),
        }
    }

    /// The paths of `path` and all under it.
    fn under(&self, path: &str) -> Vec<String> {
        let inside = format!("{path}/");
        let keys = self.nodes.keys();
        keys.filter(|key| *key == path || key.starts_with(&inside))
            .cloned()
            .collect()
    }
}

impl webdav::Filesystem for Memory {
    async fn stat(&self, path: &str) -> std::io::Result<webdav::Meta> {
        self.0.lock().unwrap().meta(path)
    }

    async fn read_dir(&self, path: &str) -> std::io::Result<Vec<webdav::Entry>> {
        let nodes = self.0.lock().unwrap();
        if !nodes.meta(path)?.is_dir {
            return Err(std::io::ErrorKind::NotADirectory.into());
        }
        let prefix = match path {
            "" => String::new(),
            dir => format!("{dir}/"),
        };
        let names = nodes.nodes.keys().filter_map(|key| {
            let name = key.strip_prefix(&prefix)?;
            (!name.contains('/')).then(|| (name.to_owned(), key))
        });
        Ok(names
            .map(|(name, key)| webdav::Entry {
                name,
                meta: nodes.meta(key).unwrap(),
            })
            .collect())
    }

    async fn read(&self, path: &str, offset: u64, len: u64) -> std::io::Result<Bytes> {
        match self.0.lock().unwrap().nodes.get(path) {
            Some(Node::File { data, .. }) => {
                let start = (offset as usize).min(data.len());
                let end = start.saturating_add(len as usize).min(data.len());
                Ok(Bytes::copy_from_slice(&data[start..end]))
            }
            Some(Node::Dir) => Err(std::io::ErrorKind::IsADirectory.into()),
            None => Err(std::io::ErrorKind::NotFound.into()),
        }
    }

    async fn create(&self, path: &str) -> std::io::Result<()> {
        let mut nodes = self.0.lock().unwrap();
        nodes.parent_of(path)?;
        nodes.writes += 1;
        let write = nodes.writes;
        let file = Node::File {
            data: Vec::new(),
            write,
        };
        nodes.nodes.insert(path.to_owned(), file);
        Ok(())
    }

    async fn write(&self, path: &str, offset: u64, written: Bytes) -> std::io::Result<()> {
        let mut nodes = self.0.lock().unwrap();
        nodes.writes += 1;
        let writes = nodes.writes;
        let Some(Node::File { data, write }) = nodes.nodes.get_mut(path) else {
            return Err(std::io::ErrorKind::NotFound.into());
        };
        let end = offset as usize + written.len();
        data.resize(data.len().max(end), 0);
        data[offset as usize..end].copy_from_slice(&written);
        *write = writes;
        Ok(())
    }

    async fn create_dir(&self, path: &str) -> std::io::Result<()> {
        let mut nodes = self.0.lock().unwrap();
        nodes.parent_of(path)?;
        if nodes.meta(path).is_ok() {
            return Err(std::io::ErrorKind::AlreadyExists.into());
        }
        nodes.nodes.insert(path.to_owned(), Node::Dir);
        Ok(())
    }

    async fn remove_file(&self, path: &str) -> std::io::Result<()> {
        match self.0.lock().unwrap().nodes.remove(path) {
            Some(_) => Ok(()),
            None => Err(std::io::ErrorKind::NotFound.into()),
        }
    }

    async fn remove_dir(&self, path: &str) -> std::io::Result<()> {
        let mut nodes = self.0.lock().unwrap();
        if nodes.under(path).len() > 1 {
            return Err(std::io::ErrorKind::DirectoryNotEmpty.into());
        }
        match nodes.nodes.remove(path) {
            Some(_) => Ok(()),
            None => Err(std::io::ErrorKind::NotFound.into()),
        }
    }

    async fn rename(&self, from: &str, to: &str) -> std::io::Result<()> {
        let mut nodes = self.0.lock().unwrap();
        nodes.meta(from)?;
        nodes.parent_of(to)?;
        for key in nodes.under(from) {
            let node = nodes.nodes.remove(&key).unwrap();
            nodes
                .nodes
                .insert(format!("{to}{}", &key[from.len()..]), node);
        }
        Ok(())
    }

    async fn copy(&self, from: &str, to: &str) -> std::io::Result<()> {
        let mut nodes = self.0.lock().unwrap();
        nodes.parent_of(to)?;
        let Some(Node::File { data, .. }) = nodes.nodes.get(from) else {
            return Err(std::io::ErrorKind::NotFound.into());
        };
        let data = data.clone();
        nodes.writes += 1;
        let write = nodes.writes;
        nodes
            .nodes
            .insert(to.to_owned(), Node::File { data, write });
        Ok(())
    }
}

/// A client of `files`, served over WebDAV under `/files` by `over`.
async fn webdav_client(over: Over, files: Memory) -> Client {
    let serve = move |request: axum::extract::Request| {
        let files = files.clone();
        async move { webdav::serve("/files", files, request).await }
    };
    // Every path, so one outside the files reaches `serve` too, which refuses it.
    over.client(Router::new().fallback(serve)).await
}

/// What a client asks of the files a server serves, from writing and reading one to moving a
/// directory of them, and what a server leaves of a write: the file whole, and nothing beside.
#[rstest]
#[tokio::test]
async fn webdav_files(#[values(Tcp, Stdio)] over: Over) {
    let memory = Memory::default();
    let client = webdav_client(over, memory.clone()).await;
    let files = client.webdav("/files", HeaderMap::new());

    files.write("a b.txt", "hello", None).await.unwrap();
    assert_eq!(files.read_text("a b.txt").await.unwrap(), "hello");
    assert_eq!(files.read("a b.txt", 1, Some(3)).await.unwrap(), "ell");
    assert_eq!(files.read("a b.txt", 2, None).await.unwrap(), "llo");
    let meta = files.stat("a b.txt").await.unwrap();
    assert_eq!((meta.is_dir, meta.size), (false, 5));
    assert!(files.is_file("a b.txt").await.unwrap());
    assert!(!files.exists("none").await.unwrap());

    // A body of many pieces lands whole.
    let big: Bytes = (0..(600u32 << 10))
        .map(|i| i as u8)
        .collect::<Vec<_>>()
        .into();
    files.write("big", big.clone(), None).await.unwrap();
    assert_eq!(files.read("big", 0, None).await.unwrap(), big);

    files.create_dir_all("x/y/z").await.unwrap();
    files.create_dir_all("x/y").await.unwrap();
    assert!(files.is_dir("x/y/z").await.unwrap());
    files.copy("a b.txt", "x/y/copy", false).await.unwrap();
    files.rename("x", "moved", false).await.unwrap();
    assert_eq!(files.read_text("moved/y/copy").await.unwrap(), "hello");
    let mut names: Vec<_> = files.read_dir("").await.unwrap();
    names.sort_by(|a, b| a.name.cmp(&b.name));
    let names: Vec<_> = names
        .iter()
        .map(|e| (e.name.as_str(), e.meta.is_dir))
        .collect();
    assert_eq!(names, [("a b.txt", false), ("big", false), ("moved", true)]);

    // Something there already is not moved over unless asked.
    let refused = files.rename("big", "a b.txt", false).await.unwrap_err();
    assert_eq!(refused.status(), Some(412), "{refused}");
    files.rename("big", "a b.txt", true).await.unwrap();
    assert_eq!(files.stat("a b.txt").await.unwrap().size, big.len() as u64);

    files.remove("moved", false).await.unwrap();
    assert!(!files.exists("moved").await.unwrap());
    files.remove("moved", true).await.unwrap();
    let refused = files.remove("moved", false).await.unwrap_err();
    assert_eq!(refused.status(), Some(404), "{refused}");

    // Under a directory that is not there: refused before the body is read, nothing left.
    let refused = files.write("no/file", "x", None).await.unwrap_err();
    assert_eq!(refused.status(), Some(409), "{refused}");
    let left: Vec<_> = memory.0.lock().unwrap().nodes.keys().cloned().collect();
    assert_eq!(left, ["a b.txt"]);

    // The root is the server's, removed through what serves it.
    let root = client.webdav("/files/", HeaderMap::new());
    let refused = root.remove("", false).await.unwrap_err();
    assert_eq!(refused.status(), Some(403), "{refused}");
    assert_eq!(refused.code(), Some("forbidden"));
}

/// A write with `If-Match` goes only over the file it names, and `serve` refuses what would
/// write part of a file or list a directory by `GET`.
#[rstest]
#[tokio::test]
async fn webdav_refusals(#[values(Tcp, Stdio)] over: Over) {
    let client = webdav_client(over, Memory::default()).await;
    let files = client.webdav("/files", HeaderMap::new());

    files.write("a", "one", None).await.unwrap();
    let read = files.stat("a").await.unwrap().etag.unwrap();
    files.write("a", "two", Some(&read)).await.unwrap();
    let refused = files.write("a", "three", Some(&read)).await.unwrap_err();
    assert_eq!(refused.status(), Some(412), "{refused}");
    assert_eq!(files.read_text("a").await.unwrap(), "two");
    let now = files.stat("a").await.unwrap().etag.unwrap();
    files.write("a", "three", Some(&now)).await.unwrap();

    let send = |method: &str, path: &str, header: Option<(&str, &str)>| {
        let mut request = http::Request::builder().method(method).uri(path);
        if let Some((name, value)) = header {
            request = request.header(name, value);
        }
        let body = if method == "GET" { "" } else { "x" };
        client.send(request.body(full(body)).unwrap())
    };
    let patch = send("PATCH", "/files/a", None).await.unwrap();
    assert_eq!(patch.status(), StatusCode::METHOD_NOT_ALLOWED);
    let allow = patch.headers()["allow"].to_str().unwrap();
    assert!(allow.contains("PUT") && !allow.contains("PATCH"), "{allow}");
    let ranged = send("PUT", "/files/a", Some(("content-range", "bytes 0-0/5")));
    assert_eq!(ranged.await.unwrap().status(), StatusCode::BAD_REQUEST);
    let listed = send("GET", "/files/", None).await.unwrap();
    assert_eq!(listed.status(), StatusCode::METHOD_NOT_ALLOWED);
    let outside = send("GET", "/filesx", None).await.unwrap();
    assert_eq!(outside.status(), StatusCode::BAD_REQUEST);
    assert_eq!(files.read_text("a").await.unwrap(), "three");

    // A `PROPPATCH`, which WebDAV class 1 asks a server for, is answered with the status of
    // each property: none kept here, yet a `207`, not a `501`.
    let proppatch = http::Request::builder()
        .method("PROPPATCH")
        .uri("/files/a")
        .header(CONTENT_TYPE, "application/xml")
        .body(full(
            r#"<?xml version="1.0"?><D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><D:displayname>a</D:displayname></D:prop></D:set></D:propertyupdate>"#,
        ))
        .unwrap();
    let patched = client.send(proppatch).await.unwrap();
    assert_eq!(patched.status(), StatusCode::MULTI_STATUS);
}

/// Two writes with `If-Match` of one file, both checked before their bodies arrive: the first
/// to arrive whole lands, and the other is refused as it would land, leaving the file as the
/// first wrote it.
#[rstest]
#[tokio::test]
async fn webdav_conditional_race(#[values(Tcp, Stdio)] over: Over) {
    use http_body_util::{BodyExt, StreamBody};

    let memory = Memory::default();
    let client = webdav_client(over, memory.clone()).await;
    let files = client.webdav("/files", HeaderMap::new());
    files.write("a", "one", None).await.unwrap();
    let read = files.stat("a").await.unwrap().etag.unwrap();

    // The slow one: its body sent a piece at a time, of a length not known, so it is not
    // gathered by the client first.
    let (pieces, rest) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
    let body = futures_util::stream::unfold(rest, |mut rest| async move {
        let piece = rest.recv().await?;
        Some((Ok(http_body::Frame::data(piece)), rest))
    });
    let request = http::Request::put("/files/a")
        .header("if-match", &read)
        .body(BodyExt::boxed(StreamBody::new(body)))
        .unwrap();
    let slow = tokio::spawn({
        let client = Arc::new(client);
        let sent = Arc::clone(&client);
        async move { (sent.send(request).await, client) }
    });
    pieces.send(Bytes::from("sl")).unwrap();
    // Checked, and opened beside the file.
    let saving = || {
        let nodes = memory.0.lock().unwrap();
        nodes.nodes.keys().any(|key| key.ends_with(".saving"))
    };
    while !saving() {
        tokio::task::yield_now().await;
    }

    let fast = webdav_client(over, memory.clone()).await;
    let fast = fast.webdav("/files", HeaderMap::new());
    fast.write("a", "fast", Some(&read)).await.unwrap();
    pieces.send(Bytes::from("ow")).unwrap();
    drop(pieces);
    let (answered, _client) = slow.await.unwrap();
    let refused = crate::error::refused(answered.unwrap()).await;
    assert_eq!(refused.status(), Some(412), "{refused}");
    assert_eq!(refused.code(), Some("precondition_failed"));
    assert_eq!(fast.read_text("a").await.unwrap(), "fast");
    let left: Vec<_> = memory.0.lock().unwrap().nodes.keys().cloned().collect();
    assert_eq!(left, ["a"]);
}
