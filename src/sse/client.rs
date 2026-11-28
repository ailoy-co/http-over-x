//! The client's end: the events a server sends, read as they come, and opened again after the
//! last where the stream breaks.

use futures_util::{Stream, StreamExt};
use http::{HeaderMap, header};
use serde::de::DeserializeOwned;
use sse_stream::SseStream;

use super::Event;
use crate::{Body, Client, Error, error::refused, full};

/// How many times in a row a stream whose connection broke is asked for again, after what was
/// read of it, before the break is the caller's: a server's process replaced, or the connection
/// to it lost, leaves the events still there to read.
const RESUMES: u32 = 5;

/// The events at `path`, asked for with `headers`, each read as a `T`, after the `after`th if
/// given.
///
/// A connection that breaks on the way, over TCP, is opened again after the last event read, up
/// to five times in a row, a little longer apart each time: the server gone for a moment, or a
/// proxy in front of it answering `502` to `504` for it, is as a break. Over stdio, the
/// connection is the server's process, and a break is the caller's at once.
///
/// Where the server ends the stream, `reopen` says whether there is more to read: it is given
/// the last event of that response, `None` for none, and answers whether to ask again after the
/// last event read. Asked again at once where the response sent any; where it sent none, after a
/// wait, as a break is. `|_| async { Ok(false) }` reads one stream to its end.
pub fn events<'a, T, R, Reopening>(
    client: &'a Client,
    path: String,
    headers: HeaderMap,
    after: Option<u64>,
    mut reopen: R,
) -> impl Stream<Item = Result<Event<T>, Error>> + Send + use<'a, T, R, Reopening>
where
    T: DeserializeOwned + Clone + Send + 'a,
    R: FnMut(Option<&Event<T>>) -> Reopening + Send + 'a,
    Reopening: Future<Output = Result<bool, Error>> + Send,
{
    async_stream::try_stream! {
        let mut response = Some(open(client, &path, &headers, after).await?);
        let (mut after, mut broken) = (after, 0);
        loop {
            let opened = match response.take() {
                Some(opened) => Ok(opened),
                None => open(client, &path, &headers, after).await,
            };
            // Why it is opened again, and whether that is its connection broken.
            let (broke, cut) = match opened {
                Ok(opened) => {
                    let opened = SseStream::new(opened.into_body());
                    let mut events = std::pin::pin!(read::<T>(opened));
                    let (mut broke, mut last) = (None, None);
                    while let Some(event) = events.next().await {
                        match event {
                            Ok(event) => {
                                (after, broken) = (Some(event.id), 0);
                                last = Some(event.clone());
                                yield event;
                            }
                            Err(e @ Error::Transport(_)) => {
                                broke = Some(e);
                                break;
                            }
                            Err(e) => Err(e)?,
                        }
                    }
                    match broke {
                        Some(e) => (e, true),
                        None if !reopen(last.as_ref()).await? => return,
                        None if last.is_some() => continue,
                        None => (Error::Transport(format!("{path} ended with nothing new")), false),
                    }
                }
                Err(e @ Error::Transport(_)) => (e, true),
                Err(e) if matches!(e.status(), Some(502..=504)) => (e, true),
                Err(e) => Err(e)?,
            };
            if broken == RESUMES || cut && !client.reconnects() {
                Err(broke)?;
            }
            broken += 1;
            let wait = std::time::Duration::from_millis(250 << broken);
            // By the runtime's clock natively; by the browser's timer in one, whose future is
            // not Send, on its one thread.
            #[cfg(not(target_arch = "wasm32"))]
            tokio::time::sleep(wait).await;
            #[cfg(target_arch = "wasm32")]
            send_wrapper::SendWrapper::new(gloo_timers::future::sleep(wait)).await;
        }
    }
}

/// The events at `path` asked for with `headers`, after the `after`th if given.
async fn open(
    client: &Client,
    path: &str,
    headers: &HeaderMap,
    after: Option<u64>,
) -> Result<http::Response<Body>, Error> {
    let mut request = http::Request::get(path).header(header::ACCEPT, "text/event-stream");
    if let Some(after) = after {
        request = request.header("Last-Event-ID", after.to_string());
    }
    let mut request = request
        .body(full(Vec::new()))
        .map_err(|e| Error::Client(format!("not a request: {e}")))?;
    for (name, value) in headers {
        request.headers_mut().insert(name, value.clone());
    }
    let response = client.send(request).await?;
    if !response.status().is_success() {
        return Err(refused(response).await);
    }
    Ok(response)
}

/// The events of `events`, one response's stream, each read as a `T`, until its body ends. An
/// event with no `data` is passed over, and one with no `id` refused. A connection broken on
/// the way is an [`Error::Transport`].
pub fn read<'a, T: DeserializeOwned + Send + 'a>(
    mut events: SseStream<Body>,
) -> impl Stream<Item = Result<Event<T>, Error>> + Send + 'a {
    async_stream::try_stream! {
        while let Some(event) = events.next().await {
            let event = event.map_err(|e| Error::Transport(format!("reading the events: {e}")))?;
            let Some(data) = event.data else {
                continue;
            };
            let id = event
                .id
                .and_then(|id| id.parse().ok())
                .ok_or_else(|| Error::Client("an event without its id".into()))?;
            let data = serde_json::from_str(&data).map_err(|e| Error::Client(e.to_string()))?;
            yield Event { id, data };
        }
    }
}
