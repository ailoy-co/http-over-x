//! Server-sent events: a stream of numbered events, each JSON, which a client reads on from
//! after the last it got when its connection breaks (`Last-Event-ID`).
//!
//! - Server: keep the events in a [`Log`], and answer a request for them with
//!   [`Log::events`].
//! - Client: [`events`] reads them, opened again where the stream breaks; [`read`] reads those
//!   of one response.

#[cfg(feature = "client")]
mod client;
#[cfg(feature = "server")]
mod server;

#[cfg(feature = "client")]
pub use client::{events, read};
#[cfg(feature = "server")]
pub use server::Log;

/// One event: its `id`, its number in the stream, `1` for the first; and its `data`, read from
/// JSON.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event<T> {
    pub id: u64,
    pub data: T,
}

/// Whether a request's `Accept` in `headers` names `text/event-stream` with a `q` above `0`:
/// asks for an event stream, which a range like `*/*` does not.
#[cfg(any(feature = "client", feature = "server"))]
pub fn accepts_event_stream(headers: &http::HeaderMap) -> bool {
    headers
        .get_all(http::header::ACCEPT)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|range| {
            let mut parts = range.split(';').map(str::trim);
            let named = parts
                .next()
                .is_some_and(|kind| kind.eq_ignore_ascii_case("text/event-stream"));
            let q = parts
                .filter_map(|param| param.split_once('='))
                .find(|(name, _)| name.trim().eq_ignore_ascii_case("q"))
                .map_or(1.0, |(_, q)| q.trim().parse::<f32>().unwrap_or(0.0));
            named && q > 0.0
        })
}

#[cfg(all(test, any(feature = "client", feature = "server")))]
mod tests {
    use http::HeaderMap;

    use super::*;

    #[test]
    fn an_event_stream_is_accepted_only_where_named_with_a_q_above_0() {
        let accepting = |accept: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(http::header::ACCEPT, accept.parse().unwrap());
            accepts_event_stream(&headers)
        };
        assert!(accepting("text/event-stream"));
        assert!(accepting("application/json, Text/Event-Stream;q=0.5"));
        assert!(!accepting("text/event-stream;q=0"));
        assert!(!accepting("text/event-stream; q=0.0, application/json"));
        assert!(!accepting("*/*"));
        assert!(!accepting("application/json"));
        assert!(!accepts_event_stream(&HeaderMap::new()));
    }
}
