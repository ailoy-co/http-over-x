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
pub use server::{Log, accepts_event_stream};

/// One event: its `id`, its number in the stream, `1` for the first; and its `data`, read from
/// JSON.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event<T> {
    pub id: u64,
    pub data: T,
}
