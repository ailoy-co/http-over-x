//! Files over WebDAV (RFC 4918).
//!
//! - Server: implement [`Filesystem`] over wherever the files are, and hand each request under
//!   their path to [`serve`].
//! - Client: [`Client::webdav`](crate::Client::webdav) gives the [`Files`] at a path, whose
//!   methods are the requests on them.
//!
//! A path in the files is relative to their root and `/`-separated, as `dir/file.txt`; the
//! empty path is the root.

#[cfg(feature = "client")]
mod client;
#[cfg(all(feature = "server", not(target_arch = "wasm32")))]
mod server;

#[cfg(feature = "client")]
pub use client::Files;
#[cfg(all(feature = "server", not(target_arch = "wasm32")))]
pub use server::{Filesystem, serve};

use std::time::SystemTime;

/// What a file or a directory is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Meta {
    /// Whether it is a directory (a WebDAV collection).
    pub is_dir: bool,
    /// Its size in bytes; `0` for a directory.
    pub size: u64,
    /// When it was last modified, if that is known.
    pub modified: Option<SystemTime>,
    /// Its entity tag as an `ETag` header spells it, quotes and all: what a write names as its
    /// `if_match` to go only over the file it read. A server that gives none has one made of
    /// `size` and `modified`.
    pub etag: Option<String>,
}

/// One entry of a directory: its name in it, one path segment, and what it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub name: String,
    pub meta: Meta,
}
