//! The server's end: a [`Filesystem`] of the server's own, served over WebDAV by `dav-server`
//! as [`serve`] has it.

use std::fmt;
use std::future::Future;
use std::io::{self, SeekFrom};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::{Buf, Bytes};
use dav_server::davpath::DavPath;
use dav_server::fs::{
    DavDirEntry, DavFile, DavFileSystem, DavMetaData, FsError, FsFuture, FsStream, OpenOptions,
    ReadDirMeta,
};
use dav_server::{DavHandler, DavMethod, DavMethodSet};
use futures_util::stream;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt as _, Full, combinators::UnsyncBoxBody};

use super::{Entry, Meta};

/// A request's or a response's body, as [`serve`] takes and answers it.
type Body = UnsyncBoxBody<Bytes, io::Error>;

/// What a server serves over WebDAV: implement it over wherever the files are, and hand each
/// request under their path to [`serve`].
///
/// A `path` is relative to the files' root and `/`-separated, as `dir/file.txt`; the empty path
/// is the root. [`serve`] refuses a request whose path has a `.` or `..` segment, or is not under
/// the files' path at all, before any of these is called: none leads out of the root.
///
/// Each method fails with an [`io::Error`], whose kind [`serve`] answers as WebDAV does:
///
/// | [`io::ErrorKind`]                                        | answered            |
/// | -------------------------------------------------------- | ------------------- |
/// | `NotFound`, `NotADirectory`                              | `404`, or `409` for a `PUT` or `MKCOL` under a parent that is not there |
/// | `AlreadyExists`, `DirectoryNotEmpty`                     | `405` for `MKCOL`, `412` for `COPY` or `MOVE` |
/// | `PermissionDenied`, `ReadOnlyFilesystem`, `IsADirectory`, `Unsupported` | `403` |
/// | `StorageFull`, `QuotaExceeded`                           | `507`               |
/// | `FileTooLarge`                                           | `413`               |
/// | any other                                                | `500`               |
///
/// What a server does not do here, [`serve`] does for it: a `PUT` is written to a hidden name
/// beside its path (`.{name}.{id}.saving`), [`create`](Self::create)d and then
/// [`write`](Self::write)n a piece at a time, and [`rename`](Self::rename)d over the path only
/// once all of it has arrived, or removed if it does not. A write with `If-Match` or
/// `If-None-Match` is checked against what is at its path again as it lands, under
/// [`write_lock`](Self::write_lock). A `DELETE`, `MOVE` or `COPY` of a directory is done an entry
/// at a time, and one of the root, or onto it, is refused.
pub trait Filesystem: Send + Sync + 'static {
    /// What is at `path`: `NotFound` for nothing.
    fn stat(&self, path: &str) -> impl Future<Output = io::Result<Meta>> + Send;

    /// The entries of the directory at `path`.
    fn read_dir(&self, path: &str) -> impl Future<Output = io::Result<Vec<Entry>>> + Send;

    /// Up to `len` bytes of the file at `path` from `offset`: fewer only where the file ends.
    fn read(
        &self,
        path: &str,
        offset: u64,
        len: u64,
    ) -> impl Future<Output = io::Result<Bytes>> + Send;

    /// Make an empty file at `path`, over one there: `NotFound` where its parent is not there.
    fn create(&self, path: &str) -> impl Future<Output = io::Result<()>> + Send;

    /// Write `data` into the file at `path`, from `offset`.
    fn write(
        &self,
        path: &str,
        offset: u64,
        data: Bytes,
    ) -> impl Future<Output = io::Result<()>> + Send;

    /// Make a directory at `path`, whose parent is there: `AlreadyExists` where something is.
    fn create_dir(&self, path: &str) -> impl Future<Output = io::Result<()>> + Send;

    /// Remove the file at `path`.
    fn remove_file(&self, path: &str) -> impl Future<Output = io::Result<()>> + Send;

    /// Remove the directory at `path`, emptied already.
    fn remove_dir(&self, path: &str) -> impl Future<Output = io::Result<()>> + Send;

    /// Move the file or directory at `from` to `to`, over a file there.
    fn rename(&self, from: &str, to: &str) -> impl Future<Output = io::Result<()>> + Send;

    /// Copy the file at `from` to `to`, over a file there.
    fn copy(&self, from: &str, to: &str) -> impl Future<Output = io::Result<()>> + Send;

    /// What holds the files while a write with `If-Match` or `If-None-Match` checks what is at
    /// its path and lands, let go of when it drops: one at a time, where two such writes could
    /// otherwise both find the file they named and both land. Waits while another holds it.
    ///
    /// By default, nothing: enough where one server alone writes the files, since [`serve`]
    /// holds none of its own.
    fn write_lock(&self) -> impl Future<Output = io::Result<Box<dyn Send>>> + Send {
        async { Ok(Box::new(()) as Box<dyn Send>) }
    }

    /// What is at `path` as a write with `If-Match` or `If-None-Match` lands, under
    /// [`write_lock`](Self::write_lock): `NotFound` for nothing.
    ///
    /// By default, [`stat`](Self::stat); where that may answer what was there a moment ago,
    /// as a cache would, what is there now.
    fn stat_latest(&self, path: &str) -> impl Future<Output = io::Result<Meta>> + Send {
        self.stat(path)
    }
}

/// Answer `request`, one to the files `files` serves under `prefix` (`"/files"`, the request's
/// path up to them, percent-decoded) or to one under it, over WebDAV: class 1, so no `LOCK`.
///
/// A `PUT` writes a file whole: one with `Content-Range` is refused `400`, and a `PATCH`, which
/// would write part of one, `405`. A `GET` of a directory is refused `405` too: a directory is
/// listed with `PROPFIND`. What `serve` refuses of its own is answered as the protocol's
/// Resources are, `{"error": {"code", "message"}}`.
pub async fn serve<F, B>(prefix: &str, files: F, request: Request<B>) -> Response<Body>
where
    F: Filesystem,
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let prefix = prefix.trim_end_matches('/');
    let request = request.map(|body| body.map_err(io::Error::other).boxed_unsync());
    if request.method() == Method::PUT && request.headers().contains_key(header::CONTENT_RANGE) {
        return refused(StatusCode::BAD_REQUEST, "a file is written whole").into_response();
    }
    match takes_root(prefix, &request) {
        Ok(false) => {}
        Ok(true) => {
            let why = "the root is removed through what serves it";
            return refused(StatusCode::FORBIDDEN, why).into_response();
        }
        Err(refusal) => return refusal.into_response(),
    }
    let files = Arc::new(files);
    // `Allow`, which `OPTIONS` answers and `not_allowed` sends with its `405`, leaves `PATCH`
    // out. Given a set of methods with `PROPFIND` in it, `dav-server` would answer a `GET` of a
    // directory with an HTML index of it.
    let handler = |landing| {
        let mut methods = DavMethodSet::all();
        methods.remove(DavMethod::Patch);
        let fs = Dav {
            files: Arc::clone(&files),
            landing,
        };
        DavHandler::builder()
            .methods(methods)
            .autoindex(false)
            .strip_prefix(prefix)
            .hide_symlinks(true)
            .read_buf_size(READ)
            .filesystem(Box::new(fs))
            .build_handler()
    };
    if request.method() == Method::PATCH {
        return not_allowed(handler(None), request).await;
    }
    // A conditional `PUT` is checked again as it lands, holding nothing before; any other
    // conditional write is read first, and held while it is answered.
    let (request, landing, _held) = match conditional(&request) {
        false => (request, None, None),
        true if request.method() == Method::PUT => {
            let landing = Landing {
                condition: Condition::of(request.headers()),
                refusal: Mutex::default(),
            };
            (request, Some(Arc::new(landing)), None)
        }
        true => {
            let request = match gathered(request).await {
                Ok(request) => request,
                Err(refusal) => return refusal.into_response(),
            };
            match files.write_lock().await {
                Ok(held) => (request, None, Some(held)),
                Err(e) => return unheld(&e).into_response(),
            }
        }
    };
    let handler = handler(landing.clone());
    let response = lingering(request, |request| handler.handle(request)).await;
    match landing.and_then(|landing| landing.refusal.lock().unwrap().take()) {
        Some(refusal) => refusal.into_response(),
        None => response.map(|body| body.boxed_unsync()),
    }
}

/// How much of a file is read at a time, for a `GET`.
const READ: usize = 1 << 20;

/// How much of a `PUT`'s body is gathered before it is written: a body comes in pieces far
/// smaller, and each is a [`Filesystem::write`].
const WRITE: usize = 256 << 10;

/// The most of the body of a conditional request other than a `PUT` that is read before the
/// files are held: what `dav-server` itself reads of one.
const GATHERED: usize = 64 << 10;

/// A [`Filesystem`] as `dav-server` takes one, for one request, with the [`Landing`] of a
/// conditional `PUT`.
struct Dav<F> {
    files: Arc<F>,
    landing: Option<Arc<Landing>>,
}

impl<F> Clone for Dav<F> {
    fn clone(&self) -> Self {
        Dav {
            files: Arc::clone(&self.files),
            landing: self.landing.clone(),
        }
    }
}

impl<F: Filesystem> DavFileSystem for Dav<F> {
    fn open<'a>(
        &'a self,
        path: &'a DavPath,
        options: OpenOptions,
    ) -> FsFuture<'a, Box<dyn DavFile>> {
        Box::pin(async move {
            let path = relative(path)?;
            let there = found(self.files.stat(&path).await)?;
            if there.as_ref().is_some_and(|meta| meta.is_dir) {
                return Err(FsError::Forbidden);
            }
            let (meta, staging) = match (options.write, there) {
                (false, Some(meta)) => (meta, None),
                (false, None) => return Err(FsError::NotFound),
                // Part of a file, which `serve` refuses before it gets here.
                (true, _) if !options.truncate => return Err(FsError::Forbidden),
                (true, Some(_)) if options.create_new => return Err(FsError::Exists),
                (true, None) if !options.create => return Err(FsError::NotFound),
                (true, _) => {
                    // Made now: what a `PUT` under a missing directory is refused for is told
                    // before any of the body is read.
                    let staging = beside(&path);
                    self.files.create(&staging).await.map_err(fs_error)?;
                    let meta = Meta {
                        is_dir: false,
                        size: 0,
                        modified: Some(SystemTime::now()),
                        etag: None,
                    };
                    (meta, Some(staging))
                }
            };
            Ok(Box::new(File {
                files: Arc::clone(&self.files),
                path,
                landing: staging.as_ref().and(self.landing.clone()),
                staging,
                pending: Vec::new(),
                offset: 0,
                meta,
            }) as Box<dyn DavFile>)
        })
    }

    fn read_dir<'a>(
        &'a self,
        path: &'a DavPath,
        _: ReadDirMeta,
    ) -> FsFuture<'a, FsStream<Box<dyn DavDirEntry>>> {
        Box::pin(async move {
            let entries = self
                .files
                .read_dir(&relative(path)?)
                .await
                .map_err(fs_error)?;
            let entries = entries
                .into_iter()
                .map(|entry| Ok(Box::new(Listed(entry)) as Box<dyn DavDirEntry>));
            Ok(Box::pin(stream::iter(entries)) as FsStream<Box<dyn DavDirEntry>>)
        })
    }

    fn metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
        Box::pin(async move {
            let meta = self.files.stat(&relative(path)?).await.map_err(fs_error)?;
            Ok(Box::new(Stat(meta)) as Box<dyn DavMetaData>)
        })
    }

    /// The same as `metadata`: a link is nothing a [`Filesystem`] answers.
    fn symlink_metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
        self.metadata(path)
    }

    fn create_dir<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            self.files
                .create_dir(&relative(path)?)
                .await
                .map_err(fs_error)
        })
    }

    fn remove_dir<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            self.files
                .remove_dir(&relative(path)?)
                .await
                .map_err(fs_error)
        })
    }

    fn remove_file<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            self.files
                .remove_file(&relative(path)?)
                .await
                .map_err(fs_error)
        })
    }

    /// What was at `to` is gone already: `dav-server` takes it away first, or refuses the
    /// request when told not to overwrite.
    fn rename<'a>(&'a self, from: &'a DavPath, to: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            let (from, to) = (relative(from)?, relative(to)?);
            self.files.rename(&from, &to).await.map_err(fs_error)
        })
    }

    /// One file, as `dav-server` copies a directory file by file.
    fn copy<'a>(&'a self, from: &'a DavPath, to: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            let (from, to) = (relative(from)?, relative(to)?);
            self.files.copy(&from, &to).await.map_err(fs_error)
        })
    }
}

/// A file open for reading, or for a whole write.
struct File<F: Filesystem> {
    files: Arc<F>,
    path: String,
    /// Where a write goes until it is flushed: a name beside `path`, renamed over it then, and
    /// removed if this drops first. So nothing is at `path` but what was there until all of the
    /// write has arrived.
    staging: Option<String>,
    /// What a write is checked by as it lands, with a condition.
    landing: Option<Arc<Landing>>,
    /// What has arrived and is not yet written, written a [`WRITE`] at a time.
    pending: Vec<u8>,
    offset: u64,
    meta: Meta,
}

impl<F: Filesystem> fmt::Debug for File<F> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.path)
    }
}

impl<F: Filesystem> File<F> {
    /// Write what is pending at the offset.
    async fn send(&mut self) -> Result<(), FsError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let data = Bytes::from(std::mem::take(&mut self.pending));
        let len = data.len() as u64;
        let at = self.staging.as_deref().unwrap_or(&self.path);
        self.files
            .write(at, self.offset, data)
            .await
            .map_err(fs_error)?;
        self.offset += len;
        Ok(())
    }
}

impl<F: Filesystem> DavFile for File<F> {
    fn metadata(&mut self) -> FsFuture<'_, Box<dyn DavMetaData>> {
        Box::pin(async move { Ok(Box::new(Stat(self.meta.clone())) as Box<dyn DavMetaData>) })
    }

    fn write_buf(&mut self, mut buf: Box<dyn Buf + Send>) -> FsFuture<'_, ()> {
        let bytes = buf.copy_to_bytes(buf.remaining());
        self.write_bytes(bytes)
    }

    /// Held until a [`WRITE`] has arrived, so a body's many small pieces are few writes.
    fn write_bytes(&mut self, buf: Bytes) -> FsFuture<'_, ()> {
        Box::pin(async move {
            self.pending.extend_from_slice(&buf);
            self.meta.size = self.meta.size.max(self.offset + self.pending.len() as u64);
            if self.pending.len() >= WRITE {
                self.send().await?;
            }
            Ok(())
        })
    }

    fn read_bytes(&mut self, count: usize) -> FsFuture<'_, Bytes> {
        Box::pin(async move {
            let read = self
                .files
                .read(&self.path, self.offset, count as u64)
                .await
                .map_err(fs_error)?;
            self.offset += read.len() as u64;
            Ok(read)
        })
    }

    fn seek(&mut self, pos: SeekFrom) -> FsFuture<'_, u64> {
        Box::pin(async move {
            self.send().await?;
            let offset = match pos {
                SeekFrom::Start(n) => Some(n),
                SeekFrom::End(n) => self.meta.size.checked_add_signed(n),
                SeekFrom::Current(n) => self.offset.checked_add_signed(n),
            };
            self.offset = offset.ok_or(FsError::GeneralFailure)?;
            Ok(self.offset)
        })
    }

    /// A write, all here now, goes over the path: with a condition, as its [`Landing`] lets
    /// it, so the hold is only for the check and the move. Its metadata is read first, as a
    /// rename keeps a file's length and modification time, so it is of the file this wrote
    /// and not of one another write puts at the path right after.
    fn flush(&mut self) -> FsFuture<'_, ()> {
        Box::pin(async move {
            self.send().await?;
            let Some(staging) = self.staging.clone() else {
                return Ok(());
            };
            let read = self.files.stat(&staging).await.ok();
            match &self.landing {
                None => self
                    .files
                    .rename(&staging, &self.path)
                    .await
                    .map_err(fs_error)?,
                Some(landing) => landing.land(&self.files, &staging, &self.path).await?,
            }
            self.staging = None;
            // Without what was written read, no validator rather than one the file lacks.
            self.meta = read.unwrap_or_else(|| Meta {
                modified: None,
                etag: None,
                ..self.meta.clone()
            });
            Ok(())
        })
    }
}

impl<F: Filesystem> Drop for File<F> {
    fn drop(&mut self) {
        let Some(staging) = self.staging.take() else {
            return;
        };
        let files = Arc::clone(&self.files);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move { files.remove_file(&staging).await });
        }
    }
}

/// A [`Meta`] as `dav-server` reads one.
#[derive(Clone, Debug)]
struct Stat(Meta);

impl DavMetaData for Stat {
    fn len(&self) -> u64 {
        self.0.size
    }

    fn modified(&self) -> Result<SystemTime, FsError> {
        self.0.modified.ok_or(FsError::NotImplemented)
    }

    fn is_dir(&self) -> bool {
        self.0.is_dir
    }

    /// Never: a link is nothing a [`Filesystem`] answers.
    fn is_symlink(&self) -> bool {
        false
    }

    /// The tag the [`Filesystem`] gave, without its quotes; or one of the size and the time,
    /// as `dav-server` makes one.
    fn etag(&self) -> Option<String> {
        if let Some(tag) = &self.0.etag {
            return Some(tag.trim_start_matches("W/").trim_matches('"').to_owned());
        }
        let since = self.0.modified?.duration_since(UNIX_EPOCH).ok()?;
        let micros = since.as_secs() * 1_000_000 + u64::from(since.subsec_micros());
        Some(match !self.0.is_dir && self.0.size > 0 {
            true => format!("{:x}-{micros:x}", self.0.size),
            false => format!("{micros:x}"),
        })
    }
}

/// An [`Entry`] as `dav-server` reads one.
struct Listed(Entry);

impl DavDirEntry for Listed {
    fn name(&self) -> Vec<u8> {
        self.0.name.clone().into_bytes()
    }

    fn metadata(&self) -> FsFuture<'_, Box<dyn DavMetaData>> {
        let meta = Stat(self.0.meta.clone());
        Box::pin(async move { Ok(Box::new(meta) as Box<dyn DavMetaData>) })
    }
}

/// `path` as a [`Filesystem`] takes it: relative, the root empty. One that is not UTF-8 is
/// nothing a `Filesystem` names.
fn relative(path: &DavPath) -> Result<String, FsError> {
    let path = std::str::from_utf8(path.as_bytes()).map_err(|_| FsError::Forbidden)?;
    Ok(path.trim_matches('/').to_owned())
}

/// A hidden name beside `path`, in its directory, for a write on its way to `path`: not one a
/// second write to `path` gets, from this process or another.
fn beside(path: &str) -> String {
    static WRITES: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let id = format!(
        "{:x}-{nanos:x}-{:x}",
        std::process::id(),
        WRITES.fetch_add(1, Ordering::Relaxed)
    );
    match path.rsplit_once('/') {
        None => format!(".{path}.{id}.saving"),
        Some((dir, name)) => format!("{dir}/.{name}.{id}.saving"),
    }
}

/// What a [`Filesystem::stat`] answered, `None` for nothing there.
fn found(stat: io::Result<Meta>) -> Result<Option<Meta>, FsError> {
    match stat.map_err(fs_error) {
        Ok(meta) => Ok(Some(meta)),
        Err(FsError::NotFound) => Ok(None),
        Err(e) => Err(e),
    }
}

/// What `dav-server` is told of a [`Filesystem`]'s failure `e`, which it answers with the
/// status RFC 4918 gives, as the table at [`Filesystem`] has it.
fn fs_error(e: io::Error) -> FsError {
    use io::ErrorKind::*;
    match e.kind() {
        NotFound | NotADirectory => FsError::NotFound,
        AlreadyExists | DirectoryNotEmpty => FsError::Exists,
        PermissionDenied | ReadOnlyFilesystem | IsADirectory | Unsupported => FsError::Forbidden,
        StorageFull | QuotaExceeded => FsError::InsufficientStorage,
        FileTooLarge => FsError::TooLarge,
        _ => FsError::GeneralFailure,
    }
}

/// A conditional `PUT`'s condition, checked again as its write lands: `dav-server` checks it
/// before it reads the body, and two that checked one state would otherwise both land.
struct Landing {
    condition: Condition,
    /// What the request is answered with instead, once its write was let go here: `412`, or
    /// why the files could not be held.
    refusal: Mutex<Option<Refusal>>,
}

impl Landing {
    /// Holding `files`, check the condition against what is at `path` now, and move `staging`
    /// over it if it holds; or let it go, failing, for the request to be answered as
    /// [`serve`] then has it. The hold is waited for here, so a write whose client is gone
    /// stops waiting; once it is held, the check and the move go on in a task of their own,
    /// which keeps the hold until it has done either.
    async fn land<F: Filesystem>(
        self: &Arc<Self>,
        files: &Arc<F>,
        staging: &str,
        path: &str,
    ) -> Result<(), FsError> {
        let held = match files.write_lock().await {
            Ok(held) => held,
            Err(e) => return Err(self.refuse(unheld(&e))),
        };
        let (landing, files) = (Arc::clone(self), Arc::clone(files));
        let (staging, path) = (staging.to_owned(), path.to_owned());
        let task = tokio::spawn(async move {
            let _held = held;
            let there = found(files.stat_latest(&path).await)?;
            if !landing.condition.holds(there.map(Stat).as_ref()) {
                let why = "the file is not the one its condition named";
                return Err(landing.refuse(refused(StatusCode::PRECONDITION_FAILED, why)));
            }
            files.rename(&staging, &path).await.map_err(fs_error)
        });
        task.await.unwrap_or(Err(FsError::GeneralFailure))
    }

    /// Answer `refusal`, failing the write.
    fn refuse(&self, refusal: Refusal) -> FsError {
        *self.refusal.lock().unwrap() = Some(refusal);
        FsError::GeneralFailure
    }
}

/// A request's `If-Match` and `If-None-Match`: each a list of tags or `*`. `If-Match` compares
/// tags strongly, a weak one naming nothing, and `If-None-Match` weakly, as RFC 9110 section 13.1
/// has it. A line that is not text names nothing, where `dav-server` takes the header as absent:
/// an `If-Match` of only such lines is let through before the body and refused as it lands.
struct Condition {
    matching: Option<Tags>,
    none_matching: Option<Tags>,
}

enum Tags {
    Any,
    These(Vec<String>),
}

impl Condition {
    fn of(headers: &http::HeaderMap) -> Condition {
        Condition {
            matching: Tags::of(headers, header::IF_MATCH),
            none_matching: Tags::of(headers, header::IF_NONE_MATCH),
        }
    }

    /// Whether it holds over `there`, what is at the path, or nothing.
    fn holds(&self, there: Option<&Stat>) -> bool {
        self.matching
            .as_ref()
            .is_none_or(|tags| tags.name(there, false))
            && !self
                .none_matching
                .as_ref()
                .is_some_and(|tags| tags.name(there, true))
    }
}

impl Tags {
    fn of(headers: &http::HeaderMap, name: header::HeaderName) -> Option<Tags> {
        let mut values = headers.get_all(name).iter().peekable();
        values.peek()?;
        let mut these = Vec::new();
        for value in values {
            let Ok(value) = value.to_str() else { continue };
            if value.trim() == "*" {
                return Some(Tags::Any);
            }
            these.extend(value.split(',').map(str::trim).map(str::to_owned));
        }
        Some(Tags::These(these))
    }

    /// Whether they name `there`: `*` anything, a tag the one it has, and, compared `weak`ly,
    /// that one marked weak too. Every tag here is strong.
    fn name(&self, there: Option<&Stat>, weak: bool) -> bool {
        match self {
            Tags::Any => there.is_some(),
            Tags::These(these) => there.and_then(Stat::etag).is_some_and(|etag| {
                let tag = format!("\"{etag}\"");
                these.iter().any(|given| {
                    *given == tag || (weak && given.strip_prefix("W/") == Some(tag.as_str()))
                })
            }),
        }
    }
}

/// Whether `request` is a conditional write: one that may change what is at its path, with
/// `If-Match` or `If-None-Match`. A read with either is not: `If-None-Match` on a `GET` is a
/// cache asking whether it is current.
fn conditional<B>(request: &Request<B>) -> bool {
    let method = request.method();
    let reads = matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
        || method.as_str() == "PROPFIND";
    let headers = request.headers();
    !reads
        && (headers.contains_key(header::IF_MATCH) || headers.contains_key(header::IF_NONE_MATCH))
}

/// `request`, a conditional write other than a `PUT`, with its body read to its end first, up to
/// [`GATHERED`], so a sender that stalls holds up no other writer while the files are held.
async fn gathered(request: Request<Body>) -> Result<Request<Body>, Refusal> {
    let (parts, body) = request.into_parts();
    match http_body_util::Limited::new(body, GATHERED).collect().await {
        Ok(body) => Ok(Request::from_parts(parts, whole(body.to_bytes()))),
        Err(e) if e.is::<http_body_util::LengthLimitError>() => {
            Err(refused(StatusCode::PAYLOAD_TOO_LARGE, e))
        }
        Err(e) => Err(refused(
            StatusCode::BAD_REQUEST,
            format!("the body broke off: {e}"),
        )),
    }
}

/// `request`, a `PATCH`, refused `405` once its body is read, with the `Allow` that `handler`
/// answers an `OPTIONS` of its path with: a file is written whole, by `PUT`.
async fn not_allowed(handler: DavHandler, request: Request<Body>) -> Response<Body> {
    let (parts, mut body) = request.into_parts();
    while let Some(Ok(_)) = body.frame().await {}
    let mut options = Request::new(whole(Bytes::new()));
    *options.method_mut() = Method::OPTIONS;
    *options.uri_mut() = parts.uri;
    let allow = handler
        .handle(options)
        .await
        .headers()
        .get(header::ALLOW)
        .cloned();
    let mut response = refused(
        StatusCode::METHOD_NOT_ALLOWED,
        "a file is written whole, by PUT",
    )
    .into_response();
    if let Some(allow) = allow {
        response.headers_mut().insert(header::ALLOW, allow);
    }
    response
}

/// Whether `request` would take the root at `prefix` away or write over it: a `DELETE` or `MOVE`
/// of it, or a `MOVE` or `COPY` onto it. `dav-server` does either an entry at a time, so a
/// filesystem refusing the root itself would refuse it only once all in it had gone.
///
/// A path or a `Destination` with a `.` or `..` segment, plain or percent-encoded, is refused
/// with `400`: a client resolves them before it sends a path, as RFC 3986 has it, and the root
/// has one spelling. A `\` separates segments here too, as it does in an `http` URL. Past that,
/// each is read as `dav-server` reads it, and one that is not under `prefix` so read is refused
/// with `400` too: what a URL drops before it resolves, such as a tab, is caught there.
fn takes_root<B>(prefix: &str, request: &Request<B>) -> Result<bool, Refusal> {
    let method = request.method().as_str();
    let relocates = matches!(method, "MOVE" | "COPY");
    // A `Destination` up to its query or fragment, which `dav-server` drops.
    let to = match relocates {
        true => request
            .headers()
            .get("Destination")
            .and_then(|to| to.to_str().ok()?.split(['?', '#']).next()),
        false => None,
    };
    let is_dot = |segment: &str| {
        matches!(
            segment.to_ascii_lowercase().replace("%2e", ".").as_str(),
            "." | ".."
        )
    };
    if let Some(dotted) = [Some(request.uri().path()), to]
        .into_iter()
        .flatten()
        .find(|path| path.split(['/', '\\']).any(is_dot))
    {
        return Err(refused(
            StatusCode::BAD_REQUEST,
            format!("{dotted:?} has a \".\" or \"..\" segment, which a client resolves"),
        ));
    }
    let at = place(prefix, request.uri().path())
        .ok_or_else(|| refused(StatusCode::BAD_REQUEST, format!("not a path in {prefix}")))?;
    let onto = match relocates {
        true => match destination(request) {
            Some(to) => Some(place(prefix, &to).ok_or_else(|| {
                refused(
                    StatusCode::BAD_REQUEST,
                    format!("the destination is not a path in {prefix}"),
                )
            })?),
            None => None,
        },
        false => None,
    };
    Ok((matches!(method, "DELETE" | "MOVE") && at == Place::Root) || onto == Some(Place::Root))
}

/// Where a path is in the root at a prefix.
#[derive(Debug, PartialEq, Eq)]
enum Place {
    Root,
    Under,
}

/// Where `path`, percent-encoded, is in the root at `prefix` once `dav-server` has decoded it and
/// resolved its `.` and `..`; `None` for one it cannot read, or one not in the root. A path the
/// prefix only begins, such as `{prefix}x`, is not in it, though `dav-server` takes it as one.
fn place(prefix: &str, path: &str) -> Option<Place> {
    let path = DavPath::new(path).ok()?;
    match path
        .with_prefix()
        .as_bytes()
        .strip_prefix(prefix.as_bytes())?
    {
        b"" | b"/" => Some(Place::Root),
        rest if rest.starts_with(b"/") => Some(Place::Under),
        _ => None,
    }
}

/// The path of `request`'s `Destination`, as `dav-server` takes it: the header as it is when it
/// is a path, or the path of the URL it is. `None` for none, or one `dav-server` cannot read,
/// which it refuses itself.
fn destination<B>(request: &Request<B>) -> Option<String> {
    let to = request.headers().get("Destination")?.to_str().ok()?;
    match to.starts_with('/') {
        true => Some(to.to_owned()),
        false => Some(to.parse::<url::Url>().ok()?.path().to_owned()),
    }
}

/// `answer` to `request`, once what `answer` left unread of its body has been read.
///
/// An answer made before the body is read -- a `PUT` refused under a directory that is not
/// there -- would otherwise go out while the body is still arriving, and the connection, with it
/// unread, is closed: Windows resets it, and a client still sending sees the reset and never the
/// answer. Read to its end, the body leaves the connection as one whose request was whole.
async fn lingering<R, F>(request: Request<Body>, answer: impl FnOnce(Request<Shared>) -> F) -> R
where
    F: Future<Output = R>,
{
    let (parts, body) = request.into_parts();
    let body = Shared(Arc::new(Mutex::new(Some(body))));
    let response = answer(Request::from_parts(parts, body.clone())).await;
    let mut rest = body;
    while let Some(Ok(_)) = rest.frame().await {}
    response
}

/// A request's body, which [`lingering`] reads the rest of after the handler it was given to:
/// once it has ended it is not read again, so a handler that read it to its end leaves
/// [`lingering`] nothing.
#[derive(Clone)]
struct Shared(Arc<Mutex<Option<Body>>>);

impl http_body::Body for Shared {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let mut body = self.0.lock().unwrap();
        let Some(rest) = body.as_mut() else {
            return Poll::Ready(None);
        };
        let polled = Pin::new(rest).poll_frame(cx);
        if let Poll::Ready(None) = polled {
            *body = None;
        }
        polled
    }
}

/// `bytes`, as a whole [`Body`].
fn whole(bytes: Bytes) -> Body {
    Full::new(bytes).map_err(|e| match e {}).boxed_unsync()
}

/// A request refused: the status, and a line saying why.
struct Refusal(StatusCode, String);

impl Refusal {
    /// The refusal as the protocol's Resources answer one: `{"error": {"code", "message"}}`,
    /// its code the status's reason in snake case, as `precondition_failed`.
    fn into_response(self) -> Response<Body> {
        let Refusal(status, message) = self;
        let code = status
            .canonical_reason()
            .unwrap_or("error")
            .to_ascii_lowercase()
            .replace([' ', '-'], "_");
        let error = serde_json::json!({"error": {"code": code, "message": message}});
        Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(whole(Bytes::from(error.to_string())))
            .expect("a valid response")
    }
}

/// `status`, saying why.
fn refused(status: StatusCode, why: impl fmt::Display) -> Refusal {
    Refusal(status, why.to_string())
}

/// Why a write could not hold the files, [`Filesystem::write_lock`] having failed with `e`:
/// `404` for files that are not there any more.
fn unheld(e: &io::Error) -> Refusal {
    match e.kind() {
        io::ErrorKind::NotFound => refused(StatusCode::NOT_FOUND, e),
        _ => refused(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("holding the files for a write: {e}"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PREFIX: &str = "/volumes/v/files";

    /// `takes_root` of a `method` request to `path`, with `destination` if given: whether it
    /// does, or the status it is refused with.
    fn takes(method: &str, path: &str, destination: Option<&str>) -> Result<bool, StatusCode> {
        let mut request = Request::builder().method(method).uri(path);
        if let Some(to) = destination {
            request = request.header("Destination", to);
        }
        takes_root(PREFIX, &request.body(()).unwrap()).map_err(|refusal| refusal.0)
    }

    #[test]
    fn root_taken() {
        for root in [
            "/volumes/v/files",
            "/volumes/v/files/",
            "/volumes/v/files//",
        ] {
            assert_eq!(takes("DELETE", root, None), Ok(true), "DELETE {root}");
            let to = Some("/volumes/v/files/b");
            assert_eq!(takes("MOVE", root, to), Ok(true), "MOVE {root}");
            assert_eq!(takes("GET", root, None), Ok(false), "GET {root}");
            assert_eq!(takes("COPY", root, to), Ok(false), "COPY {root}");
            let from = "/volumes/v/files/a";
            assert_eq!(
                takes("COPY", from, Some(root)),
                Ok(true),
                "COPY onto {root}"
            );
            let url = format!("http://host{root}");
            assert_eq!(takes("MOVE", from, Some(&url)), Ok(true), "MOVE onto {url}");
        }
        // What is in the root is not the root.
        for path in [
            "/volumes/v/files/a",
            "/volumes/v/files/a/b/",
            "/volumes/v/files/a.b/..c/.d",
        ] {
            assert_eq!(takes("DELETE", path, None), Ok(false), "DELETE {path}");
            let from = "/volumes/v/files/c";
            assert_eq!(
                takes("MOVE", from, Some(path)),
                Ok(false),
                "MOVE onto {path}"
            );
        }
    }

    #[test]
    fn dot_segment_refused() {
        for dotted in [
            "/volumes/v/files/.",
            "/volumes/v/files/./",
            "/volumes/v/files/%2e",
            "/volumes/v/files/%2E/",
            "/volumes/v/files/a/..",
            "/volumes/v/files/a/%2e%2E/",
            "/volumes/v/files/..",
            "/volumes/v/files/../../w/files/a",
        ] {
            for method in ["GET", "DELETE", "MOVE", "COPY"] {
                assert_eq!(
                    takes(method, dotted, Some("/volumes/v/files/b")),
                    Err(StatusCode::BAD_REQUEST),
                    "{method} {dotted}"
                );
            }
            let url = format!("http://host{dotted}");
            for to in [dotted, url.as_str()] {
                assert_eq!(
                    takes("MOVE", "/volumes/v/files/a", Some(to)),
                    Err(StatusCode::BAD_REQUEST),
                    "MOVE onto {to}"
                );
            }
        }
        let from = "/volumes/v/files/c";
        // A `Destination` is read up to its query, as `dav-server` reads it.
        let to = Some("/volumes/v/files/a/b/..?");
        assert_eq!(takes("MOVE", from, to), Err(StatusCode::BAD_REQUEST));
        let to = Some("/volumes/v/files/a?q=/..");
        assert_eq!(takes("MOVE", from, to), Ok(false));
        // Only a `MOVE` or a `COPY` reads its `Destination`.
        let to = Some("/volumes/v/files/.");
        assert_eq!(takes("DELETE", "/volumes/v/files/a", to), Ok(false));
        // An `http` URL takes `\` for `/`: a dot segment like any other.
        for to in [
            "http://host/volumes/v/files/a\\..",
            "http://host/volumes/v/files\\.",
        ] {
            let from = "/volumes/v/files/a";
            let refused = takes("MOVE", from, Some(to));
            assert_eq!(refused, Err(StatusCode::BAD_REQUEST), "MOVE onto {to:?}");
        }
        // A URL drops a tab before it resolves: what that leaves is read as `dav-server` reads
        // it.
        let from = "/volumes/v/files/a";
        let to = Some("http://host/volumes/v/files/.\t.");
        assert_eq!(takes("MOVE", from, to), Err(StatusCode::BAD_REQUEST));
        let to = Some("http://host/volumes/v/files/a/.\t.");
        assert_eq!(takes("MOVE", from, to), Ok(true));
        // What only looks like a dot is a name: encoded twice, or a full-width one.
        for name in ["%252e", "%252e%252e", "%EF%BC%8E", "%EF%BC%8E%EF%BC%8E"] {
            let path = format!("/volumes/v/files/{name}");
            assert_eq!(takes("DELETE", &path, None), Ok(false), "DELETE {path}");
        }
    }

    #[test]
    fn outside_root_refused() {
        for out in ["/volumes/v/filesx", "/volumes/w/files/a", "/volumes/v"] {
            let refused = Err(StatusCode::BAD_REQUEST);
            assert_eq!(takes("GET", out, None), refused, "GET {out}");
            let from = "/volumes/v/files/a";
            assert_eq!(takes("MOVE", from, Some(out)), refused, "MOVE onto {out}");
        }
    }
}
