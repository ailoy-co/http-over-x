//! The client's end: each WebDAV request on a path in the files, and what is built on them,
//! such as `mkdir -p`.

use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode, header};
use http_body_util::BodyExt;
use percent_encoding::percent_decode_str;

use super::{Entry, Meta};
use crate::{Body, Client, Error, Members, error::refused, full, resolved, segments};

/// What a `PROPFIND` asks for: the properties every WebDAV server answers.
const PROPFIND: &str = r#"<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:prop><D:resourcetype/><D:getcontentlength/><D:getlastmodified/><D:getetag/></D:prop></D:propfind>"#;

/// The WebDAV namespace.
const DAV: &str = "DAV:";

impl Client {
    /// The files a server serves over WebDAV under `base`, a path under the server's base,
    /// percent-encoded as a request's path is (`"/files"`, or `"/volumes/my%20vol/files"`):
    /// each of their requests carries `headers` too.
    pub fn webdav(&self, base: &str, headers: HeaderMap) -> Files<'_> {
        Files {
            client: self,
            base: base.trim_end_matches('/').to_owned(),
            headers,
        }
    }
}

/// The files a server serves over WebDAV under one path, which [`Client::webdav`] names. A path
/// in them is relative to their root, `/`-separated; the empty path is the root.
pub struct Files<'a> {
    client: &'a Client,
    base: String,
    headers: HeaderMap,
}

impl Files<'_> {
    /// What is at `path`.
    pub async fn stat(&self, path: &str) -> Result<Meta, Error> {
        self.propfind(path, "0")
            .await?
            .into_iter()
            .next()
            .map(|(_, meta)| meta)
            .ok_or_else(|| Error::Client("a PROPFIND answered no response".into()))
    }

    /// Whether anything is at `path`.
    pub async fn exists(&self, path: &str) -> Result<bool, Error> {
        Ok(self.found(path).await?.is_some())
    }

    /// Whether a file is at `path`.
    pub async fn is_file(&self, path: &str) -> Result<bool, Error> {
        Ok(self.found(path).await?.is_some_and(|meta| !meta.is_dir))
    }

    /// Whether a directory is at `path`.
    pub async fn is_dir(&self, path: &str) -> Result<bool, Error> {
        Ok(self.found(path).await?.is_some_and(|meta| meta.is_dir))
    }

    /// The entries of the directory at `path`.
    pub async fn read_dir(&self, path: &str) -> Result<Vec<Entry>, Error> {
        let own = href_path(&self.uri(path));
        let own = own.trim_end_matches('/');
        let mut entries = Vec::new();
        for (href, meta) in self.propfind(path, "1").await? {
            // The directory itself is one of the responses: its path, under whatever base the
            // server is mounted at.
            let href = href_path(&href);
            let href = href.trim_end_matches('/');
            if href.ends_with(own) {
                continue;
            }
            let name = href.rsplit('/').next().unwrap_or("").to_owned();
            entries.push(Entry { name, meta });
        }
        Ok(entries)
    }

    /// The file at `path`, from `offset`, `length` bytes of it or all that is left.
    pub async fn read(&self, path: &str, offset: u64, length: Option<u64>) -> Result<Bytes, Error> {
        if length == Some(0) {
            return Ok(Bytes::new());
        }
        let mut request = http::Request::get(self.uri(path));
        let ranged = offset > 0 || length.is_some();
        if ranged {
            let range = match length {
                Some(length) => format!("bytes={offset}-{}", offset + length - 1),
                None => format!("bytes={offset}-"),
            };
            request = request.header(header::RANGE, range);
        }
        let (status, body) = self.send(request.body(full(Bytes::new()))).await?;
        if status == StatusCode::OK && ranged {
            // The server sent the whole file instead of the range asked for.
            let start = usize::try_from(offset)
                .unwrap_or(usize::MAX)
                .min(body.len());
            let end = length
                .and_then(|length| usize::try_from(length).ok())
                .and_then(|length| start.checked_add(length))
                .unwrap_or(body.len())
                .min(body.len());
            return Ok(body.slice(start..end));
        }
        Ok(body)
    }

    /// The whole file at `path`, as text: refused as an [`Error::Client`] unless it is UTF-8.
    pub async fn read_text(&self, path: &str) -> Result<String, Error> {
        let bytes = self.read(path, 0, None).await?;
        String::from_utf8(bytes.into())
            .map_err(|e| Error::Client(format!("{path} is not UTF-8 text: {e}")))
    }

    /// Write `content` as the whole file at `path`, creating it if it does not exist. Its
    /// parent directory must exist. With `if_match`, the `etag` a [`Meta`] of the file gave,
    /// the write goes only while the file still has it, and is refused with a `412` otherwise.
    pub async fn write(
        &self,
        path: &str,
        content: impl Into<Bytes>,
        if_match: Option<&str>,
    ) -> Result<(), Error> {
        let mut request = http::Request::put(self.uri(path));
        if let Some(etag) = if_match {
            request = request.header(header::IF_MATCH, etag);
        }
        self.send(request.body(full(content))).await.map(drop)
    }

    /// Create the directory at `path`, whose parent must exist.
    pub async fn create_dir(&self, path: &str) -> Result<(), Error> {
        let request = http::Request::builder()
            .method("MKCOL")
            .uri(self.uri(path))
            .body(full(Bytes::new()));
        self.send(request).await.map(drop)
    }

    /// Have the directory at `path`, as `mkdir -p`: its parents are created as needed, and one
    /// there already is left as it is. Refused with a `405` when a file is at `path`.
    pub async fn create_dir_all(&self, path: &str) -> Result<(), Error> {
        let segments = resolved(path);
        if segments.is_empty() {
            return Ok(());
        }
        match self.create_dir(path).await {
            Err(e) if e.status() == Some(409) => {}
            other => return self.created_or_there(path, other).await,
        }
        // A parent is missing: from the top down, whichever are not there yet. A parent that is
        // a file is not checked: the `MKCOL` under it is refused anyway.
        for end in 1..segments.len() {
            match self.create_dir(&segments[..end].join("/")).await {
                Ok(()) => {}
                Err(e) if e.status() == Some(405) => {}
                Err(error) => return Err(error),
            }
        }
        let created = self.create_dir(path).await;
        self.created_or_there(path, created).await
    }

    /// Remove what is at `path`: a directory with everything in it. With `missing_ok`, nothing
    /// being there is fine, as `rm -f`; without it, a `404`.
    pub async fn remove(&self, path: &str, missing_ok: bool) -> Result<(), Error> {
        let request = http::Request::delete(self.uri(path)).body(full(Bytes::new()));
        match self.send(request).await {
            Err(e) if missing_ok && e.status() == Some(404) => Ok(()),
            other => other.map(drop),
        }
    }

    /// Move what is at `from` to `to`, replacing what is at `to` if `overwrite`, and refused
    /// if not and something is there.
    pub async fn rename(&self, from: &str, to: &str, overwrite: bool) -> Result<(), Error> {
        self.relocate("MOVE", from, to, overwrite).await
    }

    /// Copy what is at `from` to `to`, a directory with everything in it, replacing what is at
    /// `to` as [`rename`](Self::rename) does.
    pub async fn copy(&self, from: &str, to: &str, overwrite: bool) -> Result<(), Error> {
        self.relocate("COPY", from, to, overwrite).await
    }

    /// The request path of `path`: under the base, each segment percent-encoded.
    fn uri(&self, path: &str) -> String {
        format!("{}/{}", self.base, segments(path))
    }

    /// What is at `path`, if anything: `None` for a `404`.
    async fn found(&self, path: &str) -> Result<Option<Meta>, Error> {
        match self.stat(path).await {
            Ok(meta) => Ok(Some(meta)),
            Err(e) if e.status() == Some(404) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// `created`, an `MKCOL` at `path`, as `Ok` also when it answered `405` for a directory
    /// there already.
    async fn created_or_there(&self, path: &str, created: Result<(), Error>) -> Result<(), Error> {
        match &created {
            Err(e) if e.status() == Some(405) && self.stat(path).await?.is_dir => Ok(()),
            _ => created,
        }
    }

    /// `MOVE` or `COPY`, as `method` says, what is at `from` to `to`, replacing what is there
    /// if `overwrite`.
    async fn relocate(
        &self,
        method: &'static str,
        from: &str,
        to: &str,
        overwrite: bool,
    ) -> Result<(), Error> {
        let request = http::Request::builder()
            .method(Method::from_bytes(method.as_bytes()).expect("a method"))
            .uri(self.uri(from))
            .header("Destination", self.uri(to))
            .header("Overwrite", if overwrite { "T" } else { "F" })
            .body(full(Bytes::new()));
        self.send(request).await.map(drop)
    }

    /// `PROPFIND` `path` at `depth`: each response's `href` and what its properties say.
    async fn propfind(&self, path: &str, depth: &str) -> Result<Vec<(String, Meta)>, Error> {
        let request = http::Request::builder()
            .method("PROPFIND")
            .uri(self.uri(path))
            .header("Depth", depth)
            .header(header::CONTENT_TYPE, "application/xml; charset=utf-8")
            .body(full(PROPFIND));
        let (_, body) = self.send(request).await?;
        let body = std::str::from_utf8(&body)
            .map_err(|e| Error::Client(format!("a PROPFIND answered no XML: {e}")))?;
        multistatus(body).map_err(|e| Error::Client(format!("a PROPFIND answered: {e}")))
    }

    /// Send `request` with the files' headers, and read its body. A status outside `2xx` is an
    /// [`Error::Status`] or [`Error::Refusal`], and so is a `207` that says a path of a
    /// `DELETE`, `COPY` or `MOVE` failed.
    async fn send(
        &self,
        request: http::Result<http::Request<Body>>,
    ) -> Result<(StatusCode, Bytes), Error> {
        let mut request = request.map_err(|e| Error::Client(format!("not a request: {e}")))?;
        for (name, value) in &self.headers {
            request.headers_mut().insert(name, value.clone());
        }
        // What a `207` means depends on the request: a `PROPFIND` succeeds with one, and these
        // report what failed in a directory, per path.
        let per_path = matches!(request.method().as_str(), "DELETE" | "COPY" | "MOVE");
        let response = self.client.send(request).await?;
        if !response.status().is_success() {
            return Err(refused(response).await);
        }
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .map_err(|e| Error::Transport(format!("reading the response: {e}")))?
            .to_bytes();
        if status == StatusCode::MULTI_STATUS && per_path {
            // A `207` whose paths all succeeded is a success.
            let xml = std::str::from_utf8(&body)
                .map_err(|e| Error::Client(format!("a 207 answered no XML: {e}")))?;
            if let Some((status, path)) = failure_in(xml) {
                return Err(Error::Status(status, path, Members::default()));
            }
        }
        Ok((status, body))
    }
}

/// The path of `href`, an absolute path or a full URL, percent-decoded.
fn href_path(href: &str) -> String {
    let path = match href.starts_with('/') {
        true => href.to_owned(),
        false => match url::Url::parse(href) {
            Ok(url) => url.path().to_owned(),
            Err(_) => href.to_owned(),
        },
    };
    percent_decode_str(&path).decode_utf8_lossy().into_owned()
}

/// Each `response` of a `multistatus`: its `href`, and the metadata of its `200` properties.
fn multistatus(xml: &str) -> Result<Vec<(String, Meta)>, String> {
    let document = roxmltree::Document::parse(xml).map_err(|e| e.to_string())?;
    let root = document.root_element();
    if !is(root, "multistatus") {
        return Err(format!(
            "not a multistatus but `{}`",
            root.tag_name().name()
        ));
    }
    let mut responses = Vec::new();
    for response in root.children().filter(|node| is(*node, "response")) {
        let href = response
            .children()
            .find(|node| is(*node, "href"))
            .and_then(|node| node.text())
            .ok_or("a response without an href")?
            .trim()
            .to_owned();
        let mut meta = Meta {
            is_dir: false,
            size: 0,
            modified: None,
            etag: None,
        };
        for propstat in response.children().filter(|node| is(*node, "propstat")) {
            let ok = propstat
                .children()
                .find(|node| is(*node, "status"))
                .and_then(|node| node.text())
                .is_some_and(|status| status.contains(" 200 "));
            if !ok {
                continue;
            }
            let Some(prop) = propstat.children().find(|node| is(*node, "prop")) else {
                continue;
            };
            for property in prop.children().filter(|node| node.is_element()) {
                if property.tag_name().namespace() != Some(DAV) {
                    continue;
                }
                let text = property.text().map(str::trim).unwrap_or("");
                match property.tag_name().name() {
                    "resourcetype" => {
                        meta.is_dir = property.children().any(|node| is(node, "collection"));
                    }
                    "getcontentlength" => meta.size = text.parse().unwrap_or(0),
                    "getlastmodified" => meta.modified = httpdate::parse_http_date(text).ok(),
                    "getetag" if !text.is_empty() => meta.etag = Some(quoted(text)),
                    _ => {}
                }
            }
        }
        responses.push((href, meta));
    }
    Ok(responses)
}

/// The first `response` of `xml`, a `multistatus`, with a `status` of its own outside `2xx`:
/// that status, and the path of its `href`. `None` where there is none, or `xml` is not a
/// `multistatus`.
fn failure_in(xml: &str) -> Option<(u16, String)> {
    let document = roxmltree::Document::parse(xml).ok()?;
    let root = document.root_element();
    if !is(root, "multistatus") {
        return None;
    }
    root.children()
        .filter(|node| is(*node, "response"))
        .find_map(|response| {
            let status = response
                .children()
                .find(|node| is(*node, "status"))?
                .text()?
                .split_whitespace()
                .nth(1)?
                .parse::<u16>()
                .ok()?;
            if (200..300).contains(&status) {
                return None;
            }
            let href = response
                .children()
                .find(|node| is(*node, "href"))
                .and_then(|node| node.text())
                .map(|href| href_path(href.trim()))
                .unwrap_or_default();
            Some((status, href))
        })
}

/// `tag` as an `ETag` header spells it: in quotes, which a `getetag` is to carry already
/// (RFC 4918) and some servers leave off.
fn quoted(tag: &str) -> String {
    match tag.starts_with('"') || tag.starts_with("W/\"") {
        true => tag.to_owned(),
        false => format!("\"{tag}\""),
    }
}

/// Whether `node` is the `DAV:` element `name`.
fn is(node: roxmltree::Node<'_, '_>, name: &str) -> bool {
    node.is_element() && node.tag_name().name() == name && node.tag_name().namespace() == Some(DAV)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;

    #[test]
    fn href_decoded_path() {
        assert_eq!(href_path("/volumes/v/a%20b/"), "/volumes/v/a b/");
        assert_eq!(
            href_path("http://host/base/volumes/v/a%20b"),
            "/base/volumes/v/a b"
        );
        // Neither a path nor a URL: decoded as it is.
        assert_eq!(href_path("a%20b"), "a b");
    }

    #[test]
    fn multistatus_failure() {
        let failed = r#"<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:"><D:response><D:href>/v/dir/</D:href><D:status>HTTP/1.1 204 No Content</D:status></D:response><D:response><D:href>/v/dir/a%20b</D:href><D:status>HTTP/1.1 403 Forbidden</D:status></D:response></D:multistatus>"#;
        assert_eq!(failure_in(failed), Some((403, "/v/dir/a b".to_owned())));
        let all_well = r#"<D:multistatus xmlns:D="DAV:"><D:response><D:href>/x</D:href><D:status>HTTP/1.1 201 Created</D:status></D:response></D:multistatus>"#;
        assert_eq!(failure_in(all_well), None);
        // A PROPFIND's responses carry their statuses in propstats, which are not failures.
        let propfind = r#"<D:multistatus xmlns:D="DAV:"><D:response><D:href>/x</D:href><D:propstat><D:prop/><D:status>HTTP/1.1 404 Not Found</D:status></D:propstat></D:response></D:multistatus>"#;
        assert_eq!(failure_in(propfind), None);
        assert_eq!(failure_in("not xml"), None);
        let no_href = r#"<D:multistatus xmlns:D="DAV:"><D:response><D:status>HTTP/1.1 423 Locked</D:status></D:response></D:multistatus>"#;
        assert_eq!(failure_in(no_href), Some((423, String::new())));
    }

    #[test]
    fn multistatus_meta() {
        let xml = r#"<?xml version="1.0" encoding="utf-8"?>
<D:multistatus xmlns:D="DAV:" xmlns:X="urn:other">
  <D:response>
    <D:href>/v/dir/</D:href>
    <D:propstat>
      <D:prop><D:resourcetype><D:collection/></D:resourcetype><D:getcontentlength>4096</D:getcontentlength></D:prop>
      <D:status>HTTP/1.1 200 OK</D:status>
    </D:propstat>
  </D:response>
  <D:response>
    <D:href>/v/dir/file.txt</D:href>
    <D:propstat>
      <D:prop><D:resourcetype/><D:getcontentlength>5</D:getcontentlength><D:getlastmodified>Thu, 01 Jan 1970 00:01:40 GMT</D:getlastmodified><D:getetag>abc</D:getetag></D:prop>
      <D:status>HTTP/1.1 200 OK</D:status>
    </D:propstat>
    <D:propstat>
      <D:prop><D:getcontentlength>999</D:getcontentlength></D:prop>
      <D:status>HTTP/1.1 404 Not Found</D:status>
    </D:propstat>
  </D:response>
  <D:response>
    <D:href>/v/dir/other</D:href>
    <D:propstat>
      <D:prop><D:getetag></D:getetag><D:getlastmodified>not a date</D:getlastmodified><X:getcontentlength>7</X:getcontentlength><X:resourcetype><D:collection/></X:resourcetype></D:prop>
      <D:status>HTTP/1.1 200 OK</D:status>
    </D:propstat>
  </D:response>
</D:multistatus>"#;
        let none = Meta {
            is_dir: false,
            size: 0,
            modified: None,
            etag: None,
        };
        assert_eq!(
            multistatus(xml).unwrap(),
            [
                (
                    "/v/dir/".to_owned(),
                    Meta {
                        is_dir: true,
                        size: 4096,
                        ..none.clone()
                    }
                ),
                (
                    "/v/dir/file.txt".to_owned(),
                    Meta {
                        size: 5,
                        modified: Some(UNIX_EPOCH + Duration::from_secs(100)),
                        etag: Some("\"abc\"".into()),
                        ..none.clone()
                    }
                ),
                ("/v/dir/other".to_owned(), none),
            ]
        );
        assert!(multistatus("<D:prop xmlns:D=\"DAV:\"/>").is_err());
        assert!(multistatus("not xml").is_err());
        let no_href = r#"<D:multistatus xmlns:D="DAV:"><D:response/></D:multistatus>"#;
        assert!(multistatus(no_href).is_err());
    }

    #[test]
    fn etag_quoted() {
        assert_eq!(quoted("abc"), "\"abc\"");
        assert_eq!(quoted("\"abc\""), "\"abc\"");
        assert_eq!(quoted("W/\"abc\""), "W/\"abc\"");
    }
}
