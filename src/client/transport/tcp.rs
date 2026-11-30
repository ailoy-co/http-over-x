//! The client's end of HTTP over TCP: the server at a base URL, each endpoint a path under it,
//! over HTTP/2: agreed on as TLS opens over `https`, and spoken from the first byte over
//! `http`. A request that upgrades its connection (`Upgrade`), as a WebSocket opens, goes over
//! HTTP/1.1, which alone has one, and so does an event stream, a connection each, so that those
//! held open take none of the streams a server lets an HTTP/2 connection have at once. Natively
//! over hyper, its connections pooled, through the proxy the environment names (`HTTPS_PROXY`,
//! `HTTP_PROXY`, `NO_PROXY`); in a browser, through its fetch.

use std::net::IpAddr;
use std::sync::{Arc, PoisonError, RwLock};

use base64::Engine as _;
use http::{HeaderMap, HeaderValue, header};
use http_body_util::BodyExt;
use url::Url;

use super::credentials::{Authorization, Credentials};
use crate::{Auth, Body, Error};

/// What is sent with every request, read as each is sent, so that a change reaches the next
/// one: a WebSocket opened later sends it too.
pub(super) type Shared<T> = Arc<RwLock<T>>;

/// What `shared` holds, as sent now.
pub(super) fn current<T: Clone>(shared: &Shared<T>) -> T {
    shared
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// What requests are sent by: hyper's pool natively, the browser's fetch in one.
#[cfg(not(target_arch = "wasm32"))]
pub(super) type Http = native::Pool;
#[cfg(target_arch = "wasm32")]
pub(super) type Http = reqwest::Client;

/// The server at a base URL. Nothing to close: the server keeps nothing between requests.
pub(in crate::client) struct Tcp {
    /// Made anew when a certificate is given or taken away ([`Auth::Mtls`]): its connections
    /// are opened with one.
    pub(super) http: Shared<Http>,
    /// Ends in `/`, so a path joins under it.
    pub(super) base: Url,
    pub(super) credentials: Arc<Credentials>,
}

impl Tcp {
    /// The server whose base URL is `url`, an `http` or `https` URL, with `auth` sent on every
    /// request to it. Nothing is sent until the first request.
    pub(super) fn connect(url: &str, auth: Auth) -> Result<Tcp, Error> {
        let mut base = Url::parse(url).map_err(|e| Error::Client(format!("{url}: {e}")))?;
        if !matches!(base.scheme(), "http" | "https") {
            return Err(Error::Client(format!("not an http or https URL: {base}")));
        }
        let http = http(&base, &auth)?;
        if !base.path().ends_with('/') {
            base.set_path(&format!("{}/", base.path()));
        }
        Ok(Tcp {
            http: Arc::new(RwLock::new(http)),
            base,
            credentials: Arc::new(Credentials::new(auth)),
        })
    }

    /// Send `auth` with every request from now on, in place of what was sent until now.
    pub(super) fn set_auth(&self, auth: Auth) -> Result<(), Error> {
        let http = http(&self.base, &auth)?;
        // The connections kept open go on being used unless a certificate comes or goes.
        if self.credentials.mtls() || matches!(auth, Auth::Mtls { .. }) {
            *self.http.write().unwrap_or_else(PoisonError::into_inner) = http;
        }
        self.credentials.set(auth);
        Ok(())
    }

    /// `path`, a path under the base, as a URL.
    fn url(&self, path: &str) -> Result<Url, Error> {
        self.base
            .join(path.trim_start_matches('/'))
            .map_err(|e| Error::Client(format!("{path}: {e}")))
    }

    /// `headers`, a request's, with the credentials as `Authorization`.
    async fn headers(&self, mut headers: HeaderMap) -> Result<HeaderMap, Error> {
        let authorization = self
            .credentials
            .authorization()
            .await
            .map_err(Error::Client)?;
        authorized(&mut headers, authorization)?;
        Ok(headers)
    }

    /// Send `request`, whose URI is a path under the base.
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) async fn send(
        &self,
        request: http::Request<Body>,
    ) -> Result<http::Response<Body>, Error> {
        let (parts, body) = request.into_parts();
        let url = self.url(&parts.uri.to_string())?;
        let mut request = http::Request::new(body);
        *request.method_mut() = parts.method;
        *request.uri_mut() = native::uri(&url)?;
        *request.version_mut() = parts.version;
        *request.headers_mut() = self.headers(parts.headers).await?;
        *request.extensions_mut() = parts.extensions;
        let response = current(&self.http)
            .request(request)
            .await
            .map_err(|e| Error::Transport(native::chain(&e)))?;
        if response.status() == http::StatusCode::UNAUTHORIZED {
            self.credentials.refused();
        }
        Ok(response.map(|body| body.map_err(std::io::Error::other).boxed()))
    }

    /// Send `request`, whose URI is a path under the base.
    #[cfg(target_arch = "wasm32")]
    pub(super) async fn send(
        &self,
        request: http::Request<Body>,
    ) -> Result<http::Response<Body>, Error> {
        let (parts, body) = request.into_parts();
        let url = self.url(&parts.uri.to_string())?;
        let headers = self.headers(parts.headers).await?;
        // A browser's fetch takes a body whole.
        let body = body
            .collect()
            .await
            .map_err(|e| Error::Transport(e.to_string()))?
            .to_bytes();
        let sent = current(&self.http)
            .request(parts.method, url)
            .headers(headers)
            .body(body)
            .send();
        // A browser's fetch is not Send, and there is one thread for it.
        let response = send_wrapper::SendWrapper::new(sent)
            .await
            .map_err(|e| Error::Transport(format!("{e:#}")))?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            self.credentials.refused();
        }
        Ok(answered(response))
    }
}

/// `response`, as either transport's: its body read as it comes, on the one thread a browser's
/// fetch is read on.
#[cfg(target_arch = "wasm32")]
fn answered(response: reqwest::Response) -> http::Response<Body> {
    use futures_util::TryStreamExt;

    let mut answered = http::Response::builder().status(response.status());
    if let Some(headers) = answered.headers_mut() {
        *headers = response.headers().clone();
    }
    let body = send_wrapper::SendWrapper::new(response.bytes_stream())
        .map_ok(http_body::Frame::data)
        .map_err(std::io::Error::other);
    answered
        .body(http_body_util::StreamBody::new(body).boxed())
        .expect("a valid response")
}

/// `headers` with `authorization` as their `Authorization`, in place of any among them.
pub(super) fn authorized(
    headers: &mut HeaderMap,
    authorization: Option<Authorization>,
) -> Result<(), Error> {
    let value = match authorization {
        None => return Ok(()),
        Some(Authorization::Bearer(token)) => format!("Bearer {token}"),
        Some(Authorization::Basic { username, password }) => {
            let pair =
                base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"));
            format!("Basic {pair}")
        }
    };
    // Not shown in the error: it is a secret.
    let mut value = HeaderValue::from_str(&value)
        .map_err(|_| Error::Client("the credentials are not a header's value".into()))?;
    value.set_sensitive(true);
    headers.insert(header::AUTHORIZATION, value);
    Ok(())
}

/// What requests to `base` with `auth` are sent by: its connections opened with the
/// certificate of an [`Auth::Mtls`], read now. Refused where `auth` cannot go to `base`
/// ([`not_in_the_clear`]), or its certificate cannot be read.
#[cfg(not(target_arch = "wasm32"))]
fn http(base: &Url, auth: &Auth) -> Result<Http, Error> {
    not_in_the_clear(base, auth)?;
    let (identity, ca) = match auth {
        Auth::Mtls { cert, key, ca } => (
            Some(native::identity(cert, key)?),
            ca.as_deref().map(native::certificates).transpose()?,
        ),
        _ => (None, None),
    };
    let provider = native::provider();
    let verifier = match ca {
        None => rustls_platform_verifier::Verifier::new(provider.clone()),
        Some(authorities) => {
            rustls_platform_verifier::Verifier::new_with_extra_roots(authorities, provider.clone())
        }
    }
    .map_err(|e| Error::Client(format!("this host's certificate authorities: {e}")))?;
    Ok(native::pool(native::tls(
        provider,
        Arc::new(verifier),
        identity,
    )?))
}

/// What requests to `base` with `auth` are sent by: in a browser, which shows a certificate of
/// its own choosing and runs no command, a token or a password alone.
#[cfg(target_arch = "wasm32")]
fn http(base: &Url, auth: &Auth) -> Result<Http, Error> {
    not_in_the_clear(base, auth)?;
    match auth {
        Auth::Mtls { .. } => Err(Error::Client(
            "a certificate is the browser's to show: give none in a browser".into(),
        )),
        Auth::Bearer {
            token: crate::Token::Command { program, .. },
        } => Err(Error::Client(format!(
            "{program} is not run for a token in a browser: give the token"
        ))),
        _ => reqwest::Client::builder()
            .build()
            .map_err(|e| Error::Client(format!("{e:#}"))),
    }
}

/// Refuses `auth` to `base` when its token or password would go in the clear: over `http` to
/// any host but this machine's loopback, where a local server is (the protocol) and no wire.
/// A certificate is refused over `http` to any host: none is shown but as TLS opens.
fn not_in_the_clear(base: &Url, auth: &Auth) -> Result<(), Error> {
    if matches!(auth, Auth::None) || base.scheme() == "https" {
        return Ok(());
    }
    if matches!(auth, Auth::Mtls { .. }) {
        return Err(Error::Client(format!(
            "a certificate is not shown to {base}: reach the server over https"
        )));
    }
    let loopback = base.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    if !loopback {
        return Err(Error::Client(format!(
            "the credentials would go in the clear to {base}: reach the server over https"
        )));
    }
    Ok(())
}

/// HTTP/2 over hyper: the pool, TLS, and the proxy a connection goes through.
#[cfg(not(target_arch = "wasm32"))]
mod native {
    use std::{error::Error as StdError, future::Future, path::Path, pin::Pin, sync::Arc};

    use http::Uri;
    use hyper_util::{
        client::{
            legacy::{
                Client, ResponseFuture,
                connect::{HttpConnector, proxy::Tunnel},
            },
            proxy::matcher::Matcher,
        },
        rt::{TokioExecutor, TokioIo},
    };
    use rustls::{
        ClientConfig,
        client::danger::ServerCertVerifier,
        crypto::CryptoProvider,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    };
    use tokio::net::TcpStream;
    use tower_service::Service;
    use url::Url;

    use super::Body;
    use crate::Error;

    /// The connections requests go by, kept open and shared: HTTP/2's, and HTTP/1.1's for a
    /// request held open as long as what it carries goes on: one that upgrades its connection
    /// (`Upgrade`), which HTTP/2 has none of, and an event stream, which would otherwise hold
    /// one of the streams a server lets an HTTP/2 connection have at once.
    #[derive(Clone)]
    pub(crate) struct Pool {
        http2: Client<hyper_rustls::HttpsConnector<Proxied>, Body>,
        http1: Client<hyper_rustls::HttpsConnector<Proxied>, Body>,
    }

    impl Pool {
        /// Send `request` over the connections it goes by.
        pub(super) fn request(&self, request: http::Request<Body>) -> ResponseFuture {
            let headers = request.headers();
            let held_open = headers.contains_key(http::header::UPGRADE)
                || headers
                    .get(http::header::ACCEPT)
                    .is_some_and(|accept| accept == "text/event-stream");
            if held_open {
                self.http1.request(request)
            } else {
                self.http2.request(request)
            }
        }
    }

    /// The crypto TLS is opened with: the one a server of this crate's serves with.
    pub(super) fn provider() -> Arc<CryptoProvider> {
        Arc::new(rustls::crypto::aws_lc_rs::default_provider())
    }

    /// A pool whose connections over `https` open TLS as `tls` has it.
    pub(super) fn pool(tls: ClientConfig) -> Pool {
        let proxied = Proxied::from_env();
        let http2 = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls.clone())
            .https_or_http()
            .enable_http2()
            .wrap_connector(proxied.clone());
        let http1 = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .wrap_connector(proxied);
        Pool {
            http2: Client::builder(TokioExecutor::new())
                .http2_only(true)
                .build(http2),
            http1: Client::builder(TokioExecutor::new()).build(http1),
        }
    }

    /// What TLS is opened with: the server's certificate checked by `verifier`, and the
    /// client's own shown where there is one.
    pub(super) fn tls(
        provider: Arc<CryptoProvider>,
        verifier: Arc<dyn ServerCertVerifier>,
        identity: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
    ) -> Result<ClientConfig, Error> {
        let builder = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::Client(e.to_string()))?
            .dangerous()
            .with_custom_certificate_verifier(verifier);
        match identity {
            None => Ok(builder.with_no_client_auth()),
            Some((chain, key)) => builder
                .with_client_auth_cert(chain, key)
                .map_err(|e| Error::Client(format!("the client's certificate: {e}"))),
        }
    }

    fn read(path: &Path) -> Result<Vec<u8>, Error> {
        std::fs::read(path).map_err(|e| Error::Client(format!("{}: {e}", path.display())))
    }

    /// The certificate in PEM at `cert`, with the chain that leads to it, and its private key
    /// at `key`, which may be the file `cert` is.
    pub(super) fn identity(
        cert: &Path,
        key: &Path,
    ) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), Error> {
        let mut pem = read(cert)?;
        if key != cert {
            pem.push(b'\n');
            pem.extend(read(key)?);
        }
        let unusable = |why: &dyn std::fmt::Display| {
            Error::Client(format!(
                "no certificate and its key, in PEM, in {} and {}: {why}",
                cert.display(),
                key.display()
            ))
        };
        let chain = CertificateDer::pem_slice_iter(&pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| unusable(&e))?;
        if chain.is_empty() {
            return Err(unusable(&"no certificate"));
        }
        let key = PrivateKeyDer::from_pem_slice(&pem).map_err(|e| unusable(&e))?;
        Ok((chain, key))
    }

    /// The certificates in PEM at `path`, at least one.
    pub(super) fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, Error> {
        CertificateDer::pem_slice_iter(&read(path)?)
            .collect::<Result<Vec<_>, _>>()
            .ok()
            .filter(|found| !found.is_empty())
            .ok_or_else(|| Error::Client(format!("no certificate, in PEM, in {}", path.display())))
    }

    /// `url` as the URI a request is sent to.
    pub(super) fn uri(url: &Url) -> Result<Uri, Error> {
        url.as_str()
            .parse()
            .map_err(|e| Error::Client(format!("{url}: {e}")))
    }

    /// `error` with each error that caused it, as `a: b: c`.
    pub(super) fn chain(error: &dyn StdError) -> String {
        let mut said = error.to_string();
        let mut source = error.source();
        while let Some(error) = source {
            said.push_str(": ");
            said.push_str(&error.to_string());
            source = error.source();
        }
        said
    }

    /// A connection to where a request goes: straight there, or through a CONNECT tunnel of
    /// the `http` proxy the environment names for it.
    #[derive(Clone)]
    pub(crate) struct Proxied {
        direct: HttpConnector,
        proxies: Arc<Matcher>,
    }

    impl Proxied {
        fn from_env() -> Proxied {
            let mut direct = HttpConnector::new();
            // TLS goes over it, to `https` too.
            direct.enforce_http(false);
            direct.set_nodelay(true);
            Proxied {
                direct,
                proxies: Arc::new(Matcher::from_env()),
            }
        }
    }

    type BoxError = Box<dyn StdError + Send + Sync>;

    impl Service<Uri> for Proxied {
        type Response = TokioIo<TcpStream>;
        type Error = BoxError;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, BoxError>> + Send>>;

        fn poll_ready(
            &mut self,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), BoxError>> {
            self.direct.poll_ready(cx).map_err(Into::into)
        }

        fn call(&mut self, dst: Uri) -> Self::Future {
            let mut direct = self.direct.clone();
            let Some(proxy) = self.proxies.intercept(&dst) else {
                return Box::pin(async move { direct.call(dst).await.map_err(Into::into) });
            };
            Box::pin(async move {
                if proxy.uri().scheme_str() != Some("http") {
                    return Err(format!("the proxy {} is not an http one", proxy.uri()).into());
                }
                // The tunnel's port is `https`'s unless `dst` names one.
                let port = dst
                    .port_u16()
                    .unwrap_or(if dst.scheme_str() == Some("https") {
                        443
                    } else {
                        80
                    });
                let host = dst.host().ok_or("no host to connect to")?;
                let to: Uri = format!("http://{host}:{port}").parse()?;
                let mut tunnel = Tunnel::new(proxy.uri().clone(), direct);
                if let Some(auth) = proxy.basic_auth() {
                    tunnel = tunnel.with_auth(auth.clone());
                }
                tunnel.call(to).await.map_err(Into::into)
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sent(headers: &[(&str, &str)], authorization: Option<Authorization>) -> HeaderMap {
        let mut given = HeaderMap::new();
        for (name, value) in headers {
            let name = header::HeaderName::from_bytes(name.as_bytes()).unwrap();
            given.append(name, value.parse().unwrap());
        }
        authorized(&mut given, authorization).unwrap();
        given
    }

    #[test]
    fn a_token_takes_the_place_of_an_authorization_header_and_leaves_the_rest() {
        let given = [("authorization", "Bearer mine"), ("x-project", "p")];
        let headers = sent(&given, Some(Authorization::Bearer("t".into())));
        let authorization: Vec<_> = headers.get_all(header::AUTHORIZATION).iter().collect();
        assert_eq!(authorization, ["Bearer t"]);
        assert_eq!(headers["x-project"], "p");
    }

    #[test]
    fn a_password_goes_with_its_username_in_base64() {
        let basic = Authorization::Basic {
            username: "alice".into(),
            password: "secret".into(),
        };
        let headers = sent(&[("authorization", "Bearer mine")], Some(basic));
        let authorization: Vec<_> = headers.get_all(header::AUTHORIZATION).iter().collect();
        assert_eq!(authorization, ["Basic YWxpY2U6c2VjcmV0"]);
    }

    /// A certificate authority's certificate, and one it signed for `name` with its key, each
    /// in PEM.
    struct Signed {
        cert: String,
        key: String,
    }

    fn authority() -> (rcgen::Certificate, rcgen::KeyPair) {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        (params.self_signed(&key).unwrap(), key)
    }

    fn signed(name: &str, (ca, ca_key): &(rcgen::Certificate, rcgen::KeyPair)) -> Signed {
        let key = rcgen::KeyPair::generate().unwrap();
        let params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
        let cert = params.signed_by(&key, ca, ca_key).unwrap();
        Signed {
            cert: cert.pem(),
            key: key.serialize_pem(),
        }
    }

    /// A [`Tcp`] to the server at `url`, as [`Tcp::connect`] makes it but trusting only the
    /// server certificates `ca` signed.
    fn trusting(url: &str, auth: Auth, ca: &rcgen::Certificate) -> Tcp {
        let base = Url::parse(url).unwrap();
        let identity = match &auth {
            Auth::Mtls { cert, key, .. } => Some(native::identity(cert, key).unwrap()),
            _ => None,
        };
        let mut authorities = rustls::RootCertStore::empty();
        authorities.add(ca.der().clone()).unwrap();
        let provider = native::provider();
        let verifier = rustls::client::WebPkiServerVerifier::builder_with_provider(
            authorities.into(),
            provider.clone(),
        )
        .build()
        .unwrap();
        let http = native::pool(native::tls(provider, verifier, identity).unwrap());
        Tcp {
            http: Arc::new(RwLock::new(http)),
            base,
            credentials: Arc::new(Credentials::new(auth)),
        }
    }

    /// The PEM `contents` in a file of this test's, `name`.
    fn file(name: &str, contents: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("http-over-x-{}-{name}", std::process::id()));
        std::fs::write(&path, contents).unwrap();
        path
    }

    #[tokio::test]
    async fn mtls() {
        let ca = authority();
        let trusted = file("ca.pem", &ca.0.pem());
        let server = signed("127.0.0.1", &ca);
        let server = file("server.pem", &format!("{}{}", server.cert, server.key));
        // Two servers answering `204` over TLS: one that wants a client certificate `ca`
        // signed, and one that wants none.
        let mut urls = Vec::new();
        for tls in [
            crate::Tls::new(&server, &server).client_ca(&trusted),
            crate::Tls::new(&server, &server),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("https://{}/", listener.local_addr().unwrap()));
            let router = axum::Router::new().fallback(|| async { http::StatusCode::NO_CONTENT });
            tokio::spawn(async move { crate::serve_tls(router, listener, &tls).await });
        }
        let [url, open]: [String; 2] = urls.try_into().unwrap();
        let request = || http::Request::get("/").body(crate::full("")).unwrap();

        let alice = signed("alice", &ca);
        let cert = file("alice.pem", &alice.cert);
        let key = file("alice.key", &alice.key);
        let tcp = trusting(&url, Auth::mtls(&cert, &key), &ca.0);
        let response = tcp.send(request()).await.unwrap();
        assert_eq!(response.status(), 204);
        // HTTP/2, as the two agree on as TLS opens.
        assert_eq!(response.version(), http::Version::HTTP_2);

        // The server's authority given as a file, as a caller gives it.
        let auth = Auth::Mtls {
            cert: cert.clone(),
            key: key.clone(),
            ca: Some(trusted.clone()),
        };
        let tcp = Tcp::connect(&url, auth).unwrap();
        assert_eq!(tcp.send(request()).await.unwrap().status(), 204);
        // Without it, the server is not one to show a certificate to.
        let tcp = Tcp::connect(&url, Auth::mtls(&cert, &key)).unwrap();
        assert!(matches!(
            tcp.send(request()).await,
            Err(Error::Transport(_))
        ));

        // The certificate and its key in one file.
        let both = file("alice-both.pem", &format!("{}{}", alice.cert, alice.key));
        let tcp = trusting(&url, Auth::mtls(&both, &both), &ca.0);
        assert_eq!(tcp.send(request()).await.unwrap().status(), 204);

        // Without one, and with one another authority signed, no request is answered.
        let tcp = trusting(&url, Auth::None, &ca.0);
        assert!(matches!(
            tcp.send(request()).await,
            Err(Error::Transport(_))
        ));
        let mallory = signed("mallory", &authority());
        let theirs = file("mallory.pem", &format!("{}{}", mallory.cert, mallory.key));
        let tcp = trusting(&url, Auth::mtls(&theirs, &theirs), &ca.0);
        assert!(matches!(
            tcp.send(request()).await,
            Err(Error::Transport(_))
        ));

        // A server that wants no certificate answers a client that shows none.
        let tcp = trusting(&open, Auth::None, &ca.0);
        assert_eq!(tcp.send(request()).await.unwrap().status(), 204);

        for path in [cert, key, both, theirs, trusted, server] {
            let _ = std::fs::remove_file(path);
        }
    }

    #[test]
    fn a_certificate_is_given_over_https_and_in_files_that_hold_one() {
        let https = Url::parse("https://example.com/").unwrap();
        let ca = authority();
        let alice = signed("alice", &ca);
        let cert = file("only.pem", &alice.cert);
        let key = file("only.key", &alice.key);
        assert!(http(&https, &Auth::mtls(&cert, &key)).is_ok());

        // Not over http, to this machine even: no certificate would be shown.
        for url in ["http://example.com/", "http://127.0.0.1:9/"] {
            let refused = http(&Url::parse(url).unwrap(), &Auth::mtls(&cert, &key));
            let Err(Error::Client(why)) = refused else {
                panic!("{url}: not refused");
            };
            assert!(why.contains("https"), "{why}");
        }
        // A file that is not there is named, and so is a pair with no key between them.
        let missing = std::env::temp_dir().join("http-over-x-no-such.pem");
        let Err(Error::Client(why)) = http(&https, &Auth::mtls(&missing, &key)) else {
            panic!("a missing file: not refused");
        };
        assert!(why.contains("http-over-x-no-such.pem"), "{why}");
        let Err(Error::Client(why)) = http(&https, &Auth::mtls(&cert, &cert)) else {
            panic!("no key: not refused");
        };
        assert!(why.contains("only.pem"), "{why}");
        // And so is a `ca` with no certificate in it.
        let auth = Auth::Mtls {
            cert: cert.clone(),
            key: key.clone(),
            ca: Some(key.clone()),
        };
        let Err(Error::Client(why)) = http(&https, &auth) else {
            panic!("no authority: not refused");
        };
        assert!(why.contains("only.key"), "{why}");

        for path in [cert, key] {
            let _ = std::fs::remove_file(path);
        }
    }

    #[test]
    fn without_a_token_the_headers_go_as_given() {
        let headers = sent(&[("authorization", "Bearer mine")], None);
        assert_eq!(headers[header::AUTHORIZATION], "Bearer mine");
    }
}
