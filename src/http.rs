//! Firestore's REST API, over connections this driver opens itself.
//!
//! Every request goes to the address SpelaionDB gave (`connect_addr`, the local end of a tunnel
//! or proxy it opened) or to `host:port`, and never through a proxy of the system's: the core
//! decides the route. TLS is verified against `host`, which is also the name sent in SNI and in
//! `Host`. Every path is written by this driver from names it checked first.
//!
//! On Google's host the password is an access token the core gave (and renews, SpelaionDB's
//! ADR-095): it travels in `Authorization` (`Bearer`), never in an address, and every token this
//! endpoint was ever given is taken out of anything shown. The emulator gets `Bearer owner`,
//! which it reads as an administrator, and no secret at all.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::client::conn::http1::SendRequest;
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use spelaion_driver_api::{DriverError, Result, Secret};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::tls::Tls;

/// A connection idle longer than this is not used again: a request sent on a connection the
/// server is closing would be lost on the way.
const REUSE_WITHIN: Duration = Duration::from_secs(3);

/// The most of one whole response that is read: an answer of the catalog, or an error.
const MAX_BODY: usize = 64 * 1024 * 1024;

/// What the emulator is sent in place of a credential: it reads it as an administrator, past
/// its security rules.
const EMULATOR_AUTHORIZATION: &str = "Bearer owner";

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

/// Who the requests are made as.
pub enum Credential {
    /// The emulator: no secret.
    Emulator,
    /// Google's host: the access token the core gave, renewed by `renew_password`.
    Token(Secret),
}

/// Where the server is and how to reach it.
pub struct Endpoint {
    host: String,
    port: u16,
    connect_addr: Option<SocketAddr>,
    tls: Tls,
    /// `prefer` once decided: 0 not yet, 1 TLS, 2 plain.
    preferred: AtomicU8,
    connect_timeout: Duration,
    /// `Authorization`'s value for the next request.
    authorization: RwLock<String>,
    /// Whether this is Google's host, whose token may be renewed.
    renewable: bool,
    /// Every token this endpoint was given: none is ever shown.
    secrets: Mutex<Vec<String>>,
}

/// One response: its status and its whole body.
pub struct Response {
    pub status: StatusCode,
    pub body: Vec<u8>,
}

impl Endpoint {
    pub fn new(
        host: String,
        port: u16,
        connect_addr: Option<SocketAddr>,
        tls: Tls,
        connect_timeout: Duration,
        credential: Credential,
    ) -> Self {
        let (authorization, renewable, secrets) = match credential {
            Credential::Emulator => (EMULATOR_AUTHORIZATION.to_string(), false, Vec::new()),
            Credential::Token(token) => (
                format!("Bearer {}", token.expose()),
                true,
                vec![token.expose().to_string()],
            ),
        };
        Self {
            host,
            port,
            connect_addr,
            tls,
            preferred: AtomicU8::new(0),
            connect_timeout,
            authorization: RwLock::new(authorization),
            renewable,
            secrets: Mutex::new(secrets),
        }
    }

    /// A new token for every request started from now on (ADR-095, point 4).
    pub fn renew(&self, token: &Secret) -> Result<()> {
        if !self.renewable {
            return Err(DriverError::Other(
                "the Firestore emulator takes no credential: there is nothing to renew".into(),
            ));
        }
        if token.expose().is_empty() {
            return Err(DriverError::Other("the renewed token is empty".into()));
        }
        // Remembered before it is used, so nothing it causes can show it.
        self.secrets
            .lock()
            .expect("lock poisoned")
            .push(token.expose().to_string());
        *self.authorization.write().expect("lock poisoned") = format!("Bearer {}", token.expose());
        Ok(())
    }

    /// Every token out of anything shown.
    pub fn scrub(&self, text: &str) -> String {
        let mut text = text.to_string();
        for secret in self.secrets.lock().expect("lock poisoned").iter() {
            if !secret.is_empty() {
                text = text.replace(secret.as_str(), "***");
            }
        }
        text
    }

    async fn tcp(&self) -> Result<TcpStream> {
        let stream = match self.connect_addr {
            Some(addr) => TcpStream::connect(addr).await,
            None => TcpStream::connect((self.host.as_str(), self.port)).await,
        };
        let stream = stream.map_err(|e| {
            DriverError::Connection(format!("could not reach {}:{}: {e}", self.host, self.port))
        })?;
        let _ = stream.set_nodelay(true);
        Ok(stream)
    }

    async fn tls_stream(
        &self,
        config: &Arc<rustls::ClientConfig>,
        tcp: TcpStream,
    ) -> std::io::Result<Box<dyn Io>> {
        let name = ServerName::try_from(self.host.clone())
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        let stream = TlsConnector::from(config.clone())
            .connect(name, tcp)
            .await?;
        Ok(Box::new(stream))
    }

    /// A new connection, with the TLS its mode asks for.
    async fn open(&self) -> Result<Box<dyn Io>> {
        let tcp = self.tcp().await?;
        let tls_error = |e: std::io::Error| DriverError::Connection(format!("TLS: {e}"));
        match &self.tls {
            Tls::Off => Ok(Box::new(tcp)),
            Tls::Required(config) => self.tls_stream(config, tcp).await.map_err(tls_error),
            Tls::Preferred(config) => match self.preferred.load(Ordering::SeqCst) {
                1 => self.tls_stream(config, tcp).await.map_err(tls_error),
                2 => Ok(Box::new(tcp)),
                _ => match self.tls_stream(config, tcp).await {
                    Ok(stream) => {
                        self.preferred.store(1, Ordering::SeqCst);
                        Ok(stream)
                    }
                    Err(_) => {
                        self.preferred.store(2, Ordering::SeqCst);
                        Ok(Box::new(self.tcp().await?))
                    }
                },
            },
        }
    }

    async fn handshake(&self) -> Result<SendRequest<Full<Bytes>>> {
        let open = async {
            let io = self.open().await?;
            let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(io))
                .await
                .map_err(|e| DriverError::Connection(format!("HTTP: {e}")))?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            Ok(sender)
        };
        match tokio::time::timeout(self.connect_timeout, open).await {
            Ok(result) => result,
            Err(_) => Err(DriverError::Connection(format!(
                "could not connect to {}:{} within {} s",
                self.host,
                self.port,
                self.connect_timeout.as_secs()
            ))),
        }
    }

    fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<String>,
    ) -> Result<Request<Full<Bytes>>> {
        let host = if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        };
        let authorization = self.authorization.read().expect("lock poisoned").clone();
        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header(hyper::header::HOST, host)
            .header(hyper::header::AUTHORIZATION, authorization);
        if body.is_some() {
            builder = builder.header(hyper::header::CONTENT_TYPE, "application/json");
        }
        builder
            .body(Full::new(Bytes::from(body.unwrap_or_default())))
            .map_err(|e| DriverError::Other(format!("HTTP request: {e}")))
    }

    /// Sends one request on a connection of its own and gives its answer as it arrives: the
    /// body is read only as fast as the caller reads it, so the server waits for SpelaionDB's
    /// credit. A request is sent once: if it is lost on the way, it is not sent again.
    pub async fn stream(
        &self,
        method: Method,
        path: &str,
        body: Option<String>,
    ) -> Result<(StatusCode, Incoming)> {
        let request = self.request(method, path, body)?;
        let mut sender = self.handshake().await?;
        let response = sender.send_request(request).await.map_err(|e| {
            DriverError::Connection(self.scrub(&format!("the request was lost: {e}")))
        })?;
        Ok((response.status(), response.into_body()))
    }
}

/// One connection to the server, opened again when the last one is too old or closed.
pub struct Client {
    endpoint: Arc<Endpoint>,
    open: Option<(SendRequest<Full<Bytes>>, Instant)>,
}

impl Client {
    pub fn new(endpoint: Arc<Endpoint>) -> Self {
        Self {
            endpoint,
            open: None,
        }
    }

    /// Opens the connection the next request goes on, if there is none to use: what fails here
    /// failed before anything was sent.
    pub async fn connect(&mut self) -> Result<()> {
        let reusable = match &mut self.open {
            Some((sender, used)) if used.elapsed() < REUSE_WITHIN && !sender.is_closed() => {
                sender.ready().await.is_ok()
            }
            _ => false,
        };
        if !reusable {
            let sender = self.endpoint.handshake().await?;
            self.open = Some((sender, Instant::now()));
        }
        Ok(())
    }

    /// Sends one request and reads its whole answer. A request is sent once: if it is lost on
    /// the way, it is not sent again.
    pub async fn send(
        &mut self,
        method: Method,
        path: &str,
        body: Option<String>,
    ) -> Result<Response> {
        let request = self.endpoint.request(method, path, body)?;
        self.connect().await?;
        let (sender, used) = self.open.as_mut().expect("just opened");
        let sent = sender.send_request(request).await;
        *used = Instant::now();
        let response = match sent {
            Ok(response) => response,
            Err(e) => {
                self.open = None;
                return Err(DriverError::Connection(
                    self.endpoint.scrub(&format!("the request was lost: {e}")),
                ));
            }
        };
        let status = response.status();
        let mut body = response.into_body();
        let mut bytes = Vec::new();
        loop {
            match body.frame().await {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        bytes.extend_from_slice(&data);
                        if bytes.len() > MAX_BODY {
                            return Err(DriverError::Other(
                                "the server's answer is too large".into(),
                            ));
                        }
                    }
                }
                Some(Err(e)) => {
                    self.open = None;
                    return Err(DriverError::Connection(format!(
                        "the answer was cut off: {e}"
                    )));
                }
                None => break,
            }
        }
        Ok(Response {
            status,
            body: bytes,
        })
    }
}

/// The elements of a JSON array as its bytes arrive: Firestore streams a query's answer as one
/// array, `[{…},{…}]`, whose elements are read one by one and never all at once.
#[derive(Default)]
pub struct ArrayReader {
    buffer: Vec<u8>,
    /// Where reading stopped in `buffer`.
    pos: usize,
    started: bool,
    ended: bool,
}

/// The most one element may take: a document is at most 1 MiB in Firestore.
const MAX_ELEMENT: usize = 16 * 1024 * 1024;

impl ArrayReader {
    /// More bytes of the array.
    pub fn push(&mut self, bytes: &[u8]) {
        if self.pos > 0 && self.pos == self.buffer.len() {
            self.buffer.clear();
            self.pos = 0;
        } else if self.pos > 64 * 1024 {
            self.buffer.drain(..self.pos);
            self.pos = 0;
        }
        self.buffer.extend_from_slice(bytes);
    }

    /// Whether the array's closing `]` was read.
    pub fn ended(&self) -> bool {
        self.ended
    }

    /// The next whole element, `Ok(None)` when more bytes are needed or the array ended.
    pub fn next_element(&mut self) -> Result<Option<serde_json::Value>> {
        let invalid = || DriverError::Other("the server's answer is not a JSON array".into());
        loop {
            self.skip_space();
            let Some(&byte) = self.buffer.get(self.pos) else {
                return Ok(None);
            };
            if self.ended {
                return Err(invalid());
            }
            if !self.started {
                if byte != b'[' {
                    return Err(invalid());
                }
                self.started = true;
                self.pos += 1;
                continue;
            }
            match byte {
                b',' => {
                    self.pos += 1;
                    continue;
                }
                b']' => {
                    self.pos += 1;
                    self.ended = true;
                    return Ok(None);
                }
                _ => {}
            }
            let Some(end) = self.element_end()? else {
                if self.buffer.len() - self.pos > MAX_ELEMENT {
                    return Err(DriverError::Other(
                        "an element of the server's answer is too large".into(),
                    ));
                }
                return Ok(None);
            };
            let value =
                serde_json::from_slice(&self.buffer[self.pos..end]).map_err(|_| invalid())?;
            self.pos = end;
            return Ok(Some(value));
        }
    }

    fn skip_space(&mut self) {
        while self
            .buffer
            .get(self.pos)
            .is_some_and(|b| b.is_ascii_whitespace())
        {
            self.pos += 1;
        }
    }

    /// Where the element starting at `pos` ends, if all of it has arrived.
    fn element_end(&self) -> Result<Option<usize>> {
        let bytes = &self.buffer[self.pos..];
        let mut depth = 0usize;
        let mut quoted = false;
        let mut escaped = false;
        for (i, &b) in bytes.iter().enumerate() {
            if quoted {
                if escaped {
                    escaped = false;
                } else if b == b'\\' {
                    escaped = true;
                } else if b == b'"' {
                    quoted = false;
                    if depth == 0 {
                        return Ok(Some(self.pos + i + 1));
                    }
                }
                continue;
            }
            match b {
                b'"' => quoted = true,
                b'{' | b'[' => depth += 1,
                // A scalar element that the array's end closes.
                b']' if depth == 0 && i > 0 => return Ok(Some(self.pos + i)),
                b'}' | b']' => {
                    depth = depth.checked_sub(1).ok_or_else(|| {
                        DriverError::Other("the server's answer is not a JSON array".into())
                    })?;
                    if depth == 0 {
                        return Ok(Some(self.pos + i + 1));
                    }
                }
                // A scalar element ends at the next separator.
                b',' | b' ' | b'\n' | b'\r' | b'\t' if depth == 0 => {
                    return Ok(Some(self.pos + i));
                }
                _ => {}
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_array_is_read_element_by_element_whatever_its_pieces() {
        let text = br#"[ {"a": "x,]}\"y"}, {"b": [1, {"c": 2}]},
  {"readTime": "t"} ]"#;
        for size in [1, 2, 3, 7, text.len()] {
            let mut reader = ArrayReader::default();
            let mut seen = Vec::new();
            for chunk in text.chunks(size) {
                reader.push(chunk);
                while let Some(value) = reader.next_element().unwrap() {
                    seen.push(value);
                }
            }
            assert!(reader.ended(), "{size}");
            assert_eq!(
                seen,
                vec![
                    serde_json::json!({"a": "x,]}\"y"}),
                    serde_json::json!({"b": [1, {"c": 2}]}),
                    serde_json::json!({"readTime": "t"}),
                ],
                "{size}"
            );
        }
    }

    #[test]
    fn what_is_not_an_array_is_refused() {
        let mut reader = ArrayReader::default();
        reader.push(br#"{"error": 1}"#);
        assert!(reader.next_element().is_err());
        let mut reader = ArrayReader::default();
        reader.push(b"[] x");
        assert!(reader.next_element().unwrap().is_none());
        assert!(reader.next_element().is_err());
    }

    #[test]
    fn renewed_tokens_are_used_and_never_shown() {
        let endpoint = Endpoint::new(
            "firestore.googleapis.com".into(),
            443,
            None,
            Tls::Off,
            Duration::from_secs(1),
            Credential::Token(Secret::new("first-token")),
        );
        endpoint.renew(&Secret::new("second-token")).unwrap();
        let request = endpoint.request(Method::GET, "/", None).unwrap();
        assert_eq!(request.headers()["authorization"], "Bearer second-token");
        assert_eq!(
            endpoint.scrub("first-token then second-token"),
            "*** then ***"
        );
        let emulator = Endpoint::new(
            "127.0.0.1".into(),
            8080,
            None,
            Tls::Off,
            Duration::from_secs(1),
            Credential::Emulator,
        );
        assert!(emulator.renew(&Secret::new("x")).is_err());
        let request = emulator.request(Method::GET, "/", None).unwrap();
        assert_eq!(request.headers()["authorization"], "Bearer owner");
    }
}
