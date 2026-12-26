//! Minimal HTTP/1.1 client used to reach the upstream.
//!
//! The allowed dependency set offers no HTTP client with a streaming body API,
//! so this module implements the small subset the proxy needs: `POST` with a
//! fixed body and `Content-Length`, chunked and read-until-close response
//! bodies, over plain TCP or TLS (rustls).

use std::fmt::Write as _;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

use crate::error::{Error, clip};

/// Maximum size of the response header block (16 KiB).
const MAX_HEADER_BYTES: usize = 16 * 1024;
/// Maximum bytes buffered while decoding a body (64 KiB).
const MAX_BUFFER_BYTES: usize = 64 * 1024;
/// Maximum length of a chunk-size or trailer line (8 KiB).
const MAX_CHUNK_LINE_BYTES: usize = 8 * 1024;
/// Maximum number of trailer lines accepted.
const MAX_TRAILERS: usize = 64;
/// Bytes read from the socket per call.
const READ_SIZE: usize = 16 * 1024;

/// A connection to the upstream, with or without TLS.
trait Connection: AsyncRead + AsyncWrite + Send + Sync + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Sync + Unpin> Connection for T {}

type BoxedConnection = Box<dyn Connection>;

/// A minimal HTTP/1.1 client.
#[derive(Debug, Clone)]
pub struct HttpClient {
    connect_timeout: Duration,
    tls: Arc<ClientConfig>,
}

impl HttpClient {
    /// Creates a client with the given connect timeout, which covers the TLS handshake too.
    ///
    /// `https://` servers must present a certificate of a public authority (Mozilla's list).
    #[must_use]
    pub fn new(connect_timeout: Duration) -> Self {
        Self::with_roots(connect_timeout, public_roots())
    }

    /// Creates a client that also trusts `root`, an authority certificate in DER form.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] when the certificate cannot be read.
    pub fn with_root_certificate(connect_timeout: Duration, root: &[u8]) -> Result<Self, Error> {
        let mut roots = public_roots();
        roots
            .add(CertificateDer::from(root.to_vec()))
            .map_err(|_| Error::InvalidConfig("unusable root certificate".to_owned()))?;
        Ok(Self::with_roots(connect_timeout, roots))
    }

    fn with_roots(connect_timeout: Duration, roots: RootCertStore) -> Self {
        let tls = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .expect("the provider supports TLS 1.2 and 1.3")
            .with_root_certificates(roots)
            .with_no_client_auth();
        Self {
            connect_timeout,
            tls: Arc::new(tls),
        }
    }

    async fn connect(&self, target: &Target) -> Result<BoxedConnection, Error> {
        let stream = TcpStream::connect((target.host.as_str(), target.port))
            .await
            .map_err(|error| Error::Upstream(clip(&error.to_string())))?;
        if !target.tls {
            return Ok(Box::new(stream));
        }
        let name = ServerName::try_from(target.host.clone())
            .map_err(|_| Error::InvalidUpstream("invalid host".to_owned()))?;
        let stream = TlsConnector::from(self.tls.clone())
            .connect(name, stream)
            .await
            .map_err(|error| Error::Upstream(clip(&error.to_string())))?;
        Ok(Box::new(stream))
    }

    /// Sends `method` to `url` with `headers` and `body`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidUpstream`] for unusable URLs,
    /// [`Error::InvalidHeader`] for header-injection attempts and
    /// [`Error::Upstream`] for connection and framing failures.
    pub async fn request(
        &self,
        method: &str,
        url: &str,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<HttpResponse, Error> {
        let target = parse_url(url)?;
        if method.is_empty() || method.bytes().any(|b| b <= b' ') {
            return Err(Error::InvalidHeader("method".to_owned()));
        }
        for (name, value) in headers {
            if name.is_empty()
                || name.bytes().any(|b| b <= b' ')
                || value.bytes().any(|b| b == b'\r' || b == b'\n')
            {
                return Err(Error::InvalidHeader(clip(name)));
            }
        }
        let stream = tokio::time::timeout(self.connect_timeout, self.connect(&target))
            .await
            .map_err(|_| Error::Upstream("connect timed out".to_owned()))??;
        send_request(stream, method, &target, headers, body).await
    }
}

/// An HTTP response whose body is read chunk by chunk.
pub struct HttpResponse {
    /// The response status code.
    pub status: u16,
    /// The streaming response body.
    pub body: BodyReader,
}

/// Reads an HTTP body incrementally: `Content-Length`, chunked, or until close.
pub struct BodyReader {
    stream: BoxedConnection,
    buf: Vec<u8>,
    mode: Mode,
    chunk: Chunk,
    done: bool,
}

#[derive(Clone, Copy)]
enum Mode {
    Length(u64),
    Chunked,
    Eof,
}

#[derive(Clone, Copy)]
enum Chunk {
    Size,
    Data(u64),
    DataCrlf,
    Trailers,
}

impl BodyReader {
    /// Returns the next body chunk, or `None` once the body is complete.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Upstream`] when the connection breaks or the framing
    /// is invalid.
    pub async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>, Error> {
        if self.done {
            return Ok(None);
        }
        match self.mode {
            Mode::Eof => self.next_eof().await,
            Mode::Length(remaining) => self.next_length(remaining).await,
            Mode::Chunked => self.next_chunked().await,
        }
    }

    async fn next_eof(&mut self) -> Result<Option<Vec<u8>>, Error> {
        if self.buf.is_empty() && self.fill().await? == 0 {
            self.done = true;
            return Ok(None);
        }
        Ok(Some(std::mem::take(&mut self.buf)))
    }

    async fn next_length(&mut self, remaining: u64) -> Result<Option<Vec<u8>>, Error> {
        if remaining == 0 {
            self.done = true;
            return Ok(None);
        }
        if self.buf.is_empty() && self.fill().await? == 0 {
            return Err(Error::Upstream(
                "connection closed before the body ended".to_owned(),
            ));
        }
        let avail = u64::try_from(self.buf.len()).unwrap_or(u64::MAX);
        let take = usize::try_from(remaining.min(avail)).unwrap_or(self.buf.len());
        let out: Vec<u8> = self.buf.drain(..take).collect();
        self.mode = Mode::Length(remaining - u64::try_from(take).unwrap_or(remaining));
        Ok(Some(out))
    }

    async fn next_chunked(&mut self) -> Result<Option<Vec<u8>>, Error> {
        loop {
            match self.chunk {
                Chunk::Size => {
                    let line = self.read_line().await?;
                    let size = line.split(';').next().unwrap_or_default().trim();
                    let len = u64::from_str_radix(size, 16)
                        .map_err(|_| Error::Upstream("invalid chunk size".to_owned()))?;
                    self.chunk = if len == 0 {
                        Chunk::Trailers
                    } else {
                        Chunk::Data(len)
                    };
                }
                Chunk::Data(remaining) => {
                    if self.buf.is_empty() && self.fill().await? == 0 {
                        return Err(Error::Upstream("connection closed mid-chunk".to_owned()));
                    }
                    let avail = u64::try_from(self.buf.len()).unwrap_or(u64::MAX);
                    let take = usize::try_from(remaining.min(avail)).unwrap_or(self.buf.len());
                    let out: Vec<u8> = self.buf.drain(..take).collect();
                    let taken = u64::try_from(take).unwrap_or(remaining);
                    self.chunk = if taken == remaining {
                        Chunk::DataCrlf
                    } else {
                        Chunk::Data(remaining - taken)
                    };
                    return Ok(Some(out));
                }
                Chunk::DataCrlf => {
                    while self.buf.len() < 2 {
                        if self.fill().await? == 0 {
                            return Err(Error::Upstream("connection closed mid-chunk".to_owned()));
                        }
                    }
                    if self.buf[0] != b'\r' || self.buf[1] != b'\n' {
                        return Err(Error::Upstream("invalid chunk terminator".to_owned()));
                    }
                    self.buf.drain(..2);
                    self.chunk = Chunk::Size;
                }
                Chunk::Trailers => {
                    let mut trailers = 0usize;
                    loop {
                        let line = self.read_line().await?;
                        if line.is_empty() {
                            self.done = true;
                            return Ok(None);
                        }
                        trailers += 1;
                        if trailers > MAX_TRAILERS {
                            return Err(Error::Upstream("too many trailer lines".to_owned()));
                        }
                    }
                }
            }
        }
    }

    async fn read_line(&mut self) -> Result<String, Error> {
        loop {
            if let Some(pos) = find_crlf(&self.buf) {
                let line: Vec<u8> = self.buf.drain(..pos).collect();
                self.buf.drain(..2);
                return Ok(String::from_utf8_lossy(&line).into_owned());
            }
            if self.buf.len() > MAX_CHUNK_LINE_BYTES {
                return Err(Error::Upstream("chunk header line too long".to_owned()));
            }
            if self.fill().await? == 0 {
                return Err(Error::Upstream("connection closed mid-header".to_owned()));
            }
        }
    }

    async fn fill(&mut self) -> Result<usize, Error> {
        let room = MAX_BUFFER_BYTES
            .saturating_sub(self.buf.len())
            .min(READ_SIZE);
        if room == 0 {
            return Err(Error::Upstream("body buffer full".to_owned()));
        }
        let mut tmp = vec![0u8; room];
        let read = read_some(&mut self.stream, &mut tmp)
            .await
            .map_err(|error| Error::Upstream(clip(&error.to_string())))?;
        tmp.truncate(read);
        self.buf.extend_from_slice(&tmp);
        Ok(read)
    }
}

fn public_roots() -> RootCertStore {
    webpki_roots::TLS_SERVER_ROOTS.iter().cloned().collect()
}

async fn send_request(
    mut stream: BoxedConnection,
    method: &str,
    target: &Target,
    headers: &[(String, String)],
    body: &[u8],
) -> Result<HttpResponse, Error> {
    let mut head = String::new();
    write!(head, "{method} {} HTTP/1.1\r\n", target.path)
        .map_err(|_| Error::Upstream("request build failed".to_owned()))?;
    write!(
        head,
        "host: {}\r\nconnection: close\r\ncontent-length: {}\r\n",
        target.authority,
        body.len()
    )
    .map_err(|_| Error::Upstream("request build failed".to_owned()))?;
    for (name, value) in headers {
        write!(head, "{name}: {value}\r\n")
            .map_err(|_| Error::Upstream("request build failed".to_owned()))?;
    }
    head.push_str("\r\n");
    write_all(&mut stream, head.as_bytes())
        .await
        .map_err(|error| Error::Upstream(clip(&error.to_string())))?;
    write_all(&mut stream, body)
        .await
        .map_err(|error| Error::Upstream(clip(&error.to_string())))?;
    read_response(stream).await
}

async fn read_response(mut stream: BoxedConnection) -> Result<HttpResponse, Error> {
    let mut buf: Vec<u8> = Vec::with_capacity(1024);
    let head;
    loop {
        if let Some(pos) = find_double_crlf(&buf) {
            head = String::from_utf8_lossy(&buf[..pos]).into_owned();
            buf.drain(..pos + 4);
            break;
        }
        if buf.len() > MAX_HEADER_BYTES {
            return Err(Error::Upstream("response headers too large".to_owned()));
        }
        let mut tmp = vec![0u8; 4096];
        let read = read_some(&mut stream, &mut tmp)
            .await
            .map_err(|error| Error::Upstream(clip(&error.to_string())))?;
        if read == 0 {
            return Err(Error::Upstream(
                "connection closed before headers".to_owned(),
            ));
        }
        tmp.truncate(read);
        buf.extend_from_slice(&tmp);
    }
    parse_response(&head, buf, stream)
}

fn parse_response(
    head: &str,
    buf: Vec<u8>,
    stream: BoxedConnection,
) -> Result<HttpResponse, Error> {
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .unwrap_or_default()
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| Error::Upstream("malformed status line".to_owned()))?;
    let mut chunked = false;
    let mut length = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim();
        if name == "content-length" {
            length = Some(
                value
                    .parse::<u64>()
                    .map_err(|_| Error::Upstream("invalid content-length".to_owned()))?,
            );
        } else if name == "transfer-encoding" && value.to_ascii_lowercase().contains("chunked") {
            chunked = true;
        }
    }
    let mode = if chunked {
        Mode::Chunked
    } else {
        length.map_or(Mode::Eof, Mode::Length)
    };
    Ok(HttpResponse {
        status,
        body: BodyReader {
            stream,
            buf,
            mode,
            chunk: Chunk::Size,
            done: false,
        },
    })
}

struct Target {
    tls: bool,
    authority: String,
    host: String,
    port: u16,
    path: String,
}

fn parse_url(url: &str) -> Result<Target, Error> {
    let (tls, rest) = if let Some(rest) = url.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(Error::InvalidUpstream(
            "only https:// and http:// URLs are supported".to_owned(),
        ));
    };
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, format!("/{path}")),
        None => (rest, "/".to_owned()),
    };
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (
            host,
            port.parse::<u16>()
                .map_err(|_| Error::InvalidUpstream("invalid port".to_owned()))?,
        ),
        None => (authority, if tls { 443 } else { 80 }),
    };
    if host.is_empty() {
        return Err(Error::InvalidUpstream("empty host".to_owned()));
    }
    Ok(Target {
        tls,
        authority: authority.to_owned(),
        host: host.to_owned(),
        port,
        path,
    })
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|window| window == b"\r\n")
}

/// Reads once from `stream` without the `io-util` extension traits.
///
/// `tokio` is compiled without the `io-util` feature here, so the base
/// `AsyncRead` trait is polled directly through `std::future::poll_fn`.
async fn read_some(stream: &mut BoxedConnection, buf: &mut [u8]) -> Result<usize, io::Error> {
    poll_fn(|cx| {
        let mut read_buf = ReadBuf::new(buf);
        Pin::new(&mut *stream)
            .poll_read(cx, &mut read_buf)
            .map(|result| result.map(|()| read_buf.filled().len()))
    })
    .await
}

/// Writes all of `data` to `stream` without the `io-util` extension traits.
async fn write_all(stream: &mut BoxedConnection, mut data: &[u8]) -> Result<(), io::Error> {
    while !data.is_empty() {
        let written = poll_fn(|cx| Pin::new(&mut *stream).poll_write(cx, data)).await?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "the socket wrote zero bytes",
            ));
        }
        data = &data[written..];
    }
    // TLS may still hold the last record.
    poll_fn(|cx| Pin::new(&mut *stream).poll_flush(cx)).await
}

fn find_double_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|window| window == b"\r\n\r\n")
}
