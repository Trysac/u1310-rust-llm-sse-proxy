//! The streaming proxy: axum handlers that forward SSE from an upstream.

use std::collections::HashMap;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::Request;
use axum::http::{Method, StatusCode, header};
use axum::response::Response;
use http_body::Frame;
use tokio::sync::mpsc;

use crate::error::Error;
use crate::http_client::{HttpClient, HttpResponse};
use crate::metrics::Metrics;
use crate::quota::QuotaRegistry;
use crate::sse::{SseEvent, SseParser};
use crate::tokens::count_tokens;

/// Maximum accepted request body size (1 MiB).
pub const MAX_BODY_BYTES: usize = 1024 * 1024;
/// Maximum events buffered between the upstream reader and the client writer.
///
/// This is the memory bound for a slow client: the forwarding task blocks on
/// this channel instead of buffering the stream.
pub const MAX_BUFFERED_EVENTS: usize = 16;
/// Maximum length of an `x-client-id` header value.
pub const MAX_CLIENT_ID_BYTES: usize = 128;

/// Events sent from the forwarding task to the client body.
type EventSender = mpsc::Sender<Result<Vec<u8>, Infallible>>;

/// A response body that streams the messages of a [`mpsc::Receiver`].
///
/// The allowed dependency set includes no `futures` crate, so the channel
/// cannot be handed to `Body::from_stream`; instead this implements the
/// `http_body` trait (re-exported by axum as [`HttpBody`]) directly over the
/// channel, forwarding one message per frame.
struct ChannelBody {
    rx: mpsc::Receiver<Result<Vec<u8>, Infallible>>,
}

impl ChannelBody {
    fn new(rx: mpsc::Receiver<Result<Vec<u8>, Infallible>>) -> Self {
        Self { rx }
    }
}

impl HttpBody for ChannelBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        match this.rx.poll_recv(cx) {
            Poll::Ready(Some(Ok(bytes))) => Poll::Ready(Some(Ok(Frame::data(Bytes::from(bytes))))),
            Poll::Ready(Some(Err(error))) => match error {},
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Wraps a channel receiver in a streaming [`Body`].
fn channel_body(rx: mpsc::Receiver<Result<Vec<u8>, Infallible>>) -> Body {
    Body::new(ChannelBody::new(rx))
}

/// Configuration for [`SseProxy`].
#[derive(Debug, Clone)]
pub struct ProxyConfig {
    /// Upstream URL that receives the chat requests (`https://` or `http://`).
    pub upstream: String,
    /// Token quota for clients without an override.
    pub default_quota: u64,
    /// Per-client quota overrides.
    pub client_quotas: HashMap<String, u64>,
    /// Maximum number of tracked clients (the oldest is evicted when full).
    pub max_clients: usize,
    /// Upstream attempts per request; retries happen only before the first
    /// byte is sent to the client.
    pub retry_attempts: u32,
    /// Delay between upstream attempts.
    pub retry_backoff_ms: u64,
    /// Extra authority trusted for `https://` upstreams, as a DER certificate.
    pub root_certificate: Option<Vec<u8>>,
}

impl ProxyConfig {
    /// Creates a configuration for `upstream`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidUpstream`] when the URL is blank, longer than
    /// 2048 bytes or not an `https://` or `http://` URL.
    pub fn new(upstream: &str) -> Result<Self, Error> {
        let url = upstream.trim();
        if url.is_empty() {
            return Err(Error::InvalidUpstream("blank".to_owned()));
        }
        if url.len() > 2048 {
            return Err(Error::InvalidUpstream("longer than 2048 bytes".to_owned()));
        }
        if !url.starts_with("https://") && !url.starts_with("http://") {
            return Err(Error::InvalidUpstream(
                "only https:// and http:// upstreams are supported".to_owned(),
            ));
        }
        Ok(Self {
            upstream: url.to_owned(),
            default_quota: 1_000_000,
            client_quotas: HashMap::new(),
            max_clients: 10_000,
            retry_attempts: 1,
            retry_backoff_ms: 100,
            root_certificate: None,
        })
    }

    /// Sets the default token quota.
    #[must_use]
    pub fn with_default_quota(mut self, quota: u64) -> Self {
        self.default_quota = quota;
        self
    }

    /// Sets a quota override for one client id.
    #[must_use]
    pub fn with_client_quota(mut self, client: &str, quota: u64) -> Self {
        self.client_quotas.insert(client.to_owned(), quota);
        self
    }

    /// Trusts one more authority for `https://` upstreams, besides the public ones.
    #[must_use]
    pub fn with_root_certificate(mut self, der: &[u8]) -> Self {
        self.root_certificate = Some(der.to_vec());
        self
    }

    /// Sets the retry behaviour: `attempts` upstream tries with `backoff_ms`
    /// between them, used only before the first byte is sent.
    #[must_use]
    pub fn with_retry(mut self, attempts: u32, backoff_ms: u64) -> Self {
        self.retry_attempts = attempts;
        self.retry_backoff_ms = backoff_ms;
        self
    }

    /// Sets the tracked-client cap.
    #[must_use]
    pub fn with_max_clients(mut self, max_clients: usize) -> Self {
        self.max_clients = max_clients;
        self
    }
}

/// The SSE streaming proxy.
pub struct SseProxy {
    client: HttpClient,
    config: ProxyConfig,
    quotas: QuotaRegistry,
    metrics: Metrics,
}

impl SseProxy {
    /// Builds a proxy from `config`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] when the quota or the client cap is
    /// zero or the root certificate is unusable, and [`Error::Metrics`] when the metric registry fails.
    pub fn new(config: ProxyConfig) -> Result<Self, Error> {
        if config.default_quota == 0 {
            return Err(Error::InvalidConfig(
                "default_quota must be at least 1".to_owned(),
            ));
        }
        if config.max_clients == 0 {
            return Err(Error::InvalidConfig(
                "max_clients must be at least 1".to_owned(),
            ));
        }
        let timeout = Duration::from_secs(10);
        let client = match &config.root_certificate {
            Some(root) => HttpClient::with_root_certificate(timeout, root)?,
            None => HttpClient::new(timeout),
        };
        let metrics = Metrics::new()?;
        let quotas = QuotaRegistry::new(
            config.default_quota,
            config.client_quotas.clone(),
            config.max_clients,
        );
        Ok(Self {
            client,
            config,
            quotas,
            metrics,
        })
    }

    /// The proxy's metrics.
    #[must_use]
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// Tokens charged to `client` so far.
    #[must_use]
    pub fn quota_used(&self, client: &str) -> u64 {
        self.quotas.used(client)
    }

    /// The token limit for `client`.
    #[must_use]
    pub fn quota_limit(&self, client: &str) -> u64 {
        self.quotas.limit_for(client)
    }

    /// An axum router serving `POST /v1/chat` and `GET /metrics`.
    pub fn router(self: Arc<Self>) -> axum::Router {
        let chat = Arc::clone(&self);
        let metrics = self;
        axum::Router::new()
            .route(
                "/v1/chat",
                axum::routing::post(move |request: Request| {
                    let chat = Arc::clone(&chat);
                    async move { chat.handle(request).await }
                }),
            )
            .route(
                "/metrics",
                axum::routing::get(move || {
                    let metrics = Arc::clone(&metrics);
                    async move { metrics.metrics_response() }
                }),
            )
    }

    /// The Prometheus exposition of this proxy's metrics.
    ///
    /// # Panics
    ///
    /// Never in practice: the response parts are static and always valid.
    #[must_use]
    pub fn metrics_response(&self) -> Response {
        Response::builder()
            .status(StatusCode::OK)
            .header(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )
            .body(Body::from(self.metrics.gather_text()))
            .expect("static response parts")
    }

    /// Forwards one chat request to the upstream and streams the SSE answer back.
    ///
    /// Rejections before streaming are reported as JSON error bodies; once the
    /// stream has started, failures end it with a final `event: error`.
    pub async fn handle(self: Arc<Self>, request: Request) -> Response {
        let (client, upstream) = match self.handle_inner(request).await {
            Ok(pair) => pair,
            Err(failure) => return error_response(&failure),
        };
        self.streaming_response(client, upstream)
    }

    async fn handle_inner(
        &self,
        request: Request,
    ) -> Result<(String, HttpResponse), (StatusCode, Error)> {
        if request.method() != Method::POST {
            return Err((StatusCode::METHOD_NOT_ALLOWED, Error::MethodNotAllowed));
        }
        let client = client_id(&request)?;
        let auth = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let content_type = request
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("application/json")
            .to_owned();
        let body = axum::body::to_bytes(request.into_body(), MAX_BODY_BYTES)
            .await
            .map_err(|_| (StatusCode::PAYLOAD_TOO_LARGE, Error::BodyTooLarge))?;
        self.metrics.record_request(&client);
        let upstream = self.fetch_upstream(auth, content_type, &body).await?;
        Ok((client, upstream))
    }

    async fn fetch_upstream(
        &self,
        auth: Option<String>,
        content_type: String,
        body: &[u8],
    ) -> Result<HttpResponse, (StatusCode, Error)> {
        let attempts = self.config.retry_attempts.max(1);
        let mut headers: Vec<(String, String)> = vec![
            ("accept".to_owned(), "text/event-stream".to_owned()),
            ("content-type".to_owned(), content_type),
        ];
        if let Some(auth) = auth {
            headers.push(("authorization".to_owned(), auth));
        }
        let mut last = (StatusCode::BAD_GATEWAY, Error::UpstreamStatus(500));
        for attempt in 1..=attempts {
            match self
                .client
                .request("POST", &self.config.upstream, &headers, body)
                .await
            {
                Ok(response) if (200..300).contains(&response.status) => {
                    // The first byte has not been sent yet, so retries were legal.
                    return Ok(response);
                }
                Ok(response) => {
                    last = (
                        StatusCode::BAD_GATEWAY,
                        Error::UpstreamStatus(response.status),
                    );
                }
                Err(error) => last = (StatusCode::BAD_GATEWAY, error),
            }
            if attempt < attempts && self.config.retry_backoff_ms > 0 {
                tokio::time::sleep(Duration::from_millis(self.config.retry_backoff_ms)).await;
            }
        }
        Err(last)
    }

    fn streaming_response(self: Arc<Self>, client: String, upstream: HttpResponse) -> Response {
        let (tx, rx) = mpsc::channel(MAX_BUFFERED_EVENTS);
        tokio::spawn(async move {
            self.forward_stream(client, upstream, tx).await;
        });
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
            .header("x-accel-buffering", "no")
            .body(channel_body(rx))
            .expect("static response parts")
    }

    async fn forward_stream(
        self: Arc<Self>,
        client: String,
        mut upstream: HttpResponse,
        tx: EventSender,
    ) {
        let mut parser = SseParser::new();
        loop {
            match upstream.body.next_chunk().await {
                Ok(Some(chunk)) => {
                    let text = String::from_utf8_lossy(&chunk);
                    if let Ok(events) = parser.push(&text) {
                        for event in events {
                            if self.forward_event(&client, &tx, event).await.is_err() {
                                return;
                            }
                        }
                    } else {
                        send_error(&tx, "upstream_stream_invalid", "").await;
                        return;
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    send_error(&tx, "upstream_disconnected", "").await;
                    return;
                }
            }
        }
        if let Ok(Some(event)) = parser.finish() {
            let _ = self.forward_event(&client, &tx, event).await;
        }
    }

    async fn forward_event(
        &self,
        client: &str,
        tx: &EventSender,
        event: SseEvent,
    ) -> Result<(), ()> {
        let tokens = count_tokens(&event.data_text());
        if let Err(Error::QuotaExceeded { limit, .. }) = self.quotas.try_charge(client, tokens) {
            self.metrics.record_cutoff(client);
            let detail = format!("client={client} limit={limit}");
            send_error(tx, "quota_exceeded", &detail).await;
            return Err(());
        }
        self.metrics.record_tokens(client, tokens);
        if tx.send(Ok(event.render().into_bytes())).await.is_err() {
            return Err(());
        }
        Ok(())
    }
}

async fn send_error(tx: &EventSender, code: &str, detail: &str) {
    let event = SseEvent::error(code, detail);
    let _ = tx.send(Ok(event.render().into_bytes())).await;
}

fn client_id(request: &Request) -> Result<String, (StatusCode, Error)> {
    let raw = request
        .headers()
        .get("x-client-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    let id = raw.trim();
    if id.is_empty() {
        return Err((StatusCode::BAD_REQUEST, Error::MissingClientId));
    }
    if id.len() > MAX_CLIENT_ID_BYTES {
        return Err((
            StatusCode::BAD_REQUEST,
            Error::InvalidClientId("longer than 128 bytes".to_owned()),
        ));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.' || b == b'_')
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Error::InvalidClientId(
                "allowed characters: ASCII letters, digits, '-', '.', '_'".to_owned(),
            ),
        ));
    }
    Ok(id.to_owned())
}

fn error_response(failure: &(StatusCode, Error)) -> Response {
    let (status, error) = failure;
    let message = error
        .to_string()
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace(|c: char| c.is_control(), " ");
    let body = format!(
        "{{\"error\":{{\"code\":\"{}\",\"message\":\"{}\"}}}}",
        error.code(),
        message
    );
    Response::builder()
        .status(*status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .expect("static response parts")
}

/// Creates a bounded channel paired with an `axum` body streaming whatever is
/// sent into it.
///
/// Tests use this to build mock upstreams; applications can use it to stream
/// any SSE body.
pub fn sse_body_channel(capacity: usize) -> (EventSender, Body) {
    let (tx, rx) = mpsc::channel(capacity);
    (tx, channel_body(rx))
}
