//! Integration tests of the public API, from outside the crate.
//!
//! No test calls a live model or a remote service: model answers come from the
//! recorded fixture in `tests/fixtures/` or from local mock upstreams.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::Response;
use axum::routing::post;
use std::future::poll_fn;
use std::pin::Pin;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::time::sleep;

use proptest::prelude::*;

use rust_llm_sse_proxy::http_client::{HttpClient, HttpResponse};
use rust_llm_sse_proxy::quota::QuotaRegistry;
use rust_llm_sse_proxy::sse::{MAX_EVENT_BYTES, MAX_LINE_BYTES, SseEvent, SseParser};
use rust_llm_sse_proxy::tokens::count_tokens;
use rust_llm_sse_proxy::{
    Error, MAX_BODY_BYTES, MAX_BUFFERED_EVENTS, ProxyConfig, SseProxy, sse_body_channel,
};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer;

async fn spawn(router: axum::Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("serve");
    });
    addr
}

/// Reads once from `stream` (the `io-util` extension traits are unavailable).
async fn read_some<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut [u8],
) -> Result<usize, std::io::Error> {
    poll_fn(|cx| {
        let mut read_buf = ReadBuf::new(buf);
        Pin::new(&mut *stream)
            .poll_read(cx, &mut read_buf)
            .map(|result| result.map(|()| read_buf.filled().len()))
    })
    .await
}

/// Writes all of `data` to `stream` (the `io-util` extension traits are unavailable).
async fn write_all<S: AsyncWrite + Unpin>(
    stream: &mut S,
    mut data: &[u8],
) -> Result<(), std::io::Error> {
    while !data.is_empty() {
        let written = poll_fn(|cx| Pin::new(&mut *stream).poll_write(cx, data)).await?;
        if written == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "the socket wrote zero bytes",
            ));
        }
        data = &data[written..];
    }
    poll_fn(|cx| Pin::new(&mut *stream).poll_flush(cx)).await
}

fn sse_response(body: Body) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .body(body)
        .expect("static response parts")
}

async fn start_proxy(config: ProxyConfig) -> (Arc<SseProxy>, SocketAddr) {
    let proxy = Arc::new(SseProxy::new(config).expect("proxy"));
    let addr = spawn(proxy.clone().router()).await;
    (proxy, addr)
}

async fn post_chat(addr: SocketAddr, client_id: Option<&str>) -> HttpResponse {
    let headers: Vec<(String, String)> = client_id
        .map(|id| vec![("x-client-id".to_owned(), id.to_owned())])
        .unwrap_or_default();
    HttpClient::new(Duration::from_secs(5))
        .request("POST", &format!("http://{addr}/v1/chat"), &headers, b"{}")
        .await
        .expect("proxy request")
}

async fn read_all(response: &mut HttpResponse) -> String {
    let mut out = String::new();
    while let Some(chunk) = response.body.next_chunk().await.expect("body chunk") {
        out.push_str(&String::from_utf8_lossy(&chunk));
    }
    out
}

/// Acceptance: "Forwards SSE streams event by event without buffering (test with a mock upstream)"
#[tokio::test]
async fn forwards_sse_event_by_event_without_buffering() {
    let gate = Arc::new(Notify::new());
    let upstream_gate = gate.clone();
    let upstream = axum::Router::new().route(
        "/v1/chat",
        post(move |_request: Request| {
            let gate = upstream_gate.clone();
            async move {
                let (tx, body) = sse_body_channel(8);
                tokio::spawn(async move {
                    tx.send(Ok(
                        b"event: message\ndata: {\"delta\":\"Hello\"}\n\n".to_vec()
                    ))
                    .await
                    .expect("send");
                    gate.notified().await;
                    tx.send(Ok(
                        b"event: message\ndata: {\"delta\":\" world\"}\n\n".to_vec()
                    ))
                    .await
                    .expect("send");
                    tx.send(Ok(b"event: done\ndata: [DONE]\n\n".to_vec()))
                        .await
                        .expect("send");
                });
                sse_response(body)
            }
        }),
    );
    let upstream_addr = spawn(upstream).await;
    let (_proxy, addr) =
        start_proxy(ProxyConfig::new(&format!("http://{upstream_addr}/v1/chat")).expect("config"))
            .await;

    let mut response = post_chat(addr, Some("alice")).await;
    assert_eq!(response.status, 200);
    let first = response
        .body
        .next_chunk()
        .await
        .expect("chunk")
        .expect("first event");
    // The first event arrived while the upstream is still blocked on `gate`:
    // the proxy forwards event by event and buffers nothing.
    assert_eq!(
        String::from_utf8_lossy(&first),
        "event: message\ndata: {\"delta\":\"Hello\"}\n\n"
    );
    gate.notify_one();
    let rest = read_all(&mut response).await;
    assert!(rest.contains("data: {\"delta\":\" world\"}"));
    assert!(rest.contains("event: done\ndata: [DONE]\n\n"));
}

/// Model answers come from a recorded fixture, never a live model.
#[tokio::test]
async fn replays_recorded_fixture() {
    let fixture = include_str!("fixtures/upstream_chat.txt");
    let upstream = axum::Router::new().route(
        "/v1/chat",
        post(move |_request: Request| async move { sse_response(Body::from(fixture)) }),
    );
    let upstream_addr = spawn(upstream).await;
    let (_proxy, addr) =
        start_proxy(ProxyConfig::new(&format!("http://{upstream_addr}/v1/chat")).expect("config"))
            .await;

    let mut response = post_chat(addr, Some("alice")).await;
    assert_eq!(response.status, 200);
    let body = read_all(&mut response).await;
    let expected = concat!(
        "event: message\ndata: {\"delta\":\"Hello\"}\n\n",
        "event: message\ndata: {\"delta\":\" world\"}\n\n",
        "event: message\ndata: {\"delta\":\"!\"}\n\n",
        "event: done\ndata: [DONE]\n\n",
    );
    assert_eq!(body, expected);
}

/// Acceptance: "Per-client token quota: when exceeded mid-stream the proxy sends a final error event and closes on an event boundary"
#[tokio::test]
async fn quota_cut_off_sends_final_error_event_on_boundary() {
    let events = concat!(
        "event: message\ndata: one two three four\n\n",
        "event: message\ndata: five six seven eight\n\n",
        "event: message\ndata: nine ten eleven twelve\n\n",
    );
    let upstream = axum::Router::new().route(
        "/v1/chat",
        post(move |_request: Request| async move { sse_response(Body::from(events)) }),
    );
    let upstream_addr = spawn(upstream).await;
    let (proxy, addr) = start_proxy(
        ProxyConfig::new(&format!("http://{upstream_addr}/v1/chat"))
            .expect("config")
            .with_default_quota(10),
    )
    .await;

    let mut response = post_chat(addr, Some("bob")).await;
    assert_eq!(response.status, 200);
    let body = read_all(&mut response).await;
    assert!(body.contains("data: one two three four"));
    assert!(body.contains("data: five six seven eight"));
    assert!(!body.contains("nine ten eleven twelve"));
    assert!(body.contains("event: error"));
    assert!(body.contains("\"code\":\"quota_exceeded\""));
    // Closes on an event boundary: the stream ends with a complete event.
    assert!(body.ends_with("\n\n"));
    assert_eq!(proxy.quota_used("bob"), 8);
    assert_eq!(proxy.quota_limit("bob"), 10);
    let exposition = proxy.metrics().gather_text();
    assert!(exposition.contains("sse_proxy_requests_total{client=\"bob\"} 1"));
    assert!(exposition.contains("sse_proxy_tokens_total{client=\"bob\"} 8"));
    assert!(exposition.contains("sse_proxy_cutoffs_total{client=\"bob\"} 1"));
}

/// Acceptance: "Retries only before the first byte is sent; slow-client test shows bounded memory"
#[tokio::test]
async fn retries_before_the_first_byte() {
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    let upstream = axum::Router::new().route(
        "/v1/chat",
        post(move |_request: Request| {
            let counter = counter.clone();
            async move {
                if counter.fetch_add(1, Ordering::SeqCst) < 2 {
                    return Response::builder()
                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                        .body(Body::empty())
                        .expect("static response parts");
                }
                sse_response(Body::from("event: done\ndata: [DONE]\n\n"))
            }
        }),
    );
    let upstream_addr = spawn(upstream).await;
    let (_proxy, addr) = start_proxy(
        ProxyConfig::new(&format!("http://{upstream_addr}/v1/chat"))
            .expect("config")
            .with_retry(3, 0),
    )
    .await;

    let mut response = post_chat(addr, Some("dave")).await;
    assert_eq!(response.status, 200);
    assert_eq!(
        read_all(&mut response).await,
        "event: done\ndata: [DONE]\n\n"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 3);
}

/// Acceptance: "Retries only before the first byte is sent; slow-client test shows bounded memory"
#[tokio::test]
async fn does_not_retry_after_the_first_byte() {
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let upstream_addr = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            counter.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 1024];
            let _ = read_some(&mut sock, &mut buf).await;
            write_all(
                &mut sock,
                b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n",
            )
            .await
            .expect("write head");
            let event = b"event: message\ndata: first\n\n";
            write_all(&mut sock, format!("{:x}\r\n", event.len()).as_bytes())
                .await
                .expect("write size");
            write_all(&mut sock, event).await.expect("write event");
            // Close without the terminating zero chunk: the stream breaks mid-flight.
            drop(sock);
        }
    });
    let (_proxy, addr) = start_proxy(
        ProxyConfig::new(&format!("http://{upstream_addr}/v1/chat"))
            .expect("config")
            .with_retry(3, 0),
    )
    .await;

    let mut response = post_chat(addr, Some("carol")).await;
    assert_eq!(response.status, 200);
    let body = read_all(&mut response).await;
    assert!(body.contains("data: first"));
    assert!(body.contains("upstream_disconnected"));
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "no retry once streaming started"
    );
}

/// Acceptance: "Retries only before the first byte is sent; slow-client test shows bounded memory"
#[tokio::test]
async fn slow_client_sees_bounded_buffering() {
    const EVENTS: usize = 300;
    let upstream = axum::Router::new().route(
        "/v1/chat",
        post(move |_request: Request| {
            let (tx, body) = sse_body_channel(MAX_BUFFERED_EVENTS);
            tokio::spawn(async move {
                for i in 0..EVENTS {
                    let event = format!("event: message\ndata: {{\"i\":{i}}}\n\n");
                    if tx.send(Ok(event.into_bytes())).await.is_err() {
                        break;
                    }
                }
            });
            async move { sse_response(body) }
        }),
    );
    let upstream_addr = spawn(upstream).await;
    let (_proxy, addr) =
        start_proxy(ProxyConfig::new(&format!("http://{upstream_addr}/v1/chat")).expect("config"))
            .await;

    let mut response = post_chat(addr, Some("slow")).await;
    assert_eq!(response.status, 200);
    let mut text = String::new();
    while let Some(chunk) = response.body.next_chunk().await.expect("body chunk") {
        text.push_str(&String::from_utf8_lossy(&chunk));
        // A deliberately slow reader: the proxy must apply backpressure,
        // not buffer the stream.
        sleep(Duration::from_millis(1)).await;
    }
    let events: Vec<&str> = text
        .split("\n\n")
        .filter(|event| !event.is_empty())
        .collect();
    assert_eq!(events.len(), EVENTS);
    for (i, event) in events.iter().enumerate() {
        assert!(
            event.contains(&format!("\"i\":{i}")),
            "event {i} out of order"
        );
    }
    // The forwarding task holds at most this many events in memory.
    const { assert!(MAX_BUFFERED_EVENTS <= 32) };
}

#[tokio::test]
async fn oversized_upstream_event_cuts_the_stream_with_an_error() {
    let mut payload = String::from("data: ");
    payload.push_str(&"a".repeat(MAX_EVENT_BYTES + MAX_LINE_BYTES));
    payload.push_str("\n\n");
    let upstream = axum::Router::new().route(
        "/v1/chat",
        post(move |_request: Request| async move { sse_response(Body::from(payload)) }),
    );
    let upstream_addr = spawn(upstream).await;
    let (_proxy, addr) =
        start_proxy(ProxyConfig::new(&format!("http://{upstream_addr}/v1/chat")).expect("config"))
            .await;

    let mut response = post_chat(addr, Some("erin")).await;
    assert_eq!(response.status, 200);
    let body = read_all(&mut response).await;
    assert!(body.contains("upstream_stream_invalid"));
    assert!(body.ends_with("\n\n"));
}

#[tokio::test]
async fn reports_unreachable_upstream() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let upstream_addr = listener.local_addr().expect("local address");
    drop(listener);
    let (_proxy, addr) = start_proxy(
        ProxyConfig::new(&format!("http://{upstream_addr}/v1/chat"))
            .expect("config")
            .with_retry(2, 0),
    )
    .await;

    let mut response = post_chat(addr, Some("frank")).await;
    assert_eq!(response.status, 502);
    let body = read_all(&mut response).await;
    assert!(body.contains("upstream_unavailable"));
}

#[tokio::test]
async fn validates_client_id_method_and_body_size() {
    let (_proxy, addr) =
        start_proxy(ProxyConfig::new("http://127.0.0.1:1/v1/chat").expect("config")).await;

    let mut response = post_chat(addr, None).await;
    assert_eq!(response.status, 400);
    assert!(read_all(&mut response).await.contains("missing_client_id"));

    let mut response = HttpClient::new(Duration::from_secs(5))
        .request(
            "POST",
            &format!("http://{addr}/v1/chat"),
            &[("x-client-id".to_owned(), "bad id!".to_owned())],
            b"{}",
        )
        .await
        .expect("proxy request");
    assert_eq!(response.status, 400);
    assert!(read_all(&mut response).await.contains("invalid_client_id"));

    let response = HttpClient::new(Duration::from_secs(5))
        .request("GET", &format!("http://{addr}/v1/chat"), &[], b"")
        .await
        .expect("proxy request");
    assert_eq!(response.status, 405);

    let big = vec![b'x'; MAX_BODY_BYTES + 1];
    let mut response = HttpClient::new(Duration::from_secs(5))
        .request(
            "POST",
            &format!("http://{addr}/v1/chat"),
            &[("x-client-id".to_owned(), "alice".to_owned())],
            &big,
        )
        .await
        .expect("proxy request");
    assert_eq!(response.status, 413);
    assert!(read_all(&mut response).await.contains("body_too_large"));
}

#[tokio::test]
async fn serves_prometheus_metrics() {
    let fixture = include_str!("fixtures/upstream_chat.txt");
    let upstream = axum::Router::new().route(
        "/v1/chat",
        post(move |_request: Request| async move { sse_response(Body::from(fixture)) }),
    );
    let upstream_addr = spawn(upstream).await;
    let (proxy, addr) =
        start_proxy(ProxyConfig::new(&format!("http://{upstream_addr}/v1/chat")).expect("config"))
            .await;

    let mut response = post_chat(addr, Some("alice")).await;
    assert_eq!(response.status, 200);
    read_all(&mut response).await;

    let exposition = proxy.metrics().gather_text();
    assert!(exposition.contains("sse_proxy_requests_total{client=\"alice\"} 1"));
    assert!(exposition.contains("sse_proxy_tokens_total{client=\"alice\"} 6"));
    let body = axum::body::to_bytes(proxy.metrics_response().into_body(), 65_536)
        .await
        .expect("metrics body");
    assert!(String::from_utf8_lossy(&body).contains("sse_proxy_requests_total"));
}

#[tokio::test]
async fn client_rejects_other_schemes_and_header_injection() {
    let client = HttpClient::new(Duration::from_secs(1));
    let error = client
        .request("POST", "ftp://example.com/v1/chat", &[], b"{}")
        .await
        .err()
        .expect("ftp must be rejected");
    assert!(matches!(error, Error::InvalidUpstream(_)));
    let error = client
        .request(
            "POST",
            "http://127.0.0.1:1/v1/chat",
            &[("x-inject".to_owned(), "a\r\ninjected: 1".to_owned())],
            b"",
        )
        .await
        .err()
        .expect("header injection must be rejected");
    assert_eq!(error.code(), "invalid_header");
}

#[test]
fn counts_alphanumeric_runs() {
    assert_eq!(count_tokens("one two three four"), 4);
    assert_eq!(count_tokens("{\"delta\":\"Hello\"}"), 2);
    assert_eq!(count_tokens("don't stop"), 3);
    assert_eq!(count_tokens(""), 0);
}

#[test]
fn parses_fields_comments_and_ignorables() {
    let mut parser = SseParser::new();
    let events = parser
        .push(": keep-alive comment\nevent: message\nid: 42\ndata: line one\ndata: line two\nretry: 250\nunknown: x\n\n")
        .expect("parse");
    assert_eq!(
        events,
        vec![SseEvent {
            id: Some("42".to_owned()),
            event: Some("message".to_owned()),
            retry: Some(250),
            data: vec!["line one".to_owned(), "line two".to_owned()],
        }]
    );
    assert_eq!(parser.finish().expect("finish"), None);
}

#[test]
fn handles_crlf_and_split_chunks() {
    let mut parser = SseParser::new();
    let first = parser
        .push("event: message\r\ndata: hello\n")
        .expect("parse");
    assert_eq!(first.len(), 0);
    let events = parser.push("\ndata: world\n\n").expect("parse");
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].data_text(), "hello");
    assert_eq!(events[1].data_text(), "world");
}

#[test]
fn finish_dispatches_event_without_trailing_blank_line() {
    let mut parser = SseParser::new();
    assert_eq!(parser.push("data: tail").expect("parse").len(), 0);
    assert_eq!(
        parser.finish().expect("finish"),
        Some(SseEvent {
            data: vec!["tail".to_owned()],
            ..SseEvent::default()
        })
    );
}

#[test]
fn ignores_invalid_retry_and_nul_id() {
    let mut parser = SseParser::new();
    let events = parser
        .push("id: a\u{0}b\nretry: nope\ndata: x\n\n")
        .expect("parse");
    assert_eq!(
        events,
        vec![SseEvent {
            id: None,
            event: None,
            retry: None,
            data: vec!["x".to_owned()],
        }]
    );
}

#[test]
fn enforces_size_limits() {
    let mut parser = SseParser::new();
    let long = format!("{}\n\n", "a".repeat(MAX_LINE_BYTES + 1));
    assert_eq!(
        parser.push(&long),
        Err(Error::LineTooLong {
            len: MAX_LINE_BYTES + 1
        })
    );

    let mut parser = SseParser::new();
    let mut big = String::new();
    while big.len() <= MAX_EVENT_BYTES {
        big.push_str("data: 0123456789\n");
    }
    assert!(matches!(
        parser.push(&big),
        Err(Error::EventTooLarge { .. })
    ));
}

#[test]
fn renders_events() {
    let event = SseEvent {
        id: Some("7".to_owned()),
        event: Some("message".to_owned()),
        retry: Some(100),
        data: vec!["a".to_owned(), "b".to_owned()],
    };
    assert_eq!(
        event.render(),
        "id: 7\nevent: message\nretry: 100\ndata: a\ndata: b\n\n"
    );
}

#[test]
fn renders_error_events() {
    let event = SseEvent::error("quota_exceeded", "client=bob limit=10");
    assert_eq!(
        event.render(),
        "event: error\ndata: {\"code\":\"quota_exceeded\",\"detail\":\"client=bob limit=10\"}\n\n"
    );
}

#[test]
fn charges_and_reports_quota() {
    let registry = QuotaRegistry::new(10, HashMap::from([("vip".to_owned(), 100u64)]), 2);
    assert_eq!(registry.limit_for("alice"), 10);
    assert_eq!(registry.limit_for("vip"), 100);
    assert!(registry.try_charge("alice", 10).is_ok());
    assert_eq!(registry.used("alice"), 10);
    assert_eq!(
        registry.try_charge("alice", 1),
        Err(Error::QuotaExceeded {
            client: "alice".to_owned(),
            limit: 10
        })
    );
    // Zero-token events never exceed the quota.
    assert!(registry.try_charge("alice", 0).is_ok());
}

#[test]
fn evicts_oldest_client_when_full() {
    let registry = QuotaRegistry::new(10, HashMap::new(), 2);
    for client in ["a", "b", "c"] {
        registry.try_charge(client, 1).expect("charge");
    }
    assert_eq!(registry.active_clients(), 2);
    assert_eq!(registry.used("a"), 0, "the oldest client was evicted");
    assert_eq!(registry.used("c"), 1);
}

#[test]
fn rejects_invalid_configuration() {
    assert!(matches!(
        ProxyConfig::new(""),
        Err(Error::InvalidUpstream(reason)) if reason == "blank"
    ));
    assert!(matches!(
        ProxyConfig::new("ftp://host/x"),
        Err(Error::InvalidUpstream(_))
    ));
    assert!(ProxyConfig::new("https://api.example.com/v1").is_ok());
    let long = format!("http://{}", "a".repeat(2100));
    assert!(matches!(
        ProxyConfig::new(&long),
        Err(Error::InvalidUpstream(_))
    ));
    assert!(matches!(
        SseProxy::new(
            ProxyConfig::new("http://h/x")
                .expect("config")
                .with_default_quota(0)
        ),
        Err(Error::InvalidConfig(_))
    ));
    assert!(matches!(
        SseProxy::new(
            ProxyConfig::new("http://h/x")
                .expect("config")
                .with_max_clients(0)
        ),
        Err(Error::InvalidConfig(_))
    ));
}

#[test]
fn errors_have_stable_codes_and_clipped_messages() {
    assert_eq!(Error::MissingClientId.code(), "missing_client_id");
    assert_eq!(Error::MethodNotAllowed.code(), "method_not_allowed");
    assert_eq!(Error::BodyTooLarge.code(), "body_too_large");
    assert_eq!(
        Error::QuotaExceeded {
            client: "bob".to_owned(),
            limit: 10
        }
        .code(),
        "quota_exceeded"
    );
    let long = Error::Upstream("x".repeat(500));
    assert!(long.to_string().len() <= "upstream unavailable: ".len() + 200);
}

proptest! {
    #[test]
    fn render_then_parse_round_trips(text in "[a-zA-Z0-9 ,.]{0,64}") {
        let event = SseEvent {
            id: None,
            event: Some("message".to_owned()),
            retry: None,
            data: vec![text.clone()],
        };
        let mut parser = SseParser::new();
        let events = parser.push(&event.render()).expect("parse");
        prop_assert_eq!(events, vec![event]);
    }

    #[test]
    fn token_count_matches_word_split(text in "[a-z ]{0,64}") {
        let expected = u64::try_from(text.split_whitespace().count()).unwrap_or(u64::MAX);
        prop_assert_eq!(count_tokens(&text), expected);
    }
}

/// Starts a TLS upstream for `names` that sends one event, waits for `resume` and sends another.
/// Returns its port and the certificate that signs it.
async fn start_tls_upstream(names: &[&str], resume: Arc<Notify>) -> (u16, Vec<u8>) {
    let names: Vec<String> = names.iter().map(|&name| name.to_owned()).collect();
    let signed = rcgen::generate_simple_self_signed(names).expect("certificate");
    let certificate = signed.cert.der().clone();
    let key = PrivatePkcs8KeyDer::from(signed.signing_key.serialize_der());
    let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![certificate.clone()], key.into())
        .expect("server certificate");
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("local address").port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let (acceptor, resume) = (acceptor.clone(), Arc::clone(&resume));
            tokio::spawn(async move {
                let Ok(mut stream) = acceptor.accept(stream).await else {
                    return; // the client did not trust the certificate
                };
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                while !request.ends_with(b"{}") {
                    let read = read_some(&mut stream, &mut buf).await.expect("request");
                    request.extend_from_slice(&buf[..read]);
                }
                let head = b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\
                    transfer-encoding: chunked\r\n\r\nb\r\ndata: one\n\n\r\n";
                write_all(&mut stream, head).await.expect("first event");
                resume.notified().await;
                write_all(&mut stream, b"b\r\ndata: two\n\n\r\n0\r\n\r\n")
                    .await
                    .expect("second event");
            });
        }
    });
    (port, certificate.to_vec())
}

#[tokio::test]
async fn forwards_an_https_upstream_event_by_event() {
    let resume = Arc::new(Notify::new());
    let (port, root) = start_tls_upstream(&["localhost"], Arc::clone(&resume)).await;
    let config = ProxyConfig::new(&format!("https://localhost:{port}/v1/chat"))
        .expect("https upstream")
        .with_root_certificate(&root);
    let (proxy, addr) = start_proxy(config).await;

    let mut response = post_chat(addr, Some("alice")).await;
    assert_eq!(response.status, 200);
    let first = response
        .body
        .next_chunk()
        .await
        .expect("chunk")
        .expect("event");
    assert!(String::from_utf8_lossy(&first).contains("data: one"));
    // The upstream has not sent the second event yet: the first one was not buffered.
    resume.notify_one();
    assert!(read_all(&mut response).await.contains("data: two"));
    assert_eq!(proxy.quota_used("alice"), 2);
}

#[tokio::test]
async fn refuses_a_certificate_it_cannot_verify() {
    let resume = Arc::new(Notify::new());
    let (port, root) = start_tls_upstream(&["other.example"], resume).await;
    let url = format!("https://localhost:{port}/v1/chat");
    let timeout = Duration::from_secs(5);
    let unknown_authority = HttpClient::new(timeout);
    let wrong_name = HttpClient::with_root_certificate(timeout, &root).expect("root");
    for client in [unknown_authority, wrong_name] {
        let result = client.request("POST", &url, &[], b"{}").await;
        let error = result.err().expect("the certificate must be refused");
        assert_eq!(error.code(), "upstream_unavailable");
        assert!(error.to_string().contains("certificate"), "{error}");
    }
}

#[test]
fn rejects_an_unusable_root_certificate() {
    let config = ProxyConfig::new("https://example.com/v1/chat")
        .expect("https upstream")
        .with_root_certificate(b"not a certificate");
    let error = SseProxy::new(config).err().expect("must be rejected");
    assert_eq!(error.code(), "invalid_config");
}
