//! Throughput of the proxy against a local mock upstream.
//!
//! Acceptance: "Documented throughput benchmark against the mock upstream"
//!
//! The gate is a deliberately low floor (200,000 bytes/s) so slow CI machines
//! stay green; the printed measurement is the result. See `docs/BENCHMARK.md`.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::Response;
use rust_llm_sse_proxy::http_client::HttpClient;
use rust_llm_sse_proxy::{ProxyConfig, SseProxy};
use tokio::net::TcpListener;

/// Number of events in the benchmark payload (about 4 MiB).
const EVENTS: usize = 4096;
/// Bytes per second the proxy must sustain through the mock upstream.
const FLOOR_BYTES_PER_SEC: u128 = 200_000;

fn payload() -> String {
    let pad = "x".repeat(1000);
    let mut out = String::new();
    for i in 0..EVENTS {
        let _ = write!(
            out,
            "event: message\ndata: {{\"i\":{i},\"pad\":\"{pad}\"}}\n\n"
        );
    }
    out
}

#[tokio::test]
async fn sustained_throughput_against_mock_upstream() {
    let payload = payload();
    let expected = payload.len();
    let upstream_payload = payload.clone();
    let upstream = axum::Router::new().route(
        "/v1/chat",
        axum::routing::post(move |_request: Request| {
            let payload = upstream_payload.clone();
            async move {
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(Body::from(payload))
                    .expect("static response parts")
            }
        }),
    );
    let upstream_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let upstream_addr = upstream_listener.local_addr().expect("local address");
    tokio::spawn(async move {
        axum::serve(upstream_listener, upstream)
            .await
            .expect("serve");
    });

    let config = ProxyConfig::new(&format!("http://{upstream_addr}/v1/chat")).expect("config");
    let proxy = Arc::new(SseProxy::new(config).expect("proxy"));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        axum::serve(listener, proxy.clone().router())
            .await
            .expect("serve");
    });

    let started = Instant::now();
    let mut response = HttpClient::new(Duration::from_secs(10))
        .request(
            "POST",
            &format!("http://{addr}/v1/chat"),
            &[("x-client-id".to_owned(), "bench".to_owned())],
            b"{}",
        )
        .await
        .expect("proxy request");
    let mut bytes = 0u64;
    while let Some(chunk) = response.body.next_chunk().await.expect("body chunk") {
        bytes += u64::try_from(chunk.len()).unwrap_or(u64::MAX);
    }
    let elapsed_ns = started.elapsed().as_nanos().max(1);
    let throughput = u128::from(bytes) * 1_000_000_000 / elapsed_ns;
    eprintln!("throughput against the mock upstream: {throughput} bytes/s over {bytes} bytes");
    assert_eq!(
        bytes,
        u64::try_from(expected).unwrap_or(u64::MAX),
        "every event must be forwarded"
    );
    assert!(
        throughput >= FLOOR_BYTES_PER_SEC,
        "throughput {throughput} bytes/s is below the {FLOOR_BYTES_PER_SEC} bytes/s floor"
    );
}
