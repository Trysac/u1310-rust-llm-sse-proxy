# rust-llm-sse-proxy

An SSE streaming proxy for LLM APIs with per-client token quotas, clean stream cut-off, retries and Prometheus metrics.

## The problem

Teams sharing an LLM key need per-client quotas, but enforcing them on streaming responses is hard: proxies either buffer the stream or cut it mid-event. This proxy forwards SSE without buffering, counts tokens per client and ends the stream cleanly at the quota.

## What it does

- Forwards SSE streams event by event without buffering.
- Per-client token quota: when exceeded mid-stream the proxy sends a final error event and closes on an event boundary.
- Retries only before the first byte is sent.
- Prometheus metrics for requests, tokens and cut-offs per client.
- Documented throughput benchmark against the mock upstream.

## Quick start

```rust,no_run
use std::sync::Arc;

use rust_llm_sse_proxy::{ProxyConfig, SseProxy};

#[tokio::main]
async fn main() {
    let config = ProxyConfig::new("https://api.example.com/v1/chat/completions")
        .expect("valid upstream URL")
        .with_default_quota(10_000);
    let proxy = Arc::new(SseProxy::new(config).expect("valid configuration"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await.expect("bind");
    axum::serve(listener, proxy.clone().router()).await.expect("serve");
}
```

## Learn more

See `README.md`, `docs/ARCHITECTURE.md`, `docs/SECURITY.md` and `docs/BENCHMARK.md` in the repository.
