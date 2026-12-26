# rust-llm-sse-proxy

SSE streaming proxy for LLM APIs with per-client token quotas, clean stream cut-off, retries and Prometheus metrics.

Teams sharing an LLM key need per-client quotas, but enforcing them on streaming responses is hard: proxies either buffer the stream or cut it mid-event. This proxy forwards SSE without buffering, counts tokens per client and ends the stream cleanly at the quota.

## Features

- Forwards SSE streams event by event without buffering (test with a mock upstream).
- Per-client token quota: when exceeded mid-stream the proxy sends a final error event and closes on an event boundary.
- Retries only before the first byte is sent; slow-client test shows bounded memory.
- Prometheus metrics for requests, tokens and cut-offs per client.
- Documented throughput benchmark against the mock upstream.

## Usage

```rust,no_run
use std::sync::Arc;

use rust_llm_sse_proxy::{ProxyConfig, SseProxy};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let config = ProxyConfig::new("https://api.example.com/v1/chat/completions")
        .expect("valid upstream URL")
        .with_default_quota(10_000);
    let proxy = Arc::new(SseProxy::new(config).expect("valid configuration"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await.expect("bind");
    axum::serve(listener, proxy.clone().router()).await.expect("serve");
}
```

Send chat requests to `http://127.0.0.1:3000/v1/chat` with an `x-client-id` header and an `authorization` header: the proxy forwards the request upstream and streams the SSE answer back, charging each forwarded event's tokens against the client's quota.

## Configuration

| Setting | Default | Meaning |
| --- | --- | --- |
| `with_default_quota` | 1,000,000 | Token quota for clients without an override. |
| `with_client_quota` | – | Quota override for one client id. |
| `with_retry` | 1 attempt | Upstream attempts; retries happen only before the first byte is sent. |
| `with_root_certificate` | – | One more trusted authority (DER) for `https://` upstreams, besides the public ones. |
| `with_max_clients` | 10,000 | Tracked clients; the oldest is evicted when the cap is reached. |

## Metrics

`GET /metrics` exposes Prometheus counters: `sse_proxy_requests_total`, `sse_proxy_tokens_total` and `sse_proxy_cutoffs_total`, all labelled with `client`.

## Limits

- The upstream must accept HTTP/1.1. The crate ships a minimal client for it, with TLS 1.2 and 1.3 by rustls. See `docs/ARCHITECTURE.md`.
- With an `http://` upstream the `authorization` header travels in the clear: use it only for a server on the same machine or network.
- Token counts are an approximation: the number of maximal alphanumeric runs in an event's data.
- Request bodies are capped at 1 MiB, SSE lines at 16 KiB and single events at 1 MiB.

## How to verify

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
cargo llvm-cov
```

The benchmark against the mock upstream runs with `cargo test --test benchmark -- --nocapture`; see `docs/BENCHMARK.md`.

## Licence

MIT.
