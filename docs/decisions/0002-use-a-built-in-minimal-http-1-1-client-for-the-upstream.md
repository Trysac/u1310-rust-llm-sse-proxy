# Use a built-in minimal HTTP/1.1 client for the upstream

Status: accepted (generated, pending human review); the part about TLS is superseded by ADR 0004

## Context

The proxy must forward SSE event by event without buffering, which requires reading the upstream body incrementally. The allowed runtime dependencies (axum, tokio, reqwest, prometheus) include reqwest, but its streaming body API (`bytes_stream`) is gated behind the non-default `stream` feature, and the factory installs dependencies with default features only. No other allowed dependency exposes an HTTP client.

## Decision

Implement a minimal HTTP/1.1 client in `src/http_client.rs` over `tokio::net::TcpStream`: POST requests with a fixed body, `Content-Length`, chunked and read-until-close response bodies, header-injection rejection and size caps. Only `http://` URLs are accepted; TLS is not implemented because no TLS dependency is allowed.

## Consequences

The proxy cannot reach `https://` upstreams until a TLS dependency is allowed; in exchange the crate has full control over response framing, retries happen strictly before the first byte is sent, and the integration tests exercise the client end to end against local mock upstreams. The HTTP client is public, so callers can reuse it, and the deviation is documented in the README and docs/ARCHITECTURE.md.
