# Architecture

## Data flow

client → `SseProxy::handle` (axum) → `HttpClient` (built-in HTTP/1.1) → upstream → `SseParser` → quota charge → forwarded event by event.

## Modules

| Module | Role |
| --- | --- |
| `src/error.rs` | One base error type with a stable machine-readable `code`; messages are clipped to 200 characters. |
| `src/sse.rs` | Incremental SSE parser and renderer with line/event size limits. |
| `src/tokens.rs` | Approximate token counting (maximal alphanumeric runs). |
| `src/quota.rs` | Per-client quota registry with a bounded client cap (oldest evicted). |
| `src/metrics.rs` | Prometheus counters for requests, tokens and cut-offs per client. |
| `src/http_client.rs` | Minimal HTTP/1.1 client over `tokio::net::TcpStream`. |
| `src/proxy.rs` | The axum handlers, retry policy, streaming forwarder and bounded event channel. |

## Decisions

- **Built-in HTTP/1.1 client.** The allowed dependency set offers no HTTP client with a streaming body API (`reqwest` gates `bytes_stream` behind a non-default feature), so `src/http_client.rs` implements POST, `Content-Length` and chunked response bodies over `tokio::net::TcpStream`. Consequence: `http://` upstreams only, no TLS. The main decision is recorded as an ADR in `docs/decisions/`.
- **No buffering.** The upstream body is read in ≤16 KiB chunks, parsed incrementally, and each rendered event is pushed into a bounded channel (`MAX_BUFFERED_EVENTS` = 16) that axum drains. A slow client slows the upstream read instead of growing memory; the slow-client test reads with a delay and asserts every event still arrives in order.
- **Token counting** is the number of maximal alphanumeric runs in an event's data — deterministic and dependency-free. Swap `count_tokens` for a real tokenizer behind the same signature if needed.
- **Quota cut-off** happens on an event boundary: the event that would exceed the quota is never forwarded; a final `event: error` with code `quota_exceeded` is sent and the stream ends cleanly.
- **Retries** happen only while no byte has been sent to the client: the upstream response headers must arrive before the streaming response starts, so a mid-stream failure is never retried.
- **Quota registry** tracks at most `max_clients` clients and evicts the oldest, so per-client bookkeeping cannot grow without bound.
