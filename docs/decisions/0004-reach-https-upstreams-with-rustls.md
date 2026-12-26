# Reach https upstreams with rustls

Status: accepted
Date: 2026-12-26

## Context

ADR 0002 left out TLS because no dependency for it was allowed. Every hosted LLM API needs `https://`, so the proxy could
only reach local servers.

## Decision

Keep the built-in HTTP/1.1 client and give it `tokio-rustls` with the `aws-lc-rs` provider, the default of rustls, and
`webpki-roots` for the authorities. The certificate check cannot be turned off; a private authority can be added.

## Consequences

- Building needs a C compiler, for `aws-lc-rs`.
- The authorities of the operating system are not read. Whoever has a private one passes it to `with_root_certificate`.
- HTTP/2 is still not supported.
