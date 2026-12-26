# Security

## Threat model

- The proxy is deployed between semi-trusted clients and one shared LLM key. It holds the upstream `authorization` header and forwards it; it never logs bodies, headers or client ids.
- Client identity is the `x-client-id` header. It is **not** authentication: deploy the proxy behind an authenticating edge if clients are untrusted.
- An `https://` upstream must present a certificate for its name, signed by a public authority or by the one given in `with_root_certificate`. There is no option to skip that check. The list of authorities is compiled in: update `webpki-roots` to renew it.
- With an `http://` upstream the traffic, including the `authorization` header, is not confidential.

## Input limits (denial of service)

| Input | Limit | Error code |
| --- | --- | --- |
| Request body | 1 MiB | `body_too_large` |
| SSE line | 16 KiB | `line_too_long` |
| SSE event | 1 MiB | `event_too_large` |
| Client id | 128 bytes, `[A-Za-z0-9._-]` | `invalid_client_id` |
| Tracked clients | configurable cap, oldest evicted | – |
| Header injection | `\r`/`\n` in names or values rejected | `invalid_header` |
| Buffered events per stream | 16 events | – |

Error messages are clipped to 200 characters and never contain request bodies or headers.
