#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

pub mod error;
pub mod http_client;
pub mod metrics;
pub mod proxy;
pub mod quota;
pub mod sse;
pub mod tokens;

pub use error::Error;
pub use http_client::{BodyReader, HttpClient, HttpResponse};
pub use metrics::Metrics;
pub use proxy::{
    MAX_BODY_BYTES, MAX_BUFFERED_EVENTS, MAX_CLIENT_ID_BYTES, ProxyConfig, SseProxy,
    sse_body_channel,
};
pub use quota::QuotaRegistry;
pub use sse::{MAX_EVENT_BYTES, MAX_LINE_BYTES, SseEvent, SseParser};
pub use tokens::count_tokens;
