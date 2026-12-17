//! The crate error type: one base error with a stable machine-readable code.

use std::fmt;

/// Clips a detail string so error messages never carry long (or secret) input.
pub(crate) fn clip(text: &str) -> String {
    text.chars().take(200).collect()
}

/// Every rejection the proxy can report.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The request carried no `x-client-id` header.
    MissingClientId,
    /// The `x-client-id` header held an unusable value.
    InvalidClientId(String),
    /// The upstream URL is not usable.
    InvalidUpstream(String),
    /// A configuration value is out of range.
    InvalidConfig(String),
    /// A header name or value looked like a header-injection attempt.
    InvalidHeader(String),
    /// The request body exceeded the size limit.
    BodyTooLarge,
    /// The HTTP method is not supported.
    MethodNotAllowed,
    /// The upstream could not be reached.
    Upstream(String),
    /// The upstream answered with a non-success status.
    UpstreamStatus(u16),
    /// An SSE line exceeded the line limit.
    LineTooLong {
        /// The offending line length in bytes.
        len: usize,
    },
    /// A single SSE event exceeded the event limit.
    EventTooLarge {
        /// The offending event size in bytes.
        size: usize,
    },
    /// A client exhausted its token quota.
    QuotaExceeded {
        /// The client that ran out of quota.
        client: String,
        /// The quota that was exceeded.
        limit: u64,
    },
    /// A Prometheus metric could not be created.
    Metrics(String),
}

impl Error {
    /// The stable machine-readable code for this error.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::MissingClientId => "missing_client_id",
            Self::InvalidClientId(_) => "invalid_client_id",
            Self::InvalidUpstream(_) => "invalid_upstream",
            Self::InvalidConfig(_) => "invalid_config",
            Self::InvalidHeader(_) => "invalid_header",
            Self::BodyTooLarge => "body_too_large",
            Self::MethodNotAllowed => "method_not_allowed",
            Self::Upstream(_) => "upstream_unavailable",
            Self::UpstreamStatus(_) => "upstream_status",
            Self::LineTooLong { .. } => "line_too_long",
            Self::EventTooLarge { .. } => "event_too_large",
            Self::QuotaExceeded { .. } => "quota_exceeded",
            Self::Metrics(_) => "metrics",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingClientId => f.write_str("missing x-client-id header"),
            Self::InvalidClientId(detail) => write!(f, "invalid client id: {}", clip(detail)),
            Self::InvalidUpstream(detail) => write!(f, "invalid upstream URL: {}", clip(detail)),
            Self::InvalidConfig(detail) => write!(f, "invalid configuration: {}", clip(detail)),
            Self::InvalidHeader(detail) => write!(f, "invalid header: {}", clip(detail)),
            Self::BodyTooLarge => f.write_str("request body exceeds the size limit"),
            Self::MethodNotAllowed => f.write_str("only POST is supported"),
            Self::Upstream(detail) => write!(f, "upstream unavailable: {}", clip(detail)),
            Self::UpstreamStatus(status) => write!(f, "upstream returned status {status}"),
            Self::LineTooLong { len } => write!(f, "SSE line of {len} bytes exceeds the limit"),
            Self::EventTooLarge { size } => {
                write!(f, "SSE event of {size} bytes exceeds the limit")
            }
            Self::QuotaExceeded { client, limit } => write!(
                f,
                "client {} exceeded its quota of {limit} tokens",
                clip(client)
            ),
            Self::Metrics(detail) => write!(f, "metrics error: {}", clip(detail)),
        }
    }
}

impl std::error::Error for Error {}
