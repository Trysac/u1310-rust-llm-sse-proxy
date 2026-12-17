//! Prometheus metrics for requests, tokens and cut-offs per client.

use prometheus::{Encoder, IntCounterVec, Opts, Registry, TextEncoder};

use crate::error::{Error, clip};

/// The registered counters exported on `GET /metrics`.
pub struct Metrics {
    registry: Registry,
    requests: IntCounterVec,
    tokens: IntCounterVec,
    cutoffs: IntCounterVec,
}

impl Metrics {
    /// Creates a registered set of counters.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Metrics`] when Prometheus rejects a metric definition.
    pub fn new() -> Result<Self, Error> {
        let registry = Registry::new();
        let requests = IntCounterVec::new(
            Opts::new("sse_proxy_requests_total", "Requests received per client."),
            &["client"],
        )
        .map_err(|error| Error::Metrics(clip(&error.to_string())))?;
        let tokens = IntCounterVec::new(
            Opts::new("sse_proxy_tokens_total", "Tokens charged per client."),
            &["client"],
        )
        .map_err(|error| Error::Metrics(clip(&error.to_string())))?;
        let cutoffs = IntCounterVec::new(
            Opts::new(
                "sse_proxy_cutoffs_total",
                "Streams cut off at the quota per client.",
            ),
            &["client"],
        )
        .map_err(|error| Error::Metrics(clip(&error.to_string())))?;
        registry
            .register(Box::new(requests.clone()))
            .map_err(|error| Error::Metrics(clip(&error.to_string())))?;
        registry
            .register(Box::new(tokens.clone()))
            .map_err(|error| Error::Metrics(clip(&error.to_string())))?;
        registry
            .register(Box::new(cutoffs.clone()))
            .map_err(|error| Error::Metrics(clip(&error.to_string())))?;
        Ok(Self {
            registry,
            requests,
            tokens,
            cutoffs,
        })
    }

    /// Records one request for `client`.
    pub fn record_request(&self, client: &str) {
        inc(&self.requests, client, 1);
    }

    /// Records `tokens` charged to `client`.
    pub fn record_tokens(&self, client: &str, tokens: u64) {
        inc(&self.tokens, client, tokens);
    }

    /// Records one quota cut-off for `client`.
    pub fn record_cutoff(&self, client: &str) {
        inc(&self.cutoffs, client, 1);
    }

    /// The Prometheus registry, for callers adding their own metrics.
    #[must_use]
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Renders the registry in the Prometheus text exposition format.
    #[must_use]
    pub fn gather_text(&self) -> String {
        let mut out = Vec::new();
        if TextEncoder::new()
            .encode(&self.registry.gather(), &mut out)
            .is_ok()
        {
            return String::from_utf8_lossy(&out).into_owned();
        }
        String::new()
    }
}

fn inc(vec: &IntCounterVec, client: &str, value: u64) {
    if let Ok(counter) = vec.get_metric_with_label_values(&[client]) {
        counter.inc_by(value);
    }
}
