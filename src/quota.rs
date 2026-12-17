//! Per-client token quotas with bounded client tracking.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use crate::error::Error;

/// Registry of per-client token usage.
///
/// At most `max_clients` clients are tracked; when the cap is reached the
/// oldest tracked client is evicted, so memory stays bounded.
pub struct QuotaRegistry {
    default_limit: u64,
    overrides: HashMap<String, u64>,
    max_clients: usize,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    used: HashMap<String, u64>,
    order: VecDeque<String>,
}

impl QuotaRegistry {
    /// Creates a registry with a default limit, per-client overrides and a cap.
    #[must_use]
    pub fn new(default_limit: u64, overrides: HashMap<String, u64>, max_clients: usize) -> Self {
        Self {
            default_limit,
            overrides,
            max_clients,
            state: Mutex::new(State::default()),
        }
    }

    /// The token limit for `client`.
    #[must_use]
    pub fn limit_for(&self, client: &str) -> u64 {
        self.overrides
            .get(client)
            .copied()
            .unwrap_or(self.default_limit)
    }

    /// Charges `tokens` against `client`'s quota.
    ///
    /// # Errors
    ///
    /// Returns [`Error::QuotaExceeded`] when the charge would pass the limit.
    /// The charge is all-or-nothing: a rejected event is never partially charged.
    pub fn try_charge(&self, client: &str, tokens: u64) -> Result<(), Error> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.used.contains_key(client) {
            while state.used.len() >= self.max_clients {
                match state.order.pop_front() {
                    Some(oldest) => {
                        state.used.remove(&oldest);
                    }
                    None => break,
                }
            }
            state.order.push_back(client.to_owned());
        }
        let limit = self.limit_for(client);
        let used = state.used.get(client).copied().unwrap_or(0);
        if used.saturating_add(tokens) > limit {
            return Err(Error::QuotaExceeded {
                client: client.to_owned(),
                limit,
            });
        }
        state
            .used
            .insert(client.to_owned(), used.saturating_add(tokens));
        Ok(())
    }

    /// Tokens charged to `client` so far (0 for unknown or evicted clients).
    #[must_use]
    pub fn used(&self, client: &str) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .used
            .get(client)
            .copied()
            .unwrap_or(0)
    }

    /// Number of currently tracked clients.
    #[must_use]
    pub fn active_clients(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .used
            .len()
    }
}
