//! Server-Sent Events (SSE) parsing and rendering, following the WHATWG format.

use crate::error::Error;

/// Maximum length of a single SSE line (16 KiB).
pub const MAX_LINE_BYTES: usize = 16 * 1024;
/// Maximum size of a single SSE event (1 MiB).
pub const MAX_EVENT_BYTES: usize = 1024 * 1024;

/// One parsed SSE event.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SseEvent {
    /// The `id` field, when present.
    pub id: Option<String>,
    /// The `event` field, when present.
    pub event: Option<String>,
    /// The `retry` field, when present and a valid integer.
    pub retry: Option<u64>,
    /// The `data` lines, in order.
    pub data: Vec<String>,
}

impl SseEvent {
    /// The `data` lines joined with newlines, as a browser would deliver them.
    #[must_use]
    pub fn data_text(&self) -> String {
        self.data.join("\n")
    }

    /// Renders the event in the wire format: fields, `data` lines, then a blank line.
    #[must_use]
    pub fn render(&self) -> String {
        let mut out = String::new();
        if let Some(id) = &self.id {
            out.push_str("id: ");
            out.push_str(id);
            out.push('\n');
        }
        if let Some(event) = &self.event {
            out.push_str("event: ");
            out.push_str(event);
            out.push('\n');
        }
        if let Some(retry) = self.retry {
            out.push_str("retry: ");
            out.push_str(&retry.to_string());
            out.push('\n');
        }
        for line in &self.data {
            out.push_str("data: ");
            out.push_str(line);
            out.push('\n');
        }
        out.push('\n');
        out
    }

    /// Builds a final `event: error` carrying a JSON payload of `code` and `detail`.
    ///
    /// Callers must pass already JSON-safe `detail` text (the proxy only uses
    /// sanitized client ids and numbers).
    #[must_use]
    pub fn error(code: &str, detail: &str) -> Self {
        Self {
            id: None,
            event: Some("error".to_owned()),
            retry: None,
            data: vec![format!("{{\"code\":\"{code}\",\"detail\":\"{detail}\"}}")],
        }
    }
}

/// Incremental SSE parser: feed it text chunks, collect complete events.
///
/// Nothing is buffered beyond the current (possibly partial) line, so memory
/// stays bounded by [`MAX_LINE_BYTES`] and [`MAX_EVENT_BYTES`].
#[derive(Debug, Default)]
pub struct SseParser {
    buf: String,
    current: SseEvent,
    event_bytes: usize,
}

impl SseParser {
    /// Creates an empty parser.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Feeds one text chunk and returns the events it completed.
    ///
    /// # Errors
    ///
    /// Returns [`Error::LineTooLong`] or [`Error::EventTooLarge`] when the
    /// upstream exceeds the size limits.
    pub fn push(&mut self, chunk: &str) -> Result<Vec<SseEvent>, Error> {
        self.buf.push_str(chunk);
        let mut events = Vec::new();
        while let Some(nl) = self.buf.find('\n') {
            let mut end = nl;
            if end > 0 && self.buf.as_bytes()[end - 1] == b'\r' {
                end -= 1;
            }
            let line = self.buf[..end].to_owned();
            self.buf.drain(..=nl);
            if line.len() > MAX_LINE_BYTES {
                return Err(Error::LineTooLong { len: line.len() });
            }
            self.event_bytes = self
                .event_bytes
                .saturating_add(line.len().saturating_add(1));
            if self.event_bytes > MAX_EVENT_BYTES {
                return Err(Error::EventTooLarge {
                    size: self.event_bytes,
                });
            }
            if line.is_empty() {
                if let Some(event) = self.take_event() {
                    events.push(event);
                }
                continue;
            }
            if line.starts_with(':') {
                continue;
            }
            self.apply_field(&line);
        }
        if self.buf.len() > MAX_LINE_BYTES {
            return Err(Error::LineTooLong {
                len: self.buf.len(),
            });
        }
        Ok(events)
    }

    /// Flushes the parser and returns a final event when one is pending.
    ///
    /// # Errors
    ///
    /// Returns [`Error::LineTooLong`] when a trailing line exceeds the limit.
    pub fn finish(&mut self) -> Result<Option<SseEvent>, Error> {
        if self.buf.is_empty() {
            return Ok(self.take_event());
        }
        let mut line = std::mem::take(&mut self.buf);
        if line.ends_with('\r') {
            line.pop();
        }
        if line.len() > MAX_LINE_BYTES {
            return Err(Error::LineTooLong { len: line.len() });
        }
        if !line.is_empty() && !line.starts_with(':') {
            self.apply_field(&line);
        }
        Ok(self.take_event())
    }

    fn apply_field(&mut self, line: &str) {
        let (name, value) = match line.split_once(':') {
            Some((name, value)) => (name, value.strip_prefix(' ').unwrap_or(value)),
            None => (line, ""),
        };
        match name {
            "event" => self.current.event = Some(value.to_owned()),
            "data" => self.current.data.push(value.to_owned()),
            "id" => {
                if !value.contains('\u{0}') {
                    self.current.id = Some(value.to_owned());
                }
            }
            "retry" => {
                if let Ok(retry) = value.parse::<u64>() {
                    self.current.retry = Some(retry);
                }
            }
            _ => {}
        }
    }

    fn take_event(&mut self) -> Option<SseEvent> {
        self.event_bytes = 0;
        let current = &self.current;
        if current.data.is_empty()
            && current.event.is_none()
            && current.id.is_none()
            && current.retry.is_none()
        {
            return None;
        }
        Some(std::mem::take(&mut self.current))
    }
}
