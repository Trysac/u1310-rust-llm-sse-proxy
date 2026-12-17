//! Approximate token counting for quota enforcement.

/// Counts tokens as the number of maximal alphanumeric runs in `text`.
///
/// This is a deterministic, dependency-free approximation of model
/// tokenization: `"one two three four"` counts as `4` and
/// `{"delta":"Hello"}` as `2`.
#[must_use]
pub fn count_tokens(text: &str) -> u64 {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|run: &&str| !run.is_empty())
        .count() as u64
}
