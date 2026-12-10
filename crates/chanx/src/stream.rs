//! Helpers for streaming text to a client.

/// Turns cumulative snapshots ("He", "Hello", "Hello wor") into deltas
/// ("He", "llo", " wor"), the shape a token stream is sent in.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeltaTracker {
    text: String,
}

impl DeltaTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// The text seen so far.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// What snapshot adds to the text seen so far. A snapshot that rewrites
    /// earlier text comes back whole.
    pub fn push(&mut self, snapshot: &str) -> String {
        self.advance(snapshot).0
    }

    /// Like [`push`](Self::push), also reporting whether earlier text was
    /// rewritten, so the client should replace instead of append.
    pub fn advance(&mut self, snapshot: &str) -> (String, bool) {
        let step = match snapshot.strip_prefix(self.text.as_str()) {
            Some(delta) => (delta.to_string(), false),
            None => (snapshot.to_string(), true),
        };
        self.text = snapshot.to_string();
        step
    }

    pub fn reset(&mut self) {
        self.text.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deltas() {
        let mut t = DeltaTracker::new();
        assert_eq!(t.push("He"), "He");
        assert_eq!(t.push("Hello"), "llo");
        assert_eq!(t.advance("Bye"), ("Bye".to_string(), true));
        assert_eq!(t.text(), "Bye");
        t.reset();
        assert_eq!(t.push("x"), "x");
    }
}
