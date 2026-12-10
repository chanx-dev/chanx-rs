use blake2::Blake2sVar;
use blake2::digest::{Update, VariableOutput};

/// The longest group name [`safe_group_name`] returns; channel layers reject
/// names at or above 100 characters.
pub const MAX_GROUP_NAME_LENGTH: usize = 99;

/// Hex characters of the 6-byte blake2s digest.
const DIGEST_LENGTH: usize = 12;

/// Builds a layer-safe group name from arbitrary parts as every chanx
/// implementation does, so servers in different languages meet in the same
/// groups. Unsupported characters become '-', empty segments are dropped, and a
/// name over 99 characters is cut and suffixed with a blake2s digest, keeping
/// names that share a prefix apart. `None` when nothing is left.
pub fn safe_group_name(namespace: &str, parts: &[&str]) -> Option<String> {
    let segments: Vec<String> = std::iter::once(namespace)
        .chain(parts.iter().copied())
        .map(slug)
        .filter(|s| !s.is_empty())
        .collect();
    let mut name = segments.join(".");
    if name.is_empty() {
        return None;
    }
    if name.len() > MAX_GROUP_NAME_LENGTH {
        let mut hasher = Blake2sVar::new(DIGEST_LENGTH / 2).expect("valid blake2s digest size");
        hasher.update(name.as_bytes());
        let mut digest = [0u8; DIGEST_LENGTH / 2];
        hasher
            .finalize_variable(&mut digest)
            .expect("digest buffer matches its size");
        name.truncate(MAX_GROUP_NAME_LENGTH - DIGEST_LENGTH - 1);
        name.push('.');
        for byte in digest {
            name.push_str(&format!("{byte:02x}"));
        }
    }
    Some(name)
}

/// Replaces each run of unsupported characters with one '-' and trims them
/// from both ends. The result is ASCII, so byte truncation is safe.
fn slug(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut in_run = false;
    for c in s.chars() {
        if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
            out.push(c);
            in_run = false;
        } else if !in_run {
            out.push('-');
            in_run = true;
        }
    }
    out.trim_matches('-').to_string()
}
