use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("protocol: {0}")]
pub struct PatternError(pub String);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Literal(String),
    Param(String),
}

/// A topic pattern such as "room:{room_name}". A parameter stops at ':', so
/// "run:{id}" cannot swallow a following segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pattern {
    raw: String,
    parts: Vec<Part>,
}

fn is_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// Splits text into literals and `{name}` parameters; a brace that is not part
/// of a parameter stays in its literal.
fn split_parts(text: &str) -> Vec<Part> {
    let mut parts = Vec::new();
    let mut literal = String::new();
    let mut rest = text;
    while let Some(open) = rest.find('{') {
        let after = &rest[open + 1..];
        let name_len = after.chars().take_while(|c| is_word(*c)).count();
        if name_len > 0 && after[name_len..].starts_with('}') {
            literal.push_str(&rest[..open]);
            if !literal.is_empty() {
                parts.push(Part::Literal(std::mem::take(&mut literal)));
            }
            parts.push(Part::Param(after[..name_len].to_string()));
            rest = &after[name_len + 1..];
        } else {
            literal.push_str(&rest[..=open]);
            rest = after;
        }
    }
    literal.push_str(rest);
    if !literal.is_empty() {
        parts.push(Part::Literal(literal));
    }
    parts
}

impl Pattern {
    /// Compiles a topic pattern.
    pub fn parse(pattern: &str) -> Result<Self, PatternError> {
        if pattern.is_empty() {
            return Err(PatternError("empty topic pattern".into()));
        }
        let parts = split_parts(pattern);
        let mut seen: Vec<&str> = Vec::new();
        for part in &parts {
            match part {
                Part::Literal(text) if text.contains(['{', '}']) => {
                    return Err(PatternError(format!("malformed topic pattern {pattern:?}")));
                }
                Part::Param(name) => {
                    if seen.contains(&name.as_str()) {
                        return Err(PatternError(format!(
                            "topic pattern {pattern:?} repeats parameter {name:?}"
                        )));
                    }
                    seen.push(name);
                }
                Part::Literal(_) => {}
            }
        }
        Ok(Self {
            raw: pattern.to_string(),
            parts,
        })
    }

    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// The parameter names in order.
    pub fn params(&self) -> Vec<String> {
        self.parts
            .iter()
            .filter_map(|p| match p {
                Part::Param(name) => Some(name.clone()),
                Part::Literal(_) => None,
            })
            .collect()
    }

    /// A topic's parameters, or `None` when it does not match.
    pub fn matches(&self, topic: &str) -> Option<BTreeMap<String, String>> {
        match_parts(&self.parts, topic)
    }

    /// Fills the pattern, failing on a missing parameter.
    pub fn format(&self, params: &BTreeMap<String, String>) -> Result<String, PatternError> {
        let mut out = String::new();
        let mut missing = Vec::new();
        for part in &self.parts {
            match part {
                Part::Literal(text) => out.push_str(text),
                Part::Param(name) => match params.get(name) {
                    Some(value) => out.push_str(value),
                    None => missing.push(name.clone()),
                },
            }
        }
        if missing.is_empty() {
            Ok(out)
        } else {
            Err(PatternError(format!(
                "topic pattern {:?} needs parameters {:?}",
                self.raw, missing
            )))
        }
    }
}

impl fmt::Display for Pattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

/// Matches as the regex `^lit([^:]+)lit...$` does, each parameter taking as
/// much as it can. A client chooses the topic, so nothing here backtracks:
/// which parts can match from which offset is worked out from the end, in
/// time proportional to the topic's length for each part.
fn match_parts(parts: &[Part], text: &str) -> Option<BTreeMap<String, String>> {
    let bytes = text.as_bytes();
    let width = bytes.len() + 1;
    // tails[i * width + j]: parts[i..] match text[j..].
    let mut tails = vec![false; (parts.len() + 1) * width];
    tails[parts.len() * width + bytes.len()] = true;
    for (i, part) in parts.iter().enumerate().rev() {
        let (head, next) = tails.split_at_mut((i + 1) * width);
        let here = &mut head[i * width..];
        match part {
            Part::Literal(literal) => {
                let literal = literal.as_bytes();
                for (j, matched) in here.iter_mut().enumerate() {
                    *matched = bytes[j..].starts_with(literal) && next[j + literal.len()];
                }
            }
            Part::Param(_) => {
                // Whether the parameter can end somewhere after j, before the next ':'.
                let mut ends = false;
                for j in (0..bytes.len()).rev() {
                    ends = bytes[j] != b':' && (ends || (text.is_char_boundary(j + 1) && next[j + 1]));
                    here[j] = ends;
                }
            }
        }
    }
    if !tails[0] {
        return None;
    }
    let mut out = BTreeMap::new();
    let mut at = 0;
    for (i, part) in parts.iter().enumerate() {
        match part {
            Part::Literal(literal) => at += literal.len(),
            Part::Param(name) => {
                let limit = text[at..].find(':').map_or(text.len(), |colon| at + colon);
                let next = &tails[(i + 1) * width..];
                let end = (at + 1..=limit)
                    .rev()
                    .find(|&end| text.is_char_boundary(end) && next[end])?;
                out.insert(name.clone(), text[at..end].to_string());
                at = end;
            }
        }
    }
    Some(out)
}

fn segment_param(segment: &str) -> Option<&str> {
    let name = segment.strip_prefix('{')?.strip_suffix('}')?;
    (!name.is_empty() && name.chars().all(is_word)).then_some(name)
}

/// Checks a route path: "/ws/chat/{room}", each parameter a whole segment.
/// Wildcards ("{rest...}") are refused: each router names and slices them
/// differently, so the same route would see different values.
pub fn validate_path(path: &str) -> Result<(), PatternError> {
    let Some(rest) = path.strip_prefix('/') else {
        return Err(PatternError(format!("route path {path:?} must start with /")));
    };
    let mut seen = Vec::new();
    for segment in rest.split('/') {
        if !segment.contains(['{', '}']) {
            continue;
        }
        let Some(name) = segment_param(segment) else {
            return Err(PatternError(format!(
                "route path {path:?}: segment {segment:?} must be a literal or a single {{name}}"
            )));
        };
        if seen.contains(&name) {
            return Err(PatternError(format!(
                "route path {path:?} repeats parameter {name:?}"
            )));
        }
        seen.push(name);
    }
    Ok(())
}

/// The {name} parameters of a route path ("/ws/chat/{room}"), the form
/// AsyncAPI uses.
pub fn path_params(path: &str) -> Vec<String> {
    path.split('/')
        .filter_map(segment_param)
        .map(str::to_string)
        .collect()
}

/// Converts "/ws/chat/{room}" to "/ws/chat/:room" for routers that use that
/// syntax.
pub fn colon_path(path: &str) -> String {
    path.split('/')
        .map(|s| segment_param(s).map_or_else(|| s.to_string(), |name| format!(":{name}")))
        .collect::<Vec<_>>()
        .join("/")
}

/// A compiled route path, each parameter matching one segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathPattern {
    raw: String,
    segments: Vec<Part>,
}

impl PathPattern {
    pub fn parse(path: &str) -> Result<Self, PatternError> {
        validate_path(path)?;
        let segments = path[1..]
            .split('/')
            .map(|s| match segment_param(s) {
                Some(name) => Part::Param(name.to_string()),
                None => Part::Literal(s.to_string()),
            })
            .collect();
        Ok(Self {
            raw: path.to_string(),
            segments,
        })
    }

    pub fn as_str(&self) -> &str {
        &self.raw
    }

    pub fn params(&self) -> Vec<String> {
        path_params(&self.raw)
    }

    /// A trailing slash is optional unless the route declares one.
    pub fn matches(&self, url_path: &str) -> Option<BTreeMap<String, String>> {
        let segments = self.url_segments(url_path)?;
        (segments.len() == self.segments.len())
            .then(|| self.match_segments(&segments))
            .flatten()
    }

    /// Like [`matches`](Self::matches), with the route allowed under any prefix,
    /// for routers that mount it below one.
    pub fn matches_suffix(&self, url_path: &str) -> Option<BTreeMap<String, String>> {
        let segments = self.url_segments(url_path)?;
        let skip = segments.len().checked_sub(self.segments.len())?;
        self.match_segments(&segments[skip..])
    }

    fn match_segments(&self, segments: &[&str]) -> Option<BTreeMap<String, String>> {
        let mut out = BTreeMap::new();
        for (part, segment) in self.segments.iter().zip(segments) {
            match part {
                Part::Literal(lit) if lit == segment => {}
                Part::Param(name) if !segment.is_empty() => {
                    out.insert(name.clone(), (*segment).to_string());
                }
                _ => return None,
            }
        }
        Some(out)
    }

    fn url_segments<'a>(&self, url_path: &'a str) -> Option<Vec<&'a str>> {
        let rest = url_path.strip_prefix('/')?;
        let rest = match rest.strip_suffix('/') {
            Some(trimmed) if !self.raw.ends_with('/') && !trimmed.is_empty() => trimmed,
            _ => rest,
        };
        Some(rest.split('/').collect())
    }
}
