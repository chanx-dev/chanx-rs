//! A port of pyhumps, rule for rule, so every chanx implementation cases keys
//! identically. Checked against vectors recorded from pyhumps.

use serde_json::Value;

/// Converts a key to camelCase: "room_name" becomes "roomName".
pub fn camelize(s: &str) -> String {
    let stripped = strip_space(s);
    if is_upper(&stripped) || is_numeric(&stripped) {
        return s.to_string();
    }
    let mut chars: Vec<char> = stripped.chars().collect();
    let head: String = chars.iter().take(2).collect();
    if !chars.is_empty() && !is_upper(&head) {
        chars[0] = lower(chars[0]);
    }
    replace_underscores(&chars)
}

/// Converts a key to PascalCase: "room_name" becomes "RoomName".
pub fn pascalize(s: &str) -> String {
    let stripped = strip_space(s);
    if is_upper(&stripped) || is_numeric(&stripped) {
        return s.to_string();
    }
    // Each run of non-separators gets a capital, then camelize joins the runs.
    let mut capitalized = String::new();
    let mut after_sep = true;
    for c in stripped.chars() {
        if after_sep && !is_sep(c) {
            capitalized.extend(c.to_uppercase());
        } else {
            capitalized.push(c);
        }
        after_sep = is_sep(c);
    }
    let mut chars: Vec<char> = camelize(&capitalized).chars().collect();
    if let Some(first) = chars.first_mut() {
        *first = upper(*first);
    }
    chars.into_iter().collect()
}

/// Converts a key to snake_case: "roomName" becomes "room_name", "APIResponse"
/// becomes "api_response".
pub fn decamelize(s: &str) -> String {
    let stripped = strip_space(s);
    if is_upper(&stripped) || is_numeric(&stripped) {
        return s.to_string();
    }
    let chars: Vec<char> = stripped.chars().collect();
    separate_words(&fix_abbreviations(&chars)).to_lowercase()
}

/// Camelizes every map key, recursively through maps and lists. Values,
/// including strings inside lists, are left alone.
pub fn camelize_keys(v: Value) -> Value {
    process_keys(v, &camelize)
}

/// Snake-cases every map key, recursively.
pub fn decamelize_keys(v: Value) -> Value {
    process_keys(v, &decamelize)
}

fn process_keys(v: Value, f: &dyn Fn(&str) -> String) -> Value {
    match v {
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(k, val)| (f(&k), process_keys(val, f)))
                .collect(),
        ),
        Value::Array(items) => {
            Value::Array(items.into_iter().map(|x| process_keys(x, f)).collect())
        }
        other => other,
    }
}

fn strip_space(s: &str) -> String {
    s.chars().filter(|c| !c.is_whitespace()).collect()
}

fn lower(c: char) -> char {
    c.to_lowercase().next().unwrap_or(c)
}

fn upper(c: char) -> char {
    c.to_uppercase().next().unwrap_or(c)
}

/// At least one cased character and none lowercase.
fn is_upper(s: &str) -> bool {
    let mut cased = false;
    for c in s.chars() {
        if c.is_lowercase() {
            return false;
        }
        cased |= c.is_uppercase();
    }
    cased
}

fn is_numeric(s: &str) -> bool {
    !s.is_empty() && s.chars().all(char::is_numeric)
}

fn is_sep(c: char) -> bool {
    c == '-' || c == '_'
}

/// `re.sub(r"(?<=[^\-_])[\-_]+[^\-_]", upper-last-char)`.
fn replace_underscores(chars: &[char]) -> String {
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        if is_sep(chars[i]) && i > 0 && !is_sep(chars[i - 1]) {
            let mut j = i;
            while j < chars.len() && is_sep(chars[j]) {
                j += 1;
            }
            if j < chars.len() {
                out.extend(chars[j].to_uppercase());
                i = j + 1;
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

fn is_upper_or_digit(c: char) -> bool {
    c.is_ascii_uppercase() || c.is_numeric()
}

/// `re.sub(r"([A-Z\d]+)(?=[A-Z\d]|$)", title)`: "APIResponse" becomes
/// "ApiResponse", so the acronym splits as one word.
fn fix_abbreviations(chars: &[char]) -> Vec<char> {
    let mut out = Vec::with_capacity(chars.len());
    let mut i = 0;
    while i < chars.len() {
        if !is_upper_or_digit(chars[i]) {
            out.push(chars[i]);
            i += 1;
            continue;
        }
        let mut j = i;
        while j < chars.len() && is_upper_or_digit(chars[j]) {
            j += 1;
        }
        // The greedy run, backtracked one when not at the end of the string.
        let end = if j < chars.len() { j - 1 } else { j };
        if end > i {
            out.extend(title(&chars[i..end]));
            out.extend_from_slice(&chars[end..j]);
        } else {
            out.extend_from_slice(&chars[i..j]);
        }
        i = j;
    }
    out
}

/// Title-cases a run of capitals and digits: a letter is uppercased after an
/// uncased character (start or digit), lowercased otherwise.
fn title(chars: &[char]) -> Vec<char> {
    let mut prev_cased = false;
    chars
        .iter()
        .map(|&c| {
            if c.is_alphabetic() {
                let out = if prev_cased { lower(c) } else { upper(c) };
                prev_cased = true;
                out
            } else {
                prev_cased = false;
                c
            }
        })
        .collect()
}

/// `"_".join(s for s in re.split(r"([\-_]*[A-Z][^A-Z]*[\-_]*)", s) if s)`.
fn separate_words(chars: &[char]) -> String {
    let mut pieces: Vec<String> = Vec::new();
    let mut start = 0;
    let mut i = 0;
    while i < chars.len() {
        let mut j = i;
        while j < chars.len() && is_sep(chars[j]) {
            j += 1;
        }
        if j < chars.len() && chars[j].is_ascii_uppercase() {
            pieces.push(chars[start..i].iter().collect());
            let mut k = j + 1;
            while k < chars.len() && !chars[k].is_ascii_uppercase() {
                k += 1;
            }
            pieces.push(chars[i..k].iter().collect());
            start = k;
            i = k;
            continue;
        }
        i += 1;
    }
    pieces.push(chars[start..].iter().collect());
    pieces.retain(|p| !p.is_empty());
    pieces.join("_")
}
