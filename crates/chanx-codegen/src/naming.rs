const KEYWORDS: &[&str] = &[
    "Self", "abstract", "as", "async", "await", "become", "box", "break", "const", "continue", "crate", "do",
    "dyn", "else", "enum", "extern", "false", "final", "fn", "for", "gen", "if", "impl", "in", "let", "loop",
    "macro", "match", "mod", "move", "mut", "override", "priv", "pub", "ref", "return", "self", "static",
    "struct", "super", "trait", "true", "try", "type", "typeof", "unsafe", "unsized", "use", "virtual",
    "where", "while", "yield",
];

/// Keywords that cannot be written as raw identifiers.
const NEVER_RAW: &[&str] = &["Self", "crate", "self", "super"];

fn is_keyword(name: &str) -> bool {
    KEYWORDS.contains(&name)
}

fn words(s: &str) -> impl Iterator<Item = &str> {
    s.split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
}

fn capitalize(word: &str) -> String {
    let mut chars = word.chars();
    chars
        .next()
        .map(|first| first.to_uppercase().chain(chars).collect())
        .unwrap_or_default()
}

fn identifier(name: String) -> String {
    match name.chars().next() {
        None => "X".to_string(),
        Some(first) if first.is_numeric() => format!("X{name}"),
        // The one capitalized keyword, and it has no raw form.
        Some(_) if name == "Self" => "Self_".to_string(),
        Some(_) => name,
    }
}

/// A type name, keeping inner casing: "room_name" and "roomName" give
/// RoomName, "PingMessage" stays.
pub(crate) fn type_name(s: &str) -> String {
    identifier(words(s).map(capitalize).collect())
}

/// An enum variant, title-casing all-caps values: "PENDING" gives Pending.
pub(crate) fn variant_name(s: &str) -> String {
    let variant = |word: &str| {
        if word.to_uppercase() == word {
            capitalize(&word.to_lowercase())
        } else {
            capitalize(word)
        }
    };
    identifier(words(s).map(variant).collect())
}

/// snake_case: "roomName", "RoomName" and "room-name" give room_name.
pub(crate) fn snake(s: &str) -> String {
    let mut out = String::new();
    for word in words(s) {
        let chars: Vec<char> = word.chars().collect();
        for (i, &c) in chars.iter().enumerate() {
            let hump = c.is_uppercase()
                && i > 0
                && (!chars[i - 1].is_uppercase() || chars.get(i + 1).is_some_and(|next| next.is_lowercase()));
            if (i == 0 && !out.is_empty()) || hump {
                out.push('_');
            }
            out.extend(c.to_lowercase());
        }
    }
    match out.chars().next() {
        None => "x".to_string(),
        Some(first) if first.is_numeric() => format!("x{out}"),
        Some(_) => out,
    }
}

/// A struct field: snake_case, a keyword written raw.
pub(crate) fn field_name(key: &str) -> String {
    let name = snake(key);
    if NEVER_RAW.contains(&name.as_str()) {
        format!("{name}_")
    } else if is_keyword(&name) {
        format!("r#{name}")
    } else {
        name
    }
}

/// A function parameter, kept clear of keywords and the generated signatures'
/// own names.
pub(crate) fn param_name(key: &str) -> String {
    let name = snake(key);
    if is_keyword(&name) || ["base_url", "builder", "message"].contains(&name.as_str()) {
        format!("{name}_")
    } else {
        name
    }
}

/// A method: snake_case, a keyword suffixed.
pub(crate) fn method_name(key: &str) -> String {
    let name = snake(key);
    if is_keyword(&name) {
        format!("{name}_")
    } else {
        name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        assert_eq!(type_name("room_name"), "RoomName");
        assert_eq!(type_name("roomName"), "RoomName");
        assert_eq!(type_name("PingMessage"), "PingMessage");
        assert_eq!(type_name("2fa"), "X2fa");
        assert_eq!(variant_name("PENDING"), "Pending");
        assert_eq!(variant_name("high-ish"), "HighIsh");
        assert_eq!(variant_name("self"), "Self_");
        assert_eq!(snake("roomName"), "room_name");
        assert_eq!(snake("HTTPServer2Go"), "http_server2_go");
        assert_eq!(snake("kind-id"), "kind_id");
        assert_eq!(field_name("type"), "r#type");
        assert_eq!(field_name("self"), "self_");
        assert_eq!(param_name("type"), "type_");
        assert_eq!(param_name("base_url"), "base_url_");
    }
}
