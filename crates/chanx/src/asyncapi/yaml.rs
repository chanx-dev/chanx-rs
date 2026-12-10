//! A YAML emitter for JSON values: block style, strings double quoted
//! whenever a plain scalar could be read as something else.

use std::fmt::Write;

use serde_json::Value;

pub(super) fn to_yaml(document: &Value) -> String {
    let mut out = String::new();
    match document {
        Value::Object(map) if !map.is_empty() => node(&mut out, document, 0, false),
        Value::Array(items) if !items.is_empty() => node(&mut out, document, 0, false),
        other => {
            out.push_str(&scalar(other));
            out.push('\n');
        }
    }
    out
}

fn is_block(value: &Value) -> bool {
    match value {
        Value::Object(map) => !map.is_empty(),
        Value::Array(items) => !items.is_empty(),
        _ => false,
    }
}

/// Writes a non-empty map or list at indent; `inline` when the first line
/// continues a "- " already written.
fn node(out: &mut String, value: &Value, indent: usize, inline: bool) {
    let pad = |out: &mut String, first: bool| {
        if !(first && inline) {
            out.extend(std::iter::repeat_n(' ', indent));
        }
    };
    match value {
        Value::Object(map) => {
            for (i, (key, value)) in map.iter().enumerate() {
                pad(out, i == 0);
                out.push_str(&string(key));
                match value {
                    Value::Object(_) if is_block(value) => {
                        out.push_str(":\n");
                        node(out, value, indent + 2, false);
                    }
                    // A list sits at its key's indent, as PyYAML writes it.
                    Value::Array(_) if is_block(value) => {
                        out.push_str(":\n");
                        node(out, value, indent, false);
                    }
                    _ => {
                        let _ = writeln!(out, ": {}", scalar(value));
                    }
                }
            }
        }
        Value::Array(items) => {
            for (i, item) in items.iter().enumerate() {
                pad(out, i == 0);
                out.push_str("- ");
                if is_block(item) {
                    node(out, item, indent + 2, true);
                } else {
                    out.push_str(&scalar(item));
                    out.push('\n');
                }
            }
        }
        _ => {}
    }
}

fn scalar(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => number(&n.to_string()),
        Value::String(s) => string(s),
        Value::Array(_) => "[]".to_string(),
        Value::Object(_) => "{}".to_string(),
    }
}

/// YAML 1.1 readers only take an exponent with a fraction and a sign: 1.0e+30.
fn number(text: &str) -> String {
    let Some((mantissa, exponent)) = text.split_once(['e', 'E']) else {
        return text.to_string();
    };
    let fraction = if mantissa.contains('.') { "" } else { ".0" };
    let sign = if exponent.starts_with(['-', '+']) { "" } else { "+" };
    format!("{mantissa}{fraction}e{sign}{exponent}")
}

fn string(s: &str) -> String {
    if is_plain(s) { s.to_string() } else { quoted(s) }
}

/// Whether every YAML 1.1 and 1.2 reader takes the unquoted text as this string.
fn is_plain(s: &str) -> bool {
    const RESERVED: [&str; 14] = [
        "null", "~", "true", "false", "yes", "no", "on", "off", "y", "n", "=", "<<", "nan", "inf",
    ];
    let (Some(first), Some(last)) = (s.chars().next(), s.chars().next_back()) else {
        return false;
    };
    // Numbers, dates, ".inf", "+1" and "-" all start this way; quoting more than needed is harmless.
    if first.is_ascii_digit() || "+-.".contains(first) {
        return false;
    }
    if "?:,[]{}#&*!|>'\"%@`".contains(first) || first.is_whitespace() || last.is_whitespace() || last == ':' {
        return false;
    }
    if RESERVED.contains(&s.to_ascii_lowercase().as_str()) || s.contains(": ") || s.contains(" #") {
        return false;
    }
    s.chars()
        .all(|c| c == ' ' || (!c.is_control() && !c.is_whitespace() && c != '\u{feff}'))
}

fn quoted(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            // Controls, and the characters YAML reads as line breaks or a byte order mark.
            c if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}' | '\u{feff}') => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn nests_maps_and_lists() {
        let document = json!({
            "asyncapi": "3.0.0",
            "channels": {"chat": {"address": "/ws/chat/{room}", "tags": [{"name": "a", "x": 1}, {"name": "b"}]}},
            "required": ["payload", "action"],
            "matrix": [[1, 2], [], {}],
            "empty": {},
            "none": [],
        });
        let expected = r##"asyncapi: "3.0.0"
channels:
  chat:
    address: /ws/chat/{room}
    tags:
    - name: a
      x: 1
    - name: b
required:
- payload
- action
matrix:
- - 1
  - 2
- []
- {}
empty: {}
none: []
"##;
        assert_eq!(to_yaml(&document), expected);
    }

    #[test]
    fn scalars() {
        assert_eq!(to_yaml(&json!(null)), "null\n");
        assert_eq!(to_yaml(&json!({})), "{}\n");
        assert_eq!(
            to_yaml(&json!({"a": null, "b": true, "c": 4, "d": 2.0, "e": -1.5})),
            "a: null\nb: true\nc: 4\nd: 2.0\ne: -1.5\n"
        );
        assert_eq!(number("1e30"), "1.0e+30");
        assert_eq!(number("1.5e-7"), "1.5e-7");
    }

    #[test]
    fn quotes_ambiguous_strings() {
        let quoted = [
            ("", r#""""#),
            ("null", r#""null""#),
            ("Null", r#""Null""#),
            ("~", r#""~""#),
            ("true", r#""true""#),
            ("NO", r#""NO""#),
            ("on", r#""on""#),
            ("y", r#""y""#),
            ("12", r#""12""#),
            ("1.5", r#""1.5""#),
            ("0x1f", r#""0x1f""#),
            ("1e3", r#""1e3""#),
            ("-1", r#""-1""#),
            ("+1", r#""+1""#),
            (".inf", r#"".inf""#),
            ("2001-01-01", r#""2001-01-01""#),
            ("1:30", r#""1:30""#),
            ("-", r#""-""#),
            (" lead", r#"" lead""#),
            ("trail ", r#""trail ""#),
            ("a: b", r#""a: b""#),
            ("key:", r#""key:""#),
            ("a #b", r#""a #b""#),
            ("#/components/schemas/A", r##""#/components/schemas/A""##),
            ("*alias", r#""*alias""#),
            ("&anchor", r#""&anchor""#),
            ("!tag", r#""!tag""#),
            ("[a]", r#""[a]""#),
            ("{a}", r#""{a}""#),
            ("'single'", r#""'single'""#),
            ("\"hi\" there", r#""\"hi\" there""#),
            ("@at", r#""@at""#),
            ("`tick", r#""`tick""#),
            ("%directive", r#""%directive""#),
            ("| block", r#""| block""#),
            ("two\nlines", r#""two\nlines""#),
            ("tab\there", r#""tab\there""#),
            ("back\\slash\r", r#""back\\slash\r""#),
            ("bell\u{7}", r#""bell\u0007""#),
            ("sep\u{2028}", "\"sep\\u2028\""),
            ("<<", r#""<<""#),
        ];
        for (input, expected) in quoted {
            assert_eq!(string(input), expected, "{input:?}");
        }
        for plain in [
            "chat",
            "x-topic",
            "$ref",
            "/ws/chat/{room}",
            "room:{room_name}",
            "Path parameter for room (str)",
            "a#b",
            "A `ref`, quoted",
            "say \"hi\"",
            "nullable",
            "caf\u{e9}",
        ] {
            assert_eq!(string(plain), plain);
        }
    }

    #[test]
    fn quotes_keys() {
        assert_eq!(
            to_yaml(&json!({"on": 1, "": 2, "a b": 3, "1": 4})),
            "\"on\": 1\n\"\": 2\na b: 3\n\"1\": 4\n"
        );
    }
}
