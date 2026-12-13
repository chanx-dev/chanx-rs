//! The matcher against the backtracking search it replaced, which follows
//! Python's regex step by step.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use chanx_protocol::Pattern;

enum Part<'a> {
    Literal(&'a str),
    Param(&'a str),
}

fn parts(pattern: &str) -> Vec<Part<'_>> {
    let mut parts = Vec::new();
    let mut rest = pattern;
    while let Some(open) = rest.find('{') {
        let close = open + rest[open..].find('}').unwrap();
        if open > 0 {
            parts.push(Part::Literal(&rest[..open]));
        }
        parts.push(Part::Param(&rest[open + 1..close]));
        rest = &rest[close + 1..];
    }
    if !rest.is_empty() {
        parts.push(Part::Literal(rest));
    }
    parts
}

fn backtrack(parts: &[Part<'_>], text: &str, out: &mut BTreeMap<String, String>) -> bool {
    let Some((first, rest)) = parts.split_first() else {
        return text.is_empty();
    };
    match first {
        Part::Literal(literal) => text
            .strip_prefix(literal)
            .is_some_and(|tail| backtrack(rest, tail, out)),
        Part::Param(name) => {
            let limit = text.find(':').unwrap_or(text.len());
            let ends: Vec<usize> = text[..limit]
                .char_indices()
                .map(|(i, c)| i + c.len_utf8())
                .collect();
            for end in ends.into_iter().rev() {
                if backtrack(rest, &text[end..], out) {
                    out.insert(name.to_string(), text[..end].to_string());
                    return true;
                }
            }
            false
        }
    }
}

fn topics(alphabet: &[char], max_len: usize) -> Vec<String> {
    let mut all = vec![String::new()];
    let mut last = all.clone();
    for _ in 0..max_len {
        last = last
            .iter()
            .flat_map(|prefix| alphabet.iter().map(move |c| format!("{prefix}{c}")))
            .collect();
        all.extend(last.iter().cloned());
    }
    all
}

#[test]
fn agrees_with_backtracking_on_every_short_topic() {
    let topics = topics(&['a', '-', ':', '\u{e9}'], 7);
    for pattern in [
        "room:{name}",
        "{a}",
        "{a}{b}",
        "{a}-{b}",
        "{a}-{b}a",
        "a{a}:{b}-",
        "{a}:{b}:{c}",
        "-{a}--{b}",
        "\u{e9}{a}\u{e9}",
        "a:a",
    ] {
        let compiled = Pattern::parse(pattern).unwrap();
        let parts = parts(pattern);
        for topic in &topics {
            let mut expected = BTreeMap::new();
            let expected = backtrack(&parts, topic, &mut expected).then_some(expected);
            assert_eq!(compiled.matches(topic), expected, "{pattern:?} on {topic:?}");
        }
    }
}

#[test]
fn a_long_hostile_topic_is_matched_in_linear_time() {
    let pattern = Pattern::parse("{a}-{b}-{c}-{d}x").unwrap();
    let topic = "-".repeat(200_000);
    let started = Instant::now();
    assert_eq!(pattern.matches(&topic), None);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
}
