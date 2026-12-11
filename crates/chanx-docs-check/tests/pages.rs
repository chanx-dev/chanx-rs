//! The pages as a set: every relative link and anchor resolves, the landing
//! page and the doctests cover every page, and the house style holds.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

fn docs() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs")
}

/// The site's own directories: its config and cache, its dependencies, its static files.
const NOT_PAGES: [&str; 3] = [".vitepress", "node_modules", "public"];

fn collect(dir: &Path, pages: &mut BTreeMap<PathBuf, String>) {
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if NOT_PAGES.iter().any(|name| path.ends_with(name)) {
            continue;
        }
        if path.is_dir() {
            collect(&path, pages);
        } else if path.extension().is_some_and(|e| e == "md") {
            let text = std::fs::read_to_string(&path).unwrap();
            pages.insert(path.canonicalize().unwrap(), text);
        }
    }
}

fn pages() -> BTreeMap<PathBuf, String> {
    let mut pages = BTreeMap::new();
    collect(&docs(), &mut pages);
    pages
}

/// The text outside fenced code blocks and inline code.
fn prose(text: &str) -> String {
    let mut out = String::new();
    let mut fenced = false;
    for line in text.lines() {
        if line.trim_start().starts_with("```") {
            fenced = !fenced;
        } else if !fenced {
            // Odd pieces of a line split at backticks are code.
            for piece in line.split('`').step_by(2) {
                out.push_str(piece);
            }
            out.push('\n');
        }
    }
    out
}

/// A heading's anchor, as GitHub and the usual site generators slug it.
fn anchor(heading: &str) -> String {
    heading
        .trim_start_matches('#')
        .trim()
        .to_lowercase()
        .chars()
        .filter(|c| c.is_alphanumeric() || matches!(c, ' ' | '-' | '_'))
        .map(|c| if c == ' ' { '-' } else { c })
        .collect()
}

fn anchors(text: &str) -> Vec<String> {
    let mut fenced = false;
    let mut found = Vec::new();
    for line in text.lines() {
        if line.trim_start().starts_with("```") {
            fenced = !fenced;
        } else if !fenced && line.starts_with('#') {
            found.push(anchor(line));
        }
    }
    found
}

#[test]
fn links_resolve() {
    let pages = pages();
    let mut broken = Vec::new();
    for (page, text) in &pages {
        for (at, _) in prose(text).match_indices("](") {
            let rest = &prose(text)[at + 2..];
            let target = &rest[..rest.find(')').unwrap()];
            if target.starts_with("http://") || target.starts_with("https://") {
                continue;
            }
            let (file, fragment) = target.split_once('#').unwrap_or((target, ""));
            let path = if file.is_empty() {
                page.clone()
            } else {
                match page.parent().unwrap().join(file).canonicalize() {
                    Ok(path) => path,
                    Err(_) => {
                        broken.push(format!("{}: {target}", page.display()));
                        continue;
                    }
                }
            };
            let known = match pages.get(&path) {
                Some(text) => fragment.is_empty() || anchors(text).iter().any(|a| a == fragment),
                None => path.exists() && fragment.is_empty(),
            };
            if !known {
                broken.push(format!("{}: {target}", page.display()));
            }
        }
    }
    assert!(broken.is_empty(), "broken links:\n{}", broken.join("\n"));
}

#[test]
fn every_page_is_listed_and_tested() {
    let root = docs().canonicalize().unwrap();
    let index = std::fs::read_to_string(root.join("index.md")).unwrap();
    let doctests = include_str!("../src/lib.rs");
    for page in pages().keys() {
        let relative = page.strip_prefix(&root).unwrap().to_str().unwrap();
        assert!(
            doctests.contains(&format!("\"{relative}\"")),
            "{relative} is not in src/lib.rs"
        );
        if relative != "index.md" {
            assert!(
                index.contains(&format!("]({relative})")),
                "{relative} is not on the landing page"
            );
        }
    }
}

#[test]
fn house_style() {
    let mut problems = Vec::new();
    for (page, text) in pages() {
        let name = page.file_name().unwrap().to_string_lossy().to_string();
        if text.contains('\u{2014}') || text.contains('\u{2013}') {
            problems.push(format!("{name}: a long dash"));
        }
        for (number, line) in prose(&text).lines().enumerate() {
            let line = line.trim_start_matches(['#', '-', ' ', '|', '>']);
            if line.contains("Chanx") || line.contains("ChanX") || line.starts_with("chanx ") {
                problems.push(format!("{name}:{}: the name: {line}", number + 1));
            }
            for sentence in line.split(". ").skip(1) {
                if sentence.starts_with("chanx ") {
                    problems.push(format!("{name}:{}: a sentence starts with the name", number + 1));
                }
            }
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}
