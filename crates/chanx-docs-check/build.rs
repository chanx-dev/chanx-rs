//! Writes the docs snippets marked `<!-- example: name -->` to
//! `$OUT_DIR/name.rs`, so tests/frames.rs runs the code the pages show.
//! Snippets sharing a name are joined in page order: a page's first snippet is
//! complete, and later fragments (`rust,ignore` for rustdoc) build on it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::{env, fs};

/// The site's own directories: its config and cache, its dependencies, its static files.
const NOT_PAGES: [&str; 3] = [".vitepress", "node_modules", "public"];

fn pages(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("docs directory").flatten() {
        let path = entry.path();
        if NOT_PAGES.iter().any(|name| path.ends_with(name)) {
            continue;
        }
        if path.is_dir() {
            pages(&path, found);
        } else if path.extension().is_some_and(|e| e == "md") {
            found.push(path);
        }
    }
}

fn main() {
    let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs");
    // Not docs/ itself: cargo would watch the site's cache and node_modules too.
    for entry in fs::read_dir(&docs).expect("docs directory").flatten() {
        let path = entry.path();
        if !NOT_PAGES.iter().any(|name| path.ends_with(name)) {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
    let out = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let mut found = Vec::new();
    pages(&docs, &mut found);
    found.sort();
    let mut examples: BTreeMap<String, String> = BTreeMap::new();
    for page in found {
        let text = fs::read_to_string(&page).expect("readable page");
        let mut rest = text.as_str();
        while let Some(at) = rest.find("<!-- example: ") {
            let after = &rest[at + "<!-- example: ".len()..];
            let name = after.split(" -->").next().expect("example name");
            let fence = after.find("```rust").expect("a rust block after the marker");
            let code = &after[fence..];
            let start = code.find('\n').expect("fence line") + 1;
            let end = code[start..].find("\n```").expect("closing fence");
            // Hidden doctest lines are code too.
            let source: Vec<&str> = code[start..start + end]
                .lines()
                .map(|line| {
                    line.strip_prefix("# ")
                        .unwrap_or(if line == "#" { "" } else { line })
                })
                .collect();
            let example = examples.entry(name.to_string()).or_default();
            example.push_str(&source.join("\n"));
            example.push_str("\n\n");
            rest = &code[start + end..];
        }
    }
    for (name, source) in examples {
        fs::write(out.join(format!("{name}.rs")), source).expect("writable OUT_DIR");
    }
}
