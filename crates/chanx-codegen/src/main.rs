//! Generates a typed Rust client from a chanx AsyncAPI 3 document:
//!
//! ```text
//! chanx-codegen -o src/chat_client asyncapi.json
//! chanx-codegen -o src/chat_client http://localhost:8000/asyncapi.yaml
//! ```

use std::path::Path;
use std::process::ExitCode;

use chanx_codegen::{Format, Options, generate_as, load, write};

const USAGE: &str =
    "usage: chanx-codegen [-o dir] [--no-rustfmt] <schema: a file, a URL, or - for standard input>
  the schema     an AsyncAPI 3 document in JSON or YAML, told apart by the extension
                 (.json, .yaml, .yml) or else by content
  -o dir         output directory, a module of mod.rs, messages.rs and channels.rs (default: chanx_gen)
  --no-rustfmt   do not format the output with rustfmt";

fn run(args: impl Iterator<Item = String>) -> Result<Vec<String>, String> {
    let mut out = "chanx_gen".to_string();
    let mut options = Options::default();
    let mut sources = Vec::new();
    let mut args = args.peekable();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-o" | "--out" => out = args.next().ok_or("-o needs a directory")?,
            "--no-rustfmt" => options.rustfmt = false,
            "-h" | "--help" => return Ok(vec![USAGE.to_string()]),
            flag if flag.starts_with('-') && flag != "-" => {
                return Err(format!("unknown flag {flag}\n{USAGE}"));
            }
            _ => sources.push(arg),
        }
    }
    let [source] = sources.as_slice() else {
        return Err(format!("want one schema, got {}\n{USAGE}", sources.len()));
    };
    let document = load(source).map_err(|err| err.to_string())?;
    let format = Format::of(source).unwrap_or_else(|| Format::sniff(&document));
    let files = generate_as(&document, format, &options).map_err(|err| err.to_string())?;
    write(&out, &files).map_err(|err| err.to_string())?;
    Ok(files
        .keys()
        .map(|name| format!("wrote {}", Path::new(&out).join(name).display()))
        .collect())
}

fn main() -> ExitCode {
    match run(std::env::args().skip(1)) {
        Ok(lines) => {
            for line in lines {
                println!("{line}");
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("chanx-codegen: {err}");
            ExitCode::FAILURE
        }
    }
}
