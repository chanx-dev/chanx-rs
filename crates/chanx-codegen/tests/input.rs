//! Where a document comes from and how it is written: JSON or YAML, from a
//! file, standard input or a URL.

#![cfg_attr(not(all(feature = "yaml", feature = "url")), allow(dead_code, unused_imports))]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use chanx::Engine;
use chanx::asyncapi::{AsyncApi, Info};
use chanx_codegen::{Format, Options, generate, generate_as, load};

/// The twin's document as the server emits it.
fn twin() -> AsyncApi {
    let engine = Engine::new();
    chanx_example_twin::mount(&engine).unwrap();
    AsyncApi::new(&engine, Info::new("Twin", "1.0.0"))
}

fn scratch(name: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!("chanx-codegen-input-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

fn run(args: &[&str], stdin: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_chanx-codegen"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(stdin.as_bytes()).unwrap();
    child.wait_with_output().unwrap()
}

fn written(directory: &Path) -> BTreeMap<String, String> {
    ["channels.rs", "messages.rs", "mod.rs"]
        .into_iter()
        .map(|name| {
            (
                name.to_string(),
                std::fs::read_to_string(directory.join(name)).unwrap(),
            )
        })
        .collect()
}

/// Answers every request with the twin's document, by the path's extension.
fn serve(documents: AsyncApi) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let mut request = Vec::new();
            let mut chunk = [0; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                match stream.read(&mut chunk) {
                    Ok(read) if read > 0 => request.extend_from_slice(&chunk[..read]),
                    _ => break,
                }
            }
            let request = String::from_utf8_lossy(&request).to_string();
            let path = request.split(' ').nth(1).unwrap_or_default();
            let (status, kind, body) = match path {
                "/asyncapi.json" | "/docs" => ("200 OK", "application/json", documents.json()),
                "/asyncapi.yaml" | "/docs?format=yaml" => ("200 OK", "application/yaml", documents.yaml()),
                _ => ("404 Not Found", "text/plain", "nothing here".to_string()),
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    base
}

#[cfg(feature = "yaml")]
#[test]
fn yaml_generates_what_json_generates() {
    let (json, yaml) = (twin().json(), twin().yaml());
    assert!(json.starts_with('{') && yaml.starts_with("asyncapi: "), "{yaml}");
    let options = Options::default();
    let from_json = generate(&json, &options).unwrap();
    assert!(from_json["channels.rs"].contains("pub struct ChatClient {"));
    assert_eq!(generate(&yaml, &options).unwrap(), from_json);
    assert_eq!(generate_as(&yaml, Format::Yaml, &options).unwrap(), from_json);
    // YAML contains JSON.
    assert_eq!(generate_as(&json, Format::Yaml, &options).unwrap(), from_json);

    let not_json = generate_as(&yaml, Format::Json, &options).unwrap_err();
    assert!(
        not_json
            .to_string()
            .starts_with("codegen: the document is not JSON"),
        "{not_json}"
    );
    let cases = [
        ("asyncapi: [", "codegen: the document is not YAML"),
        ("just text", "codegen: the document is not AsyncAPI"),
        ("asyncapi: 2.6.0\nchannels: {a: {}}\n", "is not 3.x"),
    ];
    for (document, want) in cases {
        let err = generate(document, &options).unwrap_err().to_string();
        assert!(err.contains(want), "{document}: {err}");
    }
}

#[cfg(not(feature = "yaml"))]
#[test]
fn without_the_feature_yaml_is_refused() {
    let err = generate(&twin().yaml(), &Options::default()).unwrap_err();
    assert!(
        err.to_string().contains("built without the yaml feature"),
        "{err}"
    );
    generate(&twin().json(), &Options::default()).unwrap();
}

#[cfg(feature = "yaml")]
#[test]
fn the_command_line_tells_yaml_by_extension_and_by_content() {
    let directory = scratch("yaml");
    let from_json = generate(&twin().json(), &Options::default()).unwrap();
    let out = directory.join("out");
    let out_arg = out.to_str().unwrap();

    for name in ["asyncapi.yaml", "asyncapi.yml", "asyncapi"] {
        let schema = directory.join(name);
        std::fs::write(&schema, twin().yaml()).unwrap();
        let done = run(&["-o", out_arg, schema.to_str().unwrap()], "");
        assert!(
            done.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&done.stderr)
        );
        assert_eq!(written(&out), from_json, "{name}");
        std::fs::remove_dir_all(&out).unwrap();
    }

    // Standard input has no name: the content decides.
    for document in [twin().yaml(), twin().json()] {
        let done = run(&["-o", out_arg, "-"], &document);
        assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
        assert_eq!(written(&out), from_json);
        std::fs::remove_dir_all(&out).unwrap();
    }

    // The extension wins over the content.
    let misnamed = directory.join("misnamed.json");
    std::fs::write(&misnamed, twin().yaml()).unwrap();
    let refused = run(&["-o", out_arg, misnamed.to_str().unwrap()], "");
    assert!(!refused.status.success());
    assert!(
        String::from_utf8_lossy(&refused.stderr)
            .starts_with("chanx-codegen: codegen: the document is not JSON"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    std::fs::remove_dir_all(&directory).unwrap();
}

#[cfg(feature = "url")]
#[test]
fn a_url_is_fetched() {
    let base = serve(twin());
    let options = Options::default();
    let from_json = generate(&twin().json(), &options).unwrap();

    let document = load(&format!("{base}/asyncapi.json")).unwrap();
    assert_eq!(document, twin().json());
    assert_eq!(generate(&document, &options).unwrap(), from_json);

    let directory = scratch("url");
    let out = directory.join("out");
    let out_arg = out.to_str().unwrap();
    let mut paths = vec!["/asyncapi.json", "/docs"];
    if cfg!(feature = "yaml") {
        paths.extend(["/asyncapi.yaml", "/docs?format=yaml"]);
    }
    for path in paths {
        let done = run(&["-o", out_arg, &format!("{base}{path}")], "");
        assert!(
            done.status.success(),
            "{path}: {}",
            String::from_utf8_lossy(&done.stderr)
        );
        assert_eq!(written(&out), from_json, "{path}");
        std::fs::remove_dir_all(&out).unwrap();
    }

    let missing = load(&format!("{base}/nope.json")).unwrap_err().to_string();
    assert_eq!(
        missing,
        format!("codegen: cannot fetch {base}/nope.json: the server answered 404 Not Found")
    );
    let closed = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let refused = run(&["-o", out_arg, &format!("http://{closed}/asyncapi.json")], "");
    assert!(!refused.status.success() && !out.exists());
    assert!(
        String::from_utf8_lossy(&refused.stderr).starts_with(&format!(
            "chanx-codegen: codegen: cannot fetch http://{closed}/asyncapi.json: "
        )),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    std::fs::remove_dir_all(&directory).unwrap();
}

#[cfg(not(feature = "url"))]
#[test]
fn without_the_feature_a_url_is_refused() {
    let err = load("http://127.0.0.1:9/asyncapi.json").unwrap_err();
    assert!(err.to_string().contains("built without the url feature"), "{err}");
}
