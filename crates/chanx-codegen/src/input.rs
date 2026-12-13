use std::io::Read;

use crate::document::Document;
use crate::{Error, fail};

/// The syntax of an AsyncAPI document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Format {
    Json,
    Yaml,
}

impl Format {
    /// By the extension of a file name or URL: `.json`, `.yaml` or `.yml`.
    pub fn of(source: &str) -> Option<Self> {
        let path = source.split(['?', '#']).next().unwrap_or(source);
        let (_, extension) = path.rsplit_once('.')?;
        match extension.to_ascii_lowercase().as_str() {
            "json" => Some(Self::Json),
            "yaml" | "yml" => Some(Self::Yaml),
            _ => None,
        }
    }

    /// By content: a document that starts with `{` is JSON, any other YAML.
    pub fn sniff(document: &str) -> Self {
        if document.trim_start().starts_with('{') {
            Self::Json
        } else {
            Self::Yaml
        }
    }
}

fn is_url(source: &str) -> bool {
    source.starts_with("http://") || source.starts_with("https://")
}

/// Reads a document from a file, from an `http` or `https` URL (with the
/// `url` feature), or from standard input for `-`.
pub fn load(source: &str) -> Result<String, Error> {
    if source == "-" {
        let mut document = String::new();
        return match std::io::stdin().read_to_string(&mut document) {
            Ok(_) => Ok(document),
            Err(err) => fail(format!("cannot read standard input: {err}")),
        };
    }
    if is_url(source) {
        return fetch(source);
    }
    std::fs::read_to_string(source).or_else(|err| fail(format!("cannot read {source}: {err}")))
}

#[cfg(feature = "url")]
fn fetch(url: &str) -> Result<String, Error> {
    const TIMEOUT_SECONDS: u64 = 30;
    let failed = |why: String| Error(format!("cannot fetch {url}: {why}"));
    let response = minreq::get(url)
        .with_header("Accept", "application/json, application/yaml")
        .with_timeout(TIMEOUT_SECONDS)
        .send()
        .map_err(|err| failed(err.to_string()))?;
    if !(200..300).contains(&response.status_code) {
        return Err(failed(format!(
            "the server answered {} {}",
            response.status_code, response.reason_phrase
        )));
    }
    match response.as_str() {
        Ok(document) => Ok(document.to_string()),
        Err(err) => Err(failed(err.to_string())),
    }
}

#[cfg(not(feature = "url"))]
fn fetch(url: &str) -> Result<String, Error> {
    fail(format!(
        "cannot fetch {url}: this chanx-codegen was built without the url feature"
    ))
}

pub(crate) fn parse(document: &str, format: Format) -> Result<Document, Error> {
    match format {
        Format::Json => {
            serde_json::from_str(document).or_else(|err| fail(format!("the document is not JSON: {err}")))
        }
        Format::Yaml => serde_json::from_value(yaml(document)?)
            .or_else(|err| fail(format!("the document is not AsyncAPI: {err}"))),
    }
}

#[cfg(not(feature = "yaml"))]
fn yaml(_document: &str) -> Result<serde_json::Value, Error> {
    fail("the document is not JSON, and this chanx-codegen was built without the yaml feature".to_string())
}

#[cfg(feature = "yaml")]
fn yaml(document: &str) -> Result<serde_json::Value, Error> {
    let mut documents = yaml_rust2::YamlLoader::load_from_str(document)
        .or_else(|err| fail(format!("the document is not YAML: {err}")))?;
    if documents.len() != 1 {
        return fail(format!("want one YAML document, got {}", documents.len()));
    }
    Ok(json(documents.remove(0)))
}

/// A YAML node as the JSON value it stands for, keys in the document's order.
#[cfg(feature = "yaml")]
fn json(node: yaml_rust2::Yaml) -> serde_json::Value {
    use serde_json::Value;
    use yaml_rust2::Yaml;

    match node {
        Yaml::Real(text) => match text.parse::<f64>().ok().and_then(serde_json::Number::from_f64) {
            Some(number) => Value::Number(number),
            None => Value::String(text),
        },
        Yaml::Integer(number) => Value::from(number),
        Yaml::String(text) => Value::String(text),
        Yaml::Boolean(flag) => Value::Bool(flag),
        Yaml::Array(items) => Value::Array(items.into_iter().map(json).collect()),
        Yaml::Hash(entries) => Value::Object(
            entries
                .into_iter()
                .map(|(key, value)| (key_text(key), json(value)))
                .collect(),
        ),
        Yaml::Alias(_) | Yaml::Null | Yaml::BadValue => Value::Null,
    }
}

/// JSON keys are strings: `200:` in YAML is the key "200".
#[cfg(feature = "yaml")]
fn key_text(key: yaml_rust2::Yaml) -> String {
    use yaml_rust2::Yaml;

    match key {
        Yaml::String(text) | Yaml::Real(text) => text,
        Yaml::Integer(number) => number.to_string(),
        Yaml::Boolean(flag) => flag.to_string(),
        Yaml::Null => "null".to_string(),
        other => json(other).to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_by_name_and_by_content() {
        for (source, want) in [
            ("asyncapi.json", Some(Format::Json)),
            ("docs/asyncapi.YAML", Some(Format::Yaml)),
            ("asyncapi.yml", Some(Format::Yaml)),
            (
                "http://localhost:8000/asyncapi.yaml?download=1#top",
                Some(Format::Yaml),
            ),
            ("http://localhost:8000/asyncapi", None),
            ("asyncapi.txt", None),
            ("-", None),
        ] {
            assert_eq!(Format::of(source), want, "{source}");
        }
        assert_eq!(Format::sniff(" \n{\"asyncapi\": \"3.0.0\"}"), Format::Json);
        assert_eq!(Format::sniff("asyncapi: 3.0.0\n"), Format::Yaml);
        assert_eq!(Format::sniff("---\nasyncapi: 3.0.0\n"), Format::Yaml);
    }

    #[cfg(feature = "yaml")]
    #[test]
    fn yaml_becomes_the_json_it_stands_for() {
        let value = yaml(
            "b: 1\na: [1.5, 2.0, true, ~, 'x', \"3.0\", 3.0.0]\n200: {no: yes}\nnested:\n- k: v\n  z: -1\n",
        )
        .unwrap();
        assert_eq!(
            serde_json::to_string(&value).unwrap(),
            r#"{"b":1,"a":[1.5,2.0,true,null,"x","3.0","3.0.0"],"200":{"no":"yes"},"nested":[{"k":"v","z":-1}]}"#
        );
        assert!(
            yaml("a: [")
                .unwrap_err()
                .to_string()
                .starts_with("codegen: the document is not YAML")
        );
        assert_eq!(
            yaml("a: 1\n---\nb: 2\n").unwrap_err().to_string(),
            "codegen: want one YAML document, got 2"
        );
    }
}
