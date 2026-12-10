use chanx_protocol::path_params;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

use crate::error::Error;

const UNRESERVED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

fn escape(value: &str) -> impl std::fmt::Display + '_ {
    utf8_percent_encode(value, UNRESERVED)
}

/// Builds the URL to dial: base is ws, wss, http, https or a bare host, path an
/// address such as "/ws/chat/{room}" whose placeholders params fill.
pub(crate) fn build(
    base: &str,
    path: Option<&str>,
    params: &[(String, String)],
    query: &[(String, String)],
) -> Result<String, Error> {
    let mut url = if let Some(rest) = base.strip_prefix("http://") {
        format!("ws://{rest}")
    } else if let Some(rest) = base.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if base.starts_with("ws://") || base.starts_with("wss://") {
        base.to_string()
    } else {
        format!("ws://{base}")
    };
    let existing_query = url.find('?').map(|at| url.split_off(at));
    if let Some(path) = path {
        url.truncate(url.trim_end_matches('/').len());
        if !path.starts_with('/') {
            url.push('/');
        }
        url.push_str(path);
    }
    let authority_end = url.find("://").map_or(0, |at| at + 3);
    let path_start = url[authority_end..]
        .find('/')
        .map_or(url.len(), |at| authority_end + at);
    let address = url.split_off(path_start);
    let mut filled = address.clone();
    for name in path_params(&address) {
        let Some((_, value)) = params.iter().rev().find(|(key, _)| *key == name) else {
            return Err(Error::Config(format!(
                "{address} needs the path parameter {name:?}"
            )));
        };
        filled = filled.replace(&format!("{{{name}}}"), &escape(value).to_string());
    }
    url.push_str(&filled);
    let mut separator = '?';
    if let Some(existing) = existing_query {
        url.push_str(&existing);
        separator = '&';
    }
    for (key, value) in query {
        url.push(separator);
        separator = '&';
        url.push_str(&format!("{}={}", escape(key), escape(value)));
    }
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
        items
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn schemes_paths_and_parameters() {
        let room = pairs(&[("room", "a b/c")]);
        for base in ["http://host:1", "ws://host:1", "host:1", "host:1/"] {
            assert_eq!(
                build(base, Some("/ws/chat/{room}"), &room, &[]).unwrap(),
                "ws://host:1/ws/chat/a%20b%2Fc"
            );
        }
        assert_eq!(
            build("https://host/ws/{room}", None, &room, &[]).unwrap(),
            "wss://host/ws/a%20b%2Fc"
        );
        assert_eq!(
            build("ws://host/ws?a=1", None, &[], &pairs(&[("q", "x y"), ("r", "&")])).unwrap(),
            "ws://host/ws?a=1&q=x%20y&r=%26"
        );
        assert_eq!(
            build("ws://host/ws", None, &[], &pairs(&[("q", "1")])).unwrap(),
            "ws://host/ws?q=1"
        );
        let missing = build("host", Some("/ws/chat/{room}"), &[], &[]).unwrap_err();
        assert_eq!(
            missing.to_string(),
            r#"chanx: /ws/chat/{room} needs the path parameter "room""#
        );
    }
}
