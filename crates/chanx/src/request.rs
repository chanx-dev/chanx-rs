use std::collections::BTreeMap;
use std::sync::Mutex;

use http::{Extensions, HeaderMap};

use crate::auth::User;

/// A topic's or a route's parameters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Params(BTreeMap<String, String>);

impl Params {
    pub fn new() -> Self {
        Self::default()
    }

    /// The parameter's value, "" when absent.
    pub fn get(&self, name: &str) -> &str {
        self.0.get(name).map_or("", String::as_str)
    }

    pub fn contains(&self, name: &str) -> bool {
        self.0.contains_key(name)
    }

    pub fn insert(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.0.insert(name.into(), value.into());
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    pub fn as_map(&self) -> &BTreeMap<String, String> {
        &self.0
    }

    /// The values percent-decoded, for an adapter whose framework hands them
    /// as written in the URL.
    pub fn percent_decoded(self) -> Self {
        Self(
            self.0
                .into_iter()
                .map(|(name, value)| (name, percent_decode(&value, false)))
                .collect(),
        )
    }
}

impl From<BTreeMap<String, String>> for Params {
    fn from(map: BTreeMap<String, String>) -> Self {
        Self(map)
    }
}

impl<K: Into<String>, V: Into<String>> FromIterator<(K, V)> for Params {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(iter: I) -> Self {
        Self(iter.into_iter().map(|(k, v)| (k.into(), v.into())).collect())
    }
}

/// The handshake's query string, decoded, in order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Query(Vec<(String, String)>);

impl Query {
    /// Parses "a=1&b=x%20y".
    pub fn parse(query: &str) -> Self {
        Self(
            query
                .split('&')
                .filter(|pair| !pair.is_empty())
                .map(|pair| {
                    let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                    (percent_decode(key, true), percent_decode(value, true))
                })
                .collect(),
        )
    }

    /// The first value of a key.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    pub fn get_all(&self, name: &str) -> Vec<&str> {
        self.0
            .iter()
            .filter(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
            .collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    pub fn push(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.0.push((name.into(), value.into()));
    }
}

/// A plus is a space in a query string, and itself in a path.
fn percent_decode(s: &str, plus_is_space: bool) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' if plus_is_space => out.push(b' '),
            b'%' if bytes.len() >= i + 3 && s.is_char_boundary(i + 1) && s.is_char_boundary(i + 3) => {
                match u8::from_str_radix(&s[i + 1..i + 3], 16) {
                    Ok(byte) => {
                        out.push(byte);
                        i += 2;
                    }
                    Err(_) => out.push(b'%'),
                }
            }
            byte => out.push(byte),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

type ReadyHook = Box<dyn FnOnce() + Send>;

/// The handshake request as the framework saw it, built by an adapter before
/// the upgrade.
#[derive(Default)]
pub struct Request {
    pub path: String,
    pub params: Params,
    pub query: Query,
    pub headers: HeaderMap,
    pub client_ip: Option<String>,
    /// Values framework middleware stored on the request, such as a user.
    pub extensions: Extensions,
    on_ready: Mutex<Option<ReadyHook>>,
    pub(crate) pre_user: Mutex<Option<User>>,
}

impl Request {
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            ..Self::default()
        }
    }

    /// Builds a request from the parts of an `http::Request`: path, query,
    /// headers and extensions.
    pub fn from_parts(parts: &http::request::Parts, params: Params) -> Self {
        Self {
            path: parts.uri.path().to_string(),
            params,
            query: Query::parse(parts.uri.query().unwrap_or_default()),
            headers: parts.headers.clone(),
            extensions: parts.extensions.clone(),
            ..Self::default()
        }
    }

    pub fn with_params(mut self, params: Params) -> Self {
        self.params = params;
        self
    }

    pub fn with_query(mut self, query: Query) -> Self {
        self.query = query;
        self
    }

    pub fn with_headers(mut self, headers: HeaderMap) -> Self {
        self.headers = headers;
        self
    }

    pub fn with_client_ip(mut self, ip: impl Into<String>) -> Self {
        self.client_ip = Some(ip.into());
        self
    }

    pub fn with_extension<T: Clone + Send + Sync + 'static>(mut self, value: T) -> Self {
        self.extensions.insert(value);
        self
    }

    /// Calls hook once the connection is set up (authenticated, groups joined,
    /// `on_connect` run, a dedicated topic subscribed) or has failed to: from
    /// then on, broadcasts to its groups reach it.
    pub fn on_ready(self, hook: impl FnOnce() + Send + 'static) -> Self {
        *self.on_ready.lock().expect("on_ready lock") = Some(Box::new(hook));
        self
    }

    pub(crate) fn ready(&self) {
        if let Some(hook) = self.on_ready.lock().ok().and_then(|mut h| h.take()) {
            hook();
        }
    }

    /// A path parameter, "" when absent.
    pub fn param(&self, name: &str) -> &str {
        self.params.get(name)
    }

    /// A header's value when it is valid UTF-8.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    /// A value set by framework middleware.
    pub fn extension<T: Clone + Send + Sync + 'static>(&self) -> Option<&T> {
        self.extensions.get::<T>()
    }

    pub fn cookie(&self, name: &str) -> Option<String> {
        self.headers
            .get_all(http::header::COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(';'))
            .filter_map(|pair| pair.trim().split_once('='))
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.trim_matches('"').to_string())
    }

    /// The Sec-WebSocket-Protocol values the client offered.
    pub fn subprotocols(&self) -> Vec<String> {
        self.headers
            .get_all(http::header::SEC_WEBSOCKET_PROTOCOL)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(','))
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect()
    }
}

impl std::fmt::Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Request")
            .field("path", &self.path)
            .field("params", &self.params)
            .field("query", &self.query)
            .field("client_ip", &self.client_ip)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_decodes() {
        let q = Query::parse("token=a%20b+c&x=1&x=2&flag&bad=%zz&end=%");
        assert_eq!(q.get("token"), Some("a b c"));
        assert_eq!(q.get_all("x"), ["1", "2"]);
        assert_eq!(q.get("flag"), Some(""));
        assert_eq!(q.get("bad"), Some("%zz"));
        assert_eq!(q.get("end"), Some("%"));
        assert_eq!(q.get("none"), None);
    }

    #[test]
    fn cookies_and_subprotocols() {
        let mut headers = HeaderMap::new();
        headers.insert("cookie", "a=1; session=xyz".parse().unwrap());
        headers.insert("sec-websocket-protocol", "bearer, tok".parse().unwrap());
        let r = Request::new("/ws").with_headers(headers);
        assert_eq!(r.cookie("session").as_deref(), Some("xyz"));
        assert_eq!(r.cookie("nope"), None);
        assert_eq!(r.subprotocols(), ["bearer", "tok"]);
    }
}
