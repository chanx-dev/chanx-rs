//! Authentication results and helpers that read a bearer token from the
//! handshake.

use std::any::Any;
use std::sync::Arc;

use crate::request::Request;

/// What authentication returned, kept on the connection. Read it back with
/// [`Conn::user`](crate::Conn::user).
pub type User = Arc<dyn Any + Send + Sync>;

/// An authentication failure with the status reported to the client: in the
/// authentication message, or as the HTTP status when the route rejects before
/// the upgrade.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("chanx: {status} {detail}")]
#[non_exhaustive]
pub struct AuthError {
    pub status: u16,
    pub detail: String,
}

impl AuthError {
    pub fn new(status: u16, detail: impl Into<String>) -> Self {
        Self {
            status,
            detail: detail.into(),
        }
    }

    /// Fails with 401 and detail as `status_text`.
    pub fn unauthenticated(detail: impl Into<String>) -> Self {
        Self::new(401, non_empty(detail.into(), "Unauthorized"))
    }

    /// Fails with 403 and detail as `status_text`.
    pub fn forbidden(detail: impl Into<String>) -> Self {
        Self::new(403, non_empty(detail.into(), "Forbidden"))
    }

    /// The JSON body adapters answer a rejected handshake with: `{"detail": "..."}`.
    pub fn body(&self) -> String {
        serde_json::json!({"detail": self.detail}).to_string()
    }

    /// Closes a failed authentication with 4000 + a 4xx or 5xx status (4401,
    /// 4403, 4500), else 4401, so a client can stop reconnecting.
    pub fn close_code(&self) -> u16 {
        if (400..600).contains(&self.status) {
            4000 + self.status
        } else {
            4401
        }
    }
}

fn non_empty(detail: String, fallback: &str) -> String {
    if detail.is_empty() {
        fallback.to_string()
    } else {
        detail
    }
}

/// Where authentication reads a credential from, documented in AsyncAPI as a
/// security scheme. Any one of a consumer's credentials is enough.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Credential {
    pub name: String,
    /// "query", "header" or "cookie".
    pub location: String,
    pub description: String,
}

impl Credential {
    pub fn header(name: &str, description: &str) -> Self {
        Self::at("header", name, description)
    }

    pub fn query(name: &str, description: &str) -> Self {
        Self::at("query", name, description)
    }

    pub fn cookie(name: &str, description: &str) -> Self {
        Self::at("cookie", name, description)
    }

    fn at(location: &str, name: &str, description: &str) -> Self {
        Self {
            name: name.to_string(),
            location: location.to_string(),
            description: description.to_string(),
        }
    }
}

/// The token of an `Authorization: Bearer <token>` header.
pub fn bearer_token(request: &Request) -> Option<String> {
    let header = request.header("authorization")?;
    let (scheme, token) = header.split_once(' ')?;
    (scheme.eq_ignore_ascii_case("bearer") && !token.trim().is_empty()).then(|| token.trim().to_string())
}

/// A token passed as a query parameter, the usual way from a browser.
pub fn query_token(request: &Request, name: &str) -> Option<String> {
    request
        .query
        .get(name)
        .filter(|t| !t.is_empty())
        .map(str::to_string)
}

/// A token offered as the subprotocol after marker: `Sec-WebSocket-Protocol: bearer, <token>`.
pub fn subprotocol_token(request: &Request, marker: &str) -> Option<String> {
    let offered = request.subprotocols();
    let at = offered.iter().position(|p| p.eq_ignore_ascii_case(marker))?;
    offered.get(at + 1).cloned()
}

/// The token from the Authorization header, the `token` query parameter or the
/// `bearer` subprotocol, in that order.
pub fn token(request: &Request) -> Option<String> {
    bearer_token(request)
        .or_else(|| query_token(request, "token"))
        .or_else(|| subprotocol_token(request, "bearer"))
}

/// The token every bearer setup needs, or the 401 a client without one gets.
pub fn require_token(request: &Request) -> Result<String, AuthError> {
    token(request).ok_or_else(|| AuthError::unauthenticated("Authentication credentials were not provided."))
}

/// The credentials [`token`] reads, for a consumer's `credentials`.
pub fn bearer_credentials() -> Vec<Credential> {
    vec![
        Credential::header("Authorization", "Bearer token"),
        Credential::query("token", "Bearer token, for browsers"),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request::Query;

    #[test]
    fn tokens() {
        let mut headers = http::HeaderMap::new();
        headers.insert("authorization", "Bearer abc".parse().unwrap());
        let r = Request::new("/").with_headers(headers);
        assert_eq!(token(&r).as_deref(), Some("abc"));
        let r = Request::new("/").with_query(Query::parse("token=q"));
        assert_eq!(token(&r).as_deref(), Some("q"));
        let mut headers = http::HeaderMap::new();
        headers.insert("sec-websocket-protocol", "bearer, sub".parse().unwrap());
        let r = Request::new("/").with_headers(headers);
        assert_eq!(token(&r).as_deref(), Some("sub"));
        assert_eq!(require_token(&Request::new("/")).unwrap_err().status, 401);
    }

    #[test]
    fn close_codes() {
        assert_eq!(AuthError::unauthenticated("").close_code(), 4401);
        assert_eq!(AuthError::forbidden("no").close_code(), 4403);
        assert_eq!(AuthError::new(200, "odd").close_code(), 4401);
        assert_eq!(AuthError::unauthenticated("").detail, "Unauthorized");
    }
}
