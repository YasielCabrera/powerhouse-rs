//! The headers of a request that package code can read. A package runs with
//! the rights that the host gives it, so it must not get what proves who the
//! caller is, neither to this server nor to a proxy in front of it.
use axum::http::HeaderMap;
use std::{collections::BTreeMap, sync::Arc};

/// Parts of the names of credentials. Every proxy has its own names for them.
const CREDENTIALS: [&str; 6] = [
    "access-token",
    "assertion",
    "authorization",
    "cookie",
    "id-token",
    "jwt",
];
/// What identity proxies add to a request, and a holder can use again.
const PROXY: [&str; 11] = [
    "cf-access-client-secret",
    "cf-access-jwt-assertion",
    "cf-access-token",
    "teleport-jwt-assertion",
    "x-authentik-jwt",
    "x-forwarded-access-token",
    "x-forwarded-client-cert",
    "x-goog-iap-jwt-assertion",
    "x-pomerium-jwt-assertion",
    "x-serverless-authorization",
    "x-vercel-oidc-token",
];
const PROXY_FAMILIES: [&str; 4] = [
    "proxy-auth",
    "x-amzn-oidc-",
    "x-auth-request-access",
    "x-ms-token-",
];

/// Names are in lower case, as in Node.
#[derive(Clone, Debug, Default)]
pub struct Headers(Arc<BTreeMap<String, String>>);
impl Headers {
    /// For code that the host authenticates the caller for.
    pub fn new(headers: &HeaderMap) -> Self {
        Self::select(headers, |name| {
            !CREDENTIALS.iter().any(|part| name.contains(part))
        })
    }
    /// Headers that [`Headers::new`] selected earlier.
    pub(crate) fn selected(headers: BTreeMap<String, String>) -> Self {
        Self(Arc::new(headers))
    }
    /// For a route or webhook that authenticates its callers itself. It also
    /// gets their `authorization` and `cookie`.
    pub fn with_credentials(headers: &HeaderMap) -> Self {
        Self::select(headers, |_| true)
    }
    fn select(headers: &HeaderMap, allowed: impl Fn(&str) -> bool) -> Self {
        let mut selected = BTreeMap::<String, String>::new();
        for (name, value) in headers {
            let name = name.as_str();
            let secret =
                PROXY.contains(&name) || PROXY_FAMILIES.iter().any(|f| name.starts_with(f));
            if secret || !allowed(name) {
                continue;
            }
            // Node reads each byte as one character and joins repeated names.
            let value = value.as_bytes().iter().map(|byte| char::from(*byte));
            if let Some(text) = selected.get_mut(name) {
                text.push_str(if name == "cookie" { "; " } else { ", " });
                text.extend(value);
            } else {
                selected.insert(name.to_owned(), value.collect());
            }
        }
        Self(Arc::new(selected))
    }
}
impl std::ops::Deref for Headers {
    type Target = BTreeMap<String, String>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_and_proxy_secrets_stay_with_the_host() {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("X-Tenant", "a"),
            ("x-tenant", "b"),
            ("authorization", "Bearer x"),
            ("cookie", "a=1"),
            ("cookie", "b=2"),
            ("proxy-authorization", "Basic x"),
            ("x-forwarded-access-token", "x"),
            ("x-amzn-oidc-data", "x"),
            ("x-ms-token-aad-id-token", "x"),
            ("x-authentik-jwt", "x"),
        ] {
            let name: axum::http::HeaderName = name.parse().unwrap();
            headers.append(name, value.parse().unwrap());
        }
        let text = |headers: Headers| format!("{:?}", *headers);
        assert_eq!(text(Headers::new(&headers)), r#"{"x-tenant": "a, b"}"#);
        assert_eq!(
            text(Headers::with_credentials(&headers)),
            r#"{"authorization": "Bearer x", "cookie": "a=1; b=2", "x-tenant": "a, b"}"#
        );
    }
}
