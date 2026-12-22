//! The first request made when someone opens a shared drive link.
use super::*;
use axum::http::uri::Authority;
use ph_sdk::DocumentKey;

fn endpoint(api: &Api, headers: &HeaderMap) -> Option<String> {
    let host = &api.host;
    if let Some(origin) = &host.public_origin {
        return Some(format!(
            "{}{}/graphql/r",
            origin.trim_end_matches('/'),
            host.prefix
        ));
    }
    let forwarded = |key: &str| -> Option<&str> {
        if !host.trust_forwarded_headers {
            return None;
        }
        Some(headers.get(key)?.to_str().ok()?.split(',').next()?.trim())
    };
    let proto = forwarded("x-forwarded-proto").unwrap_or("http");
    if !matches!(proto, "https" | "http") {
        return None;
    }
    let authority = forwarded("x-forwarded-host")
        .or_else(|| headers.get(header::HOST)?.to_str().ok())?
        .parse::<Authority>()
        .ok()?;
    if authority.as_str().contains('@') || authority.host().is_empty() {
        return None;
    }
    let prefix = forwarded("x-forwarded-prefix")
        .unwrap_or("")
        .trim_end_matches('/');
    if !prefix.is_empty()
        && (!prefix.starts_with('/')
            || prefix.split('/').skip(1).any(|part| {
                part.is_empty()
                    || part == "."
                    || part == ".."
                    || !part.bytes().all(|b| {
                        b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'~')
                    })
            }))
    {
        return None;
    }
    Some(format!(
        "{proto}://{authority}{prefix}{}/graphql/r",
        host.prefix
    ))
}

pub(super) async fn drive(
    State(api): State<Api>,
    Path(drive): Path<String>,
    headers: HeaderMap,
) -> Response {
    let deny = |status, message: &str| (status, Json(json!({"error":message}))).into_response();
    let Ok(identity) = resolve(&api, &headers).await else {
        return deny(StatusCode::UNAUTHORIZED, "Authentication required");
    };
    if let Err(err) = api.host.admit(&identity).await {
        return refused(err);
    }
    let ctx = api.host.request(identity);
    // A forbidden drive and an unknown slug intentionally have the same
    // response. Header-only access still lets a client connect and sign in.
    let Ok(Some(document)) = ctx.get(&DocumentKey::main(drive)).await else {
        return deny(StatusCode::NOT_FOUND, "Drive not found");
    };
    let Some(url) = endpoint(&api, &headers) else {
        return deny(StatusCode::BAD_REQUEST, "Invalid host");
    };
    let global = &document.state["global"];
    let name = global["name"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or(&document.header.name);
    let mut data = json!({"id":document.header.id,"slug":document.header.slug,"meta":document.header.meta,
        "name":name,"graphqlEndpoint":url});
    if !global["icon"].is_null() {
        data["icon"] = global["icon"].clone();
    }
    ([(header::CACHE_CONTROL, "private, no-store")], Json(data)).into_response()
}
