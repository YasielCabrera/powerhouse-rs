//! The first request made when someone opens a shared drive link.
use super::*;
use ph_sdk::DocumentKey;

pub(super) async fn drive(
    State(api): State<Api>,
    Path(drive): Path<String>,
    headers: HeaderMap,
) -> Response {
    let deny = |status, message: &str| (status, Json(json!({"error":message}))).into_response();
    let identity = match resolve(&api, &headers).await {
        Ok(identity) => identity,
        Err(error) => return refused(error),
    };
    if let Err(err) = api.host.admit(&identity).await {
        return refused(err);
    }
    if api.host.settled(&drive).await.is_err() {
        return crate::objects::MOVING.answer();
    }
    let ctx = api.host.request(identity);
    // A forbidden drive and an unknown slug intentionally have the same
    // response. Header-only access still lets a client connect and sign in.
    let Ok(Some(document)) = ctx.get_outline(&DocumentKey::main(drive)).await else {
        return deny(StatusCode::NOT_FOUND, "Drive not found");
    };
    let Some(address) = api.host.trust.address(&headers) else {
        return deny(StatusCode::BAD_REQUEST, "Invalid host");
    };
    let query = api.host.drive_query(&document.header.id);
    let own = format!(
        "{}{}{}/graphql/r",
        address.origin(),
        address.prefix,
        api.host.prefix
    );
    let sync = api.host.sync_url.as_ref();
    let url = sync.map_or_else(|| own.clone(), |base| format!("{base}/graphql/r"));
    let url = format!("{url}{query}");
    let global = &document.state["global"];
    let name = global["name"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or(&document.header.name);
    let mut data = json!({"id":document.header.id,"slug":document.header.slug,"meta":document.header.meta,
        "name":name,"graphqlEndpoint":url});
    if url != own || !query.is_empty() {
        // A Rust client sends its token only to the origin of the link, and it
        // keeps to the limits of this address. It takes no query.
        data["ownEndpoint"] = own.into();
    }
    if !global["icon"].is_null() {
        data["icon"] = global["icon"].clone();
    }
    ([(header::CACHE_CONTROL, "private, no-store")], Json(data)).into_response()
}
