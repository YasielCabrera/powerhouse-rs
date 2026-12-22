use crate::{
    Bundle,
    archive::{SHELL, reserved},
};
use axum::{
    Router,
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use headers::{HeaderMapExt, IfNoneMatch};
use tower::ServiceExt;
use tower_http::compression::CompressionLayer;

fn asset_path(req: &Request) -> &str {
    req.uri().path().strip_prefix('/').unwrap_or_default()
}
fn accepts_html(req: &Request) -> bool {
    req.headers()
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|value| {
            let mut parts = value.split(';');
            parts
                .next()
                .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/html"))
                && !parts
                    .filter_map(|s| s.trim().strip_prefix("q="))
                    .any(|n| n.parse::<f32>().unwrap_or_default() <= 0.)
        })
}
fn selected(app: &Bundle, req: &Request) -> bool {
    if !matches!(*req.method(), Method::GET | Method::HEAD) {
        return false;
    }
    let path = asset_path(req);
    if path.is_empty() || app.files.contains_key(path) {
        return true;
    }
    if reserved(path) || path.starts_with("__") || path.starts_with('.') || !accepts_html(req) {
        return false;
    }
    // A JSON request for /d/{id} still reaches Switchboard discovery.
    path.starts_with("d/")
        || !path
            .rsplit('/')
            .next()
            .is_some_and(|segment| segment.contains('.'))
}

async fn render(State(app): State<Bundle>, req: Request) -> Response {
    let asset = app.files.get(asset_path(&req)).unwrap_or(&app.files[SHELL]);
    let current = req
        .headers()
        .typed_get::<IfNoneMatch>()
        .is_some_and(|condition| !condition.precondition_passes(&asset.etag));
    let mut response = if current {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        (
            [(header::CONTENT_TYPE, asset.mime.as_str())],
            asset.bytes.clone(),
        )
            .into_response()
    };
    let h = response.headers_mut();
    h.typed_insert(asset.etag.clone());
    // Only a navigation fallback varies with Accept. Workbox looks up the
    // fixed public assets by URL, without the tab's Accept header.
    if !app.files.contains_key(asset_path(&req)) {
        h.insert(header::VARY, HeaderValue::from_static("Accept"));
    }
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("same-origin"),
    );
    response
}

/// Add a public browser client to the server. The API routes, including
/// GraphiQL under /explorer, keep their original admission and cache rules.
pub fn mount(router: Router, app: Bundle) -> Router {
    let files = Router::new()
        .fallback(render)
        .with_state(app.clone())
        .layer(CompressionLayer::new().gzip(true));
    router.layer(middleware::from_fn(move |req: Request, next: Next| {
        let files = files.clone();
        let hit = selected(&app, &req);
        async move {
            if hit {
                files
                    .oneshot(req)
                    .await
                    .unwrap_or_else(|never| match never {})
            } else {
                next.run(req).await
            }
        }
    }))
}
