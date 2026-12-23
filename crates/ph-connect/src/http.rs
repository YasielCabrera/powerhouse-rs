use crate::{
    Bundle,
    archive::{SHELL, reserved},
};
use axum::{
    Extension, Router,
    extract::{OriginalUri, Request, State},
    http::{HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Redirect, Response},
};
use headers::{HeaderMapExt, IfNoneMatch};
use tower::ServiceExt;
use tower_http::compression::CompressionLayer;

/// What the site answers. Every other request belongs to the API.
#[derive(Clone)]
enum Answer {
    File(String),
    Page,
    /// Go to the first page of the site.
    Home,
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
fn answer(app: &Bundle, req: &Request) -> Option<Answer> {
    if !matches!(*req.method(), Method::GET | Method::HEAD) {
        return None;
    }
    let here = req.uri().path();
    // `server.prefix` is no longer part of `here`, but a base path has it.
    let full = req
        .extensions()
        .get::<OriginalUri>()
        .map_or(here, |uri| uri.path());
    let base = &*app.base;
    let Some(path) = [here, full].iter().find_map(|p| p.strip_prefix(base)) else {
        let bare = [here, full].contains(&base.trim_end_matches('/'));
        return (bare || here == "/" && accepts_html(req)).then_some(Answer::Home);
    };
    if path.is_empty() {
        return Some(Answer::Page);
    }
    if app.files.contains_key(path) {
        return Some(Answer::File(path.into()));
    }
    if reserved(path) || path.starts_with("__") || path.starts_with('.') || !accepts_html(req) {
        return None;
    }
    // A JSON request for /d/{id} still reaches Switchboard discovery.
    let page = path.starts_with("d/")
        || !path
            .rsplit('/')
            .next()
            .is_some_and(|segment| segment.contains('.'));
    page.then_some(Answer::Page)
}

async fn render(
    State(app): State<Bundle>,
    Extension(answer): Extension<Answer>,
    req: Request,
) -> Response {
    let asset = match &answer {
        Answer::File(name) => &app.files[name],
        Answer::Page => &app.files[SHELL],
        Answer::Home => {
            let query = req.uri().query().map(|q| format!("?{q}"));
            let to = format!("{}{}", app.base, query.unwrap_or_default());
            return Redirect::temporary(&to).into_response();
        }
    };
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
    if matches!(answer, Answer::Page) {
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
    if let Some(policy) = &asset.policy {
        h.insert(header::CONTENT_SECURITY_POLICY, policy.clone());
    }
    response
}

/// Add a public browser client to the server. The API routes, including
/// GraphiQL under /explorer, keep their original admission and cache rules.
/// A site with a base path has all its files and pages below that path.
pub fn mount(router: Router, app: Bundle) -> Router {
    let files = Router::new()
        .fallback(render)
        .with_state(app.clone())
        .layer(CompressionLayer::new().gzip(true));
    // A nested router drops its default fallback, and with it this layer.
    Router::new().fallback_service(router.layer(middleware::from_fn(
        move |mut req: Request, next: Next| {
            let files = files.clone();
            let hit = answer(&app, &req);
            async move {
                if let Some(answer) = hit {
                    req.extensions_mut().insert(answer);
                    files
                        .oneshot(req)
                        .await
                        .unwrap_or_else(|never| match never {})
                } else {
                    next.run(req).await
                }
            }
        },
    )))
}
