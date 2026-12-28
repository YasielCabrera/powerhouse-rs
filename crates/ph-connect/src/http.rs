use crate::{Bundle, archive::SHELL, published::reserved};
use axum::{
    Extension, Router,
    extract::{OriginalUri, Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Redirect, Response},
};
use headers::{HeaderMapExt, IfNoneMatch};
use tower::ServiceExt;

/// What the site answers. Every other request belongs to the API.
#[derive(Clone)]
enum Answer {
    File(String),
    Page,
    /// Go to the first page of the site.
    Home,
}

/// Whether the client wants this type or encoding.
fn accepts(headers: &HeaderMap, field: HeaderName, name: &str) -> bool {
    headers
        .get_all(field)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|value| {
            let mut parts = value.split(';');
            parts
                .next()
                .is_some_and(|item| item.trim().eq_ignore_ascii_case(name))
                && !parts
                    .filter_map(|s| s.trim().strip_prefix("q="))
                    .any(|n| n.parse::<f32>().unwrap_or_default() <= 0.)
        })
}
fn accepts_html(req: &Request) -> bool {
    accepts(req.headers(), header::ACCEPT, "text/html")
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
    let compresses = asset.compresses();
    let gzip = compresses && accepts(req.headers(), header::ACCEPT_ENCODING, "gzip");
    let packed = match gzip && !current {
        true => asset.compressed().await,
        false => None,
    };
    let is_packed = packed.is_some();
    let mut response = if current {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        (
            [(header::CONTENT_TYPE, asset.mime.as_str())],
            packed.unwrap_or_else(|| asset.bytes.clone()),
        )
            .into_response()
    };
    let h = response.headers_mut();
    h.typed_insert(asset.etag.clone());
    if is_packed {
        h.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
    }
    // Only a navigation fallback varies with Accept. Workbox looks up the
    // fixed public assets by URL, without the tab's Accept header.
    if matches!(answer, Answer::Page) {
        let both = HeaderValue::from_static("Accept, Accept-Encoding");
        h.insert(header::VARY, both);
    } else if compresses {
        h.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    }
    let cache = match &answer {
        Answer::File(name) if app.hashed.contains(name) => "public, max-age=31536000, immutable",
        _ => "no-cache",
    };
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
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
    let files = Router::new().fallback(render).with_state(app.clone());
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
