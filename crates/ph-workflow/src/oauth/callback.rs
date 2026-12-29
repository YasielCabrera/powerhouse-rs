use super::*;
use crate::{
    Engine,
    http::{Page, body_value},
};
use axum::{
    Router,
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Redirect, Response},
    routing::get,
};

#[derive(Deserialize)]
pub(super) struct ResponseQuery {
    pub state: String,
    pub code: Option<String>,
    pub error: Option<String>,
    pub error_description: Option<String>,
    pub iss: Option<String>,
}

type Asked = Result<Query<ResponseQuery>, axum::extract::rejection::QueryRejection>;

/// The route that a provider sends the browser to, if this server has one.
pub fn router(engine: Engine) -> Router {
    let route = match engine.oauth {
        Some(_) => Router::new().route(CALLBACK, get(ask).post(answer)),
        None => Router::new(),
    };
    route.with_state(engine)
}

/// The browser comes back without a sign-in to this server. So its person sees
/// whose connection it is, and the code waits for the answer.
async fn ask(engine: State<Engine>, asked: Asked) -> Response {
    let Ok(Query(query)) = &asked else {
        return finish(engine, asked).await;
    };
    let code = query.code.as_ref().filter(|code| !code.is_empty());
    if code.is_none() || query.error.is_some() {
        // The provider gave nothing that this server could store.
        return finish(engine, asked).await;
    }
    let question = async {
        let manager = engine.oauth.as_ref().context("no OAuth2 callback")?;
        manager.question(&engine, &query.state).await
    };
    let Ok(question) = question.await else {
        return result(None);
    };
    let mut page = Page::new(
        "Finish the sign-in?",
        "If you continue, this connection uses the account that you have just chosen at the service. Continue only if you started this sign-in yourself. If somebody sent you the address, close this window.",
    );
    page.facts = vec![
        ("Connection", question.connection),
        ("Started by", question.person),
    ];
    page.tone = "open";
    // It goes to the address of this page, which has the code.
    page.form = Some(r#"<form method="post"><div class="actions"><button type="submit" name="confirm" value="yes" class="approve">Continue</button></div></form>"#.into());
    page.next = question.next;
    page.answer(StatusCode::OK)
}

/// Only the button of the page ends the sign-in. A provider that answers its
/// own form with a 307 makes the browser repeat this form here.
async fn answer(engine: State<Engine>, asked: Asked, headers: HeaderMap, form: Bytes) -> Response {
    match body_value(&headers, &form)["confirm"] == "yes" {
        true => finish(engine, asked).await,
        false => ask(engine, asked).await,
    }
}

async fn finish(State(engine): State<Engine>, asked: Asked) -> Response {
    result(match asked {
        // The code is good for one exchange, so it goes on without the browser.
        Ok(Query(q)) => {
            let done = ph_rt::spawn(async move {
                let manager = engine.oauth.clone().context("no OAuth2 callback")?;
                manager.complete(&engine, q).await
            });
            done.await.ok().and_then(Result::ok)
        }
        Err(_) => None,
    })
}

fn result(outcome: Option<session::Outcome>) -> Response {
    // Do not reflect anything from the provider, including its error text.
    let result=match outcome{
        Some(session::Outcome{back:Some(url),..})=>Redirect::to(url.as_str()).into_response(),
        Some(session::Outcome{ok:true,..})=>Html("<!doctype html><title>Connected</title><h1>Connected</h1><p>You can close this window.</p>").into_response(),
        _=>(StatusCode::BAD_REQUEST,Html("<!doctype html><title>Sign-in failed</title><h1>Sign-in failed</h1><p>Return to the editor to start again.</p>")).into_response()
    };
    (
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::REFERRER_POLICY, "no-referrer"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; frame-ancestors 'none'",
            ),
        ],
        result,
    )
        .into_response()
}
