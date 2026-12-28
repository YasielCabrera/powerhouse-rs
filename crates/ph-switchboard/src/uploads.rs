//! `PUT /operator/packages/<digest>` takes the archive of a package on a server
//! without folders. Only `installPackage` starts its code.
use crate::packages::Packages;
use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State, rejection::QueryRejection},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::put,
};
use futures::TryStreamExt;
use ph_api::{Host, Refusal, RequestContext};
use ph_rt::{
    async_trait,
    duty::{Budget, Duty, Next, Place},
};
use ph_runtime::Uploads;
use ph_wire::Fault;
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;

/// The path of the route, without the digest.
pub(crate) const PATH: &str = "/operator/packages/";

#[derive(Clone)]
struct Route {
    host: Host,
    uploads: Uploads,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Label {
    registry_url: Option<String>,
}

pub(crate) fn router(host: Host, uploads: Uploads) -> Router {
    Router::new()
        .route(&format!("{PATH}{{digest}}"), put(upload))
        .with_state(Route { host, uploads })
}

async fn upload(
    State(route): State<Route>,
    Path(digest): Path<String>,
    label: Result<Query<Label>, QueryRejection>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let Ok(Query(label)) = label else {
        let reason = "the only parameter of an upload is registryUrl";
        return refused(&Fault::BAD_USER_INPUT.because(reason).into());
    };
    let caller = match caller(&route.host, &headers).await {
        Ok(caller) => caller,
        Err(error) => return refused(&error),
    };
    // The rights can end while the bytes come, so this is asked again.
    let authorize = move || {
        ensure!(caller.is_operator()?, Fault::FORBIDDEN);
        Ok(())
    };
    let body = body.into_data_stream().map_err(Into::into);
    let received = route
        .uploads
        .receive(&digest, label.registry_url, body, authorize);
    match Box::pin(received).await {
        Ok(package) => Json(json!({ "package": package })).into_response(),
        Err(error) => refused(&error),
    }
}
pub(crate) async fn caller(host: &Host, headers: &HeaderMap) -> Result<RequestContext> {
    let temporary = |error: &anyhow::Error| ph_api::undecided(error).is_some();
    let header = ph_api::authorization(headers).map_err(|_| Fault::UNAUTHENTICATED)?;
    let identity = host.authenticate_request(header).await;
    let identity = identity.map_err(|error| match temporary(&error) {
        true => error,
        false => Fault::UNAUTHENTICATED.into(),
    })?;
    let admitted = host.admit(&identity).await;
    admitted.map_err(|error| match temporary(&error) {
        true => error,
        false => Fault::FORBIDDEN.into(),
    })?;
    Ok(host.request(identity))
}
pub(crate) fn refused(error: &anyhow::Error) -> Response {
    if let Some(answer) = ph_api::unchecked(error) {
        return answer;
    }
    let refusal = Refusal::of(error);
    let status = match refusal.code() {
        "BAD_USER_INPUT" => StatusCode::BAD_REQUEST,
        "UNAUTHENTICATED" => StatusCode::UNAUTHORIZED,
        "FORBIDDEN" => StatusCode::FORBIDDEN,
        ph_api::STORE_MOVED => StatusCode::MISDIRECTED_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    ph_api::failure(status, refusal.code(), &refusal.to_string())
}

/// Starts the packages that this start had to leave out, for example because
/// the storage of the files did not answer, or because it does not know their
/// models yet.
pub(crate) struct Repair {
    pub packages: Packages,
    /// Starts the server again.
    pub renew: Option<Arc<dyn Fn() + Send + Sync>>,
}
#[async_trait]
impl Duty for Repair {
    fn name(&self) -> &str {
        "powerhouse/packages/aside"
    }
    /// Each server has its own ones.
    fn place(&self) -> Place {
        Place::Process
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        budget.item();
        let before = self.packages.aside();
        // The host tries again after a pause that grows with each failure.
        let repaired = Box::pin(self.packages.repair()).await;
        // Writes that wait for a model of them run at the next start.
        if let Some(renew) = &self.renew
            && self.packages.aside() < before
            && self.packages.holds_writes()
        {
            renew();
        }
        repaired?;
        Ok(Next::Change(None))
    }
}
