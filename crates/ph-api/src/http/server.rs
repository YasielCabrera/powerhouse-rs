//! The listener of a native program: its socket, its limits, and its answers
//! while it waits for the store.
use super::{connections, router, sending::STALLED, stream};
use crate::{Api, Limits};
use anyhow::Result;
use axum::{Router, http::StatusCode, response::IntoResponse};
use ph_rt::JoinHandle;
use std::{
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{net::TcpListener, sync::oneshot};
use tower::ServiceExt;

/// The name of these messages in a log filter.
const LOG: &str = "ph_api::http";

pub struct Server {
    pub address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}
impl Server {
    pub async fn stop(self) -> Result<()> {
        let _ = self.stop.send(());
        self.task.await?;
        Ok(())
    }
}
pub async fn serve(api: Api, address: SocketAddr) -> Result<Server> {
    api.host.recover().await?;
    let limits = api.host.limits.clone();
    let router = api.host.trust.protect(router(api.clone()));
    serve_with(router, address, &limits).await
}
pub async fn serve_router(router: Router, address: SocketAddr) -> Result<Server> {
    serve_with(router, address, &Limits::default()).await
}
/// Answer `/health` on the address of a server that is not ready yet.
pub struct Waiting {
    server: Server,
    complete: Arc<OnceLock<Router>>,
}
impl Waiting {
    pub async fn serve(prefix: &str, address: SocketAddr, limits: &Limits) -> Result<Self> {
        let complete = Arc::<OnceLock<Router>>::default();
        let (current, health) = (complete.clone(), format!("{prefix}/health"));
        let router = Router::new().fallback(move |request: axum::extract::Request| {
            let (router, alive) = (current.get().cloned(), request.uri().path() == health);
            async move {
                match router {
                    Some(router) => router
                        .oneshot(request)
                        .await
                        .unwrap_or_else(|never| match never {}),
                    None if alive => "OK".into_response(),
                    None => (
                        StatusCode::SERVICE_UNAVAILABLE,
                        "waiting for another server to release the store",
                    )
                        .into_response(),
                }
            }
        });
        let server = listen(router, address, limits, "--port 0").await?;
        tracing::info!(target: LOG, address = %server.address, "answering health checks during the wait");
        Ok(Self { server, complete })
    }
    /// Use the complete server from the next request on.
    pub fn complete(self, router: Router) -> Server {
        let _ = self.complete.set(router);
        tracing::info!(target: LOG, address = %self.server.address, "Switchboard listening");
        self.server
    }
}
pub async fn serve_with(router: Router, address: SocketAddr, limits: &Limits) -> Result<Server> {
    let server = listen(router, address, limits, "--port 0").await?;
    tracing::info!(target: LOG, address = %server.address, "Switchboard listening");
    Ok(server)
}
/// A listener for `/metrics` alone.
pub async fn serve_metrics(router: Router, address: SocketAddr, limits: &Limits) -> Result<Server> {
    let any = "port 0 in PH_METRICS_ADDRESS";
    let server = listen(router, address, limits, any).await?;
    tracing::info!(target: LOG, address = %server.address, "serving metrics");
    Ok(server)
}
/// `any` is how to ask for a free port. TypeScript tries the next ports, but
/// the clients of a server need the address that its operator selected.
async fn listen(router: Router, address: SocketAddr, limits: &Limits, any: &str) -> Result<Server> {
    let listener = TcpListener::bind(address).await.map_err(|error| {
        let busy = error.kind() == std::io::ErrorKind::AddrInUse;
        let (ip, port) = (address.ip(), address.port());
        anyhow::Error::from(error).context(if busy {
            format!(
                "port {port} on {ip} is in use. Stop the other program or select another port. Use {any} for a free one"
            )
        } else {
            format!("cannot listen on port {port} of {ip}")
        })
    })?;
    let address = listener.local_addr()?;
    let (stop, rx) = oneshot::channel::<()>();
    let stop_streams = ph_sdk::CancellationToken::new();
    let router = router.layer(axum::Extension(stream::Stop(stop_streams.clone())));
    let listener = connections::Listener {
        listener,
        router,
        max: limits.max_connections,
        streams: limits.max_streams(),
        header: Duration::from_secs(limits.header_seconds),
        patience: STALLED,
    };
    let task = ph_rt::spawn(async move {
        let stopping = async {
            let _ = rx.await;
            stop_streams.cancel();
        };
        tokio::join!(listener.run(stop_streams.clone()), stopping);
    });
    Ok(Server {
        address,
        stop,
        task,
    })
}
