//! The requests that end a server or an app.
use anyhow::Result;
use std::pin::Pin;

/// Wait for interactive exit or the same stop request used by host-core.
/// The listener only notifies the caller. It always gets to drain services.
pub async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut stop = signal(SignalKind::terminate())?;
        tokio::select! {_=stop.recv()=>{}, result=tokio::signal::ctrl_c()=>result?}
    }
    #[cfg(windows)]
    {
        use tokio::net::windows::named_pipe::ServerOptions;
        let name = format!(r"\\.\pipe\ph-stop-{}", std::process::id());
        match ServerOptions::new()
            .first_pipe_instance(true)
            .reject_remote_clients(true)
            .create(name)
        {
            Ok(pipe) => {
                tokio::select! {result=pipe.connect()=>result?,result=tokio::signal::ctrl_c()=>result?}
            }
            Err(e) => {
                tracing::warn!(%e,"stop channel unavailable");
                tokio::signal::ctrl_c().await?;
            }
        }
    }
    #[cfg(not(any(unix, windows)))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

/// Run the start of a server until it is done or `stop` ends it. The result is
/// None after a stop. A start that ends early gives the store back first, so
/// the next one does not wait for the lease.
pub async fn unless_stopped<T>(
    start: impl Future<Output = Result<T>>,
    stop: Pin<&mut impl Future<Output = Result<()>>>,
) -> Result<Option<T>> {
    let started = tokio::select! {
        started = start => started.map(Some),
        stopped = stop => stopped.map(|()| None),
    };
    if !matches!(started, Ok(Some(_))) {
        crate::owner::released().await;
    }
    started
}
