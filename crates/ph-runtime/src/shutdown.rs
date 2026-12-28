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
                tokio::select! {result=pipe.connect()=>result?,result=tokio::signal::ctrl_c()=>result?,result=ended()=>result?}
            }
            Err(e) => {
                tracing::warn!(%e,"stop channel unavailable");
                tokio::select! {result=tokio::signal::ctrl_c()=>result?,result=ended()=>result?}
            }
        }
    }
    #[cfg(not(any(unix, windows)))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

/// Ends when Windows is about to end this process, because somebody closes its
/// console, the user signs out or the computer shuts down. Windows gives it
/// five seconds then, and nothing if nobody listens.
#[cfg(windows)]
async fn ended() -> std::io::Result<()> {
    use tokio::signal::windows::{ctrl_close, ctrl_logoff, ctrl_shutdown};
    let (mut close, mut shutdown) = (ctrl_close()?, ctrl_shutdown()?);
    let mut logoff = match is_service() {
        true => None,
        false => Some(ctrl_logoff()?),
    };
    let logoff = async {
        match &mut logoff {
            Some(logoff) => logoff.recv().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {_=close.recv()=>{},_=shutdown.recv()=>{},_=logoff=>{}}
    Ok(())
}
/// Services have session 0. One hears when any user signs out, and goes on.
#[cfg(windows)]
fn is_service() -> bool {
    use windows_sys::Win32::System::RemoteDesktop::ProcessIdToSessionId;
    let mut session = 0;
    // SAFETY: the pointer is valid during the call.
    unsafe { ProcessIdToSessionId(std::process::id(), &mut session) };
    session == 0
}
/// Ends when the lease must go back at once, because the system soon ends this
/// process. A stop can take longer than Windows waits, and some commands do
/// not listen to a request to stop.
pub(crate) async fn last_moment() {
    #[cfg(windows)]
    if ended().await.is_ok() {
        return tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    }
    std::future::pending().await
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
