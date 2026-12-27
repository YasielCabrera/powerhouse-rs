//! One export in a process of its own.
use super::{Host, Out, Report, files::Files};
use crate::{
    NodeOptions, Output, Result,
    node::{Describe, command, forward, launch},
};
use anyhow::{Context, bail, ensure};
use axum::extract::ws::Message;
use ph_model_js::LAST_OUTPUT;
use ph_sdk::CancellationToken;
use serde::Deserialize;
use std::collections::BTreeMap;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout},
    sync::mpsc,
    time::timeout,
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Start {
    pub session: u64,
    /// The digest of the package.
    package: String,
    kind: String,
    /// The variables of the package. They can be secret.
    environment: BTreeMap<String, String>,
    heap_mb: u32,
    /// The most bytes of one line.
    limit: usize,
    /// Whether the server wants the console.
    log: bool,
}

/// The process still runs then, and its status would only hide this.
const LARGE: &str = "extension exceeded response limit";

/// Run until the server stops it. Otherwise the error is the reason of its end.
pub(super) async fn run(
    host: &Host,
    files: &Files,
    start: Start,
    lines: mpsc::UnboundedReceiver<String>,
    out: &Out,
    stop: &CancellationToken,
) -> Result<()> {
    let session = start.session;
    let package = tokio::select! {
        package = host.packages.get(&start.package, files) => package,
        () = stop.cancelled() => return Ok(()),
    };
    let package = package.context("the package did not arrive")?;
    let environment = start.environment.into_iter();
    let options = NodeOptions {
        node: host.node.clone(),
        environment: environment.map(|(k, v)| (k.into(), v.into())).collect(),
        heap_mb: start.heap_mb,
        max_frame_bytes: start.limit,
        output: match start.log {
            true => Output::Log,
            false => Output::Reasons,
        },
        ..Default::default()
    };
    let mut command = command(&options, package.directory(), start.heap_mb)?;
    // Its own programs end together with it.
    #[cfg(unix)]
    command.process_group(0);
    // A process that is dropped here ends.
    let (mut child, stdin, stdout) = tokio::select! {
        launched = launch(&mut command, &start.kind) => launched?,
        () = stop.cancelled() => return Ok(()),
    };
    let group = child.id();
    let (log, mut logged) = mpsc::unbounded_channel();
    let console = options.forwarder(&package.name, "").to(move |level, text| {
        let report = Report::Log {
            session,
            level,
            text,
        };
        let _ = log.send(report.message());
    });
    let words = console.last_errors();
    let stderr = child.stderr.take();
    let output = async {
        let read = async {
            if let Some(stderr) = stderr {
                forward(stderr, console).await;
            } else {
                drop(console);
            }
        };
        // It has its own limit for each second, so few lines wait here.
        let send = async {
            while let Some(line) = logged.recv().await {
                let _ = out.send(line).await;
            }
        };
        tokio::join!(read, send);
    };
    let reading = read(stdout, start.limit, session, out);
    tokio::pin!(output, reading);
    let mut unread = true;
    let mut unheard = true;
    let failure = {
        let writing = write(stdin, lines);
        tokio::pin!(writing);
        loop {
            break tokio::select! {
                () = stop.cancelled() => None,
                status = child.wait() => Some(status?.to_string()),
                Err(error) = &mut reading => {
                    unread = false;
                    Some(error.to_string())
                }
                Err(error) = &mut writing => Some(error.to_string()),
                () = &mut output, if unheard => {
                    unheard = false;
                    continue;
                }
            };
        }
    };
    let Some(failure) = failure else {
        return end(&mut child, group).await;
    };
    // It can end right after an answer, which still waits in the pipe. A
    // server that does not read must not hold up the end.
    if unread {
        let _ = timeout(LAST_OUTPUT, &mut reading).await;
    }
    let status = timeout(LAST_OUTPUT, child.wait()).await;
    end(&mut child, group).await?;
    if unheard {
        let _ = timeout(LAST_OUTPUT, &mut output).await;
    }
    let describe = Describe {
        heap: start.heap_mb,
        parts: 1,
    };
    match status {
        Ok(Ok(status)) if failure != LARGE => bail!(describe.end(status, words.out_of_memory())),
        _ => bail!(failure),
    }
}
/// End the process and everything that it has started.
async fn end(child: &mut Child, group: Option<u32>) -> Result<()> {
    #[cfg(unix)]
    let group = group.and_then(|group| rustix::process::Pid::from_raw(group as i32));
    #[cfg(unix)]
    if let Some(group) = group {
        // Nothing is left of most of them.
        let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
    }
    #[cfg(not(unix))]
    let _ = group;
    child.kill().await?;
    // The first process of a container gets what the ended one has started, and
    // has to take their status. Another one has none of them.
    #[cfg(unix)]
    if let Some(group) = group {
        while let Ok(Some(_)) =
            rustix::process::waitpgid(group, rustix::process::WaitOptions::NOHANG)
        {}
    }
    Ok(())
}

async fn read(stdout: ChildStdout, limit: usize, session: u64, out: &Out) -> Result<()> {
    let mut reader = BufReader::new(stdout);
    let start = format!("{session} ").into_bytes();
    loop {
        let mut line = start.clone();
        let mut limited = (&mut reader).take(limit as u64);
        let length = limited.read_until(b'\n', &mut line).await?;
        if line.pop() != Some(b'\n') {
            ensure!(length < limit, LARGE);
            bail!("extension closed its output");
        }
        let line = String::from_utf8(line).context("invalid extension response")?;
        out.send(Message::text(line)).await?;
    }
}
async fn write(mut stdin: ChildStdin, mut lines: mpsc::UnboundedReceiver<String>) -> Result<()> {
    while let Some(mut line) = lines.recv().await {
        line.push('\n');
        stdin.write_all(line.as_bytes()).await?;
        stdin.flush().await?;
    }
    // The stop comes together with this.
    std::future::pending().await
}
