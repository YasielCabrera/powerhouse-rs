//! The program `ph-extension-host`. It runs the code of packages that needs
//! Node, for a server that can start no process, such as a Worker.
//!
//! The server opens one WebSocket and has everything else: the packages, the
//! rights of each call and the limits. This program only starts processes and
//! carries their lines, so it keeps nothing that a server would miss.
//! `companion-host.mjs` is the other side.
//!
//! Every message belongs to a session, which is one process for one export:
//!
//! - `{"op":"start","session":1,"package":…}` and `{"op":"stop","session":1}`
//!   from the server, and `{"op":"ended","session":1,"reason":…}` for a process
//!   that ended without a stop.
//! - `1 {…}` is a line of the session in both directions. The lines are the
//!   ones that a process of a native server reads and writes.
//! - `{"op":"read","package":…,"file":…}` asks for a file by its digest. The
//!   answer has bytes: the digest and then the content.
//! - `{"op":"log","session":1,"level":"info","text":…}` is the console.
mod files;
mod session;
use crate::Result;
use anyhow::{Context, ensure};
use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade, rejection::WebSocketUpgradeRejection},
    },
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    response::{IntoResponse, Response},
};
use files::{Files, Packages};
use futures::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use ph_sdk::CancellationToken;
use serde::{Deserialize, Serialize};
use session::Start;
use sha2::Sha256;
use std::{
    collections::HashMap,
    ffi::OsString,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    task::JoinSet,
    time::{interval, timeout},
};

/// The version of the messages, as the subprotocol of the WebSocket.
pub const PROTOCOL: &str = "ph-extension-host.2";
/// A message has a file or a line, and these have limits of their own.
const MESSAGE: usize = 32 * 1024 * 1024;
/// A server that is gone without a word loses its processes after three of
/// these.
const PING: Duration = Duration::from_secs(30);
/// The time for the end of all processes.
const END: Duration = Duration::from_secs(10);

/// The time that the server has before that, for `onShutdown` of its plugins.
/// The end of a container often leaves ten seconds for everything.
const GOODBYE: Duration = Duration::from_secs(7);

/// What this program reads from its environment.
struct Settings {
    listen: String,
    token: String,
    node: OsString,
}
impl Settings {
    fn read() -> Result<Self> {
        let text = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
        let token = text("PH_EXTENSION_HOST_TOKEN");
        let token = token.context("set PH_EXTENSION_HOST_TOKEN to a new random value for each start. The server needs the same one, and this program gives a connection nothing without it")?;
        ensure!(
            token.len() >= 32,
            "PH_EXTENSION_HOST_TOKEN needs at least 32 characters"
        );
        Ok(Self {
            token,
            listen: text("PH_EXTENSION_HOST_LISTEN").unwrap_or("127.0.0.1:8788".into()),
            node: std::env::var_os("PH_EXTENSION_HOST_NODE").unwrap_or("node".into()),
        })
    }
}

/// Serve until the system or a person ends this program.
pub async fn run() -> Result<()> {
    let settings = Settings::read()?;
    hide()?;
    let listener = TcpListener::bind(&settings.listen).await;
    let listener = listener.with_context(|| format!("listen on {}", settings.listen))?;
    println!("ph-extension-host listens on {}", listener.local_addr()?);
    let host = Arc::new(Host {
        token: settings.token,
        node: settings.node,
        packages: Packages::new()?,
        last: Default::default(),
        live: Default::default(),
        leaving: CancellationToken::new(),
    });
    let app = Router::new().fallback(connect).with_state(host.clone());
    tokio::select! {
        served = axum::serve(listener, app) => served?,
        stopped = stopped() => stopped?,
    }
    // A plugin can say goodbye first. The server ends the connection when it
    // needs no process any more.
    host.leaving.cancel();
    let live = host.live().clone();
    if let Some(live) = &live {
        let _ = timeout(GOODBYE, live.ended.cancelled()).await;
    }
    // The packages of this run go with the program, after their processes.
    let live = host.live().take();
    if let Some(live) = live {
        live.end().await;
    }
    Ok(())
}
/// The code of a package runs as the same user. It must not read the token from
/// the files that the system has for each process.
fn hide() -> Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
    Ok(())
}
async fn stopped() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut end = signal(SignalKind::terminate())?;
        tokio::select! {
            _ = end.recv() => {}
            interrupted = tokio::signal::ctrl_c() => interrupted?,
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

struct Host {
    token: String,
    node: OsString,
    packages: Packages,
    /// The number of the last connection, which grows.
    last: Mutex<u64>,
    live: Mutex<Option<Live>>,
    /// The system wants the end of this program.
    leaving: CancellationToken,
}
/// A connection, which can wait for the end of an earlier one.
#[derive(Clone, Default)]
struct Live {
    /// The one of its proof.
    number: u64,
    stop: CancellationToken,
    ended: CancellationToken,
}
impl Live {
    async fn end(&self) {
        self.stop.cancel();
        let _ = timeout(END, self.ended.cancelled()).await;
    }
}
impl Host {
    fn live(&self) -> MutexGuard<'_, Option<Live>> {
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// The server proves that it has the token, and does not send it. Each
    /// proof has a number that is larger than all before, so who sees one
    /// cannot use it again.
    fn admit(&self, headers: &HeaderMap) -> Result<u64, Refused> {
        let proof = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok());
        let proof = proof.and_then(|proof| proof.strip_prefix("Bearer "));
        let (number, code) = proof
            .and_then(|p| p.split_once('.'))
            .ok_or(Refused::Token)?;
        let code = hex::decode(code).map_err(|_| Refused::Token)?;
        let mut expected =
            Hmac::<Sha256>::new_from_slice(self.token.as_bytes()).map_err(|_| Refused::Token)?;
        expected.update(number.as_bytes());
        expected.verify_slice(&code).map_err(|_| Refused::Token)?;
        let number = number.parse().map_err(|_| Refused::Token)?;
        let mut last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        if number <= *last {
            return Err(Refused::Used);
        }
        *last = number;
        Ok(number)
    }
}
#[derive(Debug, PartialEq, Eq)]
enum Refused {
    Token,
    Used,
}
impl IntoResponse for Refused {
    fn into_response(self) -> Response {
        let answer = match self {
            Self::Token => (
                StatusCode::UNAUTHORIZED,
                "The server has another token than this extension host",
            ),
            Self::Used => (
                StatusCode::CONFLICT,
                "Another connection has used this proof of the token already",
            ),
        };
        answer.into_response()
    }
}

async fn connect(
    State(host): State<Arc<Host>>,
    headers: HeaderMap,
    socket: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    let number = match host.admit(&headers) {
        Ok(number) => number,
        Err(refused) => {
            eprintln!("a connection was refused: {refused:?}");
            return refused.into_response();
        }
    };
    let socket = match socket {
        Ok(socket) => socket.protocols([PROTOCOL]),
        Err(refused) => return refused.into_response(),
    };
    if socket.selected_protocol().is_none() {
        let text = format!(
            "This extension host speaks {PROTOCOL}. Use the version that belongs to the server"
        );
        return (StatusCode::UPGRADE_REQUIRED, text).into_response();
    }
    let socket = socket
        .max_message_size(MESSAGE)
        .max_frame_size(MESSAGE)
        .on_failed_upgrade(|error| eprintln!("a connection failed: {error}"));
    socket.on_upgrade(async move |socket| {
        // The server has started again and knows nothing of its old calls. None
        // of them may work beside a new one.
        let live = Live {
            number,
            ..Default::default()
        };
        let old = {
            let mut current = host.live();
            if current.as_ref().is_some_and(|live| live.number > number) {
                return;
            }
            current.replace(live.clone())
        };
        if let Some(old) = old {
            old.stop.cancel();
            old.ended.cancelled().await;
        }
        serve(&host, socket, &live.stop).await;
        live.ended.cancel();
    })
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
enum Command {
    Start(Start),
    Stop { session: u64 },
}
#[derive(Serialize)]
#[serde(tag = "op", rename_all = "camelCase")]
enum Report<'a> {
    /// The program ends soon, and starts no other process.
    Leaving,
    Read {
        package: &'a str,
        file: &'a str,
    },
    Log {
        session: u64,
        level: &'a str,
        text: &'a str,
    },
    Ended {
        session: u64,
        reason: &'a str,
        /// The code of the package is not the reason.
        away: bool,
    },
}
impl Report<'_> {
    fn message(&self) -> Message {
        // These types always have a text.
        Message::text(serde_json::to_string(self).unwrap_or_default())
    }
}
/// The way to the server. It is full while the server does not read.
type Out = mpsc::Sender<Message>;

struct Session {
    input: mpsc::UnboundedSender<String>,
    stop: CancellationToken,
}

/// One connection, until its end. No process of it works after this.
async fn serve(host: &Arc<Host>, socket: WebSocket, stop: &CancellationToken) {
    let (mut sink, mut stream) = socket.split();
    let (out, mut queue) = mpsc::channel::<Message>(8);
    let files = Arc::new(Files::new(out.clone()));
    let mut running = JoinSet::new();
    let all = CancellationToken::new();
    let reading = async {
        let mut sessions = HashMap::<u64, Session>::new();
        let mut heard = Instant::now();
        let mut ping = interval(PING);
        let mut leaving = false;
        loop {
            let message = tokio::select! {
                () = host.leaving.cancelled(), if !leaving => {
                    leaving = true;
                    out.send(Report::Leaving.message()).await?;
                    continue;
                }
                message = stream.next() => message.context("the server left")??,
                _ = ping.tick() => {
                    ensure!(heard.elapsed() < PING * 3, "the server does not answer");
                    // A full queue shows that the connection still has work.
                    let _ = out.try_send(Message::Ping(Default::default()));
                    continue;
                }
                Some(_) = running.join_next() => continue,
            };
            heard = Instant::now();
            let text = match &message {
                Message::Text(text) => text.as_str(),
                Message::Binary(bytes) => {
                    files.arrived(bytes);
                    continue;
                }
                Message::Close(_) => return Ok(()),
                Message::Ping(_) | Message::Pong(_) => continue,
            };
            if !text.starts_with('{') {
                let (session, line) = text.split_once(' ').context("invalid message")?;
                // The session can have ended a moment ago.
                if let Some(session) = sessions.get(&session.parse()?) {
                    let _ = session.input.send(line.to_owned());
                }
                continue;
            }
            match serde_json::from_str(text)? {
                Command::Start(start) if leaving => {
                    let ended = Report::Ended {
                        session: start.session,
                        reason: "the companion stops, so try it again",
                        away: true,
                    };
                    out.send(ended.message()).await?;
                }
                Command::Start(start) => {
                    let (input, lines) = mpsc::unbounded_channel();
                    let stop = all.child_token();
                    let session = Session {
                        input,
                        stop: stop.clone(),
                    };
                    let old = sessions.insert(start.session, session);
                    ensure!(old.is_none(), "the session exists already");
                    let (host, files, out) = (host.clone(), files.clone(), out.clone());
                    running.spawn(async move {
                        let session = start.session;
                        let ended = session::run(&host, &files, start, lines, &out, &stop).await;
                        if let Err(error) = ended {
                            let reason = format!("{error:#}");
                            let ended = Report::Ended {
                                session,
                                reason: &reason,
                                away: false,
                            };
                            let _ = out.send(ended.message()).await;
                        }
                    });
                }
                Command::Stop { session } => {
                    if let Some(session) = sessions.remove(&session) {
                        session.stop.cancel();
                    }
                }
            }
        }
    };
    let writing = async {
        while let Some(message) = queue.recv().await {
            sink.send(message).await?;
        }
        Ok(())
    };
    let ended: Result<()> = tokio::select! {
        () = stop.cancelled() => Ok(()),
        read = reading => read,
        written = writing => written,
    };
    if let Err(error) = ended {
        eprintln!("a connection ended: {error:#}");
    }
    all.cancel();
    // Nobody reads any more, and a session must not wait for that.
    queue.close();
    while running.join_next().await.is_some() {}
    let _ = timeout(Duration::from_secs(1), sink.close()).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host() -> Host {
        Host {
            token: "0123456789abcdef0123456789abcdef".into(),
            node: "node".into(),
            packages: Packages::new().unwrap(),
            last: Default::default(),
            live: Default::default(),
            leaving: Default::default(),
        }
    }
    fn proof(token: &str, number: u64) -> HeaderMap {
        let mut code = Hmac::<Sha256>::new_from_slice(token.as_bytes()).unwrap();
        code.update(number.to_string().as_bytes());
        let code = hex::encode(code.finalize().into_bytes());
        let value = format!("Bearer {number}.{code}").parse().unwrap();
        HeaderMap::from_iter([(AUTHORIZATION, value)])
    }

    #[test]
    fn a_proof_of_the_token_works_once() {
        let host = host();
        assert_eq!(host.admit(&HeaderMap::new()), Err(Refused::Token));
        let other = "x".repeat(32);
        assert_eq!(host.admit(&proof(&other, 5)), Err(Refused::Token));
        assert_eq!(host.admit(&proof(&host.token, 5)), Ok(5));
        assert_eq!(host.admit(&proof(&host.token, 5)), Err(Refused::Used));
        assert_eq!(host.admit(&proof(&host.token, 4)), Err(Refused::Used));
        assert_eq!(host.admit(&proof(&host.token, 6)), Ok(6));
    }

    #[test]
    fn both_sides_speak_the_same_version() {
        let client = include_str!("../companion-host.mjs");
        assert!(client.contains(&format!("\"{PROTOCOL}\"")));
    }
}
