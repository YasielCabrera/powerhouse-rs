//! A stand-in for a transaction pooler, such as PgBouncer. After each
//! transaction it takes everything of the session away: prepared statements,
//! settings, listeners and advisory locks. So a client that needs one of them
//! in its next transaction fails here.
use super::support::{Cluster, PORT};
use std::{
    io::{Error, Result},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufStream},
    net::{TcpListener, TcpStream},
    sync::watch,
};

pub struct Pooler {
    url: String,
    /// While this is false, nothing passes.
    open: Arc<watch::Sender<bool>>,
    checks: Arc<AtomicUsize>,
    requests: Arc<AtomicUsize>,
}
trait Link: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Link for T {}
type Server = BufStream<Box<dyn Link>>;

impl Pooler {
    pub async fn start(cluster: &Cluster) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let password = match cfg!(windows) {
            true => format!(":{}", cluster.password()),
            false => String::new(),
        };
        let open = Arc::new(watch::Sender::new(true));
        let (gate, port_there) = (open.clone(), cluster.port());
        let checks = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = (checks.clone(), requests.clone());
        let folder = cluster.directory.path().to_owned();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let _ = client.set_nodelay(true);
                let (gate, folder, port) = (gate.subscribe(), folder.clone(), port_there.clone());
                let (checks, requests) = counted.clone();
                tokio::spawn(async move {
                    let server: Box<dyn Link> = if cfg!(windows) {
                        let server = TcpStream::connect(format!("127.0.0.1:{port}")).await?;
                        server.set_nodelay(true)?;
                        Box::new(server)
                    } else {
                        socket(&folder).await?
                    };
                    pass(
                        BufStream::new(client),
                        BufStream::new(server),
                        gate,
                        &checks,
                        &requests,
                    )
                    .await
                });
            }
        });
        Self {
            url: format!(
                "postgres://ph_store_test{password}@127.0.0.1:{port}/postgres?sslmode=disable&statement-cache-capacity=0"
            ),
            open,
            checks,
            requests,
        }
    }
    /// How often a client only asked whether its connection works.
    #[allow(dead_code, reason = "each test file uses its own part")]
    pub fn checks(&self) -> usize {
        self.checks.load(SeqCst)
    }
    /// The statements that clients ran, and those that begin and end their
    /// transactions. A client waits for the answer of each. This one knows no
    /// statement from before, so it also waits for the form of each.
    #[allow(dead_code, reason = "each test file uses its own part")]
    pub fn requests(&self) -> usize {
        self.requests.load(SeqCst)
    }
    pub fn url(&self) -> &str {
        &self.url
    }
    /// The database gets nothing more, and the clients hear nothing.
    pub fn block(&self) {
        self.open.send_replace(false);
    }
    pub fn unblock(&self) {
        self.open.send_replace(true);
    }
}

#[cfg(unix)]
async fn socket(folder: &std::path::Path) -> Result<Box<dyn Link>> {
    let path = folder.join(format!(".s.PGSQL.{PORT}"));
    Ok(Box::new(tokio::net::UnixStream::connect(path).await?))
}
#[cfg(not(unix))]
async fn socket(_: &std::path::Path) -> Result<Box<dyn Link>> {
    unreachable!("no server on port {PORT} has a socket here")
}

async fn message(from: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
    let kind = from.read_u8().await?;
    body(from, vec![kind]).await
}
async fn body(from: &mut (impl AsyncRead + Unpin), mut start: Vec<u8>) -> Result<Vec<u8>> {
    let length = from.read_u32().await?;
    start.extend(length.to_be_bytes());
    let head = start.len();
    let size = (length as usize)
        .checked_sub(4)
        .ok_or(Error::other("size"))?;
    start.resize(head + size, 0);
    from.read_exact(&mut start[head..]).await?;
    Ok(start)
}
/// Pass the answers on until the server is ready, and give the last message.
async fn answers(server: &mut Server, client: &mut BufStream<TcpStream>) -> Result<Vec<u8>> {
    loop {
        let answer = message(server).await?;
        if answer[0] == b'Z' {
            return Ok(answer);
        }
        client.write_all(&answer).await?;
        // The server asks for a proof of the password.
        if answer[0] == b'R' && !matches!(answer[5..9], [0, 0, 0, 0 | 12]) {
            client.flush().await?;
            let proof = message(client).await?;
            server.write_all(&proof).await?;
            server.flush().await?;
        }
    }
}
async fn pass(
    mut client: BufStream<TcpStream>,
    mut server: Server,
    mut open: watch::Receiver<bool>,
    checks: &AtomicUsize,
    requests: &AtomicUsize,
) -> Result<()> {
    let start = body(&mut client, vec![]).await?;
    server.write_all(&start).await?;
    server.flush().await?;
    loop {
        let mut ready = answers(&mut server, &mut client).await?;
        if ready[5] == b'I' {
            server.write_all(b"Q\0\0\0\x10DISCARD ALL\0").await?;
            server.flush().await?;
            ready = loop {
                let answer = message(&mut server).await?;
                assert_ne!(answer[0], b'E', "{}", String::from_utf8_lossy(&answer));
                if answer[0] == b'Z' {
                    break answer;
                }
            };
        }
        let _ = open.wait_for(|open| *open).await;
        client.write_all(&ready).await?;
        client.flush().await?;
        let mut first = true;
        loop {
            let asked = message(&mut client).await?;
            if std::mem::take(&mut first) && asked[0] == b'S' {
                checks.fetch_add(1, SeqCst);
            }
            if matches!(asked[0], b'Q' | b'B') {
                requests.fetch_add(1, SeqCst);
            }
            let _ = open.wait_for(|open| *open).await;
            server.write_all(&asked).await?;
            if matches!(asked[0], b'Q' | b'S') {
                server.flush().await?;
                break;
            }
        }
    }
}
