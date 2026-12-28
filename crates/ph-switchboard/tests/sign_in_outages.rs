//! What a client hears about its token while the sign-in service is away.
use anyhow::{Context, Result};
use futures::{SinkExt, StreamExt, future::try_join_all};
use ph_identity::{AuthorizationPolicy, Wallet};
use ph_runtime::{AppKey, Renown, RenownSource, now};
use ph_switchboard::{Config, Switchboard};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{self, Message, client::IntoClientRequest},
};

/// How the sign-in service treats a request.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Mood {
    /// It takes the request and says nothing.
    Silent,
    /// It ends the connection.
    HangsUp,
    /// A proxy in front of it has an error page.
    Broken,
    Missing,
    Knows,
}
struct Service {
    mood: Mutex<Mood>,
    credentials: Vec<Value>,
    asked: std::sync::atomic::AtomicUsize,
}
impl Service {
    async fn serve(self: Arc<Self>, listener: TcpListener) {
        while let Ok((stream, _)) = listener.accept().await {
            let service = self.clone();
            tokio::spawn(async move { service.answer(stream).await });
        }
    }
    async fn answer(&self, mut stream: TcpStream) -> Result<()> {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await?);
        }
        self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let request = String::from_utf8(request)?.replace("%3A", ":");
        let mood = *self.mood.lock().unwrap();
        let known = self.credentials.iter().find(|credential| {
            let app = credential["credentialSubject"]["id"].as_str();
            app.is_some_and(|app| request.contains(app))
        });
        let (status, body) = match mood {
            Mood::Silent => return std::future::pending().await,
            Mood::HangsUp => return Ok(()),
            Mood::Broken => (404, "<h1>Not here</h1>".into()),
            Mood::Missing => (404, json!({"error":"no credential"}).to_string()),
            Mood::Knows => (200, json!({ "credential": known }).to_string()),
        };
        let size = body.len();
        let answer = format!(
            "HTTP/1.1 {status} X\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n{body}"
        );
        Ok(stream.write_all(answer.as_bytes()).await?)
    }
}

/// The ways to a server. Each one gets an app of its own, because the server
/// asks only once at a time about the same app.
#[derive(Clone, Copy, Debug)]
enum Way {
    Graphql,
    Mcp,
    Events,
    Attachment,
    /// The page of the administrator, which forgets a token after a 403.
    Operations,
    Upgrade,
    Init,
}
const WAYS: [Way; 7] = [
    Way::Graphql,
    Way::Mcp,
    Way::Events,
    Way::Attachment,
    Way::Operations,
    Way::Upgrade,
    Way::Init,
];

/// The status of the answer, or the code that closed the socket. Then the code
/// in the body or the reason of the end, and whether the client should wait.
type Heard = (u16, String, bool);

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
async fn connect(url: &str, token: Option<&str>) -> Result<Result<Socket, tungstenite::Error>> {
    let url = url.replacen("http", "ws", 1) + "/graphql/subscriptions";
    let mut request = url.into_client_request()?;
    let headers = request.headers_mut();
    headers.insert("sec-websocket-protocol", "graphql-transport-ws".parse()?);
    if let Some(token) = token {
        headers.insert("authorization", token.parse()?);
    }
    Ok(connect_async(request).await.map(|(socket, _)| socket))
}
async fn heard(socket: &mut Socket) -> Result<Heard> {
    Ok(match socket.next().await.context("no frame")?? {
        Message::Close(Some(end)) => (end.code.into(), end.reason.to_string(), true),
        _ => (200, String::new(), false),
    })
}
fn code(body: &str) -> String {
    let codes = ["TRUST_UNAVAILABLE", "UNAUTHENTICATED", "Unauthenticated"];
    let code = codes.into_iter().find(|code| body.contains(code));
    code.unwrap_or_default().to_uppercase()
}
async fn ask(url: &str, way: Way, token: &str) -> Result<Heard> {
    let client = reqwest::Client::new();
    let query = json!({"query":"{__typename}"});
    let request = match way {
        Way::Graphql => client.post(format!("{url}/graphql")).json(&query),
        Way::Mcp => client
            .post(format!("{url}/mcp"))
            .header("accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0","id":7,"method":"tools/list"})),
        Way::Events => client
            .post(format!("{url}/graphql/stream"))
            .header("accept", "text/event-stream")
            .json(&query),
        Way::Attachment => {
            let hash = "0".repeat(64);
            client.get(format!("{url}/attachments/{hash}?documentId=none"))
        }
        Way::Operations => client.get(format!("{url}/operations")),
        Way::Upgrade => {
            return Ok(match connect(url, Some(token)).await? {
                Ok(_) => (200, String::new(), false),
                Err(tungstenite::Error::Http(answer)) => {
                    let body = String::from_utf8_lossy(answer.body().as_deref().unwrap_or(b""));
                    let wait = answer.headers().contains_key("retry-after");
                    (answer.status().as_u16(), code(&body), wait)
                }
                Err(error) => return Err(error.into()),
            });
        }
        Way::Init => {
            let mut socket = connect(url, None).await??;
            let init = json!({"type":"connection_init","payload":{"authorization":token}});
            socket.send(Message::text(init.to_string())).await?;
            return heard(&mut socket).await;
        }
    };
    let answer = request.header("authorization", token).send().await?;
    let status = answer.status().as_u16();
    let wait = answer.headers().contains_key("retry-after");
    Ok((status, code(&answer.text().await?), wait))
}

#[tokio::test]
async fn a_token_that_nobody_can_check_is_not_called_invalid() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let wallet = Wallet::create(folder.path().join("wallet.json"), "password")?;
    let address = wallet.address();
    let (mut tokens, mut credentials) = (vec![], vec![]);
    for _ in WAYS {
        let key = AppKey::generate();
        tokens.push(key.bearer(&address, "eip155", 1, now(), 3600, None)?);
        credentials.push(wallet.delegate(key.did(), "test", 1, 7)?);
    }
    let service = Arc::new(Service {
        mood: Mutex::new(Mood::Silent),
        credentials,
        asked: Default::default(),
    });

    // Nobody listens there yet, and nobody else can.
    let place = TcpSocket::new_v4()?;
    place.bind("127.0.0.1:0".parse()?)?;
    let mut config = Config::default();
    config.node.memory = true;
    config.server.port = 0;
    config.authorization.policy = AuthorizationPolicy::AdminOnly;
    config.authorization.admins = vec![address.clone()];
    let mut renown = Renown::new(
        RenownSource::Rest,
        format!("http://{}", place.local_addr()?),
    );
    renown.cache_ttl_ms = 0;
    config.node.renown = Some(renown);
    let server = Switchboard::start(config).await?;
    let url = server.url();
    let all = async || {
        let asked = WAYS.iter().zip(&tokens);
        let asked = asked.map(async |(way, token)| Ok((*way, ask(&url, *way, token).await?)));
        try_join_all(asked).await as Result<Vec<_>>
    };
    let unknown = |found: Vec<(Way, Heard)>, how: &str| {
        for (way, heard) in found {
            let expected = match way {
                Way::Init => (1013, "trust-unavailable".into(), true),
                _ => (503, "TRUST_UNAVAILABLE".to_owned(), true),
            };
            assert_eq!(heard, expected, "{way:?} {how}");
        }
    };
    unknown(all().await?, "without a listener");

    tokio::spawn(service.clone().serve(place.listen(64)?));
    let count = || service.asked.swap(0, std::sync::atomic::Ordering::SeqCst);
    for (mood, tries) in [(Mood::Silent, 1), (Mood::HangsUp, 2), (Mood::Broken, 1)] {
        *service.mood.lock().unwrap() = mood;
        unknown(all().await?, &format!("{mood:?}"));
        // The second try is only for a connection that failed.
        assert_eq!(count(), WAYS.len() * tries, "{mood:?}");
    }

    // Requests that wait for the same question share its result.
    *service.mood.lock().unwrap() = Mood::Silent;
    let same = (0..4).map(|_| ask(&url, Way::Graphql, &tokens[0]));
    for heard in try_join_all(same).await? {
        assert_eq!(heard, (503, "TRUST_UNAVAILABLE".to_owned(), true));
    }
    assert_eq!(count(), 1);

    *service.mood.lock().unwrap() = Mood::Missing;
    for (way, heard) in all().await? {
        let expected = match way {
            Way::Init => (4403, "bearer-rejected".into(), true),
            Way::Operations => (403, String::new(), false),
            _ => (401, "UNAUTHENTICATED".to_owned(), false),
        };
        assert_eq!(heard, expected, "{way:?}");
    }

    // The same tokens work when the service is back.
    *service.mood.lock().unwrap() = Mood::Knows;
    for (way, (status, code, wait)) in all().await? {
        let expected = match way {
            Way::Attachment => 404,
            _ => 200,
        };
        assert_eq!(
            (status, code.as_str(), wait),
            (expected, "", false),
            "{way:?}"
        );
    }

    // An open socket ends with the same code.
    let mut socket = connect(&url, Some(&tokens[0])).await??;
    let init = json!({"type":"connection_init"}).to_string();
    socket.send(Message::text(init)).await?;
    assert_eq!(heard(&mut socket).await?.0, 200);
    *service.mood.lock().unwrap() = Mood::Broken;
    let end = heard(&mut socket).await?;
    assert_eq!(end, (1013, "trust-unavailable".into(), true));
    server.stop().await
}
