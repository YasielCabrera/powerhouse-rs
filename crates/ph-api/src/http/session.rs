//! The two GraphQL protocols over WebSocket, without a socket and without a
//! timer. A host gives a [`Session`] what happens and does what it answers. So
//! a native server and a server that sleeps between two messages share one
//! implementation.
//!
//! | What happens | Call |
//! | --- | --- |
//! | The client sent a text or binary message | [`Session::receive`] |
//! | The check of an [`Output::Verify`] has a result | [`Session::verified`] |
//! | A running operation has an answer, or ended | [`Session::event`] |
//! | Time passed | [`Session::waited`] |
//!
//! A host that loses its memory starts with [`Session::keep_messages`], saves
//! what [`Session::take_message`] gives for each operation that opens, and
//! continues with [`Session::resume`].
use crate::text::parse;
use crate::weight::{operation, refusal};
use async_graphql::{Request, Response, http::ClientMessage};
use async_graphql_parser::types::OperationType;
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    time::Duration,
};

/// How long a client may take to sign in, with the check of its credentials.
pub const INIT_TIME: Duration = Duration::from_secs(10);

/// The largest message of a client that has not signed in. The first one has
/// only the credentials.
const FIRST: usize = 64 * 1024;

/// The answer to a ping.
pub(super) const PONG: &str = r#"{"type":"pong"}"#;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Protocol {
    /// `graphql-transport-ws`, of the package `graphql-ws`.
    Transport,
    /// `graphql-ws`, of the older package `subscriptions-transport-ws`.
    Legacy,
}
impl Protocol {
    /// The preferred one first.
    pub const ALL: [Self; 2] = [Self::Transport, Self::Legacy];
    /// Its name in the header `sec-websocket-protocol`.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Transport => "graphql-transport-ws",
            Self::Legacy => "graphql-ws",
        }
    }
    /// The one to use for a client that offers these, separated by commas, and
    /// its name as this client wrote it.
    pub fn select(offered: &str) -> Option<(Self, &str)> {
        Self::ALL.into_iter().find_map(|protocol| {
            let mut names = offered.split(',').map(str::trim);
            let name = names.find(|name| name.eq_ignore_ascii_case(protocol.name()))?;
            Some((protocol, name))
        })
    }
}

/// How a connection ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Close {
    pub code: u16,
    pub reason: Cow<'static, str>,
}
impl Close {
    /// The most bytes of a reason that fit into a close frame.
    const LONGEST: usize = 123;
    /// A longer reason is cut, because no socket would send it.
    pub fn new(code: u16, reason: impl Into<Cow<'static, str>>) -> Self {
        let mut reason = reason.into();
        if reason.len() > Self::LONGEST {
            let end = reason.floor_char_boundary(Self::LONGEST);
            reason.to_mut().truncate(end);
        }
        Self { code, reason }
    }
}

/// What the host does next, in this order.
#[derive(Debug)]
pub enum Output {
    /// Send this text message.
    Text(String),
    /// Check who the client is, by the payload of its first message, and pass
    /// the result to [`Session::verified`]. Hold its next messages back until
    /// then, as [`Session::is_checking`] tells.
    Verify(Value),
    /// Run this operation, and pass its answers to [`Session::event`].
    Open { key: u64, request: Box<Request> },
    /// Stop this operation. It gives no more answers.
    End { key: u64 },
    /// Close the connection, with this frame if there is one. Nothing follows.
    Close(Option<Close>),
}

/// One running operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Operation {
    /// The name that the client gave it.
    pub id: String,
    /// The message that started it, if it is a subscription and the session
    /// keeps messages. Only a subscription can run again after the server
    /// slept. A query would answer twice, and a mutation would change the
    /// documents twice.
    pub message: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Connected,
    Checking,
    Ready,
}

/// One connection of a client.
pub struct Session {
    protocol: Protocol,
    stage: Stage,
    /// The most operations at the same time.
    limit: usize,
    keeps_messages: bool,
    operations: BTreeMap<u64, Operation>,
    /// The keys by the names of the client.
    keys: HashMap<String, u64>,
    opened: u64,
}
impl Session {
    pub fn new(protocol: Protocol, limit: usize) -> Self {
        Self {
            protocol,
            stage: Stage::Connected,
            limit,
            keeps_messages: false,
            operations: BTreeMap::new(),
            keys: HashMap::new(),
            opened: 0,
        }
    }
    /// Keep the messages that start subscriptions, for a host that saves them.
    /// They can be large, so other hosts do without.
    pub fn keep_messages(mut self) -> Self {
        self.keeps_messages = true;
        self
    }
    /// Continue a connection whose client is still signed in, with the saved
    /// messages of its subscriptions and their keys, the oldest first. The keys
    /// stay the same. The client gets no event before the host checked its
    /// credentials, and no answer to these messages, because it has one.
    pub fn resume<T: AsRef<str>>(
        protocol: Protocol,
        limit: usize,
        messages: impl IntoIterator<Item = (u64, T)>,
    ) -> (Self, Vec<Output>) {
        let mut session = Self::new(protocol, limit).keep_messages();
        session.stage = Stage::Ready;
        let outputs = messages
            .into_iter()
            .flat_map(|(key, message)| {
                session.opened = key;
                session.receive(message.as_ref().as_bytes())
            })
            .collect();
        (session, outputs)
    }
    pub fn protocol(&self) -> Protocol {
        self.protocol
    }
    /// Whether the client signed in.
    pub fn is_ready(&self) -> bool {
        self.stage == Stage::Ready
    }
    /// Whether the check of the credentials still runs. The host holds the
    /// messages of the client back during this time.
    pub fn is_checking(&self) -> bool {
        self.stage == Stage::Checking
    }
    /// The running operations with their keys, the oldest first.
    pub fn operations(&self) -> impl Iterator<Item = (u64, &Operation)> {
        self.operations
            .iter()
            .map(|(key, operation)| (*key, operation))
    }

    /// The message to save for an operation that began. None if it cannot run
    /// again: then the host has to stay awake until its end. The session does
    /// not keep the message after this.
    pub fn take_message(&mut self, key: u64) -> Option<String> {
        self.operations.get_mut(&key)?.message.take()
    }

    /// The client sent this message.
    pub fn receive(&mut self, message: &[u8]) -> Vec<Output> {
        if !self.is_ready() && message.len() > FIRST {
            let reason = "a message before the sign-in can have 64 KiB";
            return vec![close(1009, reason)];
        }
        let parsed = match ClientMessage::from_bytes(message) {
            Ok(parsed) => parsed,
            Err(error) => return vec![close(1002, error.to_string())],
        };
        match parsed {
            ClientMessage::ConnectionInit { payload } if self.stage == Stage::Connected => {
                self.stage = Stage::Checking;
                vec![Output::Verify(payload.unwrap_or_default())]
            }
            ClientMessage::ConnectionInit { .. } => {
                const TWICE: &str = "Too many initialisation requests.";
                match self.protocol {
                    Protocol::Transport => vec![close(4429, TWICE)],
                    Protocol::Legacy => {
                        let payload = json!({ "message": TWICE });
                        let error = text(&Reply::ConnectionError { payload });
                        vec![error, Output::Close(None)]
                    }
                }
            }
            ClientMessage::Start { .. } if self.stage != Stage::Ready => {
                vec![close(1011, "The handshake is not completed.")]
            }
            ClientMessage::Start { id, payload } => self.start(id, payload, message),
            ClientMessage::Stop { id } => match self.end(&id) {
                Some(end) => vec![end, text(&Reply::Complete { id: &id })],
                None => vec![],
            },
            ClientMessage::ConnectionTerminate => vec![Output::Close(None)],
            ClientMessage::Ping { .. } => vec![Output::Text(PONG.into())],
            ClientMessage::Pong { .. } => vec![],
        }
    }
    fn start(&mut self, id: String, mut request: Request, message: &[u8]) -> Vec<Output> {
        // The operation with the same name counts until it has ended.
        let full = self.operations.len() >= self.limit;
        let mut outputs: Vec<_> = self.end(&id).into_iter().collect();
        if full {
            let refused = refusal(
                format!("This connection already runs {} operations.", self.limit),
                "TOO_MANY_SUBSCRIPTIONS",
                None,
            );
            let refused = Response::from_errors(vec![refused]);
            outputs.push(self.answer(&id, refused));
            outputs.push(text(&Reply::Complete { id: &id }));
            return outputs;
        }
        let keeps = self.keeps_messages && subscribes(&mut request);
        let message = keeps.then(|| String::from_utf8_lossy(message).into_owned());
        let key = self.opened;
        self.opened += 1;
        self.keys.insert(id.clone(), key);
        self.operations.insert(key, Operation { id, message });
        outputs.push(Output::Open {
            key,
            request: Box::new(request),
        });
        outputs
    }
    fn end(&mut self, id: &str) -> Option<Output> {
        let key = self.keys.remove(id)?;
        self.operations.remove(&key);
        Some(Output::End { key })
    }
    fn answer(&self, id: &str, payload: Response) -> Output {
        text(&match self.protocol {
            Protocol::Transport => Reply::Next { id, payload },
            Protocol::Legacy => Reply::Data { id, payload },
        })
    }

    /// The result of [`Output::Verify`].
    pub fn verified(&mut self, result: Result<(), Close>) -> Output {
        match result {
            Ok(()) => {
                self.stage = Stage::Ready;
                text(&Reply::ConnectionAck)
            }
            Err(reason) => Output::Close(Some(reason)),
        }
    }
    /// An operation has this answer, or ended. An operation that the client or
    /// the session ended before gives nothing.
    pub fn event(&mut self, key: u64, answer: Option<Response>) -> Option<Output> {
        if let Some(payload) = answer {
            let id = &self.operations.get(&key)?.id;
            return Some(self.answer(id, payload));
        }
        let Operation { id, .. } = self.operations.remove(&key)?;
        self.keys.remove(&id);
        Some(text(&Reply::Complete { id: &id }))
    }
    /// The host cannot run this operation. The client gets the reason, and the
    /// operation ends.
    pub fn refuse(&mut self, key: u64, message: String, code: &str) -> Vec<Output> {
        let refused = Response::from_errors(vec![refusal(message, code, None)]);
        let answer = self.event(key, Some(refused));
        answer.into_iter().chain(self.event(key, None)).collect()
    }
    /// The host has no memory for this message. If it starts an operation, only
    /// that one is refused, and the others go on.
    #[cfg(feature = "native")]
    pub(super) fn decline(&mut self, message: &[u8], full: super::room::Full) -> Vec<Output> {
        /// The rest is skipped without a value in the memory.
        #[derive(serde::Deserialize)]
        struct Start {
            id: String,
            #[serde(rename = "type")]
            kind: String,
        }
        let start = serde_json::from_slice::<Start>(message).ok();
        let start = start.filter(|start| ["start", "subscribe"].contains(&&*start.kind));
        let Some(Start { id, .. }) = start else {
            let code = if full == super::room::Full::Busy {
                1013
            } else {
                1009
            };
            return vec![close(code, full.to_string())];
        };
        let mut outputs = Vec::from_iter(self.end(&id));
        let refused = refusal(full.to_string(), full.code(), None);
        outputs.push(self.answer(&id, Response::from_errors(vec![refused])));
        outputs.push(text(&Reply::Complete { id: &id }));
        outputs
    }
    /// The connection is open for this long. A client that has not signed in
    /// after [`INIT_TIME`] has to go.
    pub fn waited(&self, open: Duration) -> Option<Output> {
        (!self.is_ready() && open >= INIT_TIME)
            .then(|| close(4408, "Connection initialisation timeout"))
    }
}

fn subscribes(request: &mut Request) -> bool {
    let name = request.operation_name.clone();
    parse(request)
        .and_then(|document| operation(document, name.as_deref()))
        .is_ok_and(|operation| operation.ty == OperationType::Subscription)
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Reply<'a> {
    ConnectionError { payload: Value },
    ConnectionAck,
    Data { id: &'a str, payload: Response },
    Next { id: &'a str, payload: Response },
    Complete { id: &'a str },
}
fn text(reply: &Reply) -> Output {
    // An answer that cannot be written as JSON is a fault of this server.
    match super::text_of(reply) {
        Ok(text) => Output::Text(text),
        Err(_) => close(1011, "Internal server error"),
    }
}
fn close(code: u16, reason: impl Into<Cow<'static, str>>) -> Output {
    Output::Close(Some(Close::new(code, reason)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use Protocol::{Legacy, Transport};

    /// One line for each output.
    fn shown(outputs: impl IntoIterator<Item = Output>) -> Vec<String> {
        let show = |output| match output {
            Output::Text(text) => text,
            Output::Verify(params) => format!("verify {params}"),
            Output::Open { key, request } => format!("open {key} {}", request.query),
            Output::End { key } => format!("end {key}"),
            Output::Close(Some(close)) => format!("close {} {}", close.code, close.reason),
            Output::Close(None) => "drop".into(),
        };
        outputs.into_iter().map(show).collect()
    }
    enum Step {
        Client(&'static str),
        Verified(Result<(), (u16, &'static str)>),
        Answer(u64, &'static str),
        Ended(u64),
        Waited(u64),
    }
    use Step::{Answer, Client, Ended, Verified, Waited};
    fn play(protocol: Protocol, steps: &[(Step, &[&str])]) -> Session {
        let mut session = Session::new(protocol, 2);
        for (number, (step, expected)) in steps.iter().enumerate() {
            let outputs = match step {
                Client(text) => session.receive(text.as_bytes()),
                Verified(result) => {
                    vec![session.verified(result.map_err(|(code, why)| Close::new(code, why)))]
                }
                Answer(key, data) => {
                    let data = async_graphql::Value::from(*data);
                    Vec::from_iter(session.event(*key, Some(Response::new(data))))
                }
                Ended(key) => Vec::from_iter(session.event(*key, None)),
                Waited(seconds) => Vec::from_iter(session.waited(Duration::from_secs(*seconds))),
            };
            assert_eq!(shown(outputs), *expected, "{protocol:?}, step {number}");
        }
        session
    }

    const INIT: &str = r#"{"type":"connection_init","payload":{"a":1}}"#;
    const ACK: &str = r#"{"type":"connection_ack"}"#;
    const WATCH: &str = r#"{"id":"a","type":"subscribe","payload":{"query":"subscription{x}"}}"#;
    const EDIT: &str = r#"{"id":"b","type":"start","payload":{"query":"mutation{y}"}}"#;
    const THIRD: &str = r#"{"id":"c","type":"start","payload":{"query":"{z}"}}"#;
    const FULL: &str = r#""payload":{"data":null,"errors":[{"message":"This connection already runs 2 operations.","extensions":{"code":"TOO_MANY_SUBSCRIPTIONS"}}]}}"#;

    #[test]
    fn both_protocols_answer_as_before() {
        for (protocol, data) in [(Transport, "next"), (Legacy, "data")] {
            let answer = |id: &str, text: &str| {
                format!(r#"{{"type":"{data}","id":"{id}","payload":{{"data":"{text}"}}}}"#)
            };
            let (first, second) = (answer("a", "1"), answer("a", "2"));
            let refused = format!(r#"{{"type":"{data}","id":"c",{FULL}"#);
            let again = format!(r#"{{"type":"{data}","id":"a",{FULL}"#);
            let session = play(
                protocol,
                &[
                    (Waited(9), &[]),
                    (
                        Client(r#"{"type":"ping","payload":{"n":1}}"#),
                        &[r#"{"type":"pong"}"#],
                    ),
                    (Client(INIT), &[r#"verify {"a":1}"#]),
                    (Verified(Ok(())), &[ACK]),
                    (Waited(100), &[]),
                    (Client(WATCH), &["open 0 subscription{x}"]),
                    (Answer(0, "1"), &[&first]),
                    // The same name replaces the operation without a word.
                    (Client(WATCH), &["end 0", "open 1 subscription{x}"]),
                    (Answer(0, "late"), &[]),
                    (Ended(0), &[]),
                    (Answer(1, "2"), &[&second]),
                    (Client(EDIT), &["open 2 mutation{y}"]),
                    (
                        Client(THIRD),
                        &[&refused, r#"{"type":"complete","id":"c"}"#],
                    ),
                    (
                        Client(WATCH),
                        &["end 1", &again, r#"{"type":"complete","id":"a"}"#],
                    ),
                    (Client(THIRD), &["open 3 {z}"]),
                    (Ended(3), &[r#"{"type":"complete","id":"c"}"#]),
                    (
                        Client(r#"{"id":"b","type":"complete"}"#),
                        &["end 2", r#"{"type":"complete","id":"b"}"#],
                    ),
                    (Client(r#"{"id":"b","type":"stop"}"#), &[]),
                    (Client(r#"{"type":"pong"}"#), &[]),
                    (Client(r#"{"type":"connection_terminate"}"#), &["drop"]),
                ],
            );
            assert_eq!(session.operations().count(), 0);
        }
    }

    #[test]
    fn a_connection_ends_with_the_present_codes() {
        let twice = r#"{"type":"connection_error","payload":{"message":"Too many initialisation requests."}}"#;
        let twice: [&[&str]; 2] = [
            &["close 4429 Too many initialisation requests."],
            &[twice, "drop"],
        ];
        for (protocol, twice) in [Transport, Legacy].into_iter().zip(twice) {
            let late: &[&str] = &["close 4408 Connection initialisation timeout"];
            play(protocol, &[(Waited(10), late)]);
            play(
                protocol,
                &[(Client(INIT), &[r#"verify {"a":1}"#]), (Waited(10), late)],
            );
            let refused = Verified(Err((4403, "bearer-rejected")));
            play(
                protocol,
                &[
                    (Client(r#"{"type":"connection_init"}"#), &["verify null"]),
                    (refused, &["close 4403 bearer-rejected"]),
                ],
            );
            play(
                protocol,
                &[(
                    Client(WATCH),
                    &["close 1011 The handshake is not completed."],
                )],
            );
            play(
                protocol,
                &[(
                    Client("{"),
                    &["close 1002 EOF while parsing an object at line 1 column 1"],
                )],
            );
            play(
                protocol,
                &[
                    (Client(INIT), &[r#"verify {"a":1}"#]),
                    (Verified(Ok(())), &[ACK]),
                    (Client(INIT), twice),
                ],
            );
        }
    }

    #[test]
    fn only_subscriptions_go_on_after_a_sleep() {
        let named = r#"{"id":"n","type":"subscribe","payload":{"query":"mutation m{y} subscription s{x}","operationName":"s"}}"#;
        let mut session = Session::new(Transport, 8).keep_messages();
        session.receive(INIT.as_bytes());
        session.verified(Ok(()));
        for message in [
            WATCH,
            EDIT,
            THIRD,
            named,
            &named
                .replace(r#""s"}"#, r#""m"}"#)
                .replace(r#""n""#, r#""m""#),
        ] {
            session.receive(message.as_bytes());
        }
        let ids = session
            .operations()
            .map(|(_, operation)| operation.id.clone());
        assert_eq!(ids.collect::<Vec<_>>(), ["a", "b", "c", "n", "m"]);
        let saved: Vec<_> = (0..5)
            .filter_map(|key| Some((key, session.take_message(key)?)))
            .collect();
        assert_eq!(saved, [(0, WATCH.into()), (3, named.to_string())]);
        assert_eq!(session.take_message(0), None);

        let (mut session, outputs) = Session::resume(Transport, 8, saved);
        assert_eq!(
            shown(outputs),
            [
                "open 0 subscription{x}",
                "open 3 mutation m{y} subscription s{x}"
            ]
        );
        assert_eq!(shown(session.receive(THIRD.as_bytes())), ["open 4 {z}"]);
        assert!(session.waited(INIT_TIME).is_none());
        let event = session.event(0, Some(Response::new(async_graphql::Value::Null)));
        assert_eq!(
            shown(event),
            [r#"{"type":"next","id":"a","payload":{"data":null}}"#]
        );
        let again = shown(session.receive(INIT.as_bytes()));
        assert_eq!(again, ["close 4429 Too many initialisation requests."]);
    }

    #[test]
    fn the_reason_of_a_close_fits_into_its_frame() {
        let reason = |text: String| Close::new(1002, text).reason.into_owned();
        assert_eq!(reason("a".repeat(123)), "a".repeat(123));
        assert_eq!(reason("a".repeat(124)), "a".repeat(123));
        // The last sign has two bytes and starts at the last place.
        assert_eq!(reason("a".repeat(122) + "éé"), "a".repeat(122));

        // The error of the parser repeats what the client sent.
        let unknown = format!(r#"{{"type":"{}"}}"#, "é".repeat(200));
        let outputs = Session::new(Transport, 8).receive(unknown.as_bytes());
        let [Output::Close(Some(close))] = &outputs[..] else {
            panic!("{outputs:?}");
        };
        assert_eq!(close.code, 1002);
        assert!((120..=123).contains(&close.reason.len()), "{close:?}");
    }
}
