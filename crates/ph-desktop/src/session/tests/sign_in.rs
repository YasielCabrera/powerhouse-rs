//! Sign in with Renown. A server of this file takes the place of the service,
//! and a channel the place of the browser.
use super::*;
use account::{Change, Portal};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    sync::Mutex,
};

#[derive(Default)]
struct Service {
    /// The credential that a person approved on the page of each session.
    approved: BTreeMap<String, Value>,
    /// The name of the person at each address.
    names: BTreeMap<String, String>,
}
#[derive(Clone)]
struct Renown {
    address: String,
    service: Arc<Mutex<Service>>,
}
impl Renown {
    fn start() -> Result<Self> {
        let server = TcpListener::bind("127.0.0.1:0")?;
        let address = format!("http://{}", server.local_addr()?);
        let service = Arc::new(Mutex::new(Service::default()));
        let state = service.clone();
        std::thread::spawn(move || {
            for request in server.incoming() {
                let Ok(mut request) = request else { return };
                let answer =
                    read(&mut request).and_then(|text| state.lock().unwrap().answer(&text));
                let status = if answer.is_some() { 200 } else { 404 };
                let body = answer.unwrap_or(json!({"error": "none"})).to_string();
                let length = body.len();
                let _ = write!(
                    request,
                    "HTTP/1.1 {status} Status\r\nconnection: close\r\ncontent-length: {length}\r\n\r\n{body}"
                );
            }
        });
        Ok(Self { address, service })
    }
    /// The person approves the app on this page.
    fn approve(&self, page: &str, proof: &Value) {
        let (_, session) = page.split_once("session=").unwrap();
        let session = session.split('&').next().unwrap().to_owned();
        let mut service = self.service.lock().unwrap();
        service.approved.insert(session, proof.clone());
    }
    fn name(&self, proof: &Value, name: &str) {
        let mut service = self.service.lock().unwrap();
        service.names.insert(owner(proof), name.into());
    }
}
impl Service {
    fn answer(&self, request: &str) -> Option<Value> {
        let path = request.split(' ').nth(1)?;
        if let Some(session) = path.strip_prefix("/api/console/session/") {
            return Some(match self.approved.get(session) {
                Some(proof) => {
                    json!({"status": "ready", "did": format!("did:pkh:eip155:1:{}", owner(proof))})
                }
                None => json!({"status": "pending"}),
            });
        }
        let request = request.to_lowercase();
        if path.starts_with("/api/auth/credential?") {
            let mut known = self.approved.values();
            let proof = known.find(|proof| request.contains(&owner(proof).to_lowercase()))?;
            return Some(json!({"credential": proof}));
        }
        let mut names = self.names.iter();
        let (_, name) = names.find(|(address, _)| request.contains(&address.to_lowercase()))?;
        Some(json!({"profile": {"username": name, "userImage": null}}))
    }
}
/// The head of a request and its body.
fn read(request: &mut std::net::TcpStream) -> Option<String> {
    let mut text = String::new();
    loop {
        let mut bytes = [0; 4096];
        let size = request.read(&mut bytes).ok().filter(|size| *size > 0)?;
        text.push_str(&String::from_utf8_lossy(&bytes[..size]));
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let head = head.to_lowercase();
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "));
        if body.len() >= length.map_or(0, |length| length.parse().unwrap()) {
            return Some(text);
        }
    }
}
fn owner(proof: &Value) -> String {
    proof["issuer"]["ethereumAddress"].as_str().unwrap().into()
}

struct Person {
    dir: tempfile::TempDir,
    config: Config,
    renown: Renown,
    /// The pages that the app opened.
    pages: std::sync::mpsc::Receiver<String>,
    portal: Portal,
}
impl Person {
    fn new() -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let renown = Renown::start()?;
        let (sender, pages) = std::sync::mpsc::channel();
        let portal = Portal {
            address: renown.address.clone(),
            open: Arc::new(move |page, _| Ok(sender.send(page.into())?)),
            limit: SOON,
        };
        Ok(Self {
            config: Config::at(dir.path().join("profile")),
            dir,
            renown,
            pages,
            portal,
        })
    }
    fn proof(&self, name: &str) -> Result<Value> {
        let file = self.dir.path().join(name);
        credential(&self.config, &file)?;
        Ok(serde_json::from_slice(&std::fs::read(file)?)?)
    }
    /// The app on the computer of this person.
    fn app(&self) -> Result<Window> {
        let mut config = self.config.clone();
        crate::accounts::follow(&mut config)?;
        let portal = self.portal.clone();
        Window::open(config, async move |ws| {
            ws.accounts = true;
            ws.portal = portal;
            Ok(())
        })
    }
    fn page(&self) -> Result<String> {
        Ok(self.pages.recv_timeout(SOON)?)
    }
}
const SIGN_IN: Command = Command::Account(Change::Browser);
fn signed(data: &Snapshot) -> bool {
    data.account.expires_at.is_some()
}
fn named(name: &str) -> impl Fn(&Snapshot) -> bool {
    move |data| data.account.name.as_deref() == Some(name)
}

#[test]
fn a_person_signs_in_on_the_page_of_renown() -> Result<()> {
    let person = Person::new()?;
    let ada = person.proof("ada")?;
    person.renown.name(&ada, "Ada");
    let window = person.app()?;
    window.send(sprint("Of the guest"));
    window.snapshot("a document", |data| titles(data) == ["Of the guest"])?;
    window.send(SIGN_IN);
    let page = person.page()?;
    let start = format!("{}/console?session=", person.renown.address);
    assert!(page.starts_with(&start), "{page}");
    // The app stays usable, and says what it waits for.
    let jobs = window.jobs("the wait", 1)?;
    assert_eq!(jobs[0].name, "Waiting for the sign-in in your browser");
    window.send(sprint("Another one"));
    window.snapshot("an edit", |data| titles(data).len() == 2)?;
    person.renown.approve(&page, &ada);
    let data = window.snapshot("the account", signed)?;
    assert_eq!(data.account.address, owner(&ada));
    assert_eq!(data.account.name.as_deref(), Some("Ada"));
    assert!(titles(&data).is_empty(), "{:?}", titles(&data));
    window.close()?;

    // They stay signed in, and the name follows their profile.
    person.renown.name(&ada, "Ada L.");
    let window = person.app()?;
    assert!(named("Ada")(&window.session.initial));
    window.snapshot("the new name", named("Ada L."))?;
    window.send(Command::Account(Change::Logout));
    let data = window.snapshot("the guest", |data| !signed(data))?;
    assert_eq!(data.account.name, None);
    assert_eq!(titles(&data).len(), 2);
    window.close().map(drop)
}

#[test]
fn only_the_newest_sign_in_counts() -> Result<()> {
    let person = Person::new()?;
    let [ada, eve] = [person.proof("ada")?, person.proof("eve")?];
    let window = person.app()?;
    window.send(SIGN_IN);
    let first = person.page()?;
    let job = window.jobs("the wait", 1)?[0].id;
    window.send(Command::Cancel(job));
    window.jobs("the end of the wait", 0)?;
    // The second one replaces the first, and the third the second.
    window.send(SIGN_IN);
    let second = person.page()?;
    window.send(SIGN_IN);
    let third = person.page()?;
    assert!(first != second && second != third);
    let last = window.until("one wait", |update| match update {
        Update::Jobs(jobs) => (jobs.len() == 1 && jobs[0].id > job + 1).then_some(jobs[0].id),
        _ => None,
    })?;
    // An answer for an earlier attempt signs in nobody.
    person.renown.approve(&first, &eve);
    person.renown.approve(&second, &eve);
    let updates = &window.session.updates;
    let end = Instant::now() + Duration::from_millis(1500);
    while let Ok(update) = updates.recv_timeout(end.saturating_duration_since(Instant::now())) {
        match update {
            Update::Snapshot(data) => assert!(!signed(&data)),
            Update::Jobs(jobs) => assert_eq!(jobs[0].id, last),
            Update::Error(error) => bail!(error),
            _ => (),
        }
    }
    person.renown.approve(&third, &ada);
    let data = window.snapshot("the account", signed)?;
    assert_eq!(data.account.address, owner(&ada));
    window.close().map(drop)
}

#[test]
fn a_sign_in_without_an_answer_ends_and_can_start_again() -> Result<()> {
    let mut person = Person::new()?;
    let ada = person.proof("ada")?;
    let open = person.portal.open.clone();
    let count = Mutex::new(0);
    // The first browser does not start, the second one stops at once, and
    // nobody uses the third one.
    person.portal.open = Arc::new(move |page, failed| {
        let mut count = count.lock().unwrap();
        *count += 1;
        match *count {
            1 => bail!("there is no browser"),
            2 => failed(),
            _ => open(page, failed)?,
        }
        Ok(())
    });
    person.portal.limit = Duration::from_secs(4);
    let window = person.app()?;
    window.send(sprint("Of the guest"));
    for expected in [
        "there is no browser",
        "the system browser did not open the page of Renown",
        "nobody finished the sign-in page within 4 seconds",
    ] {
        window.send(SIGN_IN);
        let error = window.error()?;
        assert!(error.starts_with("You are not signed in"), "{error}");
        assert!(error.contains(expected), "{error}");
    }
    person.page()?;
    window.send(SIGN_IN);
    person.renown.approve(&person.page()?, &ada);
    window.snapshot("the account", signed)?;
    window.close().map(drop)
}

#[test]
fn a_sign_out_ends_a_sync_and_a_sign_in() -> Result<()> {
    let person = Person::new()?;
    let ada = person.proof("ada")?;
    let window = person.app()?;
    window.send(SIGN_IN);
    person.renown.approve(&person.page()?, &ada);
    window.snapshot("the account", signed)?;
    // Two exchanges with a server that never answers, and a new sign-in.
    let (_server, url) = silent()?;
    window.send(Command::Connect(link(&url)));
    window.jobs("the connection", 1)?;
    window.send(SIGN_IN);
    let late = person.page()?;
    window.jobs("the second wait", 2)?;
    let start = Instant::now();
    window.send(Command::Account(Change::Logout));
    let mut running = 2;
    window.until("the guest without a job", |update| {
        match update {
            Update::Jobs(jobs) => running = jobs.len(),
            Update::Snapshot(data) => return (!signed(&data) && running == 0).then_some(()),
            _ => (),
        }
        None
    })?;
    assert!(start.elapsed() < Duration::from_secs(5));
    person.renown.approve(&late, &ada);
    std::thread::sleep(Duration::from_millis(700));
    window.send(sprint("Of the guest"));
    let data = window.snapshot("an edit", |data| !titles(data).is_empty())?;
    assert!(!signed(&data));
    window.close().map(drop)
}
