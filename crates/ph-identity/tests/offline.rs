//! What a host accepts while its Renown service does not answer.
#![cfg(all(
    feature = "renown-http",
    feature = "wallet",
    not(target_arch = "wasm32")
))]
use ph_identity::{
    AppKey, Authority, IdentityError, Records, RenownClient, Result, TokenRules, Wallet,
};
use ph_store::{Commit, Keys, MemoryStore, Store};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    path::PathBuf,
    sync::{Arc, Mutex, atomic::Ordering},
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[path = "../../ph-runtime/tests/common/outage.rs"]
mod outage;
use outage::Outage;

const DAY: i64 = 24 * 60 * 60;

/// A Renown service whose next answers a test decides. `None` hangs up.
struct Service {
    url: String,
    reply: Arc<Mutex<Option<(u16, String)>>>,
}
impl Service {
    fn start() -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let reply = Arc::new(Mutex::new(None::<(u16, String)>));
        let current = reply.clone();
        thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(mut socket) = socket else { return };
                let mut incoming = BufReader::new(socket.try_clone().unwrap());
                let (mut line, mut size) = (String::new(), 0);
                while incoming.read_line(&mut line).is_ok_and(|n| n > 2) {
                    if let Some(value) = line.to_lowercase().strip_prefix("content-length:") {
                        size = value.trim().parse().unwrap();
                    }
                    line.clear();
                }
                let _ = incoming.read_exact(&mut vec![0; size]);
                if let Some((status, body)) = &*current.lock().unwrap() {
                    let _ = write!(
                        socket,
                        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                }
            }
        });
        Self { url, reply }
    }
    fn answer(&self, status: u16, body: Value) {
        self.page(status, &body.to_string());
    }
    fn page(&self, status: u16, body: &str) {
        *self.reply.lock().unwrap() = Some((status, body.into()));
    }
    fn go_away(&self) {
        *self.reply.lock().unwrap() = None;
    }
}

/// Where a host keeps the credentials.
#[derive(Clone, Copy, Debug)]
enum Form {
    File,
    Store,
}
const FORMS: [Form; 2] = [Form::File, Form::Store];
fn block<T>(work: impl Future<Output = T>) -> T {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    runtime.enable_all().build().unwrap().block_on(work)
}

struct Login {
    records: Records,
    folder: tempfile::TempDir,
    service: Service,
    key: AppKey,
    wallet: Wallet,
    credential: Value,
    now: i64,
}
impl Login {
    /// An account whose credential lasts 7 days.
    fn new(form: Form) -> Self {
        let folder = tempfile::tempdir().unwrap();
        let records = match form {
            Form::File => Records::Folder(folder.path().into()),
            Form::Store => Records::Store(Arc::new(MemoryStore::default())),
        };
        let wallet = Wallet::create(folder.path().join("wallet.json"), "password").unwrap();
        let key = AppKey::generate();
        let credential = wallet.delegate(key.did(), "test", 1, 7).unwrap();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        Self {
            records,
            folder,
            service: Service::start(),
            key,
            wallet,
            credential,
            now: now.as_secs() as i64,
        }
    }
    fn file(&self) -> PathBuf {
        self.folder.path().join("offline-credentials.json")
    }
    /// A host that asks its authority at every request.
    fn host(&self, client: RenownClient) -> Authority {
        let host = Authority::new(client, Duration::ZERO);
        block(host.keep_offline(&self.records)).unwrap();
        host
    }
    /// Pretend that another service confirmed the kept credential.
    fn kept_from(&self, authority: &str) {
        match &self.records {
            Records::Folder(_) => {
                let kept = std::fs::read_to_string(self.file()).unwrap();
                let mut kept: Value = serde_json::from_str(&kept).unwrap();
                kept["authority"] = json!(authority);
                std::fs::write(self.file(), kept.to_string()).unwrap();
            }
            Records::Store(store) => {
                let (key, mut row) = rows(store.as_ref()).remove(0);
                row["authority"] = json!(authority);
                let mut commit = Commit::default();
                commit.put(KEPT, key, row);
                block(store.commit(commit)).unwrap();
            }
        }
    }
    fn copy_of_records(&self) -> (Records, tempfile::TempDir) {
        let folder = tempfile::tempdir().unwrap();
        let records = match &self.records {
            Records::Folder(_) => {
                let copy = folder.path().join("offline-credentials.json");
                std::fs::copy(self.file(), copy).unwrap();
                Records::Folder(folder.path().into())
            }
            Records::Store(store) => {
                let copy = MemoryStore::default();
                block(async { copy.restore(store.export().await?).await }).unwrap();
                Records::Store(Arc::new(copy))
            }
        };
        (records, folder)
    }
    fn rest(&self) -> Authority {
        self.host(RenownClient::rest(&self.service.url).unwrap())
    }
    fn confirm(&self) {
        self.service
            .answer(200, json!({"credential": self.credential}));
    }
    fn sign_in(&self, host: &Authority, now: i64) -> Result<()> {
        let address = self.wallet.address();
        let token = self.key.bearer(&address, "eip155", 1, now, 3600, None)?;
        let rules = TokenRules::default();
        let request = host.authenticate(&token, now, &rules);
        block(request).map(|_| ())
    }
}
const KEPT: &str = "identity.offline";
fn rows(store: &dyn Store) -> Vec<(String, Value)> {
    let range = Keys {
        namespace: KEPT,
        start: String::new(),
        end: char::MAX.to_string(),
    };
    let mut rows = vec![];
    let mut each = |_, entry: ph_store::Entry| rows.push((entry.key, entry.value));
    block(store.visit(&[range], &mut each)).unwrap();
    rows
}
fn unavailable(result: Result<()>) {
    assert!(
        matches!(result, Err(IdentityError::Unavailable)),
        "{result:?}"
    );
}

#[test]
fn a_confirmed_credential_admits_its_account_during_an_outage_until_its_end() {
    FORMS.into_iter().for_each(admits_until_its_end);
}
fn admits_until_its_end(form: Form) {
    let login = Login::new(form);
    let host = login.rest();
    // Nothing is known about this account yet.
    unavailable(login.sign_in(&host, login.now));
    login.confirm();
    login.sign_in(&host, login.now).unwrap();
    login.service.go_away();
    login.sign_in(&host, login.now + 6 * DAY).unwrap();
    // A server error or the page of a proxy says nothing about the account.
    for status in [503, 404, 200] {
        login.service.page(status, "<html></html>");
        login.sign_in(&host, login.now).unwrap();
    }
    // The file also serves a host that starts during the outage.
    login.service.go_away();
    let restarted = login.rest();
    login.sign_in(&restarted, login.now).unwrap();
    unavailable(login.sign_in(&restarted, login.now + 7 * DAY + 1));
    // Another account does not profit from it.
    let mut other = Login::new(form);
    other.records = login.records.clone();
    other.service.url = login.service.url.clone();
    unavailable(other.sign_in(&other.rest(), other.now));
    // Without the setting an outage refuses everyone.
    let plain = Authority::new(
        RenownClient::rest(&login.service.url).unwrap(),
        Duration::ZERO,
    );
    unavailable(login.sign_in(&plain, login.now));
}

#[test]
fn a_refusal_of_the_authority_ends_a_kept_credential() {
    FORMS.into_iter().for_each(ends_with_a_refusal);
}
fn ends_with_a_refusal(form: Form) {
    let none = json!({"data":{"renownCredentials":[]}});
    for (switchboard, status, body) in [
        (false, 404, json!({"error":"no credential"})),
        (false, 200, json!({"credential":null})),
        (true, 200, none),
    ] {
        let login = Login::new(form);
        login.confirm();
        login.sign_in(&login.rest(), login.now).unwrap();
        let mut host = login.rest();
        if switchboard {
            // Keep the entry, but let the other kind of service answer for it.
            let client = RenownClient::switchboard(&login.service.url).unwrap();
            login.kept_from(&format!("{}/", login.service.url));
            host = login.host(client);
        }
        login.service.go_away();
        login.sign_in(&host, login.now).unwrap();
        login.service.answer(status, body.clone());
        assert!(login.sign_in(&host, login.now).is_err(), "{body}");
        // The service goes away again, and its last word still counts.
        login.service.go_away();
        assert!(login.sign_in(&host, login.now).is_err(), "{body}");
        let restarted = if switchboard {
            login.host(RenownClient::switchboard(&login.service.url).unwrap())
        } else {
            login.rest()
        };
        unavailable(login.sign_in(&restarted, login.now));
    }
}
#[test]
fn an_invalidation_and_another_authority_forget_a_kept_credential() {
    FORMS.into_iter().for_each(forgets);
}
fn forgets(form: Form) {
    let login = Login::new(form);
    login.confirm();
    let host = login.rest();
    login.sign_in(&host, login.now).unwrap();
    login.service.go_away();

    let (own, moved) = (login.service.url.clone(), Service::start());
    let kept = login.copy_of_records();
    let client = RenownClient::rest(&moved.url).unwrap();
    let elsewhere = Authority::new(client, Duration::ZERO);
    block(elsewhere.keep_offline(&kept.0)).unwrap();
    unavailable(login.sign_in(&elsewhere, login.now));
    let client = RenownClient::rest(&own).unwrap();
    let back = Authority::new(client, Duration::ZERO);
    block(back.keep_offline(&kept.0)).unwrap();
    // A store forgets the credentials of the other service at once, and a file
    // with the next change.
    assert_eq!(
        login.sign_in(&back, login.now).is_ok(),
        matches!(form, Form::File)
    );

    block(host.invalidate(&login.wallet.address(), Some(2), None)).unwrap();
    login.sign_in(&host, login.now).unwrap();
    block(host.invalidate(&login.wallet.address(), None, Some(login.key.did()))).unwrap();
    unavailable(login.sign_in(&host, login.now));
    unavailable(login.sign_in(&login.rest(), login.now));
}

/// A disk that takes no more changes must not bring a revoked login back.
#[test]
fn a_refusal_counts_after_a_restart_even_if_the_file_cannot_be_written() {
    let login = Login::new(Form::File);
    login.confirm();
    let host = login.rest();
    login.sign_in(&host, login.now).unwrap();
    // Every write needs this lock, which a folder blocks on all systems.
    let mut lock = login.file().into_os_string();
    lock.push(".lock");
    std::fs::remove_file(&lock).unwrap();
    std::fs::create_dir(&lock).unwrap();
    login.service.answer(404, json!({"error":"no credential"}));
    assert!(login.sign_in(&host, login.now).is_err());
    login.service.go_away();
    unavailable(login.sign_in(&host, login.now));

    std::fs::remove_dir(&lock).unwrap();
    unavailable(login.sign_in(&login.rest(), login.now));
    // The file has every change again after the next one that succeeds.
    login.confirm();
    login.sign_in(&host, login.now).unwrap();
    login.service.go_away();
    login.sign_in(&login.rest(), login.now).unwrap();
}

/// The memory of the server decides at once, and the store gets the change with
/// the next request after its outage, or the end of the server.
#[test]
fn a_refusal_reaches_the_store_after_an_outage_of_the_store() {
    for stops in [false, true] {
        reaches_the_store(stops);
    }
}
fn reaches_the_store(stops: bool) {
    let mut login = Login::new(Form::Store);
    let store = Outage::new();
    login.records = Records::Store(store.clone());
    login.confirm();
    let host = login.rest();
    login.sign_in(&host, login.now).unwrap();
    assert_eq!(rows(&store.inner).len(), 1);

    store.down.store(true, Ordering::SeqCst);
    login.service.answer(404, json!({"error":"no credential"}));
    assert!(login.sign_in(&host, login.now).is_err());
    login.service.go_away();
    unavailable(login.sign_in(&host, login.now));
    assert_eq!(rows(&store.inner).len(), 1);

    store.down.store(false, Ordering::SeqCst);
    if stops {
        // No request comes before the end of the server.
        block(host.flush());
    } else {
        unavailable(login.sign_in(&host, login.now));
    }
    assert_eq!(rows(&store.inner), []);
    unavailable(login.sign_in(&login.rest(), login.now));
}

/// Without the setting, the next start deletes what an earlier one kept.
#[test]
fn a_server_without_the_setting_forgets_the_kept_credentials() {
    for form in FORMS {
        let login = Login::new(form);
        login.confirm();
        login.sign_in(&login.rest(), login.now).unwrap();
        block(login.records.forget_offline()).unwrap();
        login.service.go_away();
        unavailable(login.sign_in(&login.rest(), login.now));
    }
}
