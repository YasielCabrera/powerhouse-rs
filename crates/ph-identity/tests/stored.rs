//! The credentials of a server, in a file and in its store. Both forms must
//! give the same answers.
#![cfg(all(feature = "wallet", not(target_arch = "wasm32")))]
use ph_identity::{
    AppKey, Claims, Credentials, Enrollment, IdentityError, ProfileUpdate, Records, RenownAuth,
    Wallet, store_account, stored_account, take_over,
};
use ph_store::{Commit, MemoryStore, Store, StoreError};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{Arc, atomic::Ordering::SeqCst},
    time::{SystemTime, UNIX_EPOCH},
};
#[path = "../../ph-runtime/tests/common/outage.rs"]
mod outage;
use outage::Outage;

type Result<T, E = IdentityError> = std::result::Result<T, E>;
const NOW: i64 = 1_800_000_000;
const ADA: &str = "0x1111111111111111111111111111111111111111";
const EVE: &str = "0x2222222222222222222222222222222222222222";

enum Form {
    File(tempfile::TempDir),
    Store(Arc<dyn Store>),
}
impl Form {
    fn every() -> [Self; 2] {
        [
            Self::File(tempfile::tempdir().unwrap()),
            Self::Store(Arc::new(MemoryStore::default())),
        ]
    }
    fn file(folder: &tempfile::TempDir) -> PathBuf {
        folder.path().join("credentials.json")
    }
    /// As another server that uses the same place.
    async fn open(&self) -> Credentials {
        match self {
            Self::File(folder) => Credentials::open_or_create(Self::file(folder)),
            Self::Store(store) => Credentials::in_store(store.clone()).await,
        }
        .unwrap()
    }
}

fn account(address: &str, key: &AppKey, chain_id: u64) -> Claims {
    Claims {
        address: address.into(),
        chain_id,
        network_id: "eip155".into(),
        app_key: key.did().into(),
        expires_at: None,
    }
}
/// What the next request of this account gets.
async fn admitted(server: &Credentials, claims: &Claims, now: i64) -> bool {
    server.refresh().await.unwrap();
    server.is_authorized(claims, now).unwrap()
}

#[tokio::test]
async fn a_server_sees_each_change_of_another_one_at_the_next_request() {
    for form in Form::every() {
        let (one, two) = (form.open().await, form.open().await);
        let (key, next) = (AppKey::generate(), AppKey::generate());
        let ada = account(ADA, &key, 1);
        assert!(!admitted(&two, &ada, NOW).await);

        one.change(|c| c.grant(&ada, Some(NOW + 60))).await.unwrap();
        assert!(admitted(&two, &ada, NOW + 59).await);
        // The end of the grant is exclusive.
        assert!(!admitted(&two, &ada, NOW + 60).await);
        // Another chain and another key are other bindings.
        assert!(!admitted(&two, &account(ADA, &key, 2), NOW).await);
        assert!(!admitted(&two, &account(ADA, &next, 1), NOW).await);

        // The new key takes over the end of the old one.
        let moved = one.change(|c| c.replace_key(&ada, next.did())).await;
        let moved = moved.unwrap();
        assert!(!admitted(&two, &ada, NOW).await);
        assert!(admitted(&two, &moved, NOW + 59).await);
        assert!(!admitted(&two, &moved, NOW + 60).await);

        assert!(two.change(|c| c.revoke(&moved)).await.unwrap());
        assert!(!admitted(&one, &moved, NOW).await);
        assert!(!two.change(|c| c.revoke(&moved)).await.unwrap());
        // A server that starts later has the same answer.
        assert!(!admitted(&form.open().await, &moved, NOW).await);
    }
}

#[tokio::test]
async fn an_invalidation_ends_only_what_it_names() {
    for form in Form::every() {
        let (one, two) = (form.open().await, form.open().await);
        let keys = [AppKey::generate(), AppKey::generate()];
        let accounts = [
            account(ADA, &keys[0], 1),
            account(ADA, &keys[0], 2),
            account(ADA, &keys[1], 1),
            account(EVE, &keys[0], 1),
            account(EVE, &keys[1], 1),
        ];
        let grant = |c: &Credentials| accounts.iter().try_for_each(|a| c.grant(a, None));
        one.change(grant).await.unwrap();
        let left = async || {
            let mut left = vec![];
            for claims in &accounts {
                left.push(admitted(&two, claims, NOW).await);
            }
            left
        };
        assert_eq!(left().await, [true; 5]);
        let did = keys[0].did();
        let count = one.change(|c| c.invalidate(ADA, Some(1), Some(did))).await;
        assert_eq!(count.unwrap(), 1);
        assert_eq!(left().await, [false, true, true, true, true]);
        let count = one.change(|c| c.invalidate(ADA, None, None)).await;
        assert_eq!(count.unwrap(), 2);
        assert_eq!(left().await, [false, false, false, true, true]);
        let count = one.change(|c| c.invalidate_key(did)).await;
        assert_eq!(count.unwrap(), 1);
        assert_eq!(left().await, [false, false, false, false, true]);
    }
}

#[tokio::test]
async fn servers_that_change_at_the_same_time_lose_nothing() {
    for form in Form::every() {
        let keys: Vec<_> = (0..20).map(|_| AppKey::generate()).collect();
        let servers = [form.open().await, form.open().await];
        let grants = keys.iter().enumerate().map(|(i, key)| {
            let (server, claims) = (servers[i % 2].clone(), account(ADA, key, 1));
            tokio::spawn(async move { server.change(|c| c.grant(&claims, None)).await })
        });
        for grant in grants.collect::<Vec<_>>() {
            grant.await.unwrap().unwrap();
        }
        for key in &keys {
            assert!(admitted(&servers[0], &account(ADA, key, 1), NOW).await);
            assert!(admitted(&servers[1], &account(ADA, key, 1), NOW).await);
        }
    }
}

/// The own Renown service of a server.
#[tokio::test]
async fn an_issued_credential_and_a_profile_are_the_same_in_both_forms() {
    let folder = tempfile::tempdir().unwrap();
    let wallet = Wallet::create(folder.path().join("wallet"), "password").unwrap();
    let key = AppKey::generate();
    let credential = wallet.delegate(key.did(), "test", 1, 7).unwrap();
    // Not before the time in the credential.
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let now = now.as_secs() as i64;
    let address = wallet.address();
    let policy = Enrollment {
        chain_id: 1,
        accounts: [address.clone()].into(),
    };
    for form in Form::every() {
        let open = async || form.open().await.with_directory(policy.clone()).unwrap();
        let (one, two) = (open().await, open().await);
        let issue = |c: &Credentials| c.issue(credential.clone(), now);
        let id = one.change(issue).await.unwrap();
        // A repeated request gets the same answer, also from the other server.
        assert_eq!(two.change(issue).await.unwrap(), id);
        let caller = account(&address, &key, 1);
        assert!(admitted(&two, &caller, now).await);

        let update = |name: &str| ProfileUpdate {
            username: Some(name.into()),
            user_image: None,
        };
        let bearer = || RenownAuth::Bearer(&caller);
        let change = |name| {
            let caller = &caller;
            let address = &address;
            move |c: &Credentials| {
                let auth = RenownAuth::Bearer(caller);
                c.upsert_profile(address, update(name), auth, now * 1000)
            }
        };
        one.change(change("ada")).await.unwrap();
        two.refresh().await.unwrap();
        let profiles = two.profiles(std::slice::from_ref(&address)).unwrap();
        assert_eq!(profiles[0].username.as_deref(), Some("ada"));

        let urn = credential["id"].as_str().unwrap();
        two.change(|c| c.revoke_issued(urn, bearer(), now * 1000))
            .await
            .unwrap();
        assert!(!admitted(&one, &caller, now).await);
        // A revocation is final, and the revoked account changes nothing more.
        assert!(one.change(issue).await.is_err());
        assert!(one.change(change("eve")).await.is_err());
        let last = open().await;
        assert!(!admitted(&last, &caller, now).await);
        assert!(last.records(&address, key.did(), true).unwrap()[0].revoked);
        let profiles = last.profiles(std::slice::from_ref(&address)).unwrap();
        assert_eq!(profiles[0].username.as_deref(), Some("ada"));
    }
}

#[tokio::test]
async fn a_damaged_or_missing_registry_admits_nobody() {
    for form in Form::every() {
        let server = form.open().await;
        let ada = account(ADA, &AppKey::generate(), 1);
        server.change(|c| c.grant(&ada, None)).await.unwrap();
        match &form {
            Form::File(folder) => std::fs::write(Form::file(folder), "{}").unwrap(),
            Form::Store(store) => {
                let mut commit = Commit::default();
                commit.put("identity.credentials", "damaged", json!({}));
                commit.put("runtime.changes", "credentials", json!(2));
                store.commit(commit).await.unwrap();
            }
        }
        let checked = match server.refresh().await {
            Ok(()) => server.is_authorized(&ada, NOW),
            Err(error) => Err(error),
        };
        assert!(matches!(checked, Err(IdentityError::Unavailable)));
        if let Form::Store(store) = &form {
            assert!(Credentials::in_store(store.clone()).await.is_err());
        }
    }
}

#[tokio::test]
async fn an_error_in_a_change_saves_nothing_in_the_store() {
    let store = Arc::new(MemoryStore::default());
    let server = Credentials::in_store(store.clone()).await.unwrap();
    let ada = account(ADA, &AppKey::generate(), 1);
    let failed: Result<()> = server
        .change(|c| {
            c.grant(&ada, None)?;
            Err(IdentityError::NotAdmitted)
        })
        .await;
    assert!(failed.is_err());
    assert!(!admitted(&server, &ada, NOW).await);
    assert_eq!(store.export().await.unwrap().records.len(), 0);
    // Nobody can go around the commit.
    assert!(matches!(
        server.grant(&ada, None),
        Err(IdentityError::Stored)
    ));
}

/// Without an answer nobody knows whether the commit is there. The next request
/// must find out.
#[tokio::test]
async fn a_revocation_without_an_answer_counts_at_the_next_request() {
    let store = Outage::new();
    let server = Credentials::in_store(store.clone()).await.unwrap();
    let ada = account(ADA, &AppKey::generate(), 1);
    server.change(|c| c.grant(&ada, None)).await.unwrap();
    store.lose("identity.credentials");
    let lost = server.change(|c| c.revoke(&ada)).await;
    assert!(matches!(
        lost,
        Err(IdentityError::Store(StoreError::Backend(_)))
    ));
    assert!(!admitted(&server, &ada, NOW).await);

    // A server that cannot ask does not trust what it remembers.
    server.change(|c| c.grant(&ada, None)).await.unwrap();
    store.down.store(true, SeqCst);
    assert!(matches!(
        server.refresh().await,
        Err(IdentityError::Store(_))
    ));
}

#[tokio::test]
async fn a_request_reads_one_record_and_not_all_credentials() {
    let store = Outage::new();
    let server = Credentials::in_store(store.clone()).await.unwrap();
    let ada = account(ADA, &AppKey::generate(), 1);
    server.change(|c| c.grant(&ada, None)).await.unwrap();
    let before = store.reads.load(SeqCst);
    for _ in 0..10 {
        assert!(admitted(&server, &ada, NOW).await);
    }
    assert_eq!(store.reads.load(SeqCst), before + 10);
}

#[tokio::test]
async fn the_first_account_stays_the_owner() {
    let folder = tempfile::tempdir().unwrap();
    for records in [
        Records::Folder(folder.path().into()),
        Records::Store(Arc::new(MemoryStore::default())),
    ] {
        assert_eq!(records.owner().await.unwrap(), None);
        let ada = account(&ADA.to_uppercase(), &AppKey::generate(), 1);
        let eve = account(EVE, &AppKey::generate(), 1);
        assert_eq!(records.claim_owner(&ada).await.unwrap(), ADA);
        assert_eq!(records.claim_owner(&eve).await.unwrap(), ADA);
        assert_eq!(records.owner().await.unwrap().as_deref(), Some(ADA));
    }
}

/// What an earlier version left in its data folder.
struct Files {
    folder: tempfile::TempDir,
    key: AppKey,
    proof: Value,
    ada: Claims,
}
impl Files {
    const NAMES: [&str; 3] = ["credentials.json", "member.json", "owner.json"];
    async fn new() -> Self {
        let folder = tempfile::tempdir().unwrap();
        let path = |name: &str| folder.path().join(name);
        let wallet = Wallet::create(path("wallet.json"), "password").unwrap();
        let key = AppKey::generate();
        let proof = wallet.delegate(key.did(), "test", 1, 7).unwrap();
        std::fs::write(path("member.json"), proof.to_string()).unwrap();
        private(&path("member.json"));
        let ada = account(ADA, &key, 1);
        let credentials = Credentials::open_or_create(path("credentials.json")).unwrap();
        credentials.grant(&ada, None).unwrap();
        let records = Records::Folder(folder.path().into());
        records.claim_owner(&ada).await.unwrap();
        Self {
            folder,
            key,
            proof,
            ada,
        }
    }
    fn left(&self) -> Vec<&str> {
        let path = |name: &&str| self.folder.path().join(name).exists();
        Self::NAMES.into_iter().filter(path).collect()
    }
}
fn private(path: &std::path::Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    #[cfg(windows)]
    {
        // A new private file has the right access list.
        let text = std::fs::read(path).unwrap();
        std::fs::remove_file(path).unwrap();
        let file = ph_identity::LockedFile::acquire(path).unwrap();
        file.write(&text).unwrap();
    }
}

#[tokio::test]
async fn a_server_that_changes_to_the_store_keeps_its_identity() {
    let files = Files::new().await;
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let moved = take_over(files.folder.path(), store.as_ref()).await;
    assert_eq!(moved.unwrap(), Files::NAMES);
    assert_eq!(files.left(), [""; 0]);

    let server = Credentials::in_store(store.clone()).await.unwrap();
    assert!(admitted(&server, &files.ada, NOW).await);
    let records = Records::Store(store.clone());
    assert_eq!(records.owner().await.unwrap().as_deref(), Some(ADA));
    let account = stored_account(store.as_ref()).await.unwrap();
    assert_eq!(account.as_ref(), Some(&files.proof));

    // The next start changes nothing, and a revoked credential stays revoked.
    server.change(|c| c.revoke(&files.ada)).await.unwrap();
    let again = take_over(files.folder.path(), store.as_ref()).await;
    assert_eq!(again.unwrap(), [""; 0]);
    assert!(!admitted(&server, &files.ada, NOW).await);

    // Files that come back can have a revoked credential.
    let name = |end: &str| files.folder.path().join(format!("credentials.json{end}"));
    let text = std::fs::read_to_string(name(".moved")).unwrap();
    std::fs::write(name(""), text.replace(ADA, EVE)).unwrap();
    private(&name(""));
    let refused = take_over(files.folder.path(), store.as_ref()).await;
    assert!(matches!(refused, Err(IdentityError::Occupied(_))));
    assert!(!admitted(&server, &files.ada, NOW).await);
}

#[tokio::test]
async fn an_interrupted_move_is_finished_and_never_repeated() {
    let files = Files::new().await;
    let store = Outage::new();
    // The process ends after the commit, before it renames the files.
    store.lose("identity.credentials");
    let lost = take_over(files.folder.path(), store.as_ref()).await;
    assert!(lost.is_err());
    assert_eq!(files.left(), Files::NAMES);
    let server = Credentials::in_store(store.clone()).await.unwrap();
    server.change(|c| c.revoke(&files.ada)).await.unwrap();

    let again = take_over(files.folder.path(), store.as_ref()).await;
    assert_eq!(again.unwrap(), Files::NAMES);
    assert_eq!(files.left(), [""; 0]);
    assert!(!admitted(&server, &files.ada, NOW).await);
}

#[tokio::test]
async fn a_store_with_another_identity_does_not_take_the_files() {
    let files = Files::new().await;
    let store = Arc::new(MemoryStore::default());
    let other = Records::Store(store.clone());
    let eve = account(EVE, &AppKey::generate(), 1);
    other.claim_owner(&eve).await.unwrap();
    let refused = take_over(files.folder.path(), store.as_ref()).await;
    assert!(matches!(refused, Err(IdentityError::Occupied(_))));
    assert_eq!(files.left(), Files::NAMES);
    assert_eq!(other.owner().await.unwrap().as_deref(), Some(EVE));
    let server = Credentials::in_store(store).await.unwrap();
    assert!(!admitted(&server, &files.ada, NOW).await);
}

#[tokio::test]
async fn the_account_in_the_store_belongs_to_the_key() {
    let files = Files::new().await;
    let store = MemoryStore::default();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let now = now.as_secs() as i64;
    let (proof, other) = (Some(&files.proof), AppKey::generate());
    assert!(
        store_account(&store, proof, other.did(), now)
            .await
            .is_err()
    );
    let late = now + 8 * 24 * 60 * 60;
    assert!(
        store_account(&store, proof, files.key.did(), late)
            .await
            .is_err()
    );
    assert_eq!(stored_account(&store).await.unwrap(), None);
    store_account(&store, proof, files.key.did(), now)
        .await
        .unwrap();
    assert_eq!(stored_account(&store).await.unwrap().as_ref(), proof);
    store_account(&store, None, files.key.did(), now)
        .await
        .unwrap();
    assert_eq!(stored_account(&store).await.unwrap(), None);
}
