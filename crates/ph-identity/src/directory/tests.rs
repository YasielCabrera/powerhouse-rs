//! What the directory keeps after many sign-ins.
use super::{issued::ALL_BYTES, *};
use crate::{AppKey, Wallet, credentials::Registry, proof::VERIFIED, verify_issued_credential};
use ph_store::MemoryStore;
use serde_json::json;
use std::sync::Arc;

const HOUR: i64 = 3600;
const WEEK: i64 = 7 * 24 * HOUR;

/// One real sign-in, and copies of it for other apps, accounts and times.
struct Case {
    key: AppKey,
    credential: Value,
    policy: Enrollment,
    now: i64,
}
impl Case {
    fn new() -> Self {
        let folder = tempfile::tempdir().unwrap();
        let wallet = Wallet::create(folder.path().join("wallet"), "password").unwrap();
        let key = AppKey::generate();
        let credential = wallet.delegate(key.did(), "test", 1, 7).unwrap();
        Self {
            key,
            credential,
            policy: Enrollment {
                chain_id: 1,
                accounts: [wallet.address()].into(),
            },
            now: Utc::now().timestamp(),
        }
    }
    fn address(&self) -> &str {
        self.policy.accounts.first().unwrap()
    }
    /// A record like those of a real sign-in. Its signature is wrong, and only
    /// a check of this account and app would notice.
    fn record(&self, account: &str, app: &str, end: i64) -> RenownRecord {
        let mut credential = self.credential.clone();
        credential["credentialSubject"]["id"] = json!(app);
        RenownRecord {
            document_id: Uuid::new_v4().to_string(),
            credential,
            revoked: false,
            claims: Claims {
                address: account.into(),
                chain_id: 1,
                network_id: "eip155".into(),
                app_key: app.into(),
                expires_at: Some(end),
            },
            checked: Checked::default(),
        }
    }
    /// Fill a file with ended credentials of six accounts.
    fn fill(&self, registry: &mut Registry) {
        let bytes = |json: serde_json::Result<Vec<u8>>| json.unwrap().len();
        let used = bytes(serde_json::to_vec(&registry.directory.records));
        // Also most of what is for the grants of the operator.
        let space = registry.space().unwrap() + 60 * 1024 - used;
        let record = |number: usize| {
            let id = format!("urn:uuid:{}", Uuid::new_v4());
            let account = other_account(number % 6);
            (id, self.record(&account, &app(number), self.now - WEEK))
        };
        let each = bytes(serde_json::to_vec(&BTreeMap::from([record(0)])));
        for number in 0..space / each {
            let (id, record) = record(number);
            registry.directory.records.insert(id, record);
        }
    }
    fn claims(&self) -> Claims {
        verify_issued_credential(&self.credential).unwrap()
    }
}
fn urn(number: usize) -> String {
    format!("urn:uuid:00000000-0000-4000-8000-{number:012}")
}
fn app(number: usize) -> String {
    format!("did:key:zDnae{number:044}")
}
fn other_account(number: usize) -> String {
    format!("0x{number:040x}")
}

#[tokio::test]
async fn sign_ins_never_fill_the_directory() {
    let case = Case::new();
    // One account needs its own space, and many of them the space of all. Each
    // is full before half of these.
    for (accounts, count) in [(1, 3_000), (40, 12_000)] {
        let mut registry = Registry::default();
        let issued = &mut registry.directory.records;
        // One sign-in each hour, and the real one is the last.
        for number in 0..count - 1 {
            let at = case.now - (count - number) as i64 * HOUR;
            let account = match number % accounts {
                0 => case.address().to_owned(),
                other => other_account(other),
            };
            let record = case.record(&account, &app(number), at + WEEK);
            issued.issue(urn(number), record, None, at).unwrap();
        }
        // Nobody was signed out.
        for number in count - 24 * 7..count - 1 {
            assert!(issued.contains_key(&urn(number)), "{number}");
        }
        let exported = Credentials::from(registry).export().unwrap();
        let folder = tempfile::tempdir().unwrap();
        for server in [
            Credentials::open_or_create(folder.path().join("credentials.json")),
            Credentials::in_store(Arc::new(MemoryStore::default())).await,
        ] {
            let server = server.unwrap().with_directory(case.policy.clone()).unwrap();
            server.copy(exported.clone()).await.unwrap();
            let sign_in = |c: &Credentials| c.issue(case.credential.clone(), case.now);
            server.change(sign_in).await.unwrap();
            assert!(server.is_authorized(&case.claims(), case.now).unwrap());
        }
    }
}

#[test]
fn a_revoked_credential_stays_refused_until_its_end() {
    let case = Case::new();
    let server = Credentials::default()
        .with_directory(case.policy.clone())
        .unwrap();
    server.issue(case.credential.clone(), case.now).unwrap();
    assert!(server.revoke(&case.claims()).unwrap());
    // So many ended sign-ins that the server must remove some of them.
    let left = server.edit(|registry| {
        let issued = &mut registry.directory.records;
        for number in 0..2000 {
            let record = case.record(case.address(), &app(number), case.now - WEEK);
            issued.issue(urn(number), record, None, case.now).unwrap();
        }
        issued.len()
    });
    assert!(left.unwrap() < 2000);
    let again = server.issue(case.credential.clone(), case.now);
    assert!(matches!(again, Err(IdentityError::NotAdmitted)));
    assert!(!server.is_authorized(&case.claims(), case.now).unwrap());
}

#[test]
fn a_wrong_clock_does_not_forget_a_revocation() {
    const DAY: i64 = 24 * HOUR;
    let case = Case::new();
    let server = Credentials::default()
        .with_directory(case.policy.clone())
        .unwrap();
    server.issue(case.credential.clone(), case.now).unwrap();
    assert!(server.revoke(&case.claims()).unwrap());
    // The same app signs in again. The credential ends after seven days.
    let sign_in = |number, now: i64| {
        let record = case.record(case.address(), case.key.did(), now + WEEK);
        let issued = |registry: &mut Registry| {
            let issued = &mut registry.directory.records;
            issued.issue(urn(number), record, None, now).unwrap();
            issued.len()
        };
        server.edit(issued).unwrap()
    };
    assert_eq!(sign_in(1, case.now + 10 * DAY), 2);
    let again = server.issue(case.credential.clone(), case.now);
    assert!(matches!(again, Err(IdentityError::NotAdmitted)));
    // Much later nobody needs it.
    assert_eq!(sign_in(2, case.now + 40 * DAY), 1);
}

#[tokio::test]
async fn sign_ins_and_profiles_find_space_in_a_full_file() {
    let case = Case::new();
    let mut registry = Registry::default();
    for number in 0..16 {
        let account = other_account(number);
        let profile = UserProfile {
            document_id: Uuid::new_v4().to_string(),
            eth_address: account.clone(),
            username: None,
            // JSON needs two characters for each of these.
            user_image: Some("\"".repeat(256 * 1024)),
            created_at: String::new(),
            updated_at: String::new(),
        };
        registry.directory.users.insert(account, profile);
    }
    case.fill(&mut registry);
    let folder = tempfile::tempdir().unwrap();
    let server = Credentials::open_or_create(folder.path().join("credentials.json"))
        .unwrap()
        .with_directory(case.policy.clone())
        .unwrap();
    let exported = Credentials::from(registry).export().unwrap();
    server.copy(exported).await.unwrap();
    let count = || server.read(|registry| registry.directory.records.len());
    let before = count().unwrap();
    server.issue(case.credential.clone(), case.now).unwrap();
    assert!(server.is_authorized(&case.claims(), case.now).unwrap());
    assert!(count().unwrap() < before);

    server.edit(|registry| case.fill(registry)).unwrap();
    let image = "a".repeat(256 * 1024);
    let update = ProfileUpdate {
        username: None,
        user_image: Some(image.clone()),
    };
    let claims = case.claims();
    let auth = RenownAuth::Bearer(&claims);
    let now_ms = case.now * 1000;
    server
        .upsert_profile(case.address(), update, auth, now_ms)
        .unwrap();
    let profiles = server.profiles(&[case.address().to_owned()]).unwrap();
    assert_eq!(profiles[0].user_image.as_ref(), Some(&image));
    assert!(server.is_authorized(&claims, case.now).unwrap());
}

#[test]
fn many_accounts_with_all_that_they_can_use_leave_space_for_another() {
    const SPACE: usize = 4 * 1024 * 1024;
    let case = Case::new();
    let mut issued = Issued::default();
    let mut count = 0;
    for account in 0..8 {
        let before = count;
        loop {
            let record = case.record(&other_account(account), &app(count), i64::MAX);
            match issued.issue(urn(count), record, Some(SPACE), case.now) {
                Ok(()) => count += 1,
                Err(IdentityError::TooManyCredentials | IdentityError::DirectoryFull) => break,
                Err(error) => panic!("{error}"),
            }
        }
        assert!(count > before, "{account}");
    }
    let record = case.record(case.address(), case.key.did(), i64::MAX);
    issued
        .issue(urn(count), record, Some(SPACE), case.now)
        .unwrap();
    // Nobody was signed out.
    assert_eq!(issued.len(), count + 1);
    assert!(serde_json::to_vec(&issued).unwrap().len() <= SPACE);
}

#[test]
fn a_refused_sign_in_removes_nothing() {
    let case = Case::new();
    let mut issued = Issued::default();
    // The account has more ended credentials than its share.
    const COUNT: usize = 1200;
    for number in 0..COUNT {
        let (account, end) = match number {
            0..40 => (2, i64::MAX),
            _ => (1, case.now - WEEK),
        };
        let mut record = case.record(&other_account(account), &app(number), end);
        record.revoked = number % 2 == 1;
        issued.insert(urn(number), record);
    }
    // The app of this sign-in has an ended credential.
    let record = case.record(&other_account(1), &app(48), case.now + WEEK);
    let each = BTreeMap::from([(urn(COUNT), &record)]);
    let each = serde_json::to_vec(&each).unwrap().len();
    // An account must leave as much space as it uses.
    let mut sign_in = |space: usize| {
        let space = Some(space * each);
        let result = issued.issue(urn(COUNT), record.clone(), space, case.now);
        (result, issued.len())
    };
    let (refused, count) = sign_in(41);
    assert!(matches!(refused, Err(IdentityError::DirectoryFull)));
    assert_eq!(count, COUNT);
    let (accepted, count) = sign_in(43);
    accepted.unwrap();
    assert!(count < 50, "{count}");
}

#[test]
fn a_store_loses_what_ended_also_if_the_others_need_more_than_its_target() {
    let case = Case::new();
    let mut issued = Issued::default();
    let record = |number: usize, end| {
        let account = other_account(number % 10);
        (urn(number), case.record(&account, &app(number), end))
    };
    let each = serde_json::to_vec(&BTreeMap::from([record(0, i64::MAX)]));
    let count = ALL_BYTES / each.unwrap().len() + 100;
    for number in 0..count {
        let (id, record) = record(number, i64::MAX);
        issued.insert(id, record);
    }
    for number in count..count + 50 {
        let (id, record) = record(number, case.now - WEEK);
        issued.insert(id, record);
    }
    let real = case.record(case.address(), case.key.did(), case.now + WEEK);
    issued.issue(urn(count + 50), real, None, case.now).unwrap();
    // Nobody was signed out.
    assert!((0..count).all(|number| issued.contains_key(&urn(number))));
    assert_eq!(issued.len(), count + 1);
}

#[test]
fn an_account_cannot_take_the_space_of_the_others() {
    let case = Case::new();
    let server = Credentials::default()
        .with_directory(case.policy.clone())
        .unwrap();
    let count = server.edit(|registry| {
        let issued = &mut registry.directory.records;
        for number in 0.. {
            let record = case.record(&other_account(1), &app(number), i64::MAX);
            match issued.issue(urn(number), record, None, case.now) {
                Ok(()) => {}
                Err(IdentityError::TooManyCredentials) => return number,
                Err(error) => panic!("{error}"),
            }
        }
        unreachable!()
    });
    let count = count.unwrap();
    assert!(count > 500, "{count}");
    // Its earlier credentials stay, and another account can sign in.
    server.issue(case.credential.clone(), case.now).unwrap();
    assert!(server.is_authorized(&case.claims(), case.now).unwrap());
    let all = server.read(|registry| registry.directory.records.len());
    assert_eq!(all.unwrap(), count + 1);
    // It gets space again when it revokes some that it does not need.
    let sign_in = |number| {
        let record = case.record(&other_account(1), &app(number), i64::MAX);
        let issue = |registry: &mut Registry| {
            let issued = &mut registry.directory.records;
            issued.issue(urn(number), record, None, case.now)
        };
        server.edit(issue).unwrap()
    };
    assert!(matches!(
        sign_in(count),
        Err(IdentityError::TooManyCredentials)
    ));
    let revoked = server.edit(|registry| {
        let issued = &mut registry.directory.records;
        issued.revoke(|id, _| (0..5).any(|number| id == urn(number)))
    });
    assert_eq!(revoked.unwrap(), 5);
    for number in count..count + 5 {
        sign_in(number).unwrap();
    }
    assert!(sign_in(count + 5).is_err());
}

#[test]
fn an_account_with_too_many_revoked_credentials_has_to_wait() {
    let case = Case::new();
    let mut issued = Issued::default();
    let record = |number| case.record(case.address(), &app(number), case.now + WEEK);
    for number in 0..2500 {
        let record = RenownRecord {
            revoked: true,
            ..record(number)
        };
        issued.insert(urn(number), record);
    }
    let refused = issued.issue(urn(2500), record(2500), None, case.now);
    assert!(matches!(refused, Err(IdentityError::TooManyRevoked)));
    assert_eq!(issued.len(), 2500);
    let later = case.now + 2 * WEEK;
    let record = case.record(case.address(), &app(2500), later + WEEK);
    issued.issue(urn(2500), record, None, later).unwrap();
}

#[test]
fn a_key_keeps_the_proof_of_its_last_credential() {
    let case = Case::new();
    let server = Credentials::default()
        .with_directory(case.policy.clone())
        .unwrap();
    let ended = case.now - WEEK;
    server
        .edit(|registry| {
            let issued = &mut registry.directory.records;
            for (number, app) in [case.key.did(), app(1).as_str()].into_iter().enumerate() {
                issued.insert(urn(number), case.record(case.address(), app, ended));
            }
        })
        .unwrap();
    server.issue(case.credential.clone(), case.now).unwrap();
    let records = |app: &str| server.records(case.address(), app, true).unwrap();
    // The new credential proves the same, and the other app has only this one.
    let kept = records(case.key.did());
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].credential, case.credential);
    assert_eq!(records(&app(1)).len(), 1);
}

#[tokio::test]
async fn a_credential_is_verified_once_and_compared_after_that() {
    let case = Case::new();
    let folder = tempfile::tempdir().unwrap();
    let file = folder.path().join("credentials.json");
    for server in [
        Credentials::default(),
        Credentials::open_or_create(file).unwrap(),
    ] {
        let server = server.with_directory(case.policy.clone()).unwrap();
        // Without the end that the caller knows, only the record can tell it.
        let claims = Claims {
            expires_at: None,
            ..case.claims()
        };
        // Whether the server accepts it, and how many signatures it verified.
        let ask = |claims: &Claims, now| {
            let before = VERIFIED.get();
            let accepted = server.is_authorized(claims, now).unwrap();
            (accepted, VERIFIED.get() - before)
        };
        server.issue(case.credential.clone(), case.now).unwrap();
        let exported = server.export().unwrap();
        for _ in 0..3 {
            assert_eq!(ask(&claims, case.now), (true, 0));
        }

        // As after a restart.
        server.copy(exported.clone()).await.unwrap();
        assert_eq!(ask(&claims, case.now), (true, 1));
        for _ in 0..3 {
            assert_eq!(ask(&claims, case.now), (true, 0));
        }
        // Everything else still counts each time.
        assert_eq!(ask(&claims, case.now - HOUR), (false, 0));
        assert_eq!(ask(&claims, case.now + WEEK + HOUR), (false, 0));
        let other = Claims {
            app_key: app(1),
            ..claims.clone()
        };
        assert_eq!(ask(&other, case.now), (false, 0));
        assert!(server.revoke(&claims).unwrap());
        assert_eq!(ask(&claims, case.now), (false, 0));

        // Another credential with the same ID, and its signature is wrong.
        let mut forged = exported.to_string();
        let end = case.credential["expirationDate"].as_str().unwrap();
        forged = forged.replace(end, "2999-01-01T00:00:00.000Z");
        let forged = serde_json::from_str(&forged).unwrap();
        server.copy(forged).await.unwrap();
        assert_eq!(ask(&claims, case.now), (false, 1));
        assert_eq!(ask(&claims, case.now), (false, 0));
    }
}
