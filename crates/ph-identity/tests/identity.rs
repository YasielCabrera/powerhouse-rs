use crate::common;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use common::{fixture, payload, statement};
use p256::ecdsa::{Signature, signature::Signer};
use ph_identity::{
    AppKey, Claims, Credentials, IdentityError, IssuedCredentials, TokenRules, delegation_binding,
    verify_bearer, verify_credential, verify_delegated_action, verify_delegation,
    verify_issued_credential,
};
use serde_json::{Value, json};
use std::{
    fs,
    sync::{Arc, Barrier},
    thread,
};

const NOW: i64 = 1_800_000_000;
const WALLET: &str = "0x0011223344556677889900aaBBccDDeeFF112233";

fn account(key: &AppKey) -> Claims {
    Claims {
        address: WALLET.into(),
        network_id: "eip155".into(),
        chain_id: 1,
        app_key: key.did().into(),
        expires_at: None,
    }
}

#[test]
fn app_key_reopens_and_rotates_without_implicit_authority() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.p8");
    let key = AppKey::open_or_create(&path).unwrap();
    assert_eq!(key.did(), AppKey::open_or_create(&path).unwrap().did());
    assert_eq!(key.did(), AppKey::from_signing_key(key.signing_key()).did());
    let jwk = key.public_jwk();
    assert!(jwk.get("d").is_none());
    assert!(ph_policy::is_document_creator(&jwk, key.did()));
    let creds = Credentials::default();
    let user = account(&key);
    creds.grant(&user, Some(NOW + 60)).unwrap();
    let replacement = AppKey::rotate(&path).unwrap();
    assert_ne!(key.did(), replacement.did());
    assert_eq!(
        replacement.did(),
        AppKey::open_or_create(&path).unwrap().did()
    );
    assert!(!creds.is_authorized(&account(&replacement), NOW).unwrap());
    let changed = creds.replace_key(&user, replacement.did()).unwrap();
    assert!(!creds.is_authorized(&user, NOW).unwrap());
    assert!(creds.is_authorized(&changed, NOW).unwrap());
    assert!(!creds.is_authorized(&changed, NOW + 60).unwrap());
    assert!(creds.replace_key(&user, key.did()).is_err());
}

#[test]
fn simultaneous_openers_use_one_key_and_preserve_registry_updates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.p8");
    let db = dir.path().join("accounts.json");
    let barrier = Arc::new(Barrier::new(6));
    let workers: Vec<_> = (1..=6)
        .map(|chain_id| {
            let path = path.clone();
            let db = db.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                let key = AppKey::open_or_create(&path).unwrap();
                let mut claims = account(&key);
                claims.chain_id = chain_id;
                Credentials::open_or_create(db)
                    .unwrap()
                    .grant(&claims, None)
                    .unwrap();
                claims
            })
        })
        .collect();
    let callers: Vec<_> = workers.into_iter().map(|job| job.join().unwrap()).collect();
    let registry = Credentials::open_or_create(&db).unwrap();
    for claims in &callers {
        assert_eq!(callers[0].app_key, claims.app_key);
        assert!(registry.is_authorized(claims, NOW).unwrap());
    }
    assert_eq!(
        registry
            .invalidate(&WALLET.to_lowercase(), Some(1), None)
            .unwrap(),
        1
    );
    assert_eq!(
        registry
            .invalidate(WALLET, None, Some(&callers[0].app_key))
            .unwrap(),
        5
    );
}

#[test]
fn malformed_or_missing_store_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.p8");
    let key = AppKey::open_or_create(&path).unwrap();
    fs::write(&path, b"broken key").unwrap();
    assert!(AppKey::open_or_create(&path).is_err());
    assert!(AppKey::rotate(&path).is_err());
    assert_eq!(fs::read(&path).unwrap(), b"broken key");
    let path = dir.path().join("registry.json");
    let db = Credentials::open_or_create(&path).unwrap();
    let user = account(&key);
    db.grant(&user, None).unwrap();
    fs::write(&path, br#"{"version":99,"grants":[]}"#).unwrap();
    assert!(db.is_authorized(&user, NOW).is_err());
    assert!(db.grant(&user, None).is_err());
    fs::remove_file(&path).unwrap();
    assert!(db.is_authorized(&user, NOW).is_err());
}

#[cfg(unix)]
#[test]
fn private_files_refuse_unsafe_modes_and_links() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.p8");
    AppKey::open_or_create(&path).unwrap();
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let other = dir.path().join("other.p8");
    symlink(&path, &other).unwrap();
    assert!(AppKey::open_or_create(&other).is_err());
    assert!(AppKey::rotate(&other).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(matches!(
        AppKey::open_or_create(&path),
        Err(IdentityError::Permissions(_))
    ));
    assert!(matches!(
        AppKey::rotate(&path),
        Err(IdentityError::Permissions(_))
    ));
}

#[cfg(windows)]
#[test]
fn private_files_admit_only_the_current_user_and_administrators() {
    let icacls = |path: &std::path::Path, args: &[&str]| {
        let run = std::process::Command::new("icacls")
            .arg(path)
            .args(args)
            .output()
            .unwrap();
        assert!(run.status.success(), "{run:?}");
        String::from_utf8_lossy(&run.stdout).into_owned()
    };
    let user = std::process::Command::new("whoami").output().unwrap();
    let user = String::from_utf8_lossy(&user.stdout).trim().to_lowercase();
    // The directory shares every new file with all local users.
    let dir = tempfile::tempdir().unwrap();
    icacls(dir.path(), &["/grant", "*S-1-5-32-545:(OI)(CI)R"]);
    let path = dir.path().join("app.p8");
    let key = AppKey::open_or_create(&path).unwrap();
    let only_user = |path: &std::path::Path| {
        let list = icacls(path, &[]).to_lowercase();
        let entries: Vec<_> = list.matches(":(").collect();
        assert_eq!(entries.len(), 3, "{list}");
        assert!(list.contains(&format!("{user}:(f)")), "{list}");
        assert!(ph_identity::private::exposed(path, "it").is_none());
    };
    only_user(&path);
    only_user(&dir.path().join("app.p8.lock"));
    assert_eq!(AppKey::open_or_create(&path).unwrap().did(), key.did());
    let key = AppKey::rotate(&path).unwrap();
    only_user(&path);

    // Administrators can read every file anyway. Other readers cannot stay.
    icacls(&path, &["/grant", "*S-1-5-32-544:F"]);
    assert_eq!(AppKey::open_or_create(&path).unwrap().did(), key.did());
    icacls(&path, &["/grant", "*S-1-1-0:R"]);
    assert!(matches!(
        AppKey::open_or_create(&path),
        Err(IdentityError::Permissions(_))
    ));
    assert!(matches!(
        AppKey::rotate(&path),
        Err(IdentityError::Permissions(_))
    ));
}

#[test]
fn carrier_signature_and_authority_are_independent() {
    let key = AppKey::generate();
    let caller = account(&key);
    let header = key.bearer(WALLET, "eip155", 1, NOW, 60, None).unwrap();
    let candidate = verify_bearer(&header, NOW, &TokenRules::default()).unwrap();
    assert_eq!(candidate.subject(), caller.subject());
    let registry = Credentials::default();
    assert!(matches!(
        registry.authenticate(&header, NOW, &TokenRules::default()),
        Err(IdentityError::NotAdmitted)
    ));
    let mut wrong = caller.clone();
    wrong.chain_id = 42;
    registry.grant(&wrong, None).unwrap();
    assert!(!registry.is_authorized(&caller, NOW).unwrap());
    wrong = caller.clone();
    wrong.network_id = "other".into();
    registry.grant(&wrong, None).unwrap();
    assert!(!registry.is_authorized(&caller, NOW).unwrap());
    wrong = caller.clone();
    wrong.app_key = AppKey::generate().did().into();
    registry.grant(&wrong, None).unwrap();
    assert!(!registry.is_authorized(&caller, NOW).unwrap());
    let mut lower = caller.clone();
    lower.address = lower.address.to_lowercase();
    registry.grant(&lower, Some(NOW + 30)).unwrap();
    assert_eq!(
        registry
            .authenticate(&header, NOW + 29, &TokenRules::default())
            .unwrap(),
        candidate
    );
    assert!(!registry.is_authorized(&candidate, NOW + 30).unwrap());
    registry.grant(&caller, None).unwrap();
    assert!(!registry.is_authorized(&candidate, NOW + 60).unwrap());
    assert!(registry.revoke(&caller).unwrap());
    assert!(!registry.revoke(&caller).unwrap());
    assert!(!registry.is_authorized(&candidate, NOW).unwrap());
}

#[test]
fn revocation_is_observed_by_existing_readers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bindings.json");
    let writer = Credentials::open_or_create(&path).unwrap();
    let subscriber = Credentials::open_or_create(&path).unwrap();
    let user = account(&AppKey::generate());
    writer.grant(&user, None).unwrap();
    assert!(subscriber.is_authorized(&user, NOW).unwrap());
    writer.revoke(&user).unwrap();
    assert!(!subscriber.is_authorized(&user, NOW).unwrap());
}

/// Two changes can share the size and the time of the file.
#[test]
fn a_change_with_the_same_size_and_time_is_observed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bindings.json");
    let db = Credentials::open_or_create(&path).unwrap();
    let [user, other] = [0, 1].map(|_| account(&AppKey::generate()));
    db.grant(&user, None).unwrap();
    assert!(db.is_authorized(&user, NOW).unwrap());
    let before = fs::metadata(&path).unwrap();
    let replaced = fs::read_to_string(&path)
        .unwrap()
        .replace(&user.app_key, &other.app_key);
    let mut file = fs::OpenOptions::new().write(true).open(&path).unwrap();
    std::io::Write::write_all(&mut file, replaced.as_bytes()).unwrap();
    file.set_modified(before.modified().unwrap()).unwrap();
    let after = fs::metadata(&path).unwrap();
    assert_eq!(before.len(), after.len());
    assert_eq!(before.modified().unwrap(), after.modified().unwrap());
    assert!(!db.is_authorized(&user, NOW).unwrap());
    assert!(db.is_authorized(&other, NOW).unwrap());
}

#[test]
fn websocket_rechecks_do_not_treat_bad_authorization_as_anonymous() {
    let client = AppKey::generate();
    let user = account(&client);
    let header = client.bearer(WALLET, "eip155", 1, NOW, 60, None).unwrap();
    let db = Credentials::default();
    assert_eq!(
        db.authenticate_websocket(&json!({}), NOW, &TokenRules::default())
            .unwrap(),
        None
    );
    let params = json!({"authorization":header});
    assert!(
        db.authenticate_websocket(&params, NOW, &TokenRules::default())
            .is_err()
    );
    db.grant(&user, None).unwrap();
    let connected = db
        .authenticate_websocket(&params, NOW, &TokenRules::default())
        .unwrap()
        .unwrap();
    assert!(db.is_authorized(&connected, NOW + 1).unwrap());
    db.revoke(&user).unwrap();
    assert!(!db.is_authorized(&connected, NOW + 2).unwrap());
    for bad in [
        json!({"authorization":false}),
        json!({"authorization":"malformed"}),
        json!({"Authorization":header,"authorization":header}),
        json!([]),
    ] {
        assert!(
            db.authenticate_websocket(&bad, NOW, &TokenRules::default())
                .is_err()
        );
    }
}

#[test]
fn jwt_dates_audience_and_shape_are_enforced() {
    let key = AppKey::generate();
    let header = key
        .bearer(WALLET, "eip155", 1, NOW, 30, Some("host"))
        .unwrap();
    assert!(verify_bearer(&header, NOW, &TokenRules::audience("host")).is_ok());
    for (time, rules) in [
        (NOW, TokenRules::default()),
        (NOW, TokenRules::audience("other")),
        (NOW - 400, TokenRules::audience("host")),
        (NOW + 30, TokenRules::audience("host")),
    ] {
        assert!(verify_bearer(&header, time, &rules).is_err());
    }
    assert!(key.bearer(WALLET, "eip155", 1, NOW, 0, None).is_err());
    assert!(
        key.bearer(WALLET, "eip155", 1, NOW, u64::MAX, None)
            .is_err()
    );
    assert!(key.bearer("", "eip155", 1, NOW, 1, None).is_err());
    assert!(key.bearer(WALLET, "eip155", 0, NOW, 1, None).is_err());
    let (prefix, token) = header.split_once(' ').unwrap();
    let parts: Vec<_> = token.split('.').collect();
    let mut edit = payload(token);
    edit["vc"]["credentialSubject"]["address"] = json!("0xother");
    let changed = URL_SAFE_NO_PAD.encode(edit.to_string());
    for invalid in [
        String::new(),
        token.to_string(),
        format!("Basic {token}"),
        format!("{prefix}  {token}"),
        format!("{header}\n"),
        format!("{header}="),
        format!("{header}."),
        format!("Bearer {}.{changed}.{}", parts[0], parts[2]),
        format!(
            "Bearer {}.{}.{}",
            URL_SAFE_NO_PAD.encode(r#"{"typ":"JWT","alg":"none"}"#),
            parts[1],
            parts[2]
        ),
        format!("Bearer {}", "a".repeat(16 * 1024 + 1)),
    ] {
        assert!(verify_bearer(&invalid, NOW, &TokenRules::audience("host")).is_err());
    }
}

#[test]
fn a_token_from_a_clock_that_is_ahead_is_accepted_and_ends_on_time() {
    let key = AppKey::generate();
    let rules = TokenRules::default();
    // The time of issue is `ahead` seconds after the time of the server.
    let check = |ahead: i64, lifetime: u64| {
        let header = key
            .bearer(WALLET, "eip155", 1, NOW + ahead, lifetime, None)
            .unwrap();
        verify_bearer(&header, NOW, &rules)
    };
    for ahead in [0, 5, 290, 300] {
        assert!(check(ahead, 60).is_ok(), "{ahead}");
    }
    for ahead in [301, 400] {
        assert!(matches!(check(ahead, 60), Err(IdentityError::Time)));
    }
    assert!(matches!(check(-61, 60), Err(IdentityError::Time)));
    let starts = |ahead: i64| {
        let header = key.bearer(WALLET, "eip155", 1, NOW, 600, None).unwrap();
        let token = header.trim_start_matches("Bearer ");
        let mut claims = payload(token);
        claims["nbf"] = json!(NOW + ahead);
        let (head, _) = token.split_once('.').unwrap();
        let signed = format!("{head}.{}", URL_SAFE_NO_PAD.encode(claims.to_string()));
        let signature: Signature = key.signing_key().sign(signed.as_bytes());
        let signature = URL_SAFE_NO_PAD.encode(signature.to_bytes());
        verify_bearer(&format!("Bearer {signed}.{signature}"), NOW, &rules)
    };
    assert!(starts(300).is_ok());
    assert!(matches!(starts(301), Err(IdentityError::Time)));
    // The allowance adds nothing to the longest time.
    let week = u64::from(TokenRules::DEFAULT_MAX_SECONDS);
    assert!(check(290, week).is_ok());
    assert!(matches!(
        check(290, week + 60),
        Err(IdentityError::TooLong(_))
    ));
}

#[test]
fn a_token_ends_within_the_longest_allowed_time() {
    let key = AppKey::generate();
    let bearer = |seconds| key.bearer(WALLET, "eip155", 1, NOW, seconds, None).unwrap();
    let week = u64::from(TokenRules::DEFAULT_MAX_SECONDS);
    let default = TokenRules::default();
    assert!(verify_bearer(&bearer(week), NOW, &default).is_ok());
    // The clock of the client is a minute ahead. The SDK leaves out the time
    // of issue, so the token only looks longer.
    assert!(verify_bearer(&bearer(week + 60), NOW, &default).is_ok());
    assert!(matches!(
        verify_bearer(&bearer(week * 2), NOW, &default),
        Err(IdentityError::TooLong(_))
    ));
    let short = TokenRules {
        max_seconds: 60,
        ..Default::default()
    };
    assert!(verify_bearer(&bearer(60), NOW, &short).is_ok());
    assert!(verify_bearer(&bearer(600), NOW, &short).is_err());
}

#[test]
fn a_token_can_name_the_address_of_the_server_and_no_other() {
    let key = AppKey::generate();
    let accepts = |address: Option<&str>, audience: Option<&str>| {
        let rules = TokenRules {
            address: address.map(str::to_owned),
            ..Default::default()
        };
        let header = key.bearer(WALLET, "eip155", 1, NOW, 30, audience).unwrap();
        verify_bearer(&header, NOW, &rules).is_ok()
    };
    let root = "https://a.example.org";
    let mounted = "https://a.example.org/team";
    for (address, audience) in [
        (root, "https://a.example.org"),
        (root, "https://a.example.org/"),
        (root, "https://a.example.org/graphql/r"),
        (root, "https://a.example.org/attachments/reservations"),
        (mounted, "https://a.example.org/team"),
        (mounted, "https://a.example.org/team/graphql/r"),
    ] {
        assert!(accepts(Some(address), Some(audience)), "{audience}");
        assert!(!accepts(None, Some(audience)), "{audience}");
    }
    for (address, audience) in [
        (root, "https://b.example.org/graphql/r"),
        (root, "https://a.example.org.evil.example/graphql/r"),
        (root, "https://a.example.org:8443/graphql/r"),
        (root, "http://a.example.org/graphql/r"),
        (root, "https://a.example.org/team/graphql/r"),
        (mounted, "https://a.example.org/graphql/r"),
        (mounted, "https://a.example.org/team2/graphql/r"),
        (root, "a.example.org"),
    ] {
        assert!(!accepts(Some(address), Some(audience)), "{audience}");
    }
    assert!(accepts(Some(root), None) && accepts(None, None));
}

#[test]
fn sdk_proofs_support_omitted_domain_and_reject_changed_claims() {
    let data = fixture();
    let now = data["now"].as_i64().unwrap();
    let header = data["bearer"].as_str().unwrap();
    let proof = &payload(statement(&data["action"]))["prf"];
    let granted = verify_credential(proof, now).unwrap();
    let mut omitted = proof.clone();
    omitted["proof"].as_object_mut().unwrap().remove("eip712");
    assert_eq!(verify_credential(&omitted, now).unwrap(), granted);
    let registry = Credentials::default();
    registry.grant_credential(proof, now).unwrap();
    let caller = registry
        .authenticate(header, now, &TokenRules::audience("reactor"))
        .unwrap();
    assert!(caller.same_binding(&granted));
    // The SDK creates such a token for a call without `expiresIn`.
    assert!(matches!(
        registry.authenticate(
            data["undated"].as_str().unwrap(),
            now,
            &TokenRules::default()
        ),
        Err(IdentityError::Unlimited)
    ));
    let mut session = caller.clone();
    session.expires_at = None;
    assert!(
        !registry
            .is_authorized(&session, granted.expires_at.unwrap())
            .unwrap()
    );
    assert!(verify_credential(proof, granted.expires_at.unwrap()).is_err());
    assert_eq!(verify_issued_credential(proof).unwrap(), granted);
    for (path, value) in [
        ("/proof/eip712/domain/chainId", json!(137)),
        ("/proof/eip712/domain/version", json!("2")),
        ("/proof/proofValue", json!("0x00")),
        ("/issuer/ethereumAddress", json!(WALLET)),
        ("/credentialSubject/id", json!(AppKey::generate().did())),
        ("/credentialSubject/app", json!("changed")),
        ("/issuanceDate", json!("malformed")),
        ("/id", json!("urn:uuid:changed")),
    ] {
        let mut changed = proof.clone();
        *changed.pointer_mut(path).unwrap() = value;
        assert!(
            verify_issued_credential(&changed).is_err(),
            "accepted changed {path}"
        );
    }
}

#[test]
fn current_transport_and_issued_proof_replay_have_separate_lifetimes() {
    let data = fixture();
    let mut action = data["action"].clone();
    let proof = &payload(statement(&action))["prf"];
    let issued = IssuedCredentials::default();
    let person = verify_issued_credential(proof).unwrap();
    assert!(!person.matches_action(&action));
    // Emulate the caller's already-verified ordinary action identity.
    action["context"]["signer"]["app"]["key"] = json!(person.app_key);
    action["context"]["signer"]["signatures"] = json!([]);
    assert!(!person.matches_action(&action));
    action["context"]["signer"]["signatures"] =
        json!([["100", person.app_key, "v2:hash", "", "signature"]]);
    assert!(person.matches_action(&action));
    assert!(issued.authorize_action(&action).is_err());
    issued.record(proof).unwrap();
    assert!(
        issued
            .authorize_action(&action)
            .unwrap()
            .same_binding(&person)
    );
    let transport = Credentials::default();
    assert!(
        transport
            .authorize_action(&action, data["now"].as_i64().unwrap())
            .is_err()
    );
    action["context"]["signer"]["user"]["chainId"] = json!(10);
    assert!(issued.authorize_action(&action).is_err());
}

#[test]
fn delegated_actions_bind_signer_resource_environment_and_time() {
    let data = fixture();
    let action = &data["action"];
    let host = data["environment"].as_str().unwrap();
    let proof = verify_delegated_action(action, Some(host))
        .unwrap()
        .unwrap();
    assert_eq!(proof.environment, host);
    assert_eq!(proof.person, action["context"]["signer"]["user"]["address"]);
    assert!(proof.subject_did.starts_with("did:pkh:eip155:1:"));
    assert_eq!(proof.resource, "sample/workflow:123");
    assert_eq!(
        verify_delegated_action(action, None).unwrap(),
        Some(proof.clone())
    );
    assert!(verify_delegated_action(action, Some("wrong-host")).is_err());
    let jwt = statement(action);
    assert!(
        verify_bearer(
            &format!("Bearer {jwt}"),
            proof.issued_at,
            &TokenRules::default()
        )
        .is_err()
    );
    let mut signer = verify_issued_credential(&payload(jwt)["prf"]).unwrap();
    signer.app_key = proof.delegate.clone();
    let check = |when| verify_delegation(jwt, &signer, "PUBLISH_WORKFLOW", when, None);
    assert!(check(proof.issued_at - 301).is_err());
    assert!(check(proof.issued_at - 300).is_ok());
    assert!(check(proof.expires_at - 1).is_ok());
    assert!(check(proof.expires_at).is_err());
    let tuples = &action["context"]["signer"]["signatures"];
    assert_eq!(tuples[1][3], delegation_binding(jwt));
    let mut wire = action.clone();
    wire["context"]["signer"]["signatures"] = Value::Array(
        tuples
            .as_array()
            .unwrap()
            .iter()
            .map(|tuple| {
                Value::String(
                    tuple
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|field| field.as_str().unwrap())
                        .collect::<Vec<_>>()
                        .join(", "),
                )
            })
            .collect(),
    );
    assert_eq!(
        verify_delegated_action(&wire, Some(host)).unwrap(),
        Some(proof)
    );
}

#[test]
fn malformed_or_stripped_delegations_never_fall_back_to_ordinary_trust() {
    let data = fixture();
    let action = &data["action"];
    let tuples = &action["context"]["signer"]["signatures"];
    for (path, value) in [
        ("/type", json!("DELETE_DOCUMENT")),
        ("/context/signer/user/address", json!(WALLET)),
        ("/context/signer/user/networkId", json!("other")),
        ("/context/signer/user/chainId", json!(10)),
        ("/context/signer/app/key", json!(AppKey::generate().did())),
        ("/context/signer/signatures/0/1", json!("other")),
        ("/context/signer/signatures/0/3", json!("changed")),
        ("/context/signer/signatures/1/3", json!("")),
        ("/context/signer/signatures/1/0", json!("invalid")),
        ("/context/signer/signatures", json!([tuples[1]])),
        ("/context/signer/signatures", json!([tuples[0]])),
        (
            "/context/signer/signatures",
            json!([tuples[0], tuples[0], tuples[1]]),
        ),
        ("/context/signer/signatures", json!(["malformed"])),
    ] {
        let mut changed = action.clone();
        *changed.pointer_mut(path).unwrap() = value;
        assert!(
            verify_delegated_action(&changed, None).is_err(),
            "accepted changed {path}"
        );
    }
    let with = |signatures: Value| {
        let mut changed = action.clone();
        changed["context"]["signer"]["signatures"] = signatures;
        verify_delegated_action(&changed, None)
    };
    let mut ordinary = tuples[1].clone();
    ordinary[3] = json!("");
    // The content of the entries decides, and not their number.
    assert_eq!(with(json!([ordinary])).unwrap(), None);
    assert_eq!(with(json!([ordinary, ordinary])).unwrap(), None);
    assert_eq!(with(json!(["a, b, c, d, e", ordinary])).unwrap(), None);
    assert!(
        with(json!([ordinary, tuples[0], tuples[1]]))
            .unwrap()
            .is_some()
    );
    assert!(with(json!([tuples[0], ordinary])).is_err());
    assert!(with(json!([ordinary, tuples[1]])).is_err());
    assert!(with(json!(["dlg1", ordinary])).is_err());
    assert!(with(json!([["dlg1"], ordinary])).is_err());
    assert!(with(json!([])).is_err());
}
