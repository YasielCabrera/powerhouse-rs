use crate::common;
use common::{fixture, payload, statement};
use ph_identity::{
    Claims,
    RenownSource::{Rest, Switchboard},
    TokenRules, switchboard_credentials_query, verify_bearer, verify_issued_response,
    verify_renown_response,
};
use serde_json::{Value, json};

fn account() -> (i64, Claims, Value) {
    let data = fixture();
    let now = data["now"].as_i64().unwrap();
    let claims = verify_bearer(
        data["bearer"].as_str().unwrap(),
        now,
        &TokenRules::audience("reactor"),
    )
    .unwrap();
    let proof = payload(statement(&data["action"]))["prf"].clone();
    (now, claims, proof)
}

fn row(vc: &Value) -> Value {
    let proof = &vc["proof"];
    json!({
        "documentId":"sample","credentialId":vc["id"], "context":vc["@context"], "type":vc["type"],
        "issuerId":vc["issuer"]["id"], "issuerEthereumAddress":vc["issuer"]["ethereumAddress"],
        "credentialSubjectId":vc["credentialSubject"]["id"], "credentialSubjectApp":vc["credentialSubject"]["app"],
        "credentialSchemaId":vc["credentialSchema"]["id"], "credentialSchemaType":vc["credentialSchema"]["type"],
        "issuanceDate":vc["issuanceDate"], "expirationDate":vc["expirationDate"],
        "proofVerificationMethod":proof["verificationMethod"], "proofEthereumAddress":proof["ethereumAddress"],
        "proofType":proof["type"], "proofPurpose":proof["proofPurpose"], "proofValue":proof["proofValue"],
        "proofCreated":proof["created"], "proofEip712Domain":proof["eip712"]["domain"].to_string(),
        "proofEip712PrimaryType":"VerifiableCredential", "revoked":false
    })
}

#[test]
fn rest_checks_the_binding_and_takes_the_shorter_deadline() {
    let (now, mut claims, credential) = account();
    let body = json!({"credential":credential});
    let verified = verify_renown_response(Rest, &claims, &body, now).unwrap();
    assert_eq!(verified.expires_at, claims.expires_at);
    claims.expires_at = None;
    let proof = verify_issued_response(Rest, &claims, &body).unwrap();
    assert_eq!(
        verify_renown_response(Rest, &claims, &body, now)
            .unwrap()
            .expires_at,
        proof.expires_at
    );
    assert!(verify_renown_response(Rest, &claims, &body, proof.expires_at.unwrap()).is_err());
    claims.address = "0x0000000000000000000000000000000000000000".into();
    assert!(verify_renown_response(Rest, &claims, &body, now).is_err());
    assert!(verify_issued_response(Rest, &claims, &body).is_err());
    assert!(verify_renown_response(Rest, &claims, &json!({"credential":null}), now).is_err());
}

#[test]
fn read_model_checks_status_and_binding_before_issuing_an_identity() {
    let (now, claims, credential) = account();
    let query = switchboard_credentials_query(&claims, false).unwrap();
    let expected = claims.address.to_ascii_lowercase();
    assert_eq!(
        query["variables"]["input"],
        json!({
            "driveId":format!("renown-{expected}"), "ethAddress":expected,
            "did":claims.app_key,"includeRevoked":false,
        })
    );
    let active = row(&credential);
    let body = |row| json!({"data":{"renownCredentials":[row]}});
    let verified =
        verify_renown_response(Switchboard, &claims, &body(active.clone()), now).unwrap();
    assert_eq!(verified, claims);
    let mut revoked = active.clone();
    revoked["revoked"] = json!(true);
    let historical = verify_issued_response(Switchboard, &claims, &body(revoked.clone())).unwrap();
    assert!(historical.same_binding(&claims));
    assert!(verify_renown_response(Switchboard, &claims, &body(revoked), now).is_err());
    for (field, value) in [
        ("revoked", Value::Null),
        ("credentialSubjectId", json!("wrong")),
        ("issuerEthereumAddress", json!("wrong")),
        ("proofEip712Domain", json!("not JSON")),
        ("proofValue", json!("0x00")),
        ("expirationDate", json!("malformed")),
    ] {
        let mut changed = active.clone();
        changed[field] = value;
        assert!(
            verify_renown_response(Switchboard, &claims, &body(changed), now).is_err(),
            "{field}"
        );
    }
    let mut partial = body(active);
    partial["errors"] = json!([{"message":"backend unavailable"}]);
    for bad in [json!({}), json!({"data":null}), partial] {
        assert!(verify_renown_response(Switchboard, &claims, &bad, now).is_err());
        assert!(verify_issued_response(Switchboard, &claims, &bad).is_err());
    }
}

#[cfg(all(feature = "renown-http", not(target_arch = "wasm32")))]
mod http {
    use super::*;
    use ph_identity::{IdentityError, RenownClient};
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        thread::{self, JoinHandle},
        time::Duration,
    };

    fn serve_once(body: Value) -> (String, JoinHandle<(String, String)>) {
        serve_status("200 OK", body)
    }

    fn serve_status(status: &'static str, body: Value) -> (String, JoinHandle<(String, String)>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let endpoint = format!(
            "http://{}/renown-read-model",
            listener.local_addr().unwrap()
        );
        let task = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut incoming = BufReader::new(&socket);
            let mut header = String::new();
            let mut size = 0;
            loop {
                let mut line = String::new();
                assert!(incoming.read_line(&mut line).unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_lowercase().strip_prefix("content-length:") {
                    size = value.trim().parse().unwrap();
                }
                header.push_str(&line);
            }
            let mut bytes = vec![0; size];
            incoming.read_exact(&mut bytes).unwrap();
            let encoded = body.to_string();
            write!(socket,"HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",encoded.len(),encoded).unwrap();
            (header, String::from_utf8(bytes).unwrap())
        });
        (endpoint, task)
    }

    #[test]
    fn a_missing_credential_refuses_an_old_action_and_not_a_login() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (now, claims, _) = account();
            let action = json!({"type":"EDIT","context":{"signer":{
            "user":{"address":claims.address,"chainId":1,"networkId":"eip155"},
            "app":{"name":"x","key":claims.app_key},"signatures":[format!("1, {}, v2:x, , 0x", claims.app_key)]}}});
            let missing = || serve_status("404 Not Found", json!({"error":"no credential"}));
            let (endpoint, t) = missing();
            let client = RenownClient::rest(&endpoint).unwrap();
            let old = client.authorize_issued_action(&action).await;
            assert!(matches!(old, Err(IdentityError::NotAdmitted)), "{old:?}");
            t.join().unwrap();
            // The credential of a login can still arrive, so this can be retried.
            let (endpoint, t) = missing();
            let client = RenownClient::rest(&endpoint).unwrap();
            let login = client.recheck(&claims, now).await;
            assert!(
                matches!(login, Err(IdentityError::Unavailable)),
                "{login:?}"
            );
            t.join().unwrap();
        });
    }

    #[test]
    fn remote_authentication_sends_only_public_lookup_parameters() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (now, claims, credential) = account();
            let data = fixture();
            let bearer = data["bearer"].as_str().unwrap();
            let (endpoint, t) = serve_once(json!({"credential":credential}));
            let client = RenownClient::rest(&endpoint).unwrap();
            let verified = client
                .authenticate(bearer, now, &TokenRules::audience("reactor"))
                .await
                .unwrap();
            assert_eq!(verified, claims);
            let (request, body) = t.join().unwrap();
            assert!(request.starts_with("GET /api/auth/credential?address="));
            assert!(request.contains("chainId=1&connectId=did%3Akey%3A"));
            assert!(request.contains("&appId=did%3Akey%3A"));
            assert!(body.is_empty() && !request.to_lowercase().contains("authorization:"));
            let (endpoint, t) =
                serve_once(json!({"data":{"renownCredentials":[row(&credential)]}}));
            let client = RenownClient::switchboard(&endpoint).unwrap();
            assert_eq!(client.recheck(&claims, now).await.unwrap(), claims);
            let (request, body) = t.join().unwrap();
            assert!(request.starts_with("POST /renown-read-model "));
            assert!(!request.to_lowercase().contains("authorization:"));
            let sent: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(sent, switchboard_credentials_query(&claims, false).unwrap());
        });
    }

    #[test]
    fn only_operator_endpoints_without_embedded_credentials_are_accepted() {
        for bad in [
            "http://renown.example",
            "file:///tmp/credentials.json",
            "https://user:password@example.com",
            "https://example.com/?secret=redacted",
            "https://example.com/#test",
        ] {
            assert!(RenownClient::rest(bad).is_err());
        }
    }
}
