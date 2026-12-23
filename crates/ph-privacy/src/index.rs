use crate::{Privacy, scan};
use anyhow::{Result, ensure};
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use ph_extensions::{Delivery, Processor};
use ph_sdk::{DOCUMENT, Reactor};
use ph_store::Commit;
use serde_json::{Value, json};
use sha2::Sha256;
use std::{collections::BTreeSet, sync::Arc};
use zeroize::Zeroizing;
const SUBJECTS: &str = "privacy.subjects";
const BY_DOCUMENT: &str = "privacy.by-document";

#[derive(Clone)]
pub struct Secret(Arc<Zeroizing<Vec<u8>>>);

impl Secret {
    pub fn new(bytes: impl AsRef<[u8]>) -> Result<Self> {
        ensure!(
            bytes.as_ref().len() >= 32,
            "DeploymentSecretError: expected at least 32 bytes"
        );
        Ok(Self(Arc::new(Zeroizing::new(bytes.as_ref().to_vec()))))
    }
    pub fn subject_hash(&self, id: &str) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.0).expect("HMAC key length");
        mac.update(id.to_lowercase().as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }
    /// The text with a keyed hash for each address and key of a user.
    pub(crate) fn hide_identifiers(&self, text: &str) -> String {
        let mut out = String::new();
        let mut rest = text;
        while let Some(next) = rest.chars().next() {
            let length = identifier(rest);
            if length > 0 {
                out.push_str("hmac:");
                out.push_str(&self.subject_hash(&rest[..length]));
                rest = &rest[length..];
            } else {
                out.push(next);
                rest = &rest[next.len_utf8()..];
            }
        }
        out
    }
}
/// The length of the address or the key at the start of the text.
fn identifier(text: &str) -> usize {
    if let Some(address) = text.strip_prefix("0x") {
        let digits = address.bytes().take(40).filter(u8::is_ascii_hexdigit);
        return if digits.count() == 40 { 42 } else { 0 };
    }
    let Some(key) = text.strip_prefix("did:key:z") else {
        return 0;
    };
    let length = key.bytes().take_while(u8::is_ascii_alphanumeric).count();
    if length > 0 {
        text.len() - key.len() + length
    } else {
        0
    }
}

pub fn header_did(key: &Value) -> Option<String> {
    if key["kty"] != "EC" || key["crv"] != "P-256" {
        return None;
    }
    let x = URL_SAFE_NO_PAD.decode(key["x"].as_str()?).ok()?;
    let y = URL_SAFE_NO_PAD.decode(key["y"].as_str()?).ok()?;
    if x.len() != 32 || y.len() != 32 {
        return None;
    }
    let mut compressed = vec![0x80, 0x24, 2 + (y[31] & 1)];
    compressed.extend(x);
    Some(format!(
        "did:key:z{}",
        bs58::encode(compressed).into_string()
    ))
}

fn literal(value: &str) -> bool {
    (value.len() == 42
        && value
            .get(0..2)
            .is_some_and(|s| s.eq_ignore_ascii_case("0x"))
        && value[2..].bytes().all(|c| c.is_ascii_hexdigit()))
        || value
            .strip_prefix("did:key:z")
            .is_some_and(|s| !s.is_empty() && bs58::decode(s).into_vec().is_ok())
}
fn operands(v: &Value, out: &mut Vec<String>) {
    match v {
        Value::Array(values) => values.iter().for_each(|item| operands(item, out)),
        Value::Object(fields) => {
            if let Some(id) = v["lit"].as_str().filter(|s| literal(s)) {
                out.push(id.into());
            }
            for (name, value) in fields {
                if matches!(
                    name.as_str(),
                    "eq" | "ne"
                        | "lt"
                        | "lte"
                        | "gt"
                        | "gte"
                        | "in"
                        | "notIn"
                        | "exists"
                        | "and"
                        | "or"
                        | "not"
                ) {
                    operands(value, out);
                }
            }
        }
        _ => {}
    }
}
fn grant(v: &Value, out: &mut Vec<String>) {
    if let Some(id) = v["principal"]["address"].as_str() {
        out.push(id.to_owned());
    }
    operands(&v["principal"]["match"], out);
    operands(&v["where"], out);
}

pub(crate) struct Subjects {
    reactor: Reactor,
    secret: Secret,
    revision: String,
}
impl Subjects {
    pub fn new(reactor: Reactor, secret: Secret) -> Self {
        Self {
            reactor,
            revision: secret.subject_hash("privacy.index/1"),
            secret,
        }
    }
    async fn remove(&self, id: &str, batch: &mut Commit) -> Result<()> {
        let prefix = format!("{}/", URL_SAFE_NO_PAD.encode(id));
        for chunk in scan(&self.reactor, BY_DOCUMENT, &prefix).await?.chunks(256) {
            for entry in chunk {
                if let Some(key) = entry.value.as_str() {
                    batch.delete(SUBJECTS, key);
                }
                batch.delete(BY_DOCUMENT, &entry.key);
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Processor for Subjects {
    fn name(&self) -> &str {
        "privacy.subjects"
    }
    fn revision(&self) -> &str {
        &self.revision
    }
    async fn process(&self, delivery: &Delivery, _: &mut Value, batch: &mut Commit) -> Result<()> {
        let id = &delivery.key.document_id;
        let Some(event) = &delivery.event else {
            return self.remove(id, batch).await;
        };
        let op = &event.payload["operation"];
        let action = &op["action"];
        let input = &action["input"];
        let signer = &action["context"]["signer"];
        let mut mentions = BTreeSet::<(String, String)>::new();
        let mut add = |identifier: Option<&str>, role: &str| {
            if let Some(value) = identifier.filter(|s| !s.is_empty()) {
                mentions.insert((self.secret.subject_hash(value), role.into()));
            }
        };
        add(signer["user"]["address"].as_str(), "signer");
        let key = signer["app"]["key"].as_str();
        add(key, "app-key");
        let mut named = vec![];
        match action["type"].as_str() {
            Some("CREATE_DOCUMENT") => add(
                header_did(&input["signing"]["publicKey"]).as_deref(),
                "header-key",
            ),
            Some("INITIALIZE_AUTH") => {
                for g in input["grants"].as_array().into_iter().flatten() {
                    grant(g, &mut named);
                }
                if op["error"].is_null()
                    && op["deniedReason"].is_null()
                    && let Some(key) = key
                {
                    let history = self.reactor.history(&delivery.key).await?;
                    if let Some(first) = history.stream(DOCUMENT).first()
                        && ph_policy::is_document_creator(
                            &first.action.input["signing"]["publicKey"],
                            key,
                        )
                    {
                        add(Some(key), "creator");
                    }
                }
            }
            Some("SET_GRANT") => grant(&input["grant"], &mut named),
            Some("ADD_MEMBER" | "REMOVE_MEMBER")
                if event.payload["documentType"] == ph_policy::GROUP_DOCUMENT_TYPE =>
            {
                add(input["address"].as_str(), "named");
            }
            _ => {}
        }
        for s in named {
            add(Some(&s), "named");
        }
        if mentions.is_empty() || self.reactor.store().is_purged(id).await? {
            return Ok(());
        }
        let doc = URL_SAFE_NO_PAD.encode(id);

        batch.guard(ph_sdk::reactor::PURGED, id, 0);
        for (hash, role) in mentions {
            let key = format!("{hash}/{role}/{doc}");
            let old = self.reactor.store().get(SUBJECTS, &key).await?;
            let mut value=old.value.unwrap_or_else(||json!({
                "documentId":id,"role":role,"firstOrdinal":event.ordinal,"lastOrdinal":event.ordinal
            }));
            value["lastOrdinal"] = json!(
                value["lastOrdinal"]
                    .as_u64()
                    .unwrap_or(0)
                    .max(event.ordinal)
            );
            batch
                .guard(SUBJECTS, &key, old.revision)
                .put(SUBJECTS, &key, value)
                .put(BY_DOCUMENT, format!("{doc}/{hash}/{role}"), json!(key));
        }

        Ok(())
    }
}
impl Privacy {
    /// Run with other hosts stopped when rotating the deployment secret.
    pub async fn rebuild_index(&self) -> Result<()> {
        let _guard = self.lock.lock().await;
        self.index.reset().await?;
        for ns in [SUBJECTS, BY_DOCUMENT] {
            for chunk in scan(&self.host.reactor, ns, "").await?.chunks(256) {
                let mut batch = Commit::default();
                for row in chunk {
                    batch.delete(ns, &row.key);
                }
                self.host.reactor.store().commit(batch).await?;
            }
        }
        self.index.catch_up().await?;
        Ok(())
    }
    pub async fn disclose(&self, identifier: &str) -> Result<Value> {
        ph_wire::validate_name(identifier)?;
        let _guard = self.lock.lock().await;
        self.index.catch_up().await?;
        let hash = self.secret.subject_hash(identifier);
        let mut documents = vec![];
        for entry in scan(&self.host.reactor, SUBJECTS, &format!("{hash}/")).await? {
            if let Some(id) = entry.value["documentId"].as_str()
                && !self.host.reactor.store().is_purged(id).await?
            {
                documents.push(entry.value);
            }
        }
        let mut bound = vec![];
        let mut peers = vec![];
        let mut permissions = vec![];
        for channel in self.host.sync.channels().await? {
            if channel
                .owner
                .address
                .as_deref()
                .is_some_and(|v| v.eq_ignore_ascii_case(identifier))
            {
                bound.push(json!({"name":channel.name,"collectionId":channel.collection_id,"channelType":"gql"}));
            }
            if let Some(key) = channel
                .peer
                .and_then(|m| m.app_key)
                .filter(|v| v.eq_ignore_ascii_case(identifier))
            {
                peers.push(json!({"remoteName":channel.name,"appKey":key,"heardAtUtcMs":null}));
            }
        }
        let address = identifier.to_ascii_lowercase();
        for (id, row) in self.host.authorization()?.permission_rows() {
            let mut add = |column: &str, detail: Option<String>| {
                permissions.push(json!({
                    "documentId":id,"table":"document_permissions","column":column,"detail":detail
                }))
            };
            if row.owner.as_ref() == Some(&address) {
                add("owner", None);
            }
            if let Some(level) = row.grants.get(&address) {
                add("grants", Some(serde_json::to_string(level)?));
            }
            for (kind, users) in &row.operations {
                if users.contains(&address) {
                    add("operations", Some(serde_json::to_string(kind)?));
                }
            }
        }
        Ok(
            json!({"subjectHash":hash,"documents":documents,"boundSyncRemotes":bound,
            "peerManifests":peers,"permissions":permissions,
            "notCovered":["Free text and opaque custom inputs","External processors and other deployments","Backups, logs and attachment contents"]}),
        )
    }
}
