use crate::{DocumentKey, Operation, digest, validate_name};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub type Supports = BTreeMap<String, Vec<u32>>;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub format: u32,
    pub sequence: i64,
    pub protocols: Supports,
    #[serde(default)]
    pub features: Supports,
    pub revision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_key: Option<String>,
    /// The largest request that this side accepts, if it is smaller than an
    /// ordinary push. It is not part of the revision, because two addresses of
    /// one server can differ. A TypeScript peer ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_request_bytes: Option<usize>,
    /// What a client knows of its channel, in a touch. Like the next one, it is
    /// not part of the revision, and a TypeScript peer ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub positions: Option<Positions>,
    /// The server has an older copy of its data than the client knows, in the
    /// answer to a touch.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub older_copy: bool,
    /// In a touch: the client asks for a page before it confirms the last one.
    /// In the answer: the server then leaves out what the client has received.
    /// Like the ones before, it is not part of the revision.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reads_ahead: bool,
}
/// The last position that a client received, and the last one that the server
/// confirmed to it.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Positions {
    pub received: u64,
    pub confirmed: u64,
}

impl Manifest {
    pub fn new(sequence: i64, app_key: Option<String>) -> Self {
        let mut result = Self {
            format: 1,
            sequence,
            app_key,
            max_request_bytes: None,
            positions: None,
            older_copy: false,
            reads_ahead: false,
            revision: String::new(),
            protocols: Supports::from([
                ("base-reducer".into(), vec![3]),
                ("signature".into(), vec![2]),
            ]),
            features: Supports::new(),
        };
        result.refresh();
        result
    }
    fn revision(&self) -> String {
        digest(
            &json!({"protocols":self.protocols,"features":self.features,"sequence":self.sequence}),
        )
        .expect("version maps contain only integers and string keys")
    }
    pub fn refresh(&mut self) {
        for versions in self
            .protocols
            .values_mut()
            .chain(self.features.values_mut())
        {
            versions.sort_unstable();
            versions.dedup();
        }
        self.revision = self.revision();
    }
    pub fn check(&self) -> Result<()> {
        ensure!(
            self.format >= 1 && self.sequence.abs_diff(0) <= 9_007_199_254_740_991,
            "invalid manifest format or sequence"
        );
        ensure!(
            self.revision == self.revision(),
            "invalid manifest revision"
        );
        Ok(())
    }
    pub fn supports(&self, protocol: &str, version: u32) -> bool {
        self.protocols
            .get(protocol)
            .is_some_and(|v| v.contains(&version))
    }
    pub fn held(&self, versions: &Value) -> Option<HoldReason> {
        for protocol in ["base-reducer", "signature", "document-purge"] {
            if let Some(n) = versions[protocol].as_u64() {
                let version = u32::try_from(n).unwrap_or(u32::MAX);
                if !self.supports(protocol, version) {
                    return Some(HoldReason {
                        protocol: protocol.to_string(),
                        version,
                        peer_supports: self.protocols.get(protocol).cloned().unwrap_or_default(),
                    });
                }
            }
        }
        None
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HoldReason {
    pub protocol: String,
    pub version: u32,
    pub peer_supports: Vec<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Filter {
    pub document_id: Vec<String>,
    pub scope: Vec<String>,
    pub branch: String,
}
impl Filter {
    pub fn all(branch: &str) -> Self {
        Self {
            branch: branch.into(),
            scope: vec![],
            document_id: vec![],
        }
    }
    pub fn matches(&self, key: &DocumentKey, scope: &str) -> bool {
        self.branch == key.branch
            && (self.document_id.is_empty() || self.document_id.contains(&key.document_id))
            && (self.scope.is_empty() || self.scope.iter().any(|s| s == scope))
    }
    pub fn check(&self) -> Result<()> {
        validate_name(&self.branch)?;
        for name in self.document_id.iter().chain(&self.scope) {
            validate_name(name)?
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Touch {
    pub id: String,
    pub name: String,
    pub collection_id: String,
    pub filter: Filter,
    pub since_timestamp_utc_ms: String,
    pub manifest: Option<Manifest>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Touched {
    pub success: bool,
    pub ack_ordinal: u64,
    pub manifest: Option<Manifest>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Coordinates {
    pub document_id: String,
    pub document_type: String,
    pub branch: String,
    pub scope: String,
    pub ordinal: u64,
}
impl Coordinates {
    pub fn key(&self) -> DocumentKey {
        DocumentKey::new(&self.document_id, &self.branch)
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Row {
    pub context: Coordinates,
    pub operation: Operation,
}
impl Row {
    pub fn check(&self) -> Result<()> {
        self.check_target()?;
        self.operation.validate(&self.context.key())
    }
    /// Everything of `check` but the comparison of the times. A receiver can
    /// refuse that operation and apply the rest of the page.
    pub fn check_target(&self) -> Result<()> {
        let c = &self.context;
        ensure!(
            c.scope == self.operation.action.scope,
            "operation scope mismatch"
        );
        ensure!(c.ordinal <= i32::MAX as u64, "ordinal exceeds GraphQL Int");
        validate_name(&c.document_type)?;
        self.operation.validate_target(&c.key())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChannelMeta {
    pub id: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EnvelopeType {
    Operations,
    Ack,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Envelope {
    #[serde(rename = "type")]
    pub kind: EnvelopeType,
    pub channel_meta: ChannelMeta,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operations: Option<Vec<Row>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub depends_on: Option<Vec<String>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Transported<'a> {
    #[serde(rename = "type")]
    kind: &'a EnvelopeType,
    channel_meta: &'a ChannelMeta,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "transported_rows"
    )]
    operations: Option<&'a [Row]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    key: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    depends_on: Option<&'a [String]>,
}
#[derive(Serialize)]
struct TransportedRow<'a> {
    context: &'a Coordinates,
    operation: Value,
}
fn transported_rows<S: Serializer>(rows: &Option<&[Row]>, to: S) -> Result<S::Ok, S::Error> {
    to.collect_seq(rows.iter().copied().flatten().map(|row| TransportedRow {
        context: &row.context,
        operation: crate::graphql_operation(&row.operation),
    }))
}

impl Envelope {
    /// Wire projection shared by GraphQL and structured-clone channels. It
    /// copies one operation at a time.
    pub fn transport(&self) -> impl Serialize {
        Transported {
            kind: &self.kind,
            channel_meta: &self.channel_meta,
            operations: self.operations.as_deref(),
            cursor: self.cursor.as_ref(),
            key: self.key.as_deref(),
            depends_on: self.depends_on.as_deref(),
        }
    }
    pub fn transport_value(&self) -> Value {
        json!(self.transport())
    }
    pub fn rows(&self) -> &[Row] {
        self.operations.as_deref().unwrap_or_default()
    }
    pub fn operations(
        channel: &str,
        key: String,
        dependencies: Vec<String>,
        rows: Vec<Row>,
    ) -> Self {
        Self {
            kind: EnvelopeType::Operations,
            channel_meta: ChannelMeta { id: channel.into() },
            operations: Some(rows),
            key: Some(key),
            depends_on: Some(dependencies),
            cursor: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Refusal {
    pub document_id: String,
    pub branch: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Poll {
    pub channel_id: String,
    pub outbox_ack: u64,
    pub outbox_latest: u64,
    pub manifest_revision: Option<String>,
    #[serde(default)]
    pub refusals: Option<Vec<Refusal>>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page {
    pub envelopes: Vec<Envelope>,
    pub ack_ordinal: u64,
    pub has_more: bool,
    pub manifest_revision: Option<String>,
    pub peer_manifest_revision: Option<String>,
    #[serde(default)]
    pub dead_letters: Vec<Value>,
}

/// The place of a drive that nobody has yet, among this many. Each router of
/// Powerhouse selects the same one. JavaScript's charCodeAt walks UTF-16 units, including surrogate pairs.
pub fn bucket(key: &str, size: usize) -> Result<usize> {
    ensure!(size > 0, "empty placement pool");
    let hash = key.encode_utf16().fold(0x811c9dc5_u32, |h, c| {
        (h ^ u32::from(c)).wrapping_mul(0x01000193)
    });
    Ok(hash as usize % size)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_peer_gets_the_envelope_without_the_context_of_an_action() {
        let row = |context: Value| {
            let operation = json!({"id":"o","index":0,"skip":0,"timestampUtcMs":"0","hash":"h",
                "error":"failed","errorCode":"CODE","errorName":"Name","action":{
                "id":"a","type":"T","scope":"global","timestampUtcMs":"0","input":{},"context":context}});
            json!({"operation":operation,"context":{"documentId":"d","documentType":"t",
                "scope":"global","branch":"main","ordinal":3}})
        };
        let signer = json!({"user":{"address":"0x","networkId":"eip155","chainId":1},
            "app":{"name":"n","key":"k"},"signatures":[]});
        let sent = json!([
            row(json!({"signer":signer,"prevOpHash":"p"})),
            row(json!({}))
        ]);
        let mut expected = sent.clone();
        for row in expected.as_array_mut().unwrap() {
            let operation = row["operation"].as_object_mut().unwrap();
            operation.remove("errorCode");
            operation.remove("errorName");
        }
        let context = &mut expected[0]["operation"]["action"]["context"];
        context.as_object_mut().unwrap().remove("prevOpHash");
        let rows = serde_json::from_value(sent).unwrap();
        let mut envelope = Envelope::operations("c", "k".into(), vec!["j".into()], rows);
        let mut value = json!({"type":"OPERATIONS","channelMeta":{"id":"c"},
            "operations":expected,"key":"k","dependsOn":["j"]});
        assert_eq!(envelope.transport_value(), value);
        assert_eq!(json!(envelope.transport()), value);
        envelope.operations = None;
        value.as_object_mut().unwrap().remove("operations");
        assert_eq!(envelope.transport_value(), value);
    }

    #[test]
    fn pins_capabilities_not_display_key() {
        let mut m = Manifest::new(1, None);
        let before = m.revision.clone();
        m.app_key = Some("informational".into());
        m.check().unwrap();
        m.protocols.remove("signature");
        assert!(m.check().is_err());
        m.refresh();
        assert_ne!(before, m.revision);
        assert_eq!(m.held(&crate::protocols()).unwrap().protocol, "signature");
    }
}
