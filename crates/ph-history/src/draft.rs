//! PHDocument creation before its first durable write. Native, browser
//! and store-free clients use the same document ID and seed validation.
use crate::{Created, Creation};
use anyhow::{Context, Result, bail, ensure};
use ph_wire::{Action, DOCUMENT, DocumentKey, Fault};
use serde_json::{Value, json};

impl Creation {
    /// The state of a new document, with the defaults of the model for each
    /// field that is not there.
    pub fn complete_state(model: &ph_model::Model, partial: Value) -> Result<Value> {
        let mut state = Creation::shared_snapshot(model);
        state["local"] = model.initial("local").clone();
        let Value::Object(partial) = partial else {
            bail!("initialState must be an object");
        };
        for (scope, value) in partial {
            ensure!(
                matches!(scope.as_str(), "auth" | "document" | "global" | "local"),
                "unknown initial scope"
            );
            let Value::Object(fields) = value else {
                bail!("expected an initial state object");
            };
            state[&scope]
                .as_object_mut()
                .context("missing scope defaults")?
                .extend(fields);
        }
        state["document"]["version"] = json!(model.version());
        Ok(state)
    }
    /// Use an empty object for an unclaimed draft, as in the TS client.
    pub fn draft(self, model: &ph_model::Model, public_key: Value) -> Result<Value> {
        let mut options = self;
        let ty = model.id();
        // Code-first createState accepts partial scopes. Only expand new drafts.
        // Signed imports and upgrades retain their original state byte for byte.
        if let Some(partial) = options.initial_state.take() {
            options.initial_state = Some(Self::complete_state(model, partial)?);
        }
        let draft = options.unsigned(model, public_key)?;
        let op = &draft.actions[0];
        let input = &op.input;
        let state = &draft.actions[1].input["initialState"];
        let id = &draft.key.document_id;
        let mut seeds = vec![];
        for (index, original) in draft.actions.iter().enumerate() {
            // A PHDocument draft describes the unsigned document stream.
            // Saving it mints fresh actions over the final header and state.
            let mut action = original.clone();
            if index == 0 {
                action.input["name"] = json!("");
            }
            let mut seed = json!(action);
            seed["action"] = json!(action);
            seed["id"] = json!(action.operation_id(&draft.key));
            seed["hash"] = json!("");
            seed["index"] = json!(index);
            seed["skip"] = json!(0);
            seeds.push(seed);
        }
        Ok(json!({"header":{
            "id":id,"documentType":ty,"branch":draft.key.branch,
            "name":input["name"],"slug":input["slug"],"meta":input["meta"],
            "createdAtUtcIso":op.timestamp_utc_ms,"lastModifiedAtUtcIso":op.timestamp_utc_ms,
            "sig":{"nonce":input["signing"]["nonce"],"publicKey":input["signing"]["publicKey"]},
            "protocolVersions":input["protocolVersions"],"revision":{"document":0}
        },"state":state,"initialState":state,"operations":{"global":[],"local":[],"document":seeds},"clipboard":[]}))
    }
}

impl Created {
    /// Validate the identity and setup operations before deriving actions
    /// for the final, user-edited header and state. Registration, permission
    /// and reducer validation remain the responsibility of the host.
    pub fn from_draft(draft: &Value) -> Result<Self> {
        Self::read_draft(draft).map_err(|error| match Fault::of(&error) {
            Some(_) => error,
            None => Fault::BAD_USER_INPUT.because(format!("{error:#}")).into(),
        })
    }
    fn read_draft(draft: &Value) -> Result<Self> {
        let h = &draft["header"];
        let ty = h["documentType"]
            .as_str()
            .context("document type missing")?;
        let key = DocumentKey::new(
            h["id"].as_str().context("id missing")?,
            h["branch"].as_str().unwrap_or("main"),
        );
        key.validate()?;
        let time = h["createdAtUtcIso"]
            .as_str()
            .context("creation timestamp missing")?;
        let version = draft["state"]["document"]["version"]
            .as_u64()
            .context("version missing")?;
        ensure!(
            version > 0 && u32::try_from(version).is_ok(),
            "invalid document version"
        );
        ensure!(
            h["sig"]["publicKey"].is_object(),
            "missing draft public key"
        );
        validate_draft_operations(&key, draft, ty, version)?;
        let mut create = Action::scoped(
            DOCUMENT,
            "CREATE_DOCUMENT",
            json!({
                "model":ty,"version":0,"documentId":key.document_id,"branch":key.branch,
                "name":h["name"],"slug":h["slug"],"meta":h["meta"],"protocolVersions":h["protocolVersions"],
                "signing":{"nonce":h["sig"]["nonce"],"publicKey":h["sig"]["publicKey"],"signature":key.document_id,"documentType":ty,"createdAtUtcIso":time}
            }),
        );
        create.timestamp_utc_ms = time.into();
        ph_wire::check_genesis(&key, &create)?;
        let mut upgrade = Action::scoped(
            DOCUMENT,
            "UPGRADE_DOCUMENT",
            json!({
                "model":ty,"documentId":key.document_id,"fromVersion":0,"toVersion":version,"initialState":draft["state"]
            }),
        );
        upgrade.timestamp_utc_ms = time.into();
        Ok(Self {
            key,
            actions: vec![create, upgrade],
        })
    }
}

// A seed carries no authority. Only accept the two unsigned placeholders
// a code-first module emits. Never silently drop edits or signed history.
fn validate_draft_operations(
    key: &DocumentKey,
    draft: &Value,
    ty: &str,
    version: u64,
) -> Result<()> {
    let Some(operations) = draft.get("operations") else {
        return Ok(());
    };
    let streams = operations.as_object().context("invalid draft operations")?;
    for (scope, ops) in streams {
        let rows = ops.as_array().context("invalid draft operation list")?;
        if rows.is_empty() {
            continue;
        }
        ensure!(
            scope == DOCUMENT && rows.len() == 2,
            "import signed history using an archive"
        );
        for (index, row) in rows.iter().enumerate() {
            let action: Action = serde_json::from_value(row["action"].clone())?;
            action.validate()?;
            let expected = if index == 0 {
                "CREATE_DOCUMENT"
            } else {
                "UPGRADE_DOCUMENT"
            };
            ensure!(
                row["hash"] == ""
                    && row["skip"] == 0
                    && row["index"] == index
                    && row["type"] == expected
                    && row["scope"] == DOCUMENT
                    && row["id"] == action.operation_id(key)
                    && row["timestampUtcMs"] == action.timestamp_utc_ms
                    && row["input"] == action.input
                    && row["error"].is_null()
                    && row["errorCode"].is_null()
                    && row["errorName"].is_null()
                    && row["deniedReason"].is_null()
                    && row["context"].is_null()
                    && action.kind == expected
                    && action.context.is_none()
                    && action.scope == DOCUMENT
                    && action.timestamp_utc_ms == draft["header"]["createdAtUtcIso"]
                    && action.input["documentId"] == key.document_id
                    && action.input["model"] == ty,
                "expected an unsigned code-first draft, import signed history using an archive"
            );
            if index == 0 {
                ph_wire::check_genesis(key, &action)?;
                ensure!(
                    action.input["signing"]["publicKey"] == draft["header"]["sig"]["publicKey"],
                    "draft identity mismatch"
                );
            } else {
                // `newDocument()` of TypeScript writes 0 for a model without a
                // version. The stored action has the version of the state.
                let to = &action.input["toVersion"];
                ensure!(
                    action.input["fromVersion"] == 0 && (*to == 0 || *to == version),
                    "draft version mismatch: the second operation has toVersion {to}, and the state has version {version}. Use the version of the state in both"
                );
            }
        }
    }
    Ok(())
}
