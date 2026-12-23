//! A connection that workflows use: which connector, how it signs in, its
//! public settings and the references to its secrets. The secrets themselves
//! stay in the vault of the host and are never in the document.
//!
//! TypeScript ships this model in its older stored format, so this is a
//! separate implementation of `packages/workflow/document-models/connection`.
//! `interop/workflow-documents.json` holds the rows of the TypeScript reducer.
use super::legacy::{self, Change, list, or_null, refuse, text};
use ph_model::{Model, ModelBuilder, ModelType, Result, Value, json};
use serde::{Deserialize, Serialize};

pub const ID: &str = "powerhouse/connection";

/// Reserved for REACTOR connections. Any piece may use such a connection.
pub const REACTOR_CONNECTOR: &str = "@powerhousedao/reactor#reactor";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[ph(name = "ConnectionAuthType")]
pub enum AuthType {
    SecretText,
    BasicAuth,
    CustomAuth,
    #[serde(rename = "OAUTH2")]
    OAuth2,
    Oidc,
    None,
    #[ph(description = "Reactor access for a piece's ctx.reactor; any piece may bind it.")]
    Reactor,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[ph(name = "ConnectionStatus")]
pub enum Status {
    Unconfigured,
    Ok,
    Error,
    Revoked,
}

#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
pub struct SecretRef {
    #[ph(scalar = "OID")]
    pub id: String,
    #[ph(description = "Matches an auth property name in the connector's config schema.")]
    pub name: String,
    #[ph(description = "Opaque handle into the host secret provider. Not the secret.")]
    pub r#ref: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
#[ph(name = "ConnectionState")]
pub struct State {
    pub name: String,
    #[ph(description = "Fully-qualified connector id: '@acme/connector-imap#imap'.")]
    pub connector_id: String,
    #[ph(description = "Activepieces auth kind, so a piece's PieceAuth maps directly.")]
    pub auth_type: AuthType,
    #[ph(
        description = "Non-secret configuration, validated against the connector's auth schema. REACTOR has an endpoint, always 'local', and optionally an access, 'read' or 'write'."
    )]
    pub config: Value,
    #[ph(
        description = "Secret handles; values never appear in state, operations, or the run journal."
    )]
    pub secret_refs: Vec<SecretRef>,
    pub status: Status,
    #[ph(scalar = "DateTime")]
    pub last_checked_at: Option<String>,
    pub last_error: Option<String>,
    #[ph(description = "Populated by the connector's own metadata call. Display only.")]
    pub account_label: Option<String>,
}

#[derive(Deserialize, ModelType)]
struct SetName {
    #[allow(dead_code)]
    name: String,
}
macro_rules! inputs {
    ($($name:ident { $($(#[$meta:meta])* $field:ident: $ty:ty),* $(,)? })*) => { $(
        #[derive(Deserialize, ModelType)]
        #[serde(rename_all = "camelCase")]
        #[allow(dead_code)]
        struct $name { $($(#[$meta])* $field: $ty),* }
    )* };
}
inputs! {
    SetConnector { connector_id: String, auth_type: AuthType }
    SetAccountLabel { account_label: Option<String> }
    SetConfig { config: Value }
    SetConfigValue { name: String, value: Value }
    RemoveConfigValue { name: String }
    SetSecretRef { #[ph(scalar = "OID")] id: String, name: String, r#ref: String }
    RemoveSecretRef { #[ph(scalar = "OID")] id: String }
    RecordCheckResult {
        status: Status,
        #[ph(scalar = "DateTime")] checked_at: String,
        error: Option<String>,
    }
}

/// Check the settings of a REACTOR connection and leave absent fields out. An
/// unknown key is refused, so a misspelt field is never ignored.
pub fn reactor_config(config: &Value) -> std::result::Result<Value, String> {
    let Some(fields) = config.as_object() else {
        return Err("A reactor connection config must be an object".into());
    };
    if let Some(key) = fields
        .keys()
        .find(|key| !["endpoint", "access"].contains(&key.as_str()))
    {
        return Err(format!("Unknown reactor connection field \"{key}\""));
    }
    let string = |value: Option<&Value>| {
        let received = match value {
            None => "undefined",
            Some(Value::Null) => "null",
            Some(Value::Bool(_)) => "boolean",
            Some(Value::Number(_)) => "number",
            Some(Value::Array(_)) => "array",
            Some(Value::Object(_)) => "object",
            Some(Value::String(text)) => return Ok(text.clone()),
        };
        Err(format!(
            "Invalid input: expected string, received {received}"
        ))
    };
    let access = fields.get("access").filter(|access| !access.is_null());
    let access = access.map(|access| string(Some(access))).transpose()?;
    if string(fields.get("endpoint"))? != "local" {
        return Err("Reactor endpoint must be \"local\"".into());
    }
    match access.as_deref() {
        None => Ok(json!({"endpoint":"local"})),
        Some("read") => Ok(json!({"endpoint":"local","access":"read"})),
        Some(_) => Err("Reactor access must be \"read\" or absent".into()),
    }
}

/// Store the config of any connection, and check that of a REACTOR one.
fn set_config(state: &mut Value, config: Option<Value>, code: &str) -> Change {
    let config = if state["authType"] == "REACTOR" {
        match reactor_config(&config.unwrap_or_default()) {
            Ok(config) => Some(config),
            Err(reason) => return refuse(code, reason),
        }
    } else {
        config
    };
    match (config, state.as_object_mut()) {
        (Some(config), _) => state["config"] = config,
        (None, Some(state)) => drop(state.remove("config")),
        (None, None) => {}
    }
    Ok(())
}

fn change(state: &mut Value, kind: &str, input: &Value, _: &Value) -> Change {
    let name = text(input, "name").unwrap_or_default();
    match kind {
        "SET_CONNECTION_NAME" => state["name"] = input["name"].clone(),
        "SET_CONNECTOR" => {
            let reactor = input["authType"] == "REACTOR";
            if reactor != (input["connectorId"] == REACTOR_CONNECTOR) {
                return refuse(
                    "RESERVED_CONNECTOR",
                    "The reactor connector id goes only with authType REACTOR",
                );
            }
            // Another connector makes the old config, secrets and checks
            // useless. A new auth type for the same connector keeps them.
            if state["connectorId"] != input["connectorId"] {
                state["config"] = if reactor {
                    json!({"endpoint":"local"})
                } else {
                    json!({})
                };
                state["secretRefs"] = json!([]);
                for key in ["accountLabel", "lastCheckedAt", "lastError"] {
                    state[key] = Value::Null;
                }
            }
            state["connectorId"] = input["connectorId"].clone();
            state["authType"] = input["authType"].clone();
            state["status"] = "UNCONFIGURED".into();
        }
        "SET_ACCOUNT_LABEL" => state["accountLabel"] = or_null(input, "accountLabel"),
        "SET_CONFIG" => {
            let config = input.get("config").cloned();
            set_config(state, config, "INVALID_REACTOR_CONFIG")?;
        }
        "SET_CONFIG_VALUE" => {
            let mut config = state["config"].as_object().cloned().unwrap_or_default();
            match input.get("value") {
                Some(value) => drop(config.insert(name.into(), value.clone())),
                None => drop(config.remove(name)),
            }
            set_config(state, Some(config.into()), "INVALID_REACTOR_CONFIG_VALUE")?;
        }
        "REMOVE_CONFIG_VALUE" => {
            let mut config = state["config"].as_object().cloned().unwrap_or_default();
            if config.remove(name).is_some() {
                set_config(state, Some(config.into()), "INVALID_REACTOR_CONFIG_REMOVAL")?;
            }
        }
        "SET_SECRET_REF" => {
            if state["authType"] == "REACTOR" {
                return refuse(
                    "REACTOR_SECRET_REF",
                    "A reactor connection holds no secrets",
                );
            }
            let refs = list(state, "secretRefs", "find")?;
            match refs.iter_mut().find(|known| known["name"] == name) {
                Some(known) => known["ref"] = input["ref"].clone(),
                None => refs.push(json!({"id":input["id"],"name":name,"ref":input["ref"]})),
            }
        }
        "REMOVE_SECRET_REF" => {
            let refs = list(state, "secretRefs", "findIndex")?;
            let Some(index) = refs.iter().position(|known| known["id"] == input["id"]) else {
                return refuse("SECRET_REF_NOT_FOUND", "Secret ref not found");
            };
            refs.remove(index);
        }
        "RECORD_CHECK_RESULT" => {
            state["status"] = input["status"].clone();
            state["lastCheckedAt"] = input["checkedAt"].clone();
            state["lastError"] = or_null(input, "error");
        }
        _ => {}
    }
    Ok(())
}

const MODULES: &[(&str, &str)] = &[
    ("connection", "Connection identity and connector binding."),
    ("config", "Non-secret configuration and secret handles."),
    ("health", "Connection health, written by connector checks."),
];
const TEXTS: legacy::Texts<'_> = &[
    (
        "setConnectionName",
        "Sets the connection's display name.",
        "Sets the connection's display name.",
    ),
    (
        "setConnector",
        "Binds the connection to a connector and auth kind; resets status to UNCONFIGURED. REACTOR goes only with the reserved reactor connector id.",
        "Binds the connection to a connector and auth kind; resets status to UNCONFIGURED.",
    ),
    (
        "setAccountLabel",
        "Sets or clears the display-only account label.",
        "Sets or clears the display-only account label.",
    ),
    (
        "setConfig",
        "Replaces the non-secret configuration.",
        "Replaces the non-secret configuration.",
    ),
    (
        "setConfigValue",
        "Sets one non-secret config field, leaving the others as they are.",
        "Sets one non-secret config field, leaving the others as they are.",
    ),
    (
        "removeConfigValue",
        "Removes one non-secret config field. Removing an absent field changes nothing.",
        "Removes one non-secret config field. Removing an absent field changes nothing.",
    ),
    (
        "setSecretRef",
        "Creates or updates a secret handle, keyed by its auth property name.",
        "Creates or updates a secret handle, keyed by its auth property name.",
    ),
    (
        "removeSecretRef",
        "Removes a secret handle.",
        "Removes a secret handle.",
    ),
    (
        "recordCheckResult",
        "Records the outcome of a connection check, including revocation.",
        "Records the outcome of a connection check, including revocation.",
    ),
];
const ERRORS: legacy::Errors<'_> = &[
    (
        "setConnector",
        "ReservedConnectorError",
        "RESERVED_CONNECTOR",
        "The reserved reactor connector id goes only with authType REACTOR, and REACTOR only with it.",
    ),
    (
        "setConfig",
        "InvalidReactorConfigError",
        "INVALID_REACTOR_CONFIG",
        "A REACTOR connection's config is not a valid ReactorConnectionConfig.",
    ),
    (
        "setConfigValue",
        "InvalidReactorConfigValueError",
        "INVALID_REACTOR_CONFIG_VALUE",
        "The field would leave a REACTOR connection's config invalid.",
    ),
    (
        "removeConfigValue",
        "InvalidReactorConfigRemovalError",
        "INVALID_REACTOR_CONFIG_REMOVAL",
        "The removal would leave a REACTOR connection's config invalid.",
    ),
    (
        "setSecretRef",
        "ReactorSecretRefError",
        "REACTOR_SECRET_REF",
        "A REACTOR connection holds no secrets.",
    ),
    (
        "removeSecretRef",
        "SecretRefNotFoundError",
        "SECRET_REF_NOT_FOUND",
        "No secret ref exists with the given id.",
    ),
];

pub fn model() -> Result<Model> {
    let builder = ModelBuilder::new(
        ID,
        "Connection",
        1,
        State {
            name: String::new(),
            connector_id: String::new(),
            auth_type: AuthType::None,
            config: json!({}),
            secret_refs: vec![],
            status: Status::Unconfigured,
            last_checked_at: None,
            last_error: None,
            account_label: None,
        },
    )
    .description("A configured connector instance: auth kind, non-secret config and secret handles, shared by many workflows.")
    .author("Powerhouse")
    .website("https://www.powerhouse.inc")
    .extension(".conn")
    .global::<SetName>("connection", "setConnectionName", |_, _, _| Ok(()))
    .global::<SetConnector>("connection", "setConnector", |_, _, _| Ok(()))
    .global::<SetAccountLabel>("connection", "setAccountLabel", |_, _, _| Ok(()))
    .global::<SetConfig>("config", "setConfig", |_, _, _| Ok(()))
    .global::<SetConfigValue>("config", "setConfigValue", |_, _, _| Ok(()))
    .global::<RemoveConfigValue>("config", "removeConfigValue", |_, _, _| Ok(()))
    .global::<SetSecretRef>("config", "setSecretRef", |_, _, _| Ok(()))
    .global::<RemoveSecretRef>("config", "removeSecretRef", |_, _, _| Ok(()))
    .global::<RecordCheckResult>("health", "recordCheckResult", |_, _, _| Ok(()));
    legacy::build(legacy::describe(builder, MODULES, TEXTS, ERRORS), change)
}
