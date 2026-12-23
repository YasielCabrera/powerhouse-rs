//! The tools that manage drives. Each one needs an administrator.
use crate::{actions::new_document, error::ToolError, not_a_drive, read, target};
use anyhow::{Result, ensure};
use ph_api::{RequestContext, async_trait, is_drive};
use ph_sdk::{Creation, GLOBAL, LOCAL, seed::SharingType, system_models::DRIVE};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};

/// How a server connects to a drive on another server.
#[async_trait]
pub trait RemoteDrives: Send + Sync {
    /// Follow the drive behind this link, also after a restart, and return its
    /// ID. A failure is a [`ToolError`]. The caller was already checked.
    async fn connect(&self, url: &str) -> Result<String>;
}
#[derive(Clone)]
pub struct Remotes {
    pub drives: Arc<dyn RemoteDrives>,
    /// Whether the server listens on loopback. Otherwise an `OPEN` server
    /// connects nothing, because everybody is an administrator there and it
    /// would fetch addresses of its own network for them.
    pub local: bool,
}

fn administrator(ctx: &RequestContext, what: &str) -> Result<()> {
    ensure!(
        ctx.is_admin()?,
        ToolError::forbidden(format!("Forbidden: only an administrator may {what}"))
    );
    Ok(())
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct AddDrive {
    name: Option<String>,
    icon: Option<String>,
    preferred_editor: Option<String>,
    drive_input: Option<Older>,
}
/// The form of older clients. TypeScript still accepts it.
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct Older {
    name: Option<String>,
    icon: Option<String>,
    preferred_editor: Option<String>,
    global: Option<Global>,
    local: Option<Local>,
}
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Global {
    name: Option<String>,
    icon: Option<String>,
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct Local {
    available_offline: Option<bool>,
    sharing_type: Option<SharingType>,
}

/// The one value that the caller gave for a field in any of its places.
fn agreed<const N: usize>(field: &str, values: [Option<String>; N]) -> Result<Option<String>> {
    let given = values.into_iter().flatten().filter(|v| !v.is_empty());
    let mut given: BTreeSet<_> = given.collect();
    ensure!(
        given.len() <= 1,
        ToolError::invalid(format!(
            "addDrive got different values for `{field}`; pass it once, at the top level"
        ))
    );
    Ok(given.pop_first())
}

pub(crate) async fn add(ctx: &RequestContext, args: Value) -> Result<Value> {
    administrator(ctx, "create drives")?;
    let input: AddDrive =
        serde_json::from_value(args).map_err(|e| ToolError::invalid(e.to_string()))?;
    let older = input.drive_input.unwrap_or_default();
    let global = older.global.unwrap_or_default();
    let name = agreed("name", [input.name, older.name, global.name])?;
    let Some(name) = name else {
        return Err(ToolError::invalid("addDrive needs the drive's `name`").into());
    };
    let icon = agreed("icon", [input.icon, older.icon, global.icon])?;
    let editor = [input.preferred_editor, older.preferred_editor];
    let editor = agreed("preferredEditor", editor)?;
    let mut state = Creation::shared_snapshot(crate::schema::latest(ctx.models(), DRIVE)?);
    state[LOCAL] = ctx
        .models()
        .latest(DRIVE)
        .map(|model| model.initial(LOCAL).clone())
        .unwrap_or_default();
    state[GLOBAL]["name"] = json!(name);
    if let Some(icon) = icon {
        state[GLOBAL]["icon"] = json!(icon);
    }
    let local = older.local.unwrap_or_default();
    if let Some(sharing) = local.sharing_type {
        state[LOCAL]["sharingType"] = json!(sharing);
    }
    if let Some(available) = local.available_offline {
        state[LOCAL]["availableOffline"] = json!(available);
    }
    let creation = Creation {
        name,
        meta: editor.map(|editor| json!({"preferredEditor":editor})),
        initial_state: Some(state),
        ..Default::default()
    };
    let drive = new_document(ctx, DRIVE, creation).await?;
    Ok(json!({"driveId":drive.header.id}))
}

pub(crate) async fn delete(ctx: &RequestContext, args: &Value) -> Result<Value> {
    administrator(ctx, "delete drives")?;
    let drive = read(ctx, &target(args)?).await?;
    if !is_drive(&drive.header.document_type) {
        let mut error = not_a_drive(&drive);
        error.message += "; use deleteDocument";
        return Err(error.into());
    }
    let id = drive.header.id;
    ctx.delete(vec![id.clone()], false).await?;
    Ok(json!({"driveId":id}))
}

pub(crate) async fn connect(
    ctx: &RequestContext,
    remotes: &Remotes,
    args: &Value,
) -> Result<Value> {
    administrator(ctx, "connect remote drives")?;
    ensure!(
        remotes.local || ctx.is_operator()?,
        ToolError::forbidden(
            "Forbidden: an OPEN server that other computers reach does not fetch addresses for its callers. Add the drive to `peers` in its settings"
        )
    );
    let url = args["url"].as_str().unwrap_or_default();
    let id = remotes.drives.connect(url).await?;
    Ok(json!({"driveId":id}))
}
