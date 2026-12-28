//! Native code-first platform documents. Folder records are projections of
//! document operations, separate from the Drive model's scoped state.
pub mod connection;
pub mod document_drive;
mod group;
mod legacy;
pub mod workflow;
pub const DRIVE: &str = "powerhouse/reactor-drive";
pub use group::{group, group_without_rules};
use ph_model::{Model, ModelBuilder, ModelType, Registry, Result, Transition, Value};
pub use ph_policy::GROUP_DOCUMENT_TYPE as GROUP;
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize, ModelType)]
pub struct DriveState {
    pub name: String,
    pub icon: Option<String>,
}
#[derive(Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct DriveLocalState {
    pub sharing_type: String,
    pub available_offline: bool,
}
#[derive(Default, Serialize, Deserialize, ModelType)]
pub struct GroupState {
    pub name: String,
    pub description: String,
    pub members: Vec<String>,
}

#[derive(Serialize, Deserialize, ModelType)]
pub struct Name {
    pub name: String,
}
#[derive(Serialize, Deserialize, ModelType)]
pub struct Icon {
    pub icon: Option<String>,
}
#[derive(Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct Sharing {
    pub sharing_type: String,
}
#[derive(Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct Availability {
    pub available_offline: bool,
}
#[derive(Serialize, Deserialize, ModelType)]
pub struct Member {
    pub address: String,
}
#[derive(Serialize, Deserialize, ModelType)]
pub struct Description {
    pub description: String,
}

pub fn drive() -> Result<Model> {
    let declared = ModelBuilder::new(DRIVE, "ReactorDrive", 1, DriveState::default())
        .description("A document collection with local availability settings")
        .extension("phrd")
        .author("Powerhouse")
        .local_state(DriveLocalState {
            sharing_type: "private".into(),
            available_offline: false,
        })
        .global::<Name>("drive", "setDriveName", |_, _, _| Ok(()))
        .global::<Icon>("drive", "setDriveIcon", |_, _, _| Ok(()))
        .local::<Sharing>("sharing", "setSharingType", |_, _, _| Ok(()))
        .local::<Availability>("sharing", "setAvailableOffline", |_, _, _| Ok(()))
        .build()?;
    let definition = declared.definition().clone();
    let model = Model::new(definition, 1, reduce_drive)?;
    Ok(model.with_raw_dispatch().without_context())
}
/// TypeScript's reducer checks no input and refuses no action. `ph-drive`
/// applies the actions that place files and folders.
fn reduce_drive(state: &Value, action: &Value, _: &Value) -> Result<Transition> {
    let mut next = Transition::new(state.clone());
    let (scope, key) = match action["type"].as_str() {
        Some("SET_DRIVE_NAME") => ("global", "name"),
        Some("SET_DRIVE_ICON") => ("global", "icon"),
        Some("SET_SHARING_TYPE") => ("local", "sharingType"),
        Some("SET_AVAILABLE_OFFLINE") => ("local", "availableOffline"),
        _ => return Ok(next),
    };
    if action["scope"] == scope
        && let Some(state) = next.state.as_object_mut()
    {
        match action["input"].get(key) {
            Some(value) => state.insert(key.into(), value.clone()),
            None => state.remove(key),
        };
    }
    Ok(next)
}
/// What `trim` of JavaScript removes: U+FEFF too, and not U+0085.
pub(crate) fn is_js_space(c: char) -> bool {
    c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}')
}
/// The documents of workflows. They are stored and synchronized as others. A
/// server runs them only when its settings say so.
pub fn workflows() -> Result<[Model; 2]> {
    Ok([workflow::model()?, connection::model()?])
}
pub fn register(registry: &mut Registry) -> Result<()> {
    registry.register_all([drive()?, group()?])
}
pub fn registry() -> Result<Registry> {
    let mut r = Registry::new();
    register(&mut r)?;
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn a_drive_is_private_and_not_offline_at_first() -> Result<()> {
        assert_eq!(
            registry()?.latest(DRIVE).unwrap().initial("local"),
            &json!({"sharingType":"private","availableOffline":false})
        );
        Ok(())
    }
}
