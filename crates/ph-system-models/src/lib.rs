//! Native code-first platform documents. Folder records are projections of
//! document operations, separate from the Drive model's scoped state.
pub mod connection;
pub mod document_drive;
mod legacy;
pub mod workflow;
pub const DRIVE: &str = "powerhouse/reactor-drive";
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
    Ok(Model::new(definition, 1, reduce_drive)?.with_raw_dispatch())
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
pub fn group() -> Result<Model> {
    ModelBuilder::new(GROUP, "ReactorGroup", 1, GroupState::default())
        .description("Group membership for document authorization")
        .extension("phrg")
        .author("Powerhouse")
        .global::<Name>("group", "setGroupName", |s, i, _| {
            s.name = i.name;
            Ok(())
        })
        .global::<Description>("group", "setGroupDescription", |s, i, _| {
            s.description = i.description;
            Ok(())
        })
        .global::<Member>("group", "addMember", |s, i, _| {
            if !s
                .members
                .iter()
                .any(|value| value.to_lowercase() == i.address.to_lowercase())
            {
                s.members.push(i.address)
            }
            Ok(())
        })
        .global::<Member>("group", "removeMember", |s, i, _| {
            s.members
                .retain(|value| value.to_lowercase() != i.address.to_lowercase());
            Ok(())
        })
        .build()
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
    fn documents_are_code_first_and_membership_is_case_insensitive() -> Result<()> {
        let models = registry()?;
        let model = models.latest(GROUP).unwrap();
        let mut state = model.initial("global").clone();
        for address in ["0xAb", "0xab"] {
            let action = json!({"scope":"global","type":"ADD_MEMBER","input":{"address":address}});
            state = model.reduce(&state, &action, &json!({}))?.state;
        }
        assert_eq!(state["members"], json!(["0xAb"]));
        assert_eq!(
            models.latest(DRIVE).unwrap().initial("local"),
            &json!({"sharingType":"private","availableOffline":false})
        );
        Ok(())
    }
}
