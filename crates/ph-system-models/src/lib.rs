//! Native code-first platform documents. Folder records are projections of
//! document operations, separate from the Drive model's scoped state.
pub mod document_drive;
pub const DRIVE: &str = "powerhouse/reactor-drive";
use ph_model::{Model, ModelBuilder, ModelType, Registry, Result};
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
    ModelBuilder::new(DRIVE, "ReactorDrive", 1, DriveState::default())
        .description("A document collection with local availability settings")
        .extension("phrd")
        .author("Powerhouse")
        .local_state(DriveLocalState {
            sharing_type: "private".into(),
            available_offline: false,
        })
        .global::<Name>("drive", "setDriveName", |s, i, _| {
            s.name = i.name;
            Ok(())
        })
        .global::<Icon>("drive", "setDriveIcon", |s, i, _| {
            s.icon = i.icon;
            Ok(())
        })
        .local::<Sharing>("sharing", "setSharingType", |s, i, _| {
            s.sharing_type = i.sharing_type;
            Ok(())
        })
        .local::<Availability>("sharing", "setAvailableOffline", |s, i, _| {
            s.available_offline = i.available_offline;
            Ok(())
        })
        .build()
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
