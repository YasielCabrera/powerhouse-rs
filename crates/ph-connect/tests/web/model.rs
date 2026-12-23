// The model of the files editor in the test of generated projects.
use ph_model::{Model, ModelBuilder, ModelType, Result};
use serde::{Deserialize, Serialize};

pub const TYPE: &str = "team-notes/files";

#[derive(Default, Serialize, Deserialize, ModelType)]
pub struct Files {
    pub entries: Vec<AddFile>,
}

#[derive(Serialize, Deserialize, ModelType)]
pub struct AddFile {
    pub name: String,
    #[ph(scalar = "AttachmentRef")]
    pub attachment: String,
}

pub fn model() -> Result<Model> {
    ModelBuilder::new(TYPE, "Files", 1, Files::default())
        .global::<AddFile>("content", "addFile", |state, input, _| {
            state.entries.push(input);
            Ok(())
        })
        .build()
}
