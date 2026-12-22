//! A small code-first model for the attachment and desktop examples.
use ph_model::{Model, ModelBuilder, ModelType, Result};
use serde::{Deserialize, Serialize};
pub const ID: &str = "lab/files";

ph_model::export_model!(model);

#[derive(Default, Deserialize, Serialize, ModelType)]
pub struct Files {
    pub description: String,
    pub entries: Vec<File>,
}
#[derive(Deserialize, Serialize, ModelType)]
pub struct File {
    pub name: String,
    #[ph(scalar = "AttachmentRef")]
    pub attachment: String,
}
#[derive(Deserialize, ModelType)]
pub struct AddFile {
    pub name: String,
    #[ph(scalar = "AttachmentRef")]
    pub attachment: String,
}
#[derive(Deserialize, ModelType)]
pub struct SetDescription {
    pub description: String,
}

pub fn model() -> Result<Model> {
    ModelBuilder::new(ID, "Files", 1, Files::default())
        .global::<AddFile>("files", "addFile", |s, op, _| {
            s.entries.push(File {
                name: op.name,
                attachment: op.attachment,
            });
            Ok(())
        })
        .global::<SetDescription>("files", "setDescription", |s, op, _| {
            s.description = op.description;
            Ok(())
        })
        .build()
}
