//! Native and WebAssembly implementation of the same document model as
//! `interop/sprint.ts`. It has no Node or TypeScript dependency.
use ph_model::{DomainError, Model, ModelBuilder, ModelType, Result};
use serde::{Deserialize, Serialize};

pub mod board;
pub mod decimals;
pub mod options;
pub mod statics;

ph_model::export_model!(model);

#[derive(Default, Serialize, Deserialize, ModelType)]
pub struct Sprint {
    pub name: String,
    pub goal: String,
    pub tasks: Vec<SprintTask>,
}

#[derive(Serialize, Deserialize, ModelType)]
pub struct SprintTask {
    pub id: String,
    pub title: String,
    pub done: bool,
}

#[derive(Serialize, Deserialize, ModelType)]
pub struct RenameSprint {
    pub name: String,
}

#[derive(Serialize, Deserialize, ModelType)]
pub struct SetGoal {
    pub goal: String,
}

#[derive(Serialize, Deserialize, ModelType)]
pub struct AddTask {
    pub id: String,
    pub title: String,
}

#[derive(Serialize, Deserialize, ModelType)]
pub struct CompleteTask {
    pub id: String,
}

pub fn model() -> Result<Model> {
    ModelBuilder::new("lab/sprint", "Sprint", 1, Sprint::default())
        .description("A sprint goal and checklist")
        .author("Powerhouse Rust Lab")
        .global::<RenameSprint>("planning", "renameSprint", |state, input, _| {
            state.name = input.name;
            Ok(())
        })
        .global::<SetGoal>("planning", "setGoal", |state, input, _| {
            state.goal = input.goal;
            Ok(())
        })
        .global::<AddTask>("planning", "addTask", |state, input, _| {
            if state.tasks.iter().any(|task| task.id == input.id) {
                return Err(DomainError::new("DUPLICATE_TASK", "DuplicateTask"));
            }
            state.tasks.push(SprintTask {
                id: input.id,
                title: input.title,
                done: false,
            });
            Ok(())
        })
        .error("addTask", "DuplicateTask", "DUPLICATE_TASK")
        .global::<CompleteTask>("planning", "completeTask", |state, input, _| {
            let task = state
                .tasks
                .iter_mut()
                .find(|task| task.id == input.id)
                .ok_or_else(|| DomainError::new("MISSING_TASK", "MissingTask"))?;
            task.done = true;
            Ok(())
        })
        .error("completeTask", "MissingTask", "MISSING_TASK")
        .build()
}
