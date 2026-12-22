//! A second guest illustrates an ordered family, typed upgrades, nested
//! inputs, catalog scalar annotations, local state and child signals.
use ph_model::{
    DomainError, Empty, Example, Model, ModelBuilder, ModelType, OperationInfo, Representation,
    Result, Scalar, Signal, family,
};
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize, ModelType)]
struct BoardV1 {
    title: String,
}

#[derive(Default, Serialize, Deserialize, ModelType)]
#[ph(description = "Shared board\nAll items and their budget")]
struct Board {
    #[ph(description = "Current title")]
    title: String,
    items: Vec<WorkItem>,
    #[ph(scalar = "Amount_Money")]
    budget: f64,
    history: Vec<Activity>,
}

#[derive(Serialize, Deserialize, ModelType)]
#[ph(interface)]
struct ActivityRecord {
    #[ph(scalar = "PHID")]
    source: String,
}

#[derive(Serialize, Deserialize, ModelType)]
#[ph(implements(ActivityRecord))]
struct BoardRenamed {
    #[ph(scalar = "PHID")]
    source: String,
    title: String,
}

#[derive(Serialize, Deserialize, ModelType)]
#[ph(implements(ActivityRecord))]
struct ItemAdded {
    #[ph(scalar = "PHID")]
    source: String,
    #[ph(scalar = "PHID")]
    item: String,
}

#[derive(Serialize, Deserialize, ModelType)]
#[serde(tag = "__typename")]
enum Activity {
    BoardRenamed(BoardRenamed),
    ItemAdded(ItemAdded),
}

#[derive(Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
struct WorkItem {
    #[ph(scalar = "PHID")]
    id: String,
    #[ph(scalar = "ItemTitle", description = "Summary\nShown on the card")]
    title: String,
    #[ph(default = "PLANNED")]
    status: Status,
    #[ph(scalar = "DateTime")]
    due_at: Option<String>,
}

#[derive(Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[ph(description = "Work item status")]
enum Status {
    #[ph(description = "Waiting for a slot")]
    Planned,
    InProgress,
    #[ph(deprecated = "Use \"IN_PROGRESS\" until review is complete.")]
    Finished,
}

#[derive(Default, Serialize, Deserialize, ModelType)]
struct View {
    #[ph(scalar = "PHID")]
    selected: Option<String>,
    filters: Vec<Status>,
}

#[derive(Serialize, Deserialize, ModelType)]
struct Rename {
    title: String,
}

#[derive(Serialize, Deserialize, ModelType)]
#[ph(description = "New work item")]
struct AddItem {
    item: WorkItem,
}

#[derive(Serialize, Deserialize, ModelType)]
struct Select {
    #[ph(scalar = "PHID")]
    id: Option<String>,
}

pub fn models() -> Result<Vec<Model>> {
    let first = ModelBuilder::new("lab/board", "Board", 1, BoardV1::default())
        .author("Powerhouse Rust Lab")
        .global::<Rename>("board", "renameBoard", |state, input, _| {
            state.title = input.title;
            Ok(())
        })
        .build()?;
    let second = ModelBuilder::new("lab/board", "Board", 2, Board::default())
        .author("Powerhouse Rust Lab")
        .change("Add work items, budget and a private selection")
        .local_state(View::default())
        .scalar(
            Scalar::new("ItemTitle", Representation::String, |value| {
                value.as_str().is_some_and(|s| !s.trim().is_empty())
            })
            .description("A work item needs a visible title."),
        )
        .module_description("board", "Work items and sprint references")
        .operation_info(
            "renameBoard",
            OperationInfo {
                description: Some("Set the title shown to the team".into()),
                input_description: Some("The new title".into()),
                examples: vec![Example::new(
                    "launch",
                    Rename {
                        title: "Launch".into(),
                    },
                )?],
                ..Default::default()
            },
        )
        .state_example("global", Example::new("empty", Board::default())?)
        .global::<Rename>("board", "renameBoard", |state, input, ctx| {
            state.history.push(Activity::BoardRenamed(BoardRenamed {
                source: ctx.action["id"].as_str().unwrap_or_default().to_owned(),
                title: input.title.clone(),
            }));
            state.title = input.title;
            Ok(())
        })
        .global::<AddItem>("board", "addItem", |state, input, ctx| {
            if state.items.iter().any(|item| item.id == input.item.id) {
                return Err(DomainError::new("DUPLICATE_ITEM", "DuplicateItem"));
            }
            ctx.signal(Signal::CreateChildDocument {
                id: input.item.id.clone(),
                document_type: "lab/sprint".into(),
            });
            state.history.push(Activity::ItemAdded(ItemAdded {
                source: ctx.action["id"].as_str().unwrap_or_default().to_owned(),
                item: input.item.id.clone(),
            }));
            state.items.push(input.item);
            Ok(())
        })
        .described_error(
            "addItem",
            "DuplicateItem",
            "DUPLICATE_ITEM",
            "An item with this identifier already exists.",
        )
        .local::<Select>("view", "selectItem", |state, input, _| {
            state.selected = input.id;
            Ok(())
        })
        .upgrade_from::<BoardV1, Empty>(1, |previous, _, _, _| {
            Ok((
                Board {
                    title: previous.title,
                    ..Board::default()
                },
                View::default(),
            ))
        })
        .build()?;
    family([first, second])
}
