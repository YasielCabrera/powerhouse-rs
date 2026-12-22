//! The model has no desktop, network, database or JavaScript dependency.
//! The same declarations and reducers can run in a TypeScript Reactor via Wasm.
use ph_model::{DomainError, Model, ModelBuilder, ModelType, Result};
use serde::{Deserialize, Serialize};

pub const TYPE: &str = "studio/project-board";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ModelType)]
pub struct Board {
    pub cards: Vec<Card>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
pub struct Card {
    #[ph(scalar = "PHID")]
    pub id: String,
    pub title: String,
    pub notes: String,
    pub owner: String,
    pub area: String,
    pub priority: Priority,
    pub stage: Stage,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Stage {
    Planned,
    Active,
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Priority {
    Low,
    Normal,
    High,
}

#[derive(Serialize, Deserialize, ModelType)]
pub struct AddCard {
    pub card: Card,
}

#[derive(Serialize, Deserialize, ModelType)]
pub struct ChangeDetails {
    #[ph(scalar = "PHID")]
    pub id: String,
    pub title: String,
    pub notes: String,
    pub owner: String,
    pub area: String,
    pub priority: Priority,
}
#[derive(Serialize, Deserialize, ModelType)]
pub struct MoveCard {
    #[ph(scalar = "PHID")]
    pub id: String,
    pub stage: Stage,
    #[ph(scalar = "PHID")]
    pub before: Option<String>,
}
#[derive(Serialize, Deserialize, ModelType)]
pub struct RemoveCard {
    #[ph(scalar = "PHID")]
    pub id: String,
}

impl Card {
    pub fn matches(&self, search: &str) -> bool {
        let q = search.trim().to_lowercase();
        q.is_empty()
            || [&self.title, &self.notes, &self.owner, &self.area]
                .iter()
                .any(|s| s.to_lowercase().contains(&q))
    }
    fn validate(&self) -> std::result::Result<(), DomainError> {
        if self.id.trim().is_empty()
            || self.title.trim().is_empty()
            || self.title.chars().count() > 120
            || self.notes.chars().count() > 4000
            || self.owner.chars().count() > 64
            || self.area.chars().count() > 32
        {
            return Err(DomainError::new("INVALID_CARD", "InvalidCard"));
        }
        Ok(())
    }
}

fn locate(board: &Board, id: &str) -> std::result::Result<usize, DomainError> {
    board
        .cards
        .iter()
        .position(|c| c.id == id)
        .ok_or_else(|| DomainError::new("MISSING_CARD", "MissingCard"))
}

pub fn model() -> Result<Model> {
    ModelBuilder::new(TYPE, "ProjectBoard", 1, Board::default())
        .description("A shared project board with assignments, priorities and ordered work.")
        .global::<AddCard>("work", "addCard", |board, input, _| {
            input.card.validate()?;
            if board.cards.iter().any(|c| c.id == input.card.id) {
                return Err(DomainError::new("DUPLICATE_CARD", "DuplicateCard"));
            }
            board.cards.push(input.card);
            Ok(())
        })
        .error("addCard", "InvalidCard", "INVALID_CARD")
        .error("addCard", "DuplicateCard", "DUPLICATE_CARD")
        .global::<ChangeDetails>("work", "changeDetails", |board, input, _| {
            let index = locate(board, &input.id)?;
            let card = Card {
                id: input.id,
                title: input.title,
                notes: input.notes,
                owner: input.owner,
                area: input.area,
                priority: input.priority,
                stage: board.cards[index].stage,
            };
            card.validate()?;
            board.cards[index] = card;
            Ok(())
        })
        .error("changeDetails", "MissingCard", "MISSING_CARD")
        .error("changeDetails", "InvalidCard", "INVALID_CARD")
        .global::<MoveCard>("work", "moveCard", |board, input, _| {
            let index = locate(board, &input.id)?;
            let target = if let Some(before) = &input.before {
                let pos = locate(board, before)?;
                if pos == index || board.cards[pos].stage != input.stage {
                    return Err(DomainError::new("INVALID_POSITION", "InvalidPosition"));
                }
                pos
            } else {
                board.cards.len()
            };
            let mut card = board.cards.remove(index);
            card.stage = input.stage;
            board
                .cards
                .insert(target - usize::from(index < target), card);
            Ok(())
        })
        .error("moveCard", "MissingCard", "MISSING_CARD")
        .error("moveCard", "InvalidPosition", "INVALID_POSITION")
        .global::<RemoveCard>("work", "removeCard", |board, input, _| {
            let index = locate(board, &input.id)?;
            board.cards.remove(index);
            Ok(())
        })
        .error("removeCard", "MissingCard", "MISSING_CARD")
        .build()
}

ph_model::export_model!(model);

#[cfg(all(test, not(target_arch = "wasm32")))]
#[test]
fn portable_cases() -> Result<()> {
    let mut registry = ph_model::Registry::new();
    registry.register(model()?)?;
    ph_model::cases::verify(&registry, include_bytes!("../cases/board.json"))?;
    Ok(())
}

#[cfg(feature = "desktop")]
pub mod desktop;
#[cfg(feature = "server")]
pub mod service;

#[cfg(any(feature = "desktop", feature = "server"))]
pub fn sample() -> Vec<Card> {
    use Priority::*;
    use Stage::*;
    let rows = [
        (
            "Map the first session",
            "Design",
            "Lena Ortiz",
            High,
            Planned,
            "Sketch the new workspace and handoff.",
        ),
        (
            "Prepare release notes",
            "Writing",
            "Noah Park",
            Normal,
            Planned,
            "Include the migration checklist.",
        ),
        (
            "Review keyboard shortcuts",
            "Design",
            "Lena Ortiz",
            Low,
            Planned,
            "",
        ),
        (
            "Test offline recovery",
            "Platform",
            "Kai Morgan",
            High,
            Active,
            "Reopen a board with pending changes.",
        ),
        (
            "Finalize the launch checklist",
            "Product",
            "Mia Chen",
            Normal,
            Active,
            "Confirm owners and release order.",
        ),
        (
            "Publish the setup guide",
            "Writing",
            "Noah Park",
            Normal,
            Done,
            "",
        ),
        (
            "Verify schema upgrades",
            "Platform",
            "Kai Morgan",
            High,
            Done,
            "Replay a project with two model versions.",
        ),
    ];
    rows.into_iter()
        .enumerate()
        .map(|(i, (title, area, owner, priority, stage, notes))| Card {
            id: format!("starter-{i}"),
            title: title.into(),
            area: area.into(),
            owner: owner.into(),
            notes: notes.into(),
            priority,
            stage,
        })
        .collect()
}
