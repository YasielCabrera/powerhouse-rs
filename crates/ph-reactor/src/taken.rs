//! Names of documents that another server of the same installation can have.
use crate::{DocumentKey, Reactor, loads::Held};
use anyhow::{Result, ensure};
use ph_wire::{Action, DOCUMENT, Fault};
use std::{collections::BTreeSet, sync::Arc};

/// What the actions of a job bring.
#[derive(Clone, Debug, Default)]
pub struct NewNames {
    pub ids: BTreeSet<String>,
    pub slugs: BTreeSet<String>,
}
/// Asks the servers that have the other documents.
#[async_trait::async_trait]
pub trait Reserve: Send + Sync {
    /// An ID or a slug among these that another server has. If there is none,
    /// the others cannot take them either while this one stores its document.
    /// Without an answer of each server this must fail.
    async fn reserve(&self, new: NewNames) -> Result<Option<String>>;
}

impl Reactor {
    /// Ask these servers before a document takes an ID or a slug.
    pub fn reserve_names_with(&self, others: Arc<dyn Reserve>) -> Result<()> {
        let set = self.0.reserve.set(others);
        ensure!(set.is_ok(), "the other servers are known already");
        Ok(())
    }
    /// The name among these that another server has. The question also reserves
    /// them for this server.
    pub async fn taken_elsewhere(&self, new: NewNames) -> Result<Option<String>> {
        match self.0.reserve.get() {
            Some(others) if !(new.ids.is_empty() && new.slugs.is_empty()) => {
                Held::without(self, others.reserve(new)).await
            }
            _ => Ok(None),
        }
    }
    /// Before a job: the new names that its actions bring. Each way to write
    /// comes here, also sync and batches.
    pub(crate) async fn reserve_names(&self, key: &DocumentKey, actions: &[Action]) -> Result<()> {
        if self.0.reserve.get().is_none() {
            return Ok(());
        }
        let mut new = NewNames::default();
        for action in actions {
            let creates = action.kind == "CREATE_DOCUMENT" && action.scope == DOCUMENT;
            if creates {
                let id = action.write_key(key).document_id;
                if !self.is_document_id_taken(&id).await? {
                    new.ids.insert(id);
                }
            }
            if creates || action.kind == "SET_SLUG" {
                let slug = action.input["slug"].as_str().unwrap_or_default();
                if ph_wire::validate_name(slug).is_ok() && slug != key.document_id {
                    new.slugs.insert(slug.to_owned());
                }
            }
        }
        let ids = new.ids.clone();
        match self.taken_elsewhere(new).await? {
            None => Ok(()),
            Some(id) if ids.contains(&id) => Err(Fault::DOCUMENT_ALREADY_EXISTS
                .because(format!(
                    "A document with id \"{id}\" already exists in another object of this server"
                ))
                .into()),
            Some(slug) => Err(Fault::BAD_USER_INPUT
                .because(format!(
                    "DocumentSlugAlreadyExistsError: another object of this server has a document with the name \"{slug}\""
                ))
                .into()),
        }
    }
}
