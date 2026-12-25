//! What the window lists. It keeps the name, the type and the times of each
//! document, and reads a document again only after a change. A drive with very
//! many documents then costs little memory, and an edit in it stays quick.
use anyhow::Result;
use ph_policy::referenced_group_ids;
use ph_sdk::{AUTH, DOCUMENT, Document, DocumentKey, Event, Filter, View, system_models::GROUP};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use tokio::sync::broadcast::{Receiver, error::TryRecvError};

#[derive(Default)]
pub(crate) struct Catalog {
    /// By document ID, on the main branch. It has deleted documents too,
    /// because the names in a drive depend on them.
    pub documents: BTreeMap<String, Document>,
    /// The groups in the policy of each document that has some. A person can
    /// read a group while a live document that they can read names it. None if
    /// the person cannot read the policy.
    groups: BTreeMap<String, Option<Vec<String>>>,
    changed: BTreeSet<String>,
    /// More changed than `changed` tells.
    stale: bool,
}

fn named_groups(doc: &Document) -> Option<Vec<String>> {
    if doc.deleted() {
        return Some(vec![]);
    }
    doc.state.get(AUTH).map(referenced_group_ids)
}

/// The parts of a document that a list shows and that place it in a drive.
fn brief(mut doc: Document) -> Document {
    doc.state = json!({DOCUMENT: doc.state[DOCUMENT].take()});
    doc.revisions.retain(|scope, _| scope == AUTH);
    Document {
        header: doc.header,
        state: doc.state,
        initial_state: json!(null),
        revisions: doc.revisions,
        hashes: BTreeMap::new(),
        relationships: vec![],
        folders: Default::default(),
        renames: doc.renames,
        keep_slug: doc.keep_slug,
    }
}

impl Catalog {
    pub async fn read(view: &View) -> Result<Self> {
        let mut all = Self::default();
        let filter = Filter {
            include_deleted: true,
            ..Default::default()
        };
        view.each(&filter, |doc| {
            all.insert(doc);
        })
        .await?;
        Ok(all)
    }
    fn insert(&mut self, doc: Document) {
        let id = doc.header.id.clone();
        let groups = named_groups(&doc);
        if groups.as_ref().is_none_or(|groups| !groups.is_empty()) {
            self.groups.insert(id.clone(), groups);
        }
        self.documents.insert(id, brief(doc));
    }
    /// The next `refresh` reads everything.
    pub fn forget(&mut self) {
        self.stale = true;
    }
    /// Remember all events that wait.
    pub fn receive(&mut self, events: &mut Receiver<Event>) {
        loop {
            match events.try_recv() {
                Ok(event) => self.note(Some(event)),
                Err(TryRecvError::Lagged(_)) => self.note(None),
                Err(_) => break,
            }
        }
    }
    /// Remember which document an event is about. None stands for events that
    /// came too fast to receive them all.
    pub fn note(&mut self, event: Option<Event>) {
        match event {
            Some(Event::Document { key, .. }) if key.branch == "main" => {
                self.changed.insert(key.document_id);
            }
            Some(Event::Purged { id, .. }) => {
                self.changed.insert(id);
            }
            Some(_) => {}
            None => self.stale = true,
        }
    }
    pub async fn refresh(&mut self, view: &View) -> Result<()> {
        while !self.stale
            && let Some(id) = self.changed.first().cloned()
        {
            // An error leaves the ID for the next attempt.
            let new = document(view, &id).await?;
            let old = self.documents.get(&id);
            // A policy and the members of a group also decide who can read
            // other documents.
            let policy = |doc: Option<&Document>| {
                let doc = doc?;
                let group = doc.header.document_type == GROUP;
                Some((group, doc.revisions.get(AUTH).copied()))
            };
            let shared = [policy(old), policy(new.as_ref())];
            let named = [
                self.groups.get(&id).cloned().unwrap_or(Some(vec![])),
                new.as_ref().map_or(Some(vec![]), named_groups),
            ];
            let [Some(before), Some(after)] = named else {
                self.stale = true;
                break;
            };
            if shared.iter().flatten().any(|(group, _)| *group)
                || (old.is_some() && shared[0] != shared[1])
            {
                self.stale = true;
                break;
            }
            let mut rosters = vec![];
            for group in before.into_iter().chain(after).collect::<BTreeSet<_>>() {
                rosters.push((document(view, &group).await?, group));
            }
            rosters.push((new, id.clone()));
            for (doc, id) in rosters {
                self.documents.remove(&id);
                self.groups.remove(&id);
                doc.into_iter().for_each(|doc| self.insert(doc));
            }
            self.changed.remove(&id);
        }
        if self.stale {
            *self = Self::read(view).await?;
        }
        Ok(())
    }
}
async fn document(view: &View, id: &str) -> Result<Option<Document>> {
    let doc = view.bare(&DocumentKey::main(id), true).await?;
    // A slug finds a document too.
    Ok(doc.filter(|doc| doc.header.id == id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        sharing::Change,
        workspace::{Command, Workspace},
    };
    use ph_runtime::{Config, Runtime};
    use ph_sdk::{Action, Client, Creation, GLOBAL, Grant, Principal, Propagation, Subject};

    #[tokio::test]
    async fn a_refresh_after_each_change_agrees_with_a_full_read() -> Result<()> {
        let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
        ws.demo().await?;
        let mut events = ws.runtime.reactor().subscribe();
        let mut catalog = ws.catalog().await?;
        // Otherwise each edit would read everything again.
        assert!(catalog.groups.is_empty());
        let snapshot = ws.snapshot().await?;
        let sprint = snapshot.selected.unwrap().key();
        let folder = snapshot.folders[0].id.clone();
        let new = |model: &str| Command::New {
            model: model.into(),
            name: "Another".into(),
        };
        let member = "0x621037EF96f424D93698209A8f1103212d4821BD".to_owned();
        let changes = [
            Command::Rename(sprint.clone(), "Renamed".into()),
            Command::Execute(
                sprint.clone(),
                vec![Action::new("SET_GOAL", json!({"goal":"new"}))],
            ),
            Command::Folder("Folder".into()),
            Command::Move {
                id: sprint.document_id.clone(),
                folder: Some(folder),
            },
            Command::Duplicate(sprint.clone(), "Copy".into()),
            Command::Share(sprint.clone(), Change::Protect),
            new(ph_sdk::system_models::DRIVE),
            new(GROUP),
            Command::Delete(sprint),
        ];
        for change in changes {
            let name = format!("{change:?}");
            // The group is the selected document after `New`.
            let group = matches!(&change, Command::New { model, .. } if model == GROUP);
            ws.apply(change).await?;
            if group {
                let key = ws.prefs.selected.clone().unwrap();
                let change = Change::AddMember(member.clone());
                ws.apply(Command::Share(key, change)).await?;
            }
            catalog.receive(&mut events);
            let view = ws.runtime.client.read();
            catalog.refresh(&view).await?;
            let full = Catalog::read(&view).await?;
            assert_eq!(json!(catalog.documents), json!(full.documents), "{name}");
            let shown = ws.show(&catalog).await?;
            assert_eq!(
                format!("{:?}", shown.documents),
                format!("{:?}", ws.snapshot().await?.documents),
                "{name}"
            );
        }
        ws.close().await
    }

    /// A member can read a group while a live document names it.
    #[tokio::test]
    async fn a_document_shows_and_hides_the_group_that_it_names() -> Result<()> {
        const MEMBER: &str = "0xa2";
        let runtime = Runtime::open(Config::in_memory()).await?;
        let owner: &Client = &runtime.client;
        let named = |name: &str| Creation {
            name: name.into(),
            ..Default::default()
        };
        let create = async |model: &str, name: &str| {
            let job = owner.create_protected(model, named(name)).await?;
            anyhow::Ok(job.document().await?.key())
        };
        let group = create(GROUP, "Team").await?;
        owner.roster(&group).add(MEMBER).await?;
        let view = owner.as_subject(Subject {
            address: Some(MEMBER.into()),
            key: None,
        });
        let mut events = owner.reactor().subscribe();
        let mut catalog = Catalog::read(&view).await?;
        let mut check = async |shown: bool, scopes: &str| {
            catalog.receive(&mut events);
            catalog.refresh(&view).await?;
            let full = Catalog::read(&view).await?;
            assert_eq!(json!(catalog.documents), json!(full.documents), "{scopes}");
            let group = catalog.documents.contains_key(&group.document_id);
            assert_eq!(group, shown, "{scopes}");
            anyhow::Ok(())
        };
        // Without `auth` the member cannot see which groups the policy names.
        for scopes in [&[GLOBAL, DOCUMENT, AUTH][..], &[GLOBAL, DOCUMENT]] {
            let name = scopes.join(" ");
            check(false, &name).await?;
            let doc = create(ph_examples::SPRINT, "Launch").await?;
            for scope in scopes {
                let team = Principal::Group(group.document_id.clone());
                let grant = Grant::read(&format!("team-{scope}"), team, scope);
                owner.sharing(&doc).set(grant).await?;
            }
            check(true, &name).await?;
            owner.delete(&doc, Propagation::Orphan).await?;
            check(false, &name).await?;
        }
        runtime.close().await
    }
}
