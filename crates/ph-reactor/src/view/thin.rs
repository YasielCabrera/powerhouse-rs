//! A head without the content of its document. Who reads a document and what
//! belongs to it seldom depend on the content, and that can be large.
use crate::{Document, execution::Head, links::Linked};
use anyhow::Result;
use ph_history::{Apart, Header};
use ph_wire::{AUTH, DOCUMENT};
use serde::{
    Deserialize, Deserializer,
    de::{IgnoredAny, MapAccess, Visitor},
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, fmt};

/// The fields that this leaves out are not read at all.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Thin {
    document: Shape,
    links: Linked,
    #[serde(default)]
    snapshot_scopes: Option<BTreeSet<String>>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Shape {
    header: Header,
    #[serde(deserialize_with = "scopes")]
    state: Value,
    #[serde(default)]
    apart: Apart,
}

/// The state with all of its scopes, but only two of them have a content.
fn scopes<'de, D: Deserializer<'de>>(from: D) -> Result<Value, D::Error> {
    struct Scopes;
    impl<'de> Visitor<'de> for Scopes {
        type Value = Value;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a state")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
            let mut state = serde_json::Map::new();
            while let Some(scope) = map.next_key::<String>()? {
                let value = if matches!(scope.as_str(), AUTH | DOCUMENT) {
                    map.next_value()?
                } else {
                    map.next_value::<IgnoredAny>()?;
                    json!({})
                };
                state.insert(scope, value);
            }
            Ok(state.into())
        }
    }
    from.deserialize_map(Scopes)
}

/// Read a stored head. `complete` tells for the permissions whether the
/// document needs its content.
pub(super) fn parse(text: &str, complete: impl Fn(&Value) -> bool) -> Result<Head> {
    let thin: Thin = serde_json::from_str(text)?;
    let Shape {
        header,
        state,
        apart,
    } = thin.document;
    if complete(&state[AUTH]) {
        return Ok(serde_json::from_str(text)?);
    }
    Ok(Head {
        document: Document {
            header,
            state,
            initial_state: json!({}),
            revisions: Default::default(),
            hashes: Default::default(),
            relationships: vec![],
            folders: Default::default(),
            renames: vec![],
            keep_slug: false,
            apart,
        },
        links: thin.links,
        bindings: Default::default(),
        targets: Default::default(),
        groups: Default::default(),
        snapshot_scopes: thin.snapshot_scopes,
        last_auth: None,
        newest: None,
        checkpoint: None,
    })
}

#[cfg(test)]
mod tests {
    use crate::{Action, Creation, DocumentKey, Reactor, Subject};
    use anyhow::Result;
    use ph_model::Registry;
    use ph_wire::{AUTH, Relationship};
    use serde_json::{Value, json};

    /// Every kind of document that decides in its own way what a peer gets.
    async fn write(r: &Reactor) -> Result<Vec<DocumentKey>> {
        let mut keys = vec![];
        for kind in [
            ph_examples::SPRINT,
            ph_examples::SPRINT,
            ph_examples::SPRINT,
            ph_examples::SPRINT,
            ph_examples::SPRINT,
            ph_examples::SPRINT,
            ph_system_models::GROUP,
            ph_system_models::document_drive::ID,
            ph_system_models::DRIVE,
        ] {
            let job = r.create(kind, Creation::default()).await?;
            keys.push(job.document().await?.key());
        }
        let send = async |at: usize, action: Action| {
            let job = r.execute(&keys[at], vec![action]).await?;
            job.ensure_applied()?;
            anyhow::Ok(())
        };
        let group = &keys[6].document_id;
        let grant = |principal: Value, condition: Value| {
            let mut grant = json!({"id":"some","effect":"allow","description":"",
                "principal":principal,"capability":{"can":"read"}});
            if !condition.is_null() {
                grant["where"] = condition;
            }
            grant
        };
        let is_open = json!({"eq":[{"attr":"doc.global.goal"},{"lit":"Open"}]});
        let rules = [
            grant(json!({"address":"0xreader"}), Value::Null),
            grant(json!({ "group": group }), Value::Null),
            grant(json!({"anyone":true}), is_open.clone()),
            grant(json!({"anyone":true}), is_open),
        ];
        for (at, goal) in ["Any", "Any", "Open", "Closed", "Any"].iter().enumerate() {
            send(at, Action::new("SET_GOAL", json!({ "goal": goal }))).await?;
        }
        for target in [0, 7, 8] {
            let edge = Relationship::new(&keys[target], &keys[5].document_id, "child");
            send(target, edge.action("ADD_RELATIONSHIP")).await?;
        }
        let member = json!({"address":"0xmember"});
        send(6, Action::new("ADD_MEMBER", member)).await?;
        for (at, rule) in rules.into_iter().enumerate() {
            let owner = json!({"id":"owner","effect":"allow","description":"",
                "principal":{"address":"0xowner"},"capability":{"can":"execute"}});
            let init = json!({"version":1,"grants":[owner, rule]});
            send(at, Action::scoped(AUTH, "INITIALIZE_AUTH", init)).await?;
        }
        let id = json!({"documentId":keys[4].document_id});
        send(4, Action::scoped("document", "DELETE_DOCUMENT", id)).await?;
        r.refresh_groups().await?;
        Ok(keys)
    }

    #[tokio::test]
    async fn a_head_without_its_content_gives_the_same_basis() -> Result<()> {
        let mut registry = Registry::new();
        registry.register_all([
            ph_examples::sprint()?,
            ph_system_models::group()?,
            ph_system_models::drive()?,
            ph_system_models::document_drive::model()?,
        ])?;
        let reactor = Reactor::memory(registry)?;
        let keys = write(&reactor).await?;
        let mut answers = std::collections::BTreeSet::new();
        for address in ["", "0xreader", "0xmember", "0xowner"] {
            let address = Some(address.to_owned()).filter(|a| !a.is_empty());
            let view = reactor.view(Subject { address, key: None });
            let mut expected = vec![];
            for key in &keys {
                let (_, head) = reactor.linked_head(key).await?;
                if let Some(basis) = view.replication_basis(key, &head.unwrap()).await? {
                    expected.push(format!("{key:?} {basis:?}"));
                }
            }
            let mut found = vec![];
            for (key, basis) in view.replication_bases(&keys).await? {
                found.push(format!("{key:?} {basis:?}"));
            }
            expected.sort();
            found.sort();
            assert_eq!(found, expected);
            answers.insert(found);
        }
        // Each of these readers sees something else.
        assert_eq!(answers.len(), 4);
        Ok(())
    }
}
