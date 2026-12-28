use super::*;
use crate::jobs::{delivered, group, handle, job, settled};
use ph_sdk::{Action, Admission, Creation, Plan, Propagation, Relationship, WriteHandle};
use serde_json::Map;
use std::sync::{Arc, PoisonError, Weak};

type Turn = tokio::sync::Mutex<()>;
/// Undo and redo of one scope take turns, as in TypeScript, because each one
/// looks for its target after the write before it.
#[derive(Default)]
pub(crate) struct Retractions(Mutex<BTreeMap<(DocumentKey, String), Weak<Turn>>>);
impl Retractions {
    fn turn(&self, key: &DocumentKey, scope: &str) -> Arc<Turn> {
        let mut turns = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        turns.retain(|_, turn| turn.strong_count() > 0);
        let known = turns.entry((key.clone(), scope.to_owned())).or_default();
        let turn = known.upgrade().unwrap_or_default();
        *known = Arc::downgrade(&turn);
        turn
    }
}

fn action(value: &Value, identity: &ph_signing::Identity, guests_only: bool) -> Result<Action> {
    // Connect's addActionContext supplies a draft signer with no signatures.
    // Only an exact match may request local signing. Imports and signed
    // inputs always go through the normal signature verification path.
    // A site without a way to verify an account ignores the draft signer: the
    // page then has an account and a key that this worker does not know. It
    // signs as the guest, so no signature names an account that nobody checked.
    if let Some(signer) = value.pointer("/context/signer")
        && signer["signatures"].as_array().is_some_and(Vec::is_empty)
    {
        ensure!(
            guests_only || identity.matches_draft(signer),
            "IdentityMismatch"
        );
        let mut draft = value.clone();
        draft["context"]
            .as_object_mut()
            .context("invalid context")?
            .remove("signer");
        return action(&draft, identity, guests_only);
    }
    if value
        .pointer("/context/signer")
        .is_some_and(|v| !v.is_null())
    {
        return ph_wire::action_from_json(value.clone());
    }
    let mut a = Action::scoped(
        value["scope"].as_str().unwrap_or("global"),
        text(&value["type"])?,
        value["input"].clone(),
    );
    if let Some(id) = value["id"].as_str() {
        a.id = id.to_string();
    }
    if let Some(time) = value["timestampUtcMs"].as_str() {
        a.timestamp_utc_ms = time.into();
    }
    a.context = value.get("context").filter(|ctx| !ctx.is_null()).cloned();
    a.validate()?;
    Ok(a)
}
fn actions(
    list: &Value,
    identity: &ph_signing::Identity,
    guests_only: bool,
) -> Result<Vec<Action>> {
    list.as_array()
        .context("missing actions")?
        .iter()
        .map(|v| action(v, identity, guests_only))
        .collect()
}
impl Service {
    pub(crate) fn draft(&self, ty: &str, options: &Value) -> Result<Value> {
        if let Some(policy) = options["signaturePolicy"].as_str() {
            ensure!(policy == "v2-required", "UnsupportedSignaturePolicy");
        }
        for (k, v) in options["protocolVersions"]
            .as_object()
            .into_iter()
            .flatten()
        {
            ensure!(ph_wire::protocols()[k] == *v, "UnsupportedProtocolVersion");
        }
        let version = options["documentModelVersion"]
            .as_u64()
            .map(u32::try_from)
            .transpose()?;
        let create: Creation = if options.is_null() {
            Creation::default()
        } else {
            serde_json::from_value(options.clone())?
        };
        self.client.new_document(ty, version, create)
    }
    pub(crate) async fn presented(&self, call: &Call<'_>, h: WriteHandle) -> Result<Value> {
        if call.write {
            return Ok(handle(&h));
        }
        if call.method.ends_with("Async") {
            let info = job(&h.info().await?);
            return Ok(if call.method.starts_with("create") {
                json!({"jobs":{(h.id):info}})
            } else {
                info
            });
        }
        delivered(&h).await
    }
    pub(crate) async fn create(
        &self,
        call: &Call<'_>,
        draft: &Value,
        parent: Option<&str>,
        folder: Option<&str>,
    ) -> Result<Value> {
        let set = if let Some(id) = parent {
            let k = DocumentKey::new(id, draft["header"]["branch"].as_str().unwrap_or("main"));
            if call.method.ends_with("createDocumentInDrive") {
                self.client.drive(&k).add_draft(draft, folder).await?
            } else {
                self.client.create_under(draft, &k).await?
            }
        } else {
            self.client.create_document(draft).await?.into()
        };
        if call.write {
            return Ok(group(&set));
        }
        if call.method.ends_with("Async") {
            let mut jobs = Map::new();
            for (i, h) in set.handles().enumerate() {
                let key = match i {
                    0 => "create".into(),
                    1 => "parent".into(),
                    n => format!("placement:{}", n - 1),
                };
                jobs.insert(key, job(&h.info().await?));
            }
            return Ok(json!({"jobs":jobs}));
        }
        Ok(set.document().await?.as_ph_document())
    }
    pub(crate) async fn write(&self, call: &Call<'_>, name: &str) -> Result<Value> {
        let a = call.args;
        let c = &self.client;
        let r = c.reactor();
        let (target, ops) = match name {
            "createEmpty" | "createEmptyAsync" => {
                let doc = self.draft(text(&a[0])?, &a[1])?;
                return self
                    .create(call, &doc, a[1]["parentIdentifier"].as_str(), None)
                    .await;
            }
            "create" | "createAsync" => return self.create(call, &a[0], a[1].as_str(), None).await,
            "createDocumentInDrive" => {
                return self.create(call, &a[1], a[0].as_str(), a[2].as_str()).await;
            }
            "execute" | "executeAsync" => (
                key(&a[0], &a[1])?,
                actions(&a[2], r.identity(), self.guests_only)?,
            ),
            "executeBatch" => return self.batch(call).await,
            "loadBatch" => return self.load(&a[0]).await,
            "rename" => (
                key(&a[0], &a[2])?,
                vec![Action::new("SET_NAME", json!({"name":text(&a[1])?}))],
            ),
            "setPreferredEditor" => (
                key(&a[0], &a[2])?,
                vec![Action::new(
                    "SET_PREFERRED_EDITOR",
                    json!({"preferredEditor":a[1]}),
                )],
            ),
            "upgradeDocument" => {
                let target = key(&a[0], &Value::Null)?;
                let options =
                    serde_json::from_value::<Option<ph_sdk::UpgradeOptions>>(a[2].clone())?
                        .unwrap_or_default();
                let version = serde_json::from_value(a[1].clone())?;
                return match c.upgrade_document(&target, version, options).await? {
                    ph_sdk::Upgrade::Unchanged(key) if call.write => Ok(settled(&key)),
                    ph_sdk::Upgrade::Unchanged(key) => {
                        Ok(c.read().require(&key).await?.as_ph_document())
                    }
                    ph_sdk::Upgrade::Applied(handle) => self.presented(call, handle).await,
                };
            }
            "undo" | "redo" => {
                let key = key(&a[0], &a[2])?;
                let scope = a[1].as_str().unwrap_or("global");
                let turn = self.retractions.turn(&key, scope);
                let _turn = turn.lock().await;
                let targets = c.read().targets(&key, scope).await?;
                // One edit, also of a group. An editor plans the undo of a group.
                let target = match name {
                    "undo" => targets.undo_target,
                    _ => targets.redo_target,
                };
                let target = target.context("NoUndoRedoTargetError")?;
                let retract = Action::scoped(scope, "RETRACT", json!({"target":target}));
                let handle = c.execute(&key, vec![retract]).await?;
                // The next one looks for its target after this write.
                let _ = handle.readable().await;
                return self.presented(call, handle).await;
            }
            "addRelationship" | "updateRelationship" | "removeRelationship" => {
                let branch = if name == "removeRelationship" {
                    &a[3]
                } else {
                    &a[4]
                };
                let source = r.resolve(&key(&a[0], branch)?).await?;
                let target = r.resolve(&key(&a[1], branch)?).await?;
                let mut edge = Relationship::new(&source, &target.document_id, text(&a[2])?);
                if name != "removeRelationship" && !a[3].is_null() {
                    edge = edge.metadata(a[3].clone());
                }
                if name == "updateRelationship" {
                    r.require_relationship(&edge).await?;
                }
                let op = edge.action(match name {
                    "addRelationship" => "ADD_RELATIONSHIP",
                    "updateRelationship" => "UPDATE_RELATIONSHIP",
                    _ => "REMOVE_RELATIONSHIP",
                });
                (source, vec![op])
            }
            "moveRelationship" => {
                let source = r.resolve(&key(&a[0], &a[4])?).await?;
                let dest = r.resolve(&key(&a[1], &a[4])?).await?;
                let target = r.resolve(&key(&a[2], &a[4])?).await?;
                let edge = Relationship::new(&source, &target.document_id, text(&a[3])?);
                let (from, to) = c.move_link_handles(&edge, &dest).await?;
                return Ok(if call.write {
                    json!({"removed":handle(&from),"added":handle(&to)})
                } else {
                    json!({"source":delivered(&from).await?,"target":delivered(&to).await?})
                });
            }
            "deleteDocument" | "deleteDocuments" => {
                ensure!(
                    a[1].is_null() || matches!(a[1].as_str(), Some("none" | "cascade")),
                    "invalid propagation mode"
                );
                let ids = if name == "deleteDocument" {
                    std::slice::from_ref(&a[0])
                } else {
                    a[0].as_array().context("expected ids")?.as_slice()
                };
                let mut removed = vec![];
                for id in ids {
                    let k = r.resolve(&key(id, &Value::Null)?).await?;
                    let (_, receipt) = c
                        .delete_with_receipt(
                            &k,
                            if a[1] == "cascade" {
                                Propagation::Cascade
                            } else {
                                Propagation::Orphan
                            },
                            false,
                        )
                        .await?;
                    removed.push(group(&receipt));
                }
                return Ok(if !call.write {
                    Value::Null
                } else if name == "deleteDocument" {
                    removed.remove(0)
                } else {
                    Value::Array(removed)
                });
            }
            _ => anyhow::bail!("UnknownRpcMethod: {name}"),
        };
        self.presented(call, c.execute(&target, ops).await?).await
    }
    async fn batch(&self, call: &Call<'_>) -> Result<Value> {
        let mut plans = vec![];
        for item in call.args[0]["jobs"]
            .as_array()
            .context("missing job plans")?
        {
            let mut plan = item.clone();
            if plan["documentIdOrSlug"].is_null() {
                plan["documentIdOrSlug"] = item["documentId"].clone();
            }
            plan["actions"] = json!(actions(
                &item["actions"],
                self.client.reactor().identity(),
                self.guests_only
            )?);
            plans.push(serde_json::from_value::<Plan>(plan)?);
        }
        let batch = self
            .client
            .reactor()
            .submit_batch(plans, Admission::Local)
            .await?;
        let mut jobs = Map::new();
        let mut handles = Map::new();
        let mut order = vec![];
        for (k, h) in batch.jobs {
            jobs.insert(k.clone(), job(&h.info().await?));
            handles.insert(k.clone(), handle(&h));
            order.push(k);
        }
        Ok(if call.write {
            json!({"kind":"batch-write-handle","jobs":jobs,"handles":handles,"planOrder":order})
        } else {
            json!({"jobs":jobs})
        })
    }
    async fn load(&self, request: &Value) -> Result<Value> {
        let plans = ph_sdk::LoadPlan::parse(request["jobs"].clone())?;
        let results = self.client.load_batch("worker-import", plans).await?;
        let jobs = results
            .into_iter()
            .map(|(k, j)| (k, job(&j)))
            .collect::<Map<_, _>>();
        Ok(json!({"jobs":jobs}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_context_must_identify_the_active_signer() -> Result<()> {
        let identity = ph_signing::Identity::ephemeral();
        let mut draft = Action::new("SET_NAME", json!({"name":"Field notes"}));
        identity.sign("document", &mut draft, "")?;
        let signed = json!(draft);
        let parsed = action(&signed, &identity, false)?;
        ph_signing::verify("document", &parsed)?;
        let mut hint = signed.clone();
        hint["context"]["signer"]["signatures"] = json!([]);
        let mut local = action(&hint, &identity, false)?;
        assert!(local.context.as_ref().unwrap().get("signer").is_none());
        identity.sign("document", &mut local, "")?;
        ph_signing::verify("document", &local)?;
        assert!(action(&hint, &ph_signing::Identity::ephemeral(), false).is_err());
        for (a, b) in [
            ("user", "address"),
            ("user", "networkId"),
            ("user", "chainId"),
            ("app", "key"),
            ("app", "name"),
        ] {
            let mut forged = hint.clone();
            forged["context"]["signer"][a][b] = json!("someone else");
            assert!(action(&forged, &identity, false).is_err());
            let mut guest = action(&forged, &identity, true)?;
            identity.sign("document", &mut guest, "")?;
            let signer = guest.context.unwrap()["signer"].clone();
            assert_eq!(signer["user"], json!(identity.user()));
            assert_eq!(signer["app"]["key"], identity.did());
            // A signature of somebody else is never replaced.
            forged["context"]["signer"]["signatures"] =
                signed["context"]["signer"]["signatures"].clone();
            let kept = action(&forged, &identity, true)?;
            assert_eq!(kept.context.unwrap(), forged["context"]);
        }
        Ok(())
    }
}
