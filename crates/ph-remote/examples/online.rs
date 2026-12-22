//! A store-free console client for interop/online.mjs. It has no
//! dependency on the server's signing key or model implementation.
use anyhow::{Context, Result, ensure};
use ph_remote::{
    Action, ActionCandidate, Client, Decision, DocumentKey, Propagation, Relationship,
};
use serde_json::json;
use std::time::Duration;
#[tokio::main]
async fn main() -> Result<()> {
    let arg = std::env::args().nth(1).context("missing /graphql/r URL")?;
    let signer = ph_signing::Identity::from_key(
        ph_identity::AppKey::generate().signing_key(),
        "Online",
        ph_signing::User {
            address: "0x0000000000000000000000000000000000000012".into(),
            network_id: "eip155".into(),
            chain_id: 1,
        },
    );
    let url = if arg == "--handshake" {
        use std::io::Write;
        println!(
            "{}",
            json!({"key":signer.did(),"address":signer.user().address})
        );
        std::io::stdout().flush()?;
        let mut url = String::new();
        std::io::stdin().read_line(&mut url)?;
        url.trim().to_owned()
    } else {
        arg
    };
    let peer = Client::new(&url)?;
    let models = peer.models(Some("lab"), "", 10).await?;
    let model = models
        .items
        .iter()
        .find(|m| m.id == "lab/sprint")
        .context("missing Sprint")?;
    ensure!(
        model.specification["state"]["global"]["schema"]
            .as_str()
            .is_some_and(|s| s.contains("SprintState"))
    );
    let a = peer.create_empty("lab/drive", None).await?;
    let b = peer.create_empty("lab/drive", None).await?;
    let left = DocumentKey::main(&a.id);
    let right = DocumentKey::main(&b.id);
    let defaults = peer
        .create_defaults(Some("lab/sprint"), Some(&a.id))
        .await?;
    ensure!(
        defaults.signature_policy == "v2-required"
            && defaults.protocol_versions.get("base-reducer") == Some(&3)
    );
    let doc = peer.create_empty(&model.id, Some(&a.id)).await?;
    let key = DocumentKey::main(&doc.id);
    ensure!(peer.is_served(&key, None).await?);
    ensure!(peer.rename(&key, "Quarterly").await?.name == "Quarterly");
    ensure!(
        peer.editor(&key, Some("lab/tracker"))
            .await?
            .preferred_editor
            .as_deref()
            == Some("lab/tracker")
    );
    let ids = [key.clone(), left.clone(), key.clone()];
    let docs = peer.get_many(&ids, None, None).await?;
    ensure!(docs.len() == 3 && docs[0] == docs[2] && docs[1].id == a.id);
    ensure!(
        peer.get_many(&[key.clone(), DocumentKey::main("unknown")], None, None)
            .await
            .is_err()
    );
    let goal = Action::new("SET_GOAL", json!({"goal":"Ship"}));
    let prediction = peer.evaluate(&key, &[ActionCandidate::from(&goal)]).await?;
    ensure!(prediction.all_allowed && prediction.evaluations[0].decision == Decision::Allow);
    let job = peer.submit(&key, &[goal]).await?;
    let written = peer.wait(&job.id, Duration::from_secs(10)).await?;
    ensure!(
        written.status == "READ_READY"
            && written
                .result
                .as_ref()
                .is_some_and(|r| r["allApplied"] == true)
    );
    let read = peer
        .read(&key, None, Some(&written.consistency_token))
        .await?;
    ensure!(read.document.state["global"]["goal"] == "Ship");
    ensure!(peer.targets(&key, "global").await?.undo_target.is_some());
    let slug = Action::new("SET_SLUG", json!({"slug":"next-release"}));
    peer.execute(&key, &[slug]).await?;
    ensure!(
        peer.resolve_id_or_slug(&DocumentKey::main("next-release"))
            .await?
            == doc.id
    );
    let ref_link = Relationship::new(&left, &doc.id, "reference").metadata(json!({"n":1}));
    peer.link(&ref_link).await?;
    peer.update_link(&ref_link.clone().metadata(json!({"n":2})))
        .await?;
    let updated = peer.edges(&key, true, Some("reference"), "", 10).await?;
    ensure!(updated.items.len() == 1 && updated.items[0].metadata["n"] == 2);
    ensure!(peer.related(&left, false, "reference", "", 10).await?.items[0].id == doc.id);
    let moved = peer.move_link(&ref_link, &b.id).await?;
    ensure!(moved.source.id == a.id && moved.target.id == b.id);
    peer.unlink(&Relationship::new(&right, &doc.id, "reference"))
        .await?;
    ensure!(
        peer.edges(&key, true, Some("reference"), "", 10)
            .await?
            .items
            .is_empty()
    );
    ensure!(peer.sync_holds(None, Some(&doc.id)).await?.is_empty());
    let collection = format!("drive.main.{}", a.id);
    ensure!(peer.agreement(&collection).await?.collection_id == collection);
    ensure!(peer.delete(&doc.id, Propagation::Orphan).await?);
    ensure!(peer.delete_many(&[a.id, b.id], Propagation::Orphan).await?);
    println!(
        "PASS  Remote discovery, scoped access, job receipts, consistency, slugs, relationships, agreement and deletion"
    );
    signed(&peer, signer).await?;
    Ok(())
}

async fn signed(peer: &Client, signer: ph_remote::Identity) -> Result<()> {
    use ph_remote::{Creation, Filter, UpgradeOptions};
    let writer = peer
        .writer()
        .signed_by(signer.clone())
        .timeout(Duration::from_secs(10));
    let lab = peer.create_empty("lab/drive", None).await?;
    let model = ph_examples::sprint()?;
    let draft = writer
        .new_document(
            &model,
            Creation {
                name: "Remote".into(),
                ..Default::default()
            },
            Some(&lab.id),
        )
        .await?;
    let file = writer.create(&draft, Some(&lab.id)).await?;
    let key = DocumentKey::main(&file.id);
    ensure!(file.id == draft["header"]["id"] && file.name == "Remote");
    let handle = writer
        .submit(&key, vec![Action::new("SET_GOAL", json!({"goal":"First"}))])
        .await?;
    handle.written().await?.ensure_applied()?;
    ensure!(handle.document().await?.state["global"]["goal"] == "First");
    writer.slug(&key, "write-here").await?;
    let alias = DocumentKey::main("write-here");
    writer
        .apply(&alias, Action::new("SET_GOAL", json!({"goal":"Second"})))
        .await?;
    ensure!(writer.undo(&alias, "global").await?.state["global"]["goal"] == "First");
    ensure!(writer.redo(&key, "global").await?.state["global"]["goal"] == "Second");
    let history = peer.operations(&key, &Filter::default(), "", 100).await?;
    ensure!(history.items.len() >= 6);
    for op in &history.items {
        ensure!(
            op.action.signer_key() == Some(signer.did()),
            "wrong signer on {}",
            op.action.kind
        );
        ph_signing::verify_for(&file.id, "main", &op.action)?;
    }
    let parent = peer
        .operations(&DocumentKey::main(lab.id), &Filter::default(), "", 100)
        .await?;
    let link = parent
        .items
        .iter()
        .find(|o| {
            o.action.kind == "ADD_RELATIONSHIP" && o.action.input["targetId"] == key.document_id
        })
        .context("missing signed parent link")?;
    ensure!(link.action.signer_key() == Some(signer.did()));
    ph_signing::verify_for(
        link.action.input["sourceId"].as_str().unwrap_or_default(),
        "main",
        &link.action,
    )?;
    println!("PASS  Caller-signed child and parent, receipts, slug writes, undo and redo");
    let step = |goal: &str| Action::new("SET_GOAL", json!({"goal":goal}));
    let push = vec![step("Third"), step("Fourth")];
    ensure!(writer.execute(&key, push.clone()).await.is_err());
    let writer = writer.with_models(ph_examples::registry()?);
    ensure!(
        writer
            .execute(&key, vec![step("No"), Action::new("RETRACT", json!({}))])
            .await
            .is_err()
    );
    ensure!(
        writer
            .execute(&key, vec![step("No"), Action::new("SET_GOAL", json!({}))])
            .await
            .is_err()
    );
    ensure!(
        peer.operations(&key, &Filter::default(), "", 100)
            .await?
            .items
            == history.items
    );
    let after = writer.execute(&key, push).await?;
    ensure!(after.state["global"]["goal"] == "Fourth");
    let history = peer.operations(&key, &Filter::default(), "", 100).await?;
    let third = history
        .items
        .iter()
        .find(|o| o.action.input["goal"] == "Third")
        .context("third missing")?;
    let fourth = history
        .items
        .iter()
        .find(|o| o.action.input["goal"] == "Fourth")
        .context("fourth missing")?;
    ph_signing::verify_for(&file.id, "main", &fourth.action)?;
    let mut wire = json!(fourth.action);
    ph_wire::normalize_signatures(&mut wire)?;
    let previous = wire["context"]["signer"]["signatures"][0]
        .as_str()
        .context("missing signature")?
        .split(", ")
        .nth(3)
        .context("missing previous state")?;
    ensure!(
        previous == third.hash,
        "fourth edit did not sign the third's state"
    );
    let (one, two) = tokio::join!(writer.undo(&alias, "global"), writer.undo(&key, "global"));
    one?;
    two?;
    ensure!(peer.get(&key).await?.state["global"]["goal"] == "Second");
    println!(
        "PASS  Multi-action signatures predict intermediate states, concurrent undo is serialized by ID"
    );
    let family = ph_sprint_example::board::models()?;
    let draft = writer
        .new_document(&family[0], Creation::default(), None)
        .await?;
    let board = writer.create(&draft, None).await?;
    let key = DocumentKey::main(board.id);
    writer
        .apply(
            &key,
            Action::new("RENAME_BOARD", json!({"title":"Preserved"})),
        )
        .await?;
    let board = writer.upgrade(&key, 2, UpgradeOptions::default()).await?;
    ensure!(
        board.state["document"]["version"] == 2
            && board.state["global"]["title"] == "Preserved"
            && board.state["global"]["items"] == json!([])
    );
    ensure!(writer.upgrade(&key, 2, UpgradeOptions::default()).await? == board);
    ensure!(
        writer
            .upgrade(&key, 1, UpgradeOptions::default())
            .await
            .is_err()
    );
    println!(
        "PASS  Signed board upgrade retains v1 edits, rejects downgrade and avoids a duplicate write"
    );
    let drive = peer.create_empty(ph_remote::drive::DRIVE, None).await?;
    let folder = writer.drive(&drive.id);
    let root = folder.mkdir("Reports", None).await.context("root folder")?;
    let sub = folder
        .mkdir("Archives", Some(&root.id))
        .await
        .context("nested folder")?;
    ensure!(folder.move_node(&root.id, Some(&sub.id)).await.is_err());
    ensure!(folder.rename(&sub.id, "Decisions").await?.name == "Decisions");
    let new = writer
        .new_document(
            &model,
            Creation {
                name: "Minutes".into(),
                ..Default::default()
            },
            Some(&drive.id),
        )
        .await?;
    let note = folder
        .add_draft(&new, Some(&sub.id))
        .await
        .context("add draft to nested folder")?;
    ensure!(folder.node(&note.id).await?.parent_folder.as_ref() == Some(&sub.id));
    ensure!(folder.rename(&note.id, "Agenda").await?.name == "Agenda");
    ensure!(
        folder
            .move_node(&note.id, None)
            .await?
            .parent_folder
            .is_none()
    );
    ensure!(
        folder
            .add(&file.id, Some(&root.id))
            .await?
            .parent_folder
            .as_ref()
            == Some(&root.id)
    );
    ensure!(folder.detach(&root.id).await? == 3);
    ensure!(peer.drive_node(&drive.id, &file.id).await?.is_none());
    ensure!(peer.get(&DocumentKey::main(&file.id)).await?.name == file.name);
    ensure!(folder.detach(&note.id).await? == 1);
    ensure!(peer.get(&DocumentKey::main(&note.id)).await?.name == "Agenda");
    println!(
        "PASS  Signed drive creation, nested folders, cycle refusal, move, rename and safe detach"
    );
    Ok(())
}
