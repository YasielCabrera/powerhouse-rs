use anyhow::{Context, Result};
use ph_connect_worker::Service;
use ph_sdk::{Client, Creation, DocumentKey, Reactor, Registry, system_models};
use serde_json::{Value, json};

fn setup() -> Result<Service> {
    let mut registry = Registry::new();
    system_models::register(&mut registry)?;
    registry.register(ph_examples::sprint()?)?;
    let c = Client::new(Reactor::memory(registry)?);
    Ok(Service::new(c))
}

async fn written(
    s: &Service,
    method: &str,
    args: Value,
    primary: &str,
    expected: usize,
) -> Result<Value> {
    let value = s.call("tab", method, args).await?;
    let jobs = value["jobIds"].as_array().context("missing jobs")?;
    assert_eq!(value["documentId"], primary, "{method}");
    assert_eq!(jobs.len(), expected, "{method}: {value}");
    assert_eq!(value["jobId"], jobs[0]);
    for id in jobs {
        let job = s.call("other tab", "read.waitForJob", json!([id])).await?;
        assert_eq!(job["id"], *id);
        assert_eq!(job["result"]["allApplied"], true, "{method}: {job}");
        assert!(
            !job["consistencyToken"]["coordinates"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            s.call("tab", "read.getJobStatus", json!([id])).await?["id"],
            *id
        );
    }
    Ok(value)
}

#[tokio::test]
async fn rpc_handles_have_actual_durable_jobs_for_primary_and_related_writes() -> Result<()> {
    let s = setup()?;
    let key = s
        .client
        .create_named(system_models::DRIVE, "Home")
        .await?
        .key();
    let drive = &key.document_id;
    let folder = written(
        &s,
        "write.drives.addFolder",
        json!([drive, "Notes"]),
        drive,
        1,
    )
    .await?;
    let folder = folder["nodeId"].as_str().context("node id")?;
    let draft = s.client.new_document(
        ph_examples::SPRINT,
        None,
        Creation {
            name: "Entry".into(),
            ..Default::default()
        },
    )?;
    let id = draft["header"]["id"].as_str().unwrap();
    let added = written(
        &s,
        "write.drives.addFile",
        json!([drive, draft, folder]),
        id,
        2,
    )
    .await?;
    assert_eq!(
        s.client
            .drive(&key)
            .node(id)
            .await?
            .parent_folder
            .as_deref(),
        Some(folder)
    );
    let named = written(
        &s,
        "write.drives.renameNode",
        json!([drive, id, "Renamed"]),
        id,
        1,
    )
    .await?;
    assert_eq!(named["nodeId"], id);
    assert_ne!(named["jobId"], added["jobId"]);
    let copied = written(
        &s,
        "write.drives.copyNode",
        json!([drive, folder, null]),
        drive,
        2,
    )
    .await?;
    assert!(copied["nodeId"].is_null());
    assert!(
        s.call(
            "tab",
            "write.drives.copyNode",
            json!([drive,id,null,null,{"protocolVersions":{}}])
        )
        .await
        .is_err()
    );
    written(
        &s,
        "write.drives.moveNode",
        json!([drive, id, null]),
        drive,
        1,
    )
    .await?;
    assert!(s.client.drive(&key).node(id).await?.parent_folder.is_none());
    written(&s, "write.drives.removeNode", json!([drive, id]), drive, 2).await?;
    assert!(s.client.read().get(&DocumentKey::main(id)).await?.is_none());
    let nodes = s.client.drive(&key).listing().await?;
    let copy = nodes
        .list(Some(None), None)
        .into_iter()
        .find(|n| n.id != folder)
        .unwrap();
    let copied_file = nodes.list(Some(Some(&copy.id)), None)[0].id.clone();
    let child = s
        .client
        .create_under(
            &s.client
                .new_document(ph_examples::SPRINT, None, Default::default())?,
            &DocumentKey::main(&copied_file),
        )
        .await?;
    let token = child.readable().await?;
    assert!(
        token
            .coordinates
            .iter()
            .any(|c| c.document_id == copied_file)
    );
    written(
        &s,
        "write.drives.removeNode",
        json!([drive, copy.id]),
        drive,
        5,
    )
    .await?;
    for key in [DocumentKey::main(&copied_file), child.primary.key] {
        assert!(s.client.read().get(&key).await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn generic_parents_and_relationship_moves_keep_separate_job_destinations() -> Result<()> {
    let s = setup()?;
    let left = s
        .client
        .create_named(ph_examples::SPRINT, "Left")
        .await?
        .key();
    let right = s
        .client
        .create_named(ph_examples::SPRINT, "Right")
        .await?
        .key();
    let draft = s
        .client
        .new_document(ph_examples::SPRINT, None, Creation::default())?;
    let id = draft["header"]["id"].as_str().unwrap();
    written(&s, "write.create", json!([draft, left.document_id]), id, 2).await?;
    let edge = &s.client.read().edges(&left, false, None).await?[0];
    assert_eq!(edge.relationship_type, "child");
    let result = s
        .call(
            "tab",
            "write.moveRelationship",
            json!([left.document_id, right.document_id, id, "child"]),
        )
        .await?;
    for (label, target) in [("removed", &left), ("added", &right)] {
        let handle = &result[label];
        let job = s
            .call("tab", "read.waitForJob", json!([handle["jobId"]]))
            .await?;
        assert_eq!(job["documentId"], target.document_id);
    }
    assert!(s.client.read().edges(&left, false, None).await?.is_empty());
    assert_eq!(
        s.client.read().edges(&right, false, None).await?[0].target_id,
        id
    );
    // The first parent has no such relationship any more.
    let update = json!([left.document_id, id, "child", {"order": 1}]);
    let error = s.call("tab", "write.updateRelationship", update).await;
    let error = error.unwrap_err().to_string();
    assert!(error.starts_with("RelationshipNotFoundError"), "{error}");
    let again = json!([left.document_id, right.document_id, id, "child"]);
    s.call("tab", "write.moveRelationship", again).await?;
    assert_eq!(s.client.read().edges(&right, false, None).await?.len(), 1);
    let deletion = written(&s, "write.deleteDocument", json!([id]), id, 2).await?;
    let job = s
        .call("tab", "read.waitForJob", json!([deletion["jobId"]]))
        .await?;
    assert_eq!(job["deletedDocument"], true);
    assert!(s.client.read().edges(&right, false, None).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn an_expired_job_answers_at_once() -> Result<()> {
    let s = setup()?;
    let job = s.call("tab", "read.getJobStatus", json!(["gone"])).await?;
    assert_eq!(job["status"], "FAILED");
    assert_eq!(job["error"]["name"], "JobNotFoundError");
    let wait = s.call("tab", "read.waitForJob", json!(["gone"])).await;
    let error = wait.unwrap_err().to_string();
    assert!(error.starts_with("JobNotFoundError"), "{error}");
    Ok(())
}
