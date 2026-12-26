//! Requests for a document that another server has, and this one not yet.
use super::*;
use ph_sdk::{Archive, Client, WriteHandle, system_models::DRIVE};

impl Server {
    /// Store a document of another server, as a sync does. Nobody gets access.
    async fn receive(&self, archive: Archive) -> Result<()> {
        let client = Client::new(self.api.host.reactor.clone());
        let handle: WriteHandle = client.import(archive).await?;
        handle.readable().await?.ensure_success()
    }
    async fn send(&self, key: &DocumentKey) -> Result<Archive> {
        Client::new(self.api.host.reactor.clone()).export(key).await
    }
    /// The error of a request, with the code that a client decides with.
    async fn error(&self, person: &Person, query: &str) -> Result<Value> {
        let reply = self
            .api
            .execute("workflow-runtime", self.login(person)?, query);
        let reply = json!(reply.await?);
        Ok(reply["errors"][0].clone())
    }
}
/// The drive, and the workflow that is only on the other server.
async fn elsewhere(here: &Server, w: &World) -> Result<(DocumentKey, DocumentKey, Archive)> {
    let there = World::new().await?.serve(vec![], true).await?;
    let person = Person::new(EDITOR)?;
    there.api.host.credentials.grant(&person.claims(), None)?;
    let key = there.create(&person, WORKFLOW, "Arriving").await?;
    there.edit(&person, &key, draft()).await?;
    let archive = there.send(&key).await?;
    there.stop().await?;
    let drive = here.create(&w.admin, DRIVE, "Team").await?;
    let level = PermissionLevel::Read;
    let admin = here.acts(&w.admin)?;
    admin.grant(&drive.document_id, EDITOR, level).await?;
    Ok((drive, key, archive))
}
fn step_of(workflow: &str, drive: &str) -> String {
    format!(
        r#"mutation{{workflowRuntime{{testStep(workflowId:"{workflow}",stepId:"say",driveId:"{drive}"){{status output}}}}}}"#
    )
}

#[tokio::test]
async fn a_request_waits_for_a_document_that_did_not_arrive_yet() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (drive, key, archive) = elsewhere(&s, &w).await?;
    let id = &key.document_id;
    let query = step_of(id, &drive.document_id);
    // Its permissions come after the document.
    let arrive = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        s.receive(archive).await?;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let level = PermissionLevel::Write;
        s.acts(&w.admin)?.grant(id, EDITOR, level).await
    };
    let (run, arrived) = tokio::join!(s.call(&w.editor, &query), arrive);
    arrived?;
    let run = run?["testStep"].take();
    assert_eq!(run["output"]["value"], "first", "{run}");
    s.stop().await
}

#[tokio::test]
async fn a_secret_waits_for_the_document_of_its_owner() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (_, key, archive) = elsewhere(&s, &w).await?;
    let id = &key.document_id;
    let level = PermissionLevel::Write;
    s.acts(&w.admin)?.grant(id, EDITOR, level).await?;
    let query = format!(
        r#"mutation{{workflowRuntime{{createSecret(value:"v",documentId:"{id}"){{ownerId}}}}}}"#
    );
    let arrive = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        s.receive(archive).await
    };
    let (secret, arrived) = tokio::join!(s.call(&w.editor, &query), arrive);
    arrived?;
    assert_eq!(secret?["createSecret"]["ownerId"], *id);
    // Only who can change the document stores one.
    let refused = s.error(&w.reader, &query).await?;
    assert_eq!(refused["extensions"]["code"], "FORBIDDEN", "{refused}");
    s.stop().await
}

#[tokio::test]
async fn only_a_member_of_the_drive_waits_for_a_document() -> Result<()> {
    let mut w = World::new().await?;
    w.wait_limit = Some(Duration::from_millis(200));
    let s = w.serve(vec![], true).await?;
    let (drive, key, archive) = elsewhere(&s, &w).await?;
    let (id, drive) = (&key.document_id, &drive.document_id);
    let late = "Workflow is still syncing; try again in a moment";
    let none = "workflow not available";
    let queries = [
        step_of(id, drive),
        format!(
            r#"mutation{{workflowRuntime{{testTrigger(workflowId:"{id}",driveId:"{drive}")}}}}"#
        ),
        format!(
            r#"{{workflowRuntime{{webhookEndpoint(workflowId:"{id}",driveId:"{drive}"){{url}}}}}}"#
        ),
    ];
    for query in &queries {
        let error = s.error(&w.editor, query).await?;
        assert_eq!(error["message"], late, "{error}");
        let extensions = json!({"code":"WORKFLOW_SYNCING","retryable":true});
        assert_eq!(error["extensions"], extensions);
        let refused = s.error(&w.reader, query).await?;
        assert_eq!(refused["message"], none, "{refused}");
    }
    let unknown = s.error(&w.editor, &step_of(id, "no-drive")).await?;
    assert_eq!(unknown["message"], none, "{unknown}");
    // It is here now, and only the access is missing.
    s.receive(archive).await?;
    let hidden = s.error(&w.editor, &queries[0]).await?;
    assert_eq!(hidden["message"], none, "{hidden}");

    // A deleted document is not on its way.
    let gone = s.create(&w.editor, WORKFLOW, "Gone").await?;
    let gone = gone.document_id;
    s.acts(&w.editor)?.delete(vec![gone.clone()], false).await?;
    let error = s.error(&w.editor, &step_of(&gone, drive)).await?;
    assert_eq!(error["extensions"]["code"], "NOT_FOUND", "{error}");
    s.stop().await
}
