//! What an editor asks about connection documents.
use super::{drafts::says_why, *};

impl Server {
    /// A connection to the piece of the tests, with this password.
    pub(super) async fn account(&self, me: &Person, password: &str) -> Result<DocumentKey> {
        let connection = self.create(me, CONNECTION, "Account").await?;
        let input = json!({"connectorId":"piece-test#test","authType":"CUSTOM_AUTH"});
        let edits = vec![
            Edit::new("SET_CONNECTION_NAME", json!({"name":"Account"})),
            Edit::new("SET_CONNECTOR", input),
            Edit::new("SET_CONFIG", json!({"config":{"user":"me"}})),
        ];
        self.edit(me, &connection, edits).await?;
        self.password(me, &connection, password).await?;
        Ok(connection)
    }
    async fn password(&self, me: &Person, connection: &DocumentKey, value: &str) -> Result<()> {
        let id = &connection.document_id;
        let query = format!(
            r#"mutation{{workflowRuntime{{createSecret(documentId:"{id}",value:"{value}"){{ref}}}}}}"#
        );
        let reference = self.call(me, &query).await?["createSecret"]["ref"].take();
        let secret = json!({"id":"s1","name":"password","ref":reference});
        let edit = Edit::new("SET_SECRET_REF", secret);
        self.edit(me, connection, vec![edit]).await
    }
    pub(super) async fn check(&self, person: &Person, connection: &DocumentKey) -> Result<Value> {
        let query = format!(
            r#"mutation{{workflowRuntime{{checkConnection(connectionId:"{}"){{ok detail accountLabel}}}}}}"#,
            connection.document_id
        );
        Ok(self.call(person, &query).await?["checkConnection"].take())
    }
    pub(super) async fn options(
        &self,
        person: &Person,
        block: [&str; 3],
        more: &str,
    ) -> Result<Value> {
        let [piece, name, prop] = block;
        let field = format!(
            r#"blockOptions(block:{{pieceName:"{piece}",pieceVersion:"1.0.0",name:"{name}",kind:"action"}},propName:"{prop}"{more})"#
        );
        self.ask(person, &field).await
    }
}
fn checked(status: &str) -> Edit {
    let at = "2026-01-01T00:00:00.000Z";
    Edit::new(
        "RECORD_CHECK_RESULT",
        json!({"status":status,"checkedAt":at}),
    )
}

#[tokio::test]
async fn a_check_records_its_result_on_the_connection() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (admin, me) = (s.acts(&w.admin)?, &w.editor);
    let connection = s.account(me, "wrong-password").await?;
    let id = &connection.document_id;
    let list = "connections{id name connectorId authType status accountLabel}";
    assert_eq!(s.ask(&w.reader, list).await?, json!([]));
    says_why(s.check(&w.reader, &connection).await, "cannot read")?;
    admin.grant(id, READER, PermissionLevel::Read).await?;
    // The result changes the document.
    says_why(s.check(&w.reader, &connection).await, "Forbidden")?;

    let refused = json!({"ok":false,"detail":"wrong password","accountLabel":null});
    assert_eq!(s.check(me, &connection).await?, refused);
    let state = s.state(&connection).await?;
    assert_eq!(
        (&state["status"], &state["lastError"]),
        (&json!("ERROR"), &json!("wrong password"))
    );
    s.password(me, &connection, "hunter2-secret").await?;
    let accepted = json!({"ok":true,"detail":null,"accountLabel":"me"});
    assert_eq!(s.check(me, &connection).await?, accepted);
    let state = s.state(&connection).await?;
    assert_eq!(
        (&state["status"], &state["lastError"]),
        (&json!("OK"), &Value::Null)
    );
    assert!(state["lastCheckedAt"].is_string(), "{state}");
    let shown = json!([{"id":id,"name":"Account","connectorId":"piece-test#test",
        "authType":"CUSTOM_AUTH","status":"OK","accountLabel":"me"}]);
    assert_eq!(s.ask(&w.reader, list).await?, shown);

    // Only a person can take a revocation back.
    s.edit(me, &connection, vec![checked("REVOKED")]).await?;
    let revoked = s.check(me, &connection).await?;
    assert_eq!(revoked["detail"], "Connection is revoked");
    assert_eq!(s.state(&connection).await?["status"], "REVOKED");
    s.stop().await
}

#[tokio::test]
async fn a_check_says_what_a_connection_is_missing() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let reactor = local(&s, me).await?;
    assert_eq!(
        s.check(me, &reactor).await?["detail"],
        "Local reactor, write access"
    );
    let connection = s.create(me, CONNECTION, "Empty").await?;
    for (connector, kind, detail) in [
        (
            "piece-test#test",
            "CUSTOM_AUTH",
            "Connection is not configured",
        ),
        (
            "missing#test",
            "NONE",
            "This server does not have the piece \"missing\"",
        ),
    ] {
        let input = json!({"connectorId":connector,"authType":kind});
        s.edit(me, &connection, vec![Edit::new("SET_CONNECTOR", input)])
            .await?;
        assert_eq!(s.check(me, &connection).await?["detail"], detail);
        assert_eq!(s.state(&connection).await?["lastError"], detail);
    }
    let workflow = s.create(me, WORKFLOW, "Workflow").await?;
    let reason = "is not a powerhouse/connection";
    says_why(s.check(me, &workflow).await, reason)?;
    s.stop().await
}

#[tokio::test]
async fn options_have_the_access_of_the_caller() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (admin, me) = (s.acts(&w.admin)?, &w.editor);
    let read = PermissionLevel::Read;
    // The credential comes from the connection, and no workflow has to use it.
    let connection = s.account(me, "hunter2-secret").await?;
    let id = &connection.document_id;
    let folder = ["piece-test", "leak", "folder"];
    let more = format!(r#",connectionId:"{id}",workflowId:"not-here-yet""#);
    let folders = s.options(me, folder, &more).await?;
    assert_eq!(folders["options"][0]["label"], "me", "{folders}");
    assert_eq!(folders["options"][0]["value"], "[redacted:secret]");
    says_why(s.options(&w.reader, folder, &more).await, "cannot read")?;
    let wrong = [PIECE, "choose", "id"];
    let reason = "Connection is not available to this block";
    says_why(s.options(me, wrong, &more).await, reason)?;

    let secret = s.create(&w.admin, "lab/sprint", "Private").await?;
    let goal = Edit::new("SET_GOAL", json!({"goal":"only for some"}));
    s.edit(&w.admin, &secret, vec![goal]).await?;
    let local = local(&s, &w.admin).await?;
    let pick = [PIECE, "pick", "id"];
    let input = format!(r#",input:{{id:"{}"}}"#, secret.document_id);
    let bound = format!(r#"{input},reactorConnectionId:"{}""#, local.document_id);
    says_why(s.options(me, pick, &bound).await, "cannot read reactor")?;
    admin.grant(&local.document_id, EDITOR, read).await?;
    assert!(s.options(me, pick, &bound).await.is_err());
    admin.grant(&secret.document_id, EDITOR, read).await?;
    for input in [&input, &bound] {
        let goals = s.options(me, pick, input).await?;
        assert_eq!(goals["options"][0]["label"], "only for some", "{goals}");
    }
    s.stop().await
}

/// One credential for two workflows. A connection document has no list of
/// workflows: its permissions decide who may publish one that uses it.
#[tokio::test]
async fn two_workflows_share_a_connection_and_its_rotation() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let connection = s.account(me, "first-password").await?;
    let mut flows = vec![];
    for (person, name) in [(me, "One"), (me, "Two"), (&w.reader, "Three")] {
        let mut knows = step(
            "knows",
            "piece-test",
            "knows",
            json!({"guess":"first-password"}),
        );
        knows["connectionId"] = json!(connection.document_id);
        let mut edits = vec![trigger(CORE, "manual", json!({}))];
        edits.extend(add(knows));
        edits.extend([publish(), status("ENABLED")]);
        let flow = s.create(person, WORKFLOW, name).await?;
        s.edit(person, &flow, edits).await?;
        flows.push(flow);
    }
    let right = async |flow| {
        let run = s.fire(me, flow).await?;
        anyhow::ensure!(run["status"] == "SUCCEEDED", "{run}");
        Ok(run["steps"][0]["output"]["right"].clone())
    };
    for flow in &flows[..2] {
        assert_eq!(right(flow).await?, true);
    }
    // The publisher of the third one may not read the connection.
    let refused = s.fire(&w.reader, &flows[2]).await;
    says_why(refused, "cannot read connection")?;

    let reference = s.state(&connection).await?["secretRefs"][0]["ref"].take();
    let rotate = format!(
        r#"mutation{{workflowRuntime{{rotateSecret(ref:{reference},value:"second-password"){{version}}}}}}"#
    );
    s.call(me, &rotate).await?;
    for flow in &flows[..2] {
        assert_eq!(right(flow).await?, false);
    }
    s.stop().await
}
