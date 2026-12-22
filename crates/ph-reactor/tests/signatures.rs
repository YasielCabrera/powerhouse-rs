//! Replays the decisions of a real TypeScript Reactor about signed actions.
//! `node interop/signature-cases.mjs --record` writes the case file.
use anyhow::{Context, Result};
use ph_identity::IssuedCredentials;
use ph_reactor::{Action, Admission, DocumentKey, Event, OperationFilter, Reactor, Row, Subject};
use ph_wire::{Coordinates, Operation};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
    document_id: String,
    document_type: String,
    credentials: Vec<Value>,
    base: Vec<Operation>,
    cases: Vec<Case>,
}
#[derive(Deserialize)]
struct Case {
    name: String,
    path: String,
    code: Option<String>,
    hash: Option<String>,
    operation: Operation,
}

fn fixture() -> Fixture {
    serde_json::from_str(include_str!("fixtures/signatures.json")).unwrap()
}
impl Fixture {
    fn key(&self) -> DocumentKey {
        DocumentKey::main(&self.document_id)
    }
    fn row(&self, operation: &Operation) -> Row {
        let created = operation.action.input["documentId"].as_str();
        Row {
            context: Coordinates {
                document_id: created.unwrap_or(&self.document_id).into(),
                document_type: self.document_type.clone(),
                scope: operation.action.scope.clone(),
                branch: "main".into(),
                ordinal: 1,
            },
            operation: operation.clone(),
        }
    }
    async fn reactor(&self) -> Result<Reactor> {
        let issued = IssuedCredentials::default();
        for credential in &self.credentials {
            issued.record(credential)?;
        }
        let trust =
            move |action: &Action| Ok(Some(issued.authorize_action(&json!(action))?.address));
        let reactor = Reactor::builder(ph_examples::registry()?)
            .trust(Arc::new(trust))
            .build()?;
        for operation in &self.base {
            reactor.ingest("typescript", &[self.row(operation)]).await?;
        }
        Ok(reactor)
    }
}

#[tokio::test]
async fn typescript_and_rust_refuse_the_same_signatures_with_the_same_codes() -> Result<()> {
    let fixture = fixture();
    let reactor = fixture.reactor().await?;
    let mut events = reactor.subscribe();
    let mut different = vec![];
    for case in &fixture.cases {
        let row = fixture.row(&case.operation);
        let key = row.context.key();
        let result = if case.path == "load" {
            reactor.ingest("typescript", &[row]).await
        } else {
            let actions = vec![case.operation.action.clone()];
            let caller = Admission::Client(Subject::default());
            match reactor.submit_as(&key, actions, caller).await {
                Ok(handle) => handle.written().await,
                Err(error) => Err(error),
            }
        };
        let mut code = None;
        while let Ok(event) = events.try_recv() {
            if let Event::SignatureRefused {
                code: refused,
                path,
                action_id,
                ..
            } = event
            {
                assert_eq!(
                    (path, &action_id),
                    (case.path.as_str(), &case.operation.action.id)
                );
                code = Some(refused);
            }
        }
        if code != case.code.as_deref() {
            different.push(format!("{}: {code:?}, expected {:?}", case.name, case.code));
        }
        if let Some(code) = code {
            let error = format!("{:#}", result.err().context("refused action was applied")?);
            assert!(error.starts_with("InvalidSignatureError"), "{error}");
            assert!(error.contains(&format!("[{code}]")), "{error}");
        }
        if let Some(hash) = &case.hash {
            let rows = reactor
                .local()
                .operations(&fixture.key(), &OperationFilter::default())
                .await?;
            let stored = rows.iter().find(|r| r.operation.id == case.operation.id);
            let stored = &stored.with_context(|| case.name.clone())?.operation;
            // A load that repeats an id changes nothing.
            let mut accepted = fixture.cases.iter().filter(|case| case.code.is_none());
            let first = accepted.find(|case| case.operation.id == stored.id);
            let first = &first.context("no such case")?.operation.action;
            assert_eq!((&stored.hash, &stored.action), (hash, first));
        }
    }
    assert!(different.is_empty(), "{}", different.join("\n"));
    // Everything that was accepted still replays.
    reactor.rebuild(&fixture.key()).await?;
    reactor.verify_projections().await?;
    Ok(())
}

#[tokio::test]
async fn a_repeated_id_does_not_stop_the_rest_of_a_page() -> Result<()> {
    let fixture = fixture();
    let row = |name: &str| -> Result<Row> {
        let case = fixture.cases.iter().find(|case| case.name == name);
        Ok(fixture.row(&case.context("no such case")?.operation))
    };
    let first = row("one signature")?;
    let repeated = row("a stored action that is signed again, load")?;
    let later = row("signed twice by one key, load")?;
    // The first action is stored already, or arrives in the same page.
    for stored in [true, false] {
        let reactor = fixture.reactor().await?;
        let mut page = vec![first.clone(), repeated.clone(), later.clone()];
        if stored {
            reactor.ingest("typescript", &[page.remove(0)]).await?;
        }
        reactor.ingest("typescript", &page).await?;
        let rows = reactor
            .local()
            .operations(&fixture.key(), &OperationFilter::default())
            .await?;
        let actions: Vec<_> = rows.iter().map(|row| &row.operation.action).collect();
        assert!(actions.contains(&&first.operation.action));
        assert!(actions.contains(&&later.operation.action));
        assert!(!actions.contains(&&repeated.operation.action));
        reactor.verify_projections().await?;
    }
    Ok(())
}
