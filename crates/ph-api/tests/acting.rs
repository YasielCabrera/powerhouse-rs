//! The documents that the server creates for a person, as a workflow does.
use crate::common;
use anyhow::{Context, Result};
use ph_api::{Host, Identity, RequestContext, json};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Credentials};
use ph_sdk::{Action, Creation, DocumentKey, DriveLayout, Subject};
use ph_wire::Fault;
use serde_json::Value;

const ALICE: &str = "0x000000000000000000000000000000000000aaaa";
const BOB: &str = "0x000000000000000000000000000000000000bbbb";

/// Every caller may read and change what has no permissions of its own.
fn open(policy: AuthorizationPolicy) -> Result<Host> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let rules = Authorization::new(policy, [], false);
    Ok(Host::new(reactor, rules, Credentials::default()))
}
fn person(address: &str) -> Subject {
    Subject {
        address: Some(address.into()),
        key: None,
    }
}
fn goal(text: &str) -> Vec<Action> {
    vec![Action::new("SET_GOAL", json!({"goal":text}))]
}
async fn auth(ctx: &RequestContext, key: &DocumentKey) -> Result<Value> {
    Ok(ctx.require(key).await?.state["auth"].clone())
}

#[tokio::test]
async fn a_document_that_a_run_creates_is_only_for_its_person() -> Result<()> {
    for policy in [
        AuthorizationPolicy::Open,
        AuthorizationPolicy::DocumentPermissions,
    ] {
        let host = open(policy)?;
        let alice = host.acting_for(person(ALICE));
        let drive = alice
            .create(ph_examples::DRIVE, Creation::default())
            .await?;
        let draft = || alice.draft(ph_examples::SPRINT, None, Creation::default());
        let alone = alice.create_draft(&draft()?).await?.key;
        let file = draft()?;
        let id = file["header"]["id"].as_str().context("id")?;
        let place = DriveLayout::read(&drive)?.attach(id, "New", ph_examples::SPRINT, None)?;
        let drafts = std::slice::from_ref(&file);
        let (_, mut files) = alice.link_drafts(&drive.key(), place, drafts).await?;
        let file = files.pop().context("file")?.key;

        let grant = |id: &str, description: &str, principal: Value| {
            json!({"id":id,"description":description,"effect":"allow",
                "principal":principal,"capability":{"can":"execute"}})
        };
        let server = host.reactor.identity().did();
        let server = json!({"match":{"eq":[{"attr":"subject.key"},{"lit":server}]}});
        let grants = json!([
            grant(
                "run-user",
                "The user whose workflow run created this document",
                json!({"address":ALICE})
            ),
            grant("run-host", "The host that runs the workflow", server),
        ]);
        let others = [
            host.acting_for(person(BOB)),
            host.request(Identity::default()),
        ];
        for key in [drive.key(), alone.clone(), file.clone()] {
            let auth = auth(&alice, &key).await?;
            assert_eq!(auth["version"], 1);
            assert_eq!(auth["grants"], grants);
            for other in &others {
                assert!(other.get(&key).await?.is_none());
            }
        }
        for key in [alone, file] {
            for other in &others {
                assert!(other.execute(&key, goal("Theirs")).await.is_err());
            }
            let doc = alice.execute(&key, goal("Mine")).await?;
            assert_eq!(doc.state["global"]["goal"], "Mine");
            assert_eq!(doc.revision("global"), 1);
        }
    }
    Ok(())
}

/// Without conditions, only an address can name the server in a grant.
#[tokio::test]
async fn without_conditions_the_address_of_the_server_gets_the_grant() -> Result<()> {
    const SERVER: &str = "0x000000000000000000000000000000000000cccc";
    for address in [SERVER, ""] {
        let user = ph_signing::User {
            address: address.into(),
            network_id: "eip155".into(),
            chain_id: 1,
        };
        let key = AppKey::generate();
        let mut config = common::config();
        config.replay.auth_conditions = false;
        let reactor = common::builder(ph_examples::registry()?)
            .config(config)
            .identity(ph_signing::Identity::from_key(
                key.signing_key(),
                "test",
                user,
            ))
            .build()?;
        let rules = Authorization::new(AuthorizationPolicy::Open, [], false);
        let host = Host::new(reactor, rules, Credentials::default());
        let alice = host.acting_for(person(ALICE));
        let draft = alice.draft(ph_examples::SPRINT, None, Creation::default())?;
        let key = alice.create_draft(&draft).await?.key;

        let auth = auth(&alice, &key).await?;
        assert_eq!(auth["version"], 1);
        let grants = auth["grants"].as_array().context("grants")?;
        let grants: Vec<_> = grants
            .iter()
            .map(|grant| (grant["id"].as_str(), grant["principal"].clone()))
            .collect();
        let mut expected = vec![(Some("run-user"), json!({"address":ALICE}))];
        if !address.is_empty() {
            expected.push((Some("run-host"), json!({"address":address})));
        }
        assert_eq!(grants, expected);
        let bob = host.acting_for(person(BOB));
        assert!(bob.get(&key).await?.is_none());

        // The server signs what it writes for the person.
        let written = alice.execute(&key, goal("Mine")).await;
        assert_eq!(written.is_ok(), !address.is_empty(), "{address}");
        let doc = alice.require(&key).await?;
        assert_eq!(doc.state["global"]["goal"] == "Mine", !address.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn only_a_run_with_a_person_adds_permissions() -> Result<()> {
    let host = open(AuthorizationPolicy::Open)?;
    for ctx in [
        host.acting_for(Subject::default()),
        host.request(Identity::default()),
    ] {
        let draft = ctx.draft(ph_examples::SPRINT, None, Creation::default())?;
        let key = ctx.create_draft(&draft).await?.key;
        let doc = ctx.require(&key).await?;
        assert_eq!(doc.state["auth"]["version"], 0);
        assert_eq!(doc.revision("auth"), 0);
    }

    // The permissions that the document brings stay as they are.
    let alice = host.acting_for(person(ALICE));
    let own = json!({"version":1,"creator":host.reactor.identity().did(),"grants":[
        {"id":"readers","description":"Everybody","effect":"allow",
            "principal":{"anyone":true},"capability":{"can":"read"}}
    ]});
    let options = Creation {
        initial_state: Some(json!({"auth":own})),
        ..Default::default()
    };
    let draft = alice.draft(ph_examples::SPRINT, None, options)?;
    let key = alice.create_draft(&draft).await?.key;
    assert_eq!(auth(&alice, &key).await?, own);
    assert_eq!(alice.require(&key).await?.revision("auth"), 0);
    Ok(())
}

/// Only its creator can give a document its first permissions.
#[tokio::test]
async fn a_run_leaves_no_document_that_cannot_have_permissions() -> Result<()> {
    let host = open(AuthorizationPolicy::Open)?;
    let key = AppKey::generate();
    let alice = host.acting_for(Subject {
        key: Some(key.did().into()),
        ..person(ALICE)
    });
    let draft = Creation::default().draft(&ph_examples::sprint()?, key.public_jwk())?;
    let error = alice.create_draft(&draft).await;
    let error = error.err().context("the server is not the creator")?;
    assert!(Fault::REDUCER.caused(&error), "{error:#}");
    assert!(error.to_string().contains("document creator"), "{error:#}");
    assert!(error.downcast_ref::<ph_api::Kept>().is_none(), "{error:#}");
    let id = draft["header"]["id"].as_str().context("id")?;
    assert!(!host.reactor.is_document_id_taken(id).await?);
    Ok(())
}
