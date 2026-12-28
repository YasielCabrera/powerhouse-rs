use anyhow::Result;
use ph_sdk::{
    AUTH, Action, Client, Creation, GLOBAL, Grant, LOCAL, Principal, Reactor, Subject,
    system_models::{self, DRIVE, GROUP},
};
use serde_json::json;

fn client() -> Result<Client> {
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    Ok(Client::new(Reactor::memory(registry)?))
}

fn named(name: &str) -> Creation {
    Creation {
        name: name.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn grants_are_persisted_from_genesis_and_reordered_without_leaking_other_scopes() -> Result<()>
{
    let c = client()?;
    let key = c
        .create_protected("lab/sprint", named("Confidential"))
        .await?
        .document()
        .await?
        .key();
    let viewer = c.as_subject(Subject::default());
    let sharing = c.sharing(&key);
    let policy = sharing.policy().await?;
    assert_eq!(policy["creator"], c.reactor().identity().did());
    assert_eq!(policy["version"], 1);
    assert!(viewer.get(&key).await?.is_none());
    let history = c.reactor().history(&key).await?;
    let seed = history
        .effective()
        .into_iter()
        .find(|o| o.action.kind == "UPGRADE_DOCUMENT")
        .unwrap();
    let snapshot = &seed.action.input["initialState"];
    assert_eq!(snapshot[AUTH], policy);
    assert!(snapshot[GLOBAL].is_object() && snapshot.get(LOCAL).is_none());
    c.apply(&key, Action::new("SET_GOAL", json!({"goal":"Proposal"})))
        .await?;
    let ms = Principal::Address("0xABC".into());
    let member = c.as_subject(Subject {
        address: Some("0xabc".into()),
        key: None,
    });
    let draft = json!({"eq":[{"attr":"action.input.goal"},{"lit":"revised draft"}]});
    let grant = Grant::execute("edit", ms.clone(), GLOBAL)
        .operations(&["SET_GOAL"])
        .when(draft);
    sharing.set(Grant::read("view", ms.clone(), GLOBAL)).await?;
    sharing.set(grant).await?;
    let doc = member.require(&key).await?;
    assert_eq!(doc.state[GLOBAL]["goal"], "Proposal");
    assert!(doc.state.get(LOCAL).is_none());
    let may = |goal: &str| json!({"goal":goal});
    assert!(
        member
            .evaluate(&key, GLOBAL, "SET_GOAL", Some(&may("revised draft")))
            .await?
            .allowed()
    );
    assert!(
        !member
            .evaluate(&key, GLOBAL, "SET_GOAL", Some(&may("published")))
            .await?
            .allowed()
    );
    assert!(
        !member
            .evaluate(&key, AUTH, "SET_GRANT", None)
            .await?
            .allowed()
    );
    sharing.set(Grant::read("stop", ms, GLOBAL).deny()).await?;
    assert!(member.get(&key).await?.is_none());
    sharing.move_to("stop", 0).await?;
    assert!(member.get(&key).await?.is_some());
    sharing.remove("view").await?;
    assert!(member.get(&key).await?.is_none());
    assert_eq!(
        c.reactor().replay(&key).await?.document.state[AUTH],
        sharing.policy().await?
    );
    Ok(())
}

#[tokio::test]
async fn creator_can_recover_access_but_never_bypasses_read_restrictions() -> Result<()> {
    let c = client()?;
    let doc = c.create_named("lab/sprint", "Public draft").await?;
    let s = c.sharing(&doc.key());
    assert!(s.set(c.owner_grant()).await.is_err());
    s.protect().await?;
    assert!(s.protect().await.is_err());
    s.remove("owner").await?;
    assert!(s.policy().await.is_err());
    s.set(c.owner_grant()).await?;
    assert_eq!(s.policy().await?["grants"][0]["id"], "owner");
    Ok(())
}

#[tokio::test]
async fn protected_drive_children_and_group_membership_are_independent() -> Result<()> {
    let c = client()?;
    let dk = c
        .create_protected(DRIVE, named("Projects"))
        .await?
        .document()
        .await?
        .key();
    let drive = c.drive(&dk);
    let gk = c
        .create_protected(GROUP, named("Editors"))
        .await?
        .document()
        .await?
        .key();
    let group = Principal::Group(gk.document_id.clone());
    let draft = drive.create_protected("lab/sprint", "Launch", None).await?;
    let s = c.sharing(&draft.key());
    s.set(Grant::execute("editors", group.clone(), GLOBAL))
        .await?;
    let view = c.as_subject(Subject {
        address: Some("0xA2".into()),
        key: None,
    });
    let roster = c.roster(&gk);
    assert!(view.get(&draft.key()).await?.is_none());
    roster.add("0xa2").await?;
    let again = roster.add("0xA2").await.unwrap_err().to_string();
    assert!(
        again.contains("Address is already a member: 0xA2"),
        "{again}"
    );
    assert_eq!(roster.members().await?, ["0xa2"]);
    assert!(view.get(&dk).await?.is_none());
    assert!(view.get(&draft.key()).await?.is_some());
    assert!(view.access(&gk).await?.contains(GLOBAL));
    assert!(!view.access(&gk).await?.contains(LOCAL));
    roster.remove("0xA2").await?;
    assert!(view.get(&draft.key()).await?.is_none());
    assert!(view.get(&gk).await?.is_none());
    assert!(
        c.sharing(&gk)
            .set(Grant::read("cyclic", group, GLOBAL))
            .await
            .is_err()
    );
    assert!(c.roster(&draft.key()).add("abc").await.is_err());
    Ok(())
}

#[tokio::test]
async fn bad_policies_cannot_leave_a_public_document_behind() -> Result<()> {
    let c = client()?;
    let head = c.reactor().store().head().await?;
    for grants in [
        vec![c.owner_grant(), c.owner_grant()],
        vec![Grant::read("guest", Principal::Anyone, GLOBAL).operations(&["EDIT"])],
        vec![Grant::read("guest", Principal::Anyone, GLOBAL).when(json!({"unknown":true}))],
    ] {
        assert!(
            c.create_with_policy("lab/sprint", None, named("Rejected"), grants)
                .await
                .is_err()
        );
    }
    assert!(serde_json::from_value::<Grant>(json!(false)).is_err());
    assert_eq!(c.reactor().store().head().await?, head);
    Ok(())
}
