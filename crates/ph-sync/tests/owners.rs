//! A served channel belongs to the address of a user.
use anyhow::{Context, Result};
use ph_sdk::{Client, Reactor, Subject};
use ph_sync::{Access, Exchange, Remote, Role, SyncManager, Touch};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};

const TIME: Duration = Duration::from_secs(10);
const ALICE: &str = "0x000000000000000000000000000000000000aaaa";
const BOB: &str = "0x000000000000000000000000000000000000bbbb";

fn user(address: &str, key: &str) -> Subject {
    Subject {
        address: Some(address.into()),
        key: Some(key.into()),
    }
}
fn reactor() -> Result<Reactor> {
    Reactor::memory(ph_examples::registry()?)
}
/// A server with one drive, and the channel of a client.
async fn setup() -> Result<(Client, SyncManager, Remote)> {
    let host = Client::new(reactor()?);
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let server = SyncManager::new(host.reactor().clone());
    Ok((host, server, Remote::drive("laptop", &drive.header.id)))
}
async fn sync(
    client: &SyncManager,
    remote: &Remote,
    server: &SyncManager,
    subject: &Subject,
) -> Result<Exchange> {
    client
        .sync(remote, &server.peer(subject.clone()), TIME)
        .await
}
fn refused(result: Result<Exchange>) -> Result<()> {
    let error = result.err().context("the server accepted the request")?;
    assert!(is_mismatch(&error), "expected another owner, got {error:#}");
    Ok(())
}
fn is_mismatch(error: &anyhow::Error) -> bool {
    ph_wire::Fault::CHANNEL_OWNER_MISMATCH.caused(error)
}
fn touch(remote: &Remote, client: &SyncManager) -> Touch {
    Touch {
        id: remote.id.clone(),
        name: remote.name.clone(),
        collection_id: remote.collection_id.clone(),
        filter: remote.filter.clone(),
        since_timestamp_utc_ms: "0".into(),
        manifest: Some(client.manifest().clone()),
    }
}
async fn owner(server: &SyncManager) -> Result<Subject> {
    Ok(server.load(Role::Serve, "laptop").await?.owner)
}

#[tokio::test]
async fn a_user_keeps_a_channel_with_a_new_key_and_another_letter_case() -> Result<()> {
    let (_host, server, remote) = setup().await?;
    let client = SyncManager::new(reactor()?);
    let mixed = ALICE.replace('a', "A");
    for subject in [
        user(ALICE, "first"),
        user(ALICE, "second"),
        user(&mixed, "second"),
    ] {
        sync(&client, &remote, &server, &subject).await?;
        assert_eq!(owner(&server).await?, subject);
    }
    refused(sync(&client, &remote, &server, &user(BOB, "second")).await)?;
    refused(sync(&client, &remote, &server, &Subject::default()).await)?;
    assert_eq!(owner(&server).await?, user(&mixed, "second"));
    Ok(())
}

#[tokio::test]
async fn the_first_user_adopts_an_anonymous_channel() -> Result<()> {
    let (_host, server, remote) = setup().await?;
    let client = SyncManager::new(reactor()?);
    sync(&client, &remote, &server, &Subject::default()).await?;
    sync(&client, &remote, &server, &Subject::default()).await?;
    let alice = user(ALICE, "key");
    sync(&client, &remote, &server, &alice).await?;
    // Another process of the server reads the owner from the store.
    let other = SyncManager::new(server.reactor().clone());
    for server in [&server, &other] {
        refused(sync(&client, &remote, server, &Subject::default()).await)?;
        refused(sync(&client, &remote, server, &user(BOB, "key")).await)?;
        sync(&client, &remote, server, &alice).await?;
    }
    assert_eq!(owner(&server).await?, alice);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_users_who_adopt_a_channel_at_once_leave_one_owner() -> Result<()> {
    let (_host, server, remote) = setup().await?;
    let client = SyncManager::new(reactor()?);
    for round in 0..20 {
        let remote = Remote {
            id: format!("laptop-{round}"),
            ..remote.clone()
        };
        sync(&client, &remote, &server, &Subject::default()).await?;
        // Two processes of a server share only the store.
        let other = SyncManager::new(server.reactor().clone());
        let claim = |server: SyncManager, address| {
            let input = touch(&remote, &client);
            tokio::spawn(async move { server.touch(&user(address, "key"), input).await })
        };
        let (a, b) = tokio::join!(claim(server.clone(), ALICE), claim(other, BOB));
        let (a, b) = (a?, b?);
        assert!(a.is_ok() != b.is_ok(), "{a:?} {b:?}");
        let (winner, loser) = if a.is_ok() {
            (ALICE, BOB)
        } else {
            (BOB, ALICE)
        };
        let channel = server.load(Role::Serve, &remote.id).await?;
        assert_eq!(channel.owner, user(winner, "key"));
        let input = touch(&remote, &client);
        let error = server.touch(&user(loser, "key"), input).await.unwrap_err();
        assert!(is_mismatch(&error), "{error:#}");
    }
    Ok(())
}

/// The keys that can read everything. The others read only the drive.
struct Keys(Mutex<BTreeSet<String>>, String);
impl Access for Keys {
    fn version(&self) -> Option<u64> {
        Some(0)
    }
    fn read(&self, actor: &Subject, id: &str) -> Result<bool> {
        let keys = self.0.lock().unwrap();
        Ok(id == self.1 || actor.key.as_ref().is_some_and(|key| keys.contains(key)))
    }
    fn write(&self, actor: &Subject, id: &str, _: &str) -> Result<bool> {
        self.read(actor, id)
    }
}

#[tokio::test]
async fn permission_checks_use_the_key_of_the_current_request() -> Result<()> {
    let (host, server, remote) = setup().await?;
    let drive = ph_sdk::DocumentKey::main(remote.collection_id.trim_start_matches("drive.main."));
    let hub = host.drive(&drive);
    let sprint = hub.create(ph_examples::SPRINT, "Sprint", None).await?.key();
    let keys = Mutex::new(BTreeSet::from(["trusted".to_owned()]));
    let access = Arc::new(Keys(keys, drive.document_id.clone()));
    let server = server.with_access(access);
    let copy = Client::new(reactor()?);
    let client = SyncManager::new(copy.reactor().clone());

    sync(&client, &remote, &server, &user(ALICE, "new")).await?;
    assert!(copy.read().get(&drive).await?.is_some());
    assert!(copy.read().get(&sprint).await?.is_none());
    sync(&client, &remote, &server, &user(ALICE, "trusted")).await?;
    assert!(copy.read().get(&sprint).await?.is_some());

    let rename = |name: &str| ph_sdk::Action::new("SET_GOAL", serde_json::json!({ "goal": name }));
    host.apply(&sprint, rename("Hidden")).await?;
    sync(&client, &remote, &server, &user(ALICE, "new")).await?;
    let seen = copy.read().require(&sprint).await?;
    assert_ne!(seen.state[ph_sdk::GLOBAL]["goal"], "Hidden");
    Ok(())
}
