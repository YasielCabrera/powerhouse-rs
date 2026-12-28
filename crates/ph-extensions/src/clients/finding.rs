//! What a search of package code reads, and what it leaves out.
use super::service;
use crate::watched::Watched;
use anyhow::{Context, Result};
use ph_api::{Host, RequestContext};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_sdk::{Creation, Reactor};
use ph_store::MemoryStore;
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";
const MEMBER: &str = "0x000000000000000000000000000000000000bbbb";
const SPRINT: &str = "lab/sprint";

struct Site {
    store: Arc<Watched>,
    admin: RequestContext,
    member: RequestContext,
    /// Every second one belongs to the member.
    ids: Vec<String>,
}
impl Site {
    async fn with(documents: usize) -> Result<Self> {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let registry = ph_examples::registry()?;
        let reactor = Reactor::builder(registry).store(store.clone()).build()?;
        let policy = AuthorizationPolicy::DocumentPermissions;
        let permissions = Authorization::new(policy, [ADMIN.into()], true);
        let host = Host::new(reactor, permissions, Credentials::default());
        host.recover().await?;
        let request = |address: &str| -> Result<RequestContext> {
            let key = AppKey::generate();
            let claims = Claims {
                address: address.into(),
                app_key: key.did().into(),
                chain_id: 1,
                network_id: "eip155".into(),
                expires_at: None,
            };
            host.credentials.grant(&claims, None)?;
            let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
            let bearer = key.bearer(address, "eip155", 1, now, 3600, None)?;
            Ok(host.request(host.authenticate(Some(&bearer))?))
        };
        let (admin, member) = (request(ADMIN)?, request(MEMBER)?);
        let mut ids = vec![];
        for n in 0..documents {
            let options = Creation {
                name: format!("Sprint {n}"),
                slug: format!("sprint-{n}"),
                ..Default::default()
            };
            let owner = if n % 2 == 0 { &admin } else { &member };
            ids.push(owner.create(SPRINT, options).await?.header.id);
        }
        Ok(Self {
            store,
            admin,
            member,
            ids,
        })
    }
    /// The pages of a search, and the most states that one of them read.
    async fn pages(
        &self,
        who: &RequestContext,
        search: &Value,
        limit: Option<usize>,
    ) -> Result<(Vec<Vec<String>>, usize)> {
        let (mut pages, mut most, mut cursor) = (vec![], 0, Value::Null);
        loop {
            self.store.take_documents();
            let paging = json!({"cursor":cursor,"limit":limit});
            let args = json!({"search":search,"paging":paging});
            let page = service(who, &json!("find"), &args, false).await?;
            most = most.max(self.store.take_documents().len());
            let found = page["results"].as_array().context("no list")?;
            let id = |doc: &Value| doc["header"]["id"].as_str().map(str::to_owned);
            pages.push(found.iter().filter_map(id).collect());
            cursor = page["nextCursor"].clone();
            if cursor.is_null() {
                return Ok((pages, most));
            }
        }
    }
}

#[tokio::test]
async fn a_page_of_a_search_builds_only_its_own_states() -> Result<()> {
    let site = Site::with(500).await?;
    for search in [
        json!({"type":SPRINT}),
        json!({"ids":site.ids}),
        json!({"ids":site.ids,"type":SPRINT}),
        json!({}),
    ] {
        for (who, count) in [(&site.admin, 10), (&site.member, 5)] {
            let (pages, most) = site.pages(who, &search, Some(50)).await?;
            assert_eq!(pages.len(), count, "{search}");
            assert!(pages.iter().all(|page| page.len() == 50));
            assert!(most <= 51, "{most} states");
            let mut found: Vec<_> = pages.concat();
            found.sort();
            found.dedup();
            assert_eq!(found.len(), 50 * count);
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_search_by_name_reads_only_these_documents() -> Result<()> {
    let site = Site::with(20).await?;
    let id = |n: usize| site.ids[n].clone();
    let wanted = json!([id(9), "missing", id(4), id(7), id(9)]);
    let by_id = json!({"ids":wanted});
    let slugs = json!({"slugs":["sprint-9","missing","sprint-4","sprint-7"]});
    for search in [&by_id, &slugs] {
        // The order is the one of the list.
        let (pages, most) = site.pages(&site.admin, search, None).await?;
        assert_eq!((pages, most), (vec![vec![id(9), id(4), id(7)]], 3));
        let (pages, most) = site.pages(&site.member, search, None).await?;
        assert_eq!((pages, most), (vec![vec![id(9), id(7)]], 2));
    }
    let other = json!({"ids":[id(1)],"type":"lab/other"});
    let (pages, most) = site.pages(&site.admin, &other, None).await?;
    assert_eq!((pages, most), (vec![vec![]], 0));
    let both = json!({"ids":[id(1)],"slugs":["sprint-1"]});
    let error = site.pages(&site.admin, &both, None).await.unwrap_err();
    assert!(error.to_string().contains("both ids and slugs"), "{error}");
    Ok(())
}
