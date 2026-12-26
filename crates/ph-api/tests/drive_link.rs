use crate::common;
use anyhow::Result;
use ph_api::{Api, Host, Trust, serve};
use ph_sdk::Client;
use serde_json::Value;

#[tokio::test]
async fn only_explicit_proxies_can_override_the_discovery_origin() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let client = Client::new(reactor.clone());
    let drive = client.create_named(ph_examples::DRIVE, "Releases").await?;
    client.slug(&drive.key(), "releases").await?;
    let http = reqwest::Client::new();
    for (trust, canonical) in [
        (false, None),
        (true, None),
        (true, Some("https://public.example.com/")),
    ] {
        let mut host = Host::open(reactor.clone());
        host.prefix = "/work".into();
        host.trust = Trust::default().forwarded_headers(trust);
        if let Some(origin) = canonical {
            host.trust = host.trust.public_origin(origin)?;
        }
        let server = serve(Api::new(host)?, "127.0.0.1:0".parse()?).await?;
        let request = |prefix: &str| {
            http.get(format!("http://{}/d/releases/", server.address))
                .header("X-Forwarded-Host", "shared.example.org:444, inner")
                .header("X-Forwarded-Proto", "https,http")
                .header("X-Forwarded-Prefix", prefix)
        };
        let item = request("/team/, /internal")
            .send()
            .await?
            .error_for_status()?;
        assert_eq!(item.headers()["cache-control"], "private, no-store");
        let payload: Value = item.json().await?;
        let root = match (canonical, trust) {
            (Some(_), _) => "https://public.example.com".into(),
            (None, true) => "https://shared.example.org:444/team".into(),
            (None, false) => format!("http://{}", server.address),
        };
        assert_eq!(payload["graphqlEndpoint"], format!("{root}/work/graphql/r"));
        assert_eq!(payload["id"], drive.header.id);
        for prefix in [
            "//elsewhere",
            "/../work",
            "/foo?dest=unauthorized",
            "/team%3f",
        ] {
            assert_eq!(
                request(prefix).send().await?.status().as_u16(),
                if trust && canonical.is_none() {
                    400
                } else {
                    200
                }
            );
        }
        server.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_link_names_the_second_address_and_its_own() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let client = Client::new(reactor.clone());
    let drive = client.create_named(ph_examples::DRIVE, "Releases").await?;
    let mut host = Host::open(reactor);
    host.sync_url = Some("https://sync.example.org/team".into());
    let server = serve(Api::new(host)?, "127.0.0.1:0".parse()?).await?;
    let link = format!("http://{}/d/{}", server.address, drive.header.id);
    let answer: Value = reqwest::get(link).await?.json().await?;
    let second = "https://sync.example.org/team/graphql/r";
    assert_eq!(answer["graphqlEndpoint"], second);
    let own = format!("http://{}/graphql/r", server.address);
    assert_eq!(answer["ownEndpoint"], own);
    server.stop().await
}
