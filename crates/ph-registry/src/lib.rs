//! Powerhouse package discovery and retrieval. No package code, install
//! hooks or dependency resolution runs inside this client. A release lock
//! is local input, independent of model references on a peer.
mod archive;
pub use archive::Receipt;
mod release;
use anyhow::{Context, Result, ensure};
use futures::StreamExt;
pub use release::{Kind, Release, Request, integrity};
use reqwest::{Url, header, redirect};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::time::Duration;

pub const DEFAULT_URL: &str = "https://registry.vetra.io";
const MAX_METADATA: usize = 16 * 1024 * 1024;
const MAX_TARBALL: usize = 128 * 1024 * 1024;

#[derive(Clone)]
pub struct Client {
    base: Url,
    client: reqwest::Client,
    authorization: Option<header::HeaderValue>,
    assets: Vec<Url>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page {
    pub items: Vec<Value>,
    pub total: u64,
    pub limit: u32,
    pub offset: u64,
    pub has_more: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facets: Option<Value>,
}

#[derive(Default, Debug, Clone)]
pub struct Query {
    pub search: Option<String>,
    pub limit: Option<u32>,
    pub offset: u64,
    pub document_type: Option<String>,
    pub names: Vec<String>,
    pub categories: Vec<String>,
    pub publishers: Vec<String>,
    pub modules: Vec<String>,
    pub detail: bool,
    pub facets: bool,
    pub suggestions: bool,
}

fn url_valid(url: &Url) -> bool {
    let local = match url.host() {
        Some(url::Host::Domain("localhost")) => true,
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    (url.scheme() == "https" || (url.scheme() == "http" && local))
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && url.query().is_none()
        && url.host().is_some()
}
fn base_url(input: &str) -> Result<Url> {
    let mut url = Url::parse(input)?;
    ensure!(
        url_valid(&url),
        "expected an HTTPS registry URL or loopback address without credentials or query parameters"
    );
    if !url.path().ends_with('/') {
        url.path_segments_mut().unwrap().push("");
    }
    Ok(url)
}
fn contains(base: &Url, url: &Url) -> bool {
    url.origin() == base.origin() && url.path().starts_with(base.path())
}

impl Client {
    pub fn new(registry: &str) -> Result<Self> {
        let base = base_url(registry)?;
        ph_http::use_ring();
        let client = reqwest::Client::builder()
            .user_agent(concat!("powerhouse-rs/", env!("CARGO_PKG_VERSION")))
            .redirect(redirect::Policy::none())
            .timeout(Duration::from_secs(60))
            .pool_idle_timeout(ph_http::IDLE)
            .build()?;
        Ok(Self {
            base,
            client,
            authorization: None,
            assets: vec![],
        })
    }
    /// The token is only sent to the configured registry, never to an asset host.
    pub fn bearer(mut self, token: &str) -> Result<Self> {
        ensure!(
            !token.is_empty() && !token.contains(char::is_whitespace),
            "invalid registry bearer token"
        );
        let mut value = header::HeaderValue::from_str(&format!("Bearer {token}"))?;
        value.set_sensitive(true);
        self.authorization = Some(value);
        Ok(self)
    }
    pub fn allow_assets(mut self, base: &str) -> Result<Self> {
        self.assets.push(base_url(base)?);
        Ok(self)
    }
    fn endpoint(&self, segments: &[&str]) -> Url {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .unwrap()
            .pop_if_empty()
            .extend(segments);
        url
    }
    fn named(&self, collection: &str, name: &str) -> Result<Url> {
        release::check_name(name)?;
        let mut url = self.endpoint(&[collection]);
        url.path_segments_mut().unwrap().extend(name.split('/'));
        Ok(url)
    }
    async fn read(&self, url: Url, max: usize) -> Result<Vec<u8>> {
        self.find(url, max)
            .await?
            .context("registry returned 404 Not Found")
    }
    /// The answer, or nothing if the registry has no such address.
    async fn find(&self, url: Url, max: usize) -> Result<Option<Vec<u8>>> {
        let trusted = contains(&self.base, &url);
        ensure!(
            trusted || self.assets.iter().any(|base| contains(base, &url)),
            "unapproved registry endpoint"
        );
        let mut request = self.client.get(url);
        if trusted && let Some(value) = &self.authorization {
            request = request.header(header::AUTHORIZATION, value);
        }
        let reply = request.send().await?;
        if reply.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        ensure!(
            reply.status().is_success(),
            "registry returned {}",
            reply.status()
        );
        ensure!(
            reply.content_length().is_none_or(|s| s <= max as u64),
            "registry response too large"
        );
        let mut stream = reply.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(block) = stream.next().await {
            let block = block?;
            ensure!(
                block.len() <= max - bytes.len(),
                "registry response too large"
            );
            bytes.extend_from_slice(&block);
        }
        Ok(Some(bytes))
    }
    async fn json<T: DeserializeOwned>(&self, url: Url) -> Result<T> {
        serde_json::from_slice(&self.read(url, MAX_METADATA).await?)
            .context("invalid registry response")
    }
    pub async fn packages(&self, query: &Query) -> Result<Page> {
        self.page("packages", query).await
    }
    pub async fn pieces(&self, query: &Query) -> Result<Page> {
        self.page("pieces", query).await
    }
    async fn page(&self, collection: &str, query: &Query) -> Result<Page> {
        let limit = query.limit.unwrap_or(30);
        ensure!((1..=50).contains(&limit), "page size must be in 1..=50");
        let mut url = self.endpoint(&[collection]);
        {
            let mut params = url.query_pairs_mut();
            params
                .append_pair("limit", &limit.to_string())
                .append_pair("offset", &query.offset.to_string());
            if let Some(v) = &query.search {
                params.append_pair("search", v);
            }
            if collection == "packages" {
                if let Some(v) = &query.document_type {
                    params.append_pair("documentType", v);
                }
                for (key, values) in [
                    ("name", &query.names),
                    ("category", &query.categories),
                    ("publisher", &query.publishers),
                    ("moduleType", &query.modules),
                ] {
                    for v in values {
                        params.append_pair(key, v);
                    }
                }
                if query.facets {
                    params.append_pair("facets", "true");
                }
                if query.detail {
                    params.append_pair("detail", "full");
                }
            } else if query.suggestions {
                params.append_pair("suggestionType", "ACTION_AND_TRIGGER");
            }
        }
        let page: Page = self.catalog(url).await?;
        ensure!(
            page.items.len() <= limit as usize && page.offset == query.offset,
            "registry returned a different page"
        );
        Ok(page)
    }
    pub async fn by_document_type(&self, kind: &str) -> Result<Vec<String>> {
        let mut url = self.endpoint(&["packages", "by-document-type"]);
        url.query_pairs_mut().append_pair("type", kind);
        self.catalog(url).await
    }
    /// Only a Powerhouse registry can search by document type and the like.
    async fn catalog<T: DeserializeOwned>(&self, url: Url) -> Result<T> {
        let found = self.find(url, MAX_METADATA).await?;
        let bytes = found.with_context(|| {
            format!(
                "{} has no Powerhouse catalogue, so it cannot answer this",
                self.base
            )
        })?;
        serde_json::from_slice(&bytes).context("invalid registry response")
    }
    /// What the catalogue says about a package. A plain npm registry has no
    /// catalogue, and then this is what npm knows, without the manifest.
    pub async fn package(&self, name: &str) -> Result<Value> {
        let listed = self.named("packages", name)?;
        if let Some(bytes) = self.find(listed, MAX_METADATA).await? {
            return serde_json::from_slice(&bytes).context("invalid registry response");
        }
        let bytes = self.find(self.endpoint(&[name]), MAX_METADATA).await?;
        let bytes = bytes.with_context(|| format!("{} has no package {name}", self.base))?;
        let npm: Value = serde_json::from_slice(&bytes).context("invalid registry response")?;
        ensure!(npm["name"] == name, "inconsistent registry metadata");
        let versions = npm["versions"].as_object();
        let versions: Vec<_> = versions.into_iter().flat_map(|all| all.keys()).collect();
        Ok(json!({
            "name": name,
            "description": npm["description"],
            "version": npm["dist-tags"]["latest"],
            "distTags": npm["dist-tags"],
            "versions": versions,
            "manifest": null,
        }))
    }
    pub async fn piece(&self, name: &str, version: Option<&str>) -> Result<Value> {
        let mut url = self.named("pieces", name)?;
        if let Some(v) = version {
            url.query_pairs_mut().append_pair("version", v);
        }
        self.json(url).await
    }
    pub async fn piece_versions(&self, name: &str) -> Result<Vec<Value>> {
        let mut url = self.named("pieces", name)?;
        url.path_segments_mut().unwrap().push("versions");
        self.json(url).await
    }
    pub async fn whoami(&self) -> Result<Value> {
        self.json(self.endpoint(&["-", "whoami"])).await
    }
}
