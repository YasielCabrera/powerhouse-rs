//! A site that somebody edits. Its open pages load again after each build.
use crate::{
    Bundle,
    archive::{Asset, SHELL},
    mount, policy,
};
use anyhow::{Context, Result};
use axum::{Router, extract::Request};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};
use tower::ServiceExt;

const SCRIPT: &str = "__ph-reload.js";
const VERSION: &str = "__ph-reload.txt";

/// Serves the latest build. Only a server on this computer must use it.
#[derive(Clone)]
pub struct Live(Arc<RwLock<Current>>);
struct Current {
    version: String,
    pages: Router,
}
impl Live {
    pub fn new(site: Bundle) -> Result<Self> {
        Ok(Self(Arc::new(RwLock::new(Current::of(site)?))))
    }
    /// Use this build from the next request on. False when it is the same one.
    pub fn replace(&self, site: Bundle) -> Result<bool> {
        let next = Current::of(site)?;
        let mut current = self.0.write().expect("the current site");
        let changed = next.version != current.version;
        *current = next;
        Ok(changed)
    }
    pub fn router(&self) -> Router {
        let current = self.0.clone();
        Router::new().fallback(move |request: Request| {
            let site = current.read().expect("the current site").pages.clone();
            async move {
                let answer = site.oneshot(request).await;
                answer.unwrap_or_else(|never| match never {})
            }
        })
    }
}

impl Current {
    fn of(site: Bundle) -> Result<Self> {
        // A stored copy of the site would answer with an older build.
        let mut site = match site.configuration() {
            Some(_) => {
                let offline = serde_json::json!({"connect": {"app": {"offline": false}}});
                site.with_settings(&offline)?
            }
            None => site,
        };
        let version = site.inventory.sha256.clone();
        let script = include_str!("../js/reload.js").replace("PH_VERSION", &version);
        let mut files = BTreeMap::clone(&site.files);
        let shell = files.get(SHELL).context("the site has no page")?;
        let mut html = String::from_utf8(shell.bytes.to_vec())?;
        let at = policy::after(&html, "<head").context("the page has no head")?;
        let tag = format!("<script async src=\"{}{SCRIPT}\"></script>", site.base);
        html.insert_str(at, &tag);
        let shell = Asset {
            policy: shell.policy.clone(),
            ..Asset::new(SHELL, html.into_bytes())?
        };
        files.insert(SHELL.into(), shell);
        files.insert(SCRIPT.into(), Asset::new(SCRIPT, script.into_bytes())?);
        files.insert(
            VERSION.into(),
            Asset::new(VERSION, version.clone().into_bytes())?,
        );
        site.files = Arc::new(files);
        Ok(Self {
            version,
            pages: mount(Router::new(), site),
        })
    }
}
