use crate::{Refused, Request, Result, Value, ensure};
use async_graphql::Variables;
use async_trait::async_trait;
use ph_api::{Api, Identity};
use ph_sync_graphql::{Changes, Graphql, WrongBackend};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

#[async_trait]
pub trait Endpoint: Send + Sync + 'static {
    async fn call(&self, request: &Request) -> Result<Value>;
    async fn subscribe(&self, _: &Request) -> Result<Changes> {
        anyhow::bail!("subscriptions are unsupported by this backend")
    }
}
#[async_trait]
impl Endpoint for Graphql {
    async fn call(&self, r: &Request) -> Result<Value> {
        let g = match &r.drive {
            Some(id) => self.for_drive(id)?,
            None => self.clone(),
        };
        match g.request(&r.query, r.variables.clone(), &r.field).await {
            Err(e) if e.is::<WrongBackend>() => Err(Refused { owner_hint: None }.into()),
            result => result,
        }
    }
    async fn subscribe(&self, r: &Request) -> Result<Changes> {
        let g = match &r.drive {
            Some(id) => self.for_drive(id)?,
            None => self.clone(),
        };
        g.subscribe(&r.query, r.variables.clone(), &r.field).await
    }
}

/// The first error as a remote backend words it, with its code.
fn accepted(response: &async_graphql::Response) -> Result<()> {
    let Some(error) = response.errors.first() else {
        return Ok(());
    };
    match error.extensions.as_ref().and_then(|e| e.get("code")) {
        Some(async_graphql::Value::String(code)) => anyhow::bail!("{code}: {}", error.message),
        _ => anyhow::bail!("{}", error.message),
    }
}

/// Bind a caller once. Credentials are rechecked by the same resolvers
/// used by the HTTP route on every operation and subscription delivery.
struct Embedded {
    api: Api,
    identity: Identity,
}
impl Embedded {
    fn request(&self, r: &Request) -> ph_api::Request {
        ph_api::Request::new(&r.query).variables(Variables::from_json(r.variables.clone()))
    }
}
#[async_trait]
impl Endpoint for Embedded {
    async fn call(&self, r: &Request) -> Result<Value> {
        let ctx = self.api.host.request(self.identity.clone());
        ctx.valid()?;
        if let Some(drive) = &r.drive
            && !self.api.host.holds_drive(drive).await?
        {
            return Err(Refused { owner_hint: None }.into());
        }
        let response = self
            .api
            .execute("r", self.identity.clone(), self.request(r))
            .await?;
        accepted(&response)?;
        response
            .data
            .into_json()?
            .get(&r.field)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("missing GraphQL field {}", r.field))
    }
    async fn subscribe(&self, r: &Request) -> Result<Changes> {
        let ctx = self.api.host.request(self.identity.clone());
        ctx.valid()?;
        let schema = self.api.schema("r")?;
        let request = self.request(r).data(ctx);
        let field = r.field.clone();
        Ok(Box::pin(async_stream::try_stream! {
            use futures::StreamExt;
            let stream=schema.execute_stream(request);
            futures::pin_mut!(stream);
            while let Some(response)=stream.next().await {
                accepted(&response)?;
                yield response.data.into_json()?[&field].clone();
            }
        }))
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Facts {
    pub known: bool,
    pub workflows: bool,
    pub durable_storage: bool,
    pub inspectable: bool,
    pub sync_channels: BTreeSet<String>,
    pub document_types: Option<BTreeSet<String>>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Requirements {
    pub workflows: bool,
    pub durable_storage: bool,
    pub inspectable: bool,
    pub sync_channels: Vec<String>,
}
impl Facts {
    pub fn missing(&self, required: &Requirements) -> Option<String> {
        let mut missing = if required.workflows && !self.workflows {
            "workflows unavailable".into()
        } else if required.durable_storage && !self.durable_storage {
            "non-durable storage".into()
        } else if required.inspectable && !self.inspectable {
            "inspection unavailable".into()
        } else {
            let channel = required
                .sync_channels
                .iter()
                .find(|c| !self.sync_channels.contains(*c))?;
            format!("missing sync channel {channel}")
        };
        if !self.known {
            missing.push_str(" (facts unknown)")
        }
        Some(missing)
    }
}
#[derive(Clone)]
pub struct Backend {
    pub name: String,
    pub facts: Facts,
    pub(crate) endpoint: Arc<dyn Endpoint>,
    live: Arc<AtomicBool>,
}
impl Backend {
    pub fn new(name: impl Into<String>, endpoint: impl Endpoint) -> Self {
        Self {
            name: name.into(),
            facts: Facts::default(),
            endpoint: Arc::new(endpoint),
            live: Arc::new(AtomicBool::new(true)),
        }
    }
    pub fn embedded(name: impl Into<String>, api: Api, identity: Identity) -> Self {
        let models = api
            .host
            .reactor
            .registry()
            .iter()
            .map(|m| m.id().to_owned())
            .collect();
        let facts = Facts {
            known: true,
            inspectable: true,
            document_types: Some(models),
            sync_channels: BTreeSet::from(["graphql".into()]),
            ..Default::default()
        };
        Self::new(name, Embedded { api, identity }).facts(facts)
    }
    pub fn facts(mut self, facts: Facts) -> Self {
        self.facts = facts;
        self
    }
    pub fn set_available(&self, up: bool) {
        self.live.store(up, Ordering::Release)
    }
    pub fn available(&self) -> bool {
        self.live.load(Ordering::Acquire)
    }
    pub async fn execute(&self, request: &Request) -> Result<Value> {
        ensure!(self.available(), "backend {} down", self.name);
        self.endpoint.call(request).await
    }
}
