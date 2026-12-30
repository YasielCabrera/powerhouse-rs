//! A replayable index read through the same authorization gate as the board.
use crate::{Board, TYPE, model};
use anyhow::{Result, ensure};
use ph_api::sdk::Fault;
use ph_api::{FieldRequest, RequestContext, Subgraph, Value, async_trait, json};
use ph_switchboard::{
    Builder, Config,
    extensions::Projection,
    sdk::{Document, Filter},
};

pub fn service(mut config: Config) -> Result<Builder> {
    config.node.examples = false;
    config.node.document_drive = true;
    Ok(Builder::new(config)
        .model(model()?)?
        .setup(|runtime, services| {
            let index = Projection::new(
                runtime.reactor().clone(),
                "board-search",
                "1",
                index_document,
            );
            services.graph(Search(index.clone()));
            services.processor(index);
            Ok(())
        }))
}
fn index_document(doc: &Document) -> Result<Option<Value>> {
    if doc.header.document_type != TYPE || doc.state.get("global").is_none() {
        return Ok(None);
    }
    let board: Board = serde_json::from_value(doc.state["global"].clone())?;
    let cards = board
        .cards
        .iter()
        .map(|card| {
            let text = [&card.title, &card.notes, &card.owner, &card.area]
                .map(|s| s.to_lowercase())
                .join("\n");
            json!({"text":text,"boardId":doc.header.id,"board":doc.header.name,"card":card})
        })
        .collect::<Vec<_>>();
    Ok(Some(json!(cards)))
}

struct Search(Projection);
#[async_trait]
impl Subgraph for Search {
    fn name(&self) -> &str {
        "search"
    }
    fn sdl(&self) -> &str {
        include_str!("search.graphql")
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value> {
        let args = &request.arguments;
        let query = args["text"]
            .as_str()
            .unwrap_or_default()
            .trim()
            .to_lowercase();
        let owner = args["owner"].as_str().map(|s| s.trim().to_lowercase());
        let limit = args["limit"].as_i64().unwrap_or(50);
        ensure!(
            (1..=250).contains(&limit) && query.chars().count() < 513,
            Fault::BAD_USER_INPUT
        );
        let docs = ctx
            .find(&Filter {
                document_type: Some(TYPE.into()),
                ..Default::default()
            })
            .await?;
        let mut hits = Vec::new();
        let mut total = 0;
        for doc in docs {
            if doc.state.get("global").is_none() {
                continue;
            }
            let indexed = self.0.get(&doc.key()).await?;
            // A projection is a cache, never a grant. Use the current visible
            // state when an edit or a correction is still being indexed.
            let rows = match indexed {
                Some(record) if record.revisions == doc.revisions => record.data,
                _ => index_document(&doc)?.unwrap_or_default(),
            };
            for row in rows.as_array().into_iter().flatten() {
                if !row["text"].as_str().is_some_and(|s| s.contains(&query)) {
                    continue;
                }
                if let Some(name) = &owner
                    && !row["card"]["owner"]
                        .as_str()
                        .is_some_and(|s| &s.to_lowercase() == name)
                {
                    continue;
                }
                total += 1;
                if hits.len() < limit as usize {
                    hits.push(row.clone());
                }
            }
        }
        Ok(json!({"total":total,"results":hits}))
    }
}

/// Opt in to a sample only on a private development server. Reuse the drive
/// after restart so the printed desktop command still reaches the same data.
pub async fn starter(app: &ph_switchboard::App) -> Result<String> {
    use ph_switchboard::sdk::{Action, system_models};
    let client = &app.runtime.client;
    let drives = client
        .read()
        .complete()
        .find(&Filter {
            document_type: Some(system_models::DRIVE.into()),
            ..Default::default()
        })
        .await?;
    let drive = match drives
        .into_iter()
        .find(|d| d.header.name == "Tracker sample")
    {
        Some(d) => d,
        None => {
            client
                .create_named(system_models::DRIVE, "Tracker sample")
                .await?
        }
    };
    let filter = Filter {
        document_type: Some(TYPE.into()),
        parent_id: Some(drive.header.id.clone()),
        ..Default::default()
    };
    if client.read().complete().find(&filter).await?.is_empty() {
        let doc = client
            .drive(&drive.key())
            .create(TYPE, "Launch readiness", None)
            .await?;
        let batch = crate::sample()
            .into_iter()
            .map(|card| Action::new("ADD_CARD", json!({"card":card})))
            .collect();
        client.execute(&doc.key(), batch).await?.document().await?;
    }
    Ok(drive.header.id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_api::Identity;
    use ph_switchboard::sdk::Action;
    #[tokio::test]
    async fn projection_handles_corrections_responds_to_grants_and_avoids_stale_hits() -> Result<()>
    {
        let mut cfg = Config::default();
        cfg.node.memory = true;
        cfg.server.port = 0;
        let server = service(cfg)?.start().await?;
        let c = &server.app.runtime.client;
        let doc = c.create_named(TYPE, "Brief").await?;
        let card = json!({"id":"card","title":"Publish release notes","notes":"Editorial","area":"Docs",
            "owner":"Zoe","stage":"ACTIVE","priority":"HIGH"});
        c.apply(&doc.key(), Action::new("ADD_CARD", json!({"card":card})))
            .await?;
        let count = || async {
            let response=server.app.api.execute("search",Identity::default(),
                r#"{searchCards(text:"release",owner:"ZOE"){total results{board card{title}}}}"#).await?;
            ensure!(response.errors.is_empty(), "{:?}", response.errors);
            Ok::<_, anyhow::Error>(response.data.into_json()?["searchCards"]["total"].clone())
        };
        assert_eq!(count().await?, 1);
        let processor = &server.app.processors[0];
        processor.catch_up().await?;
        assert_eq!(count().await?, 1);
        c.undo(&doc.key(), "global").await?;
        assert_eq!(count().await?, 0);
        processor.catch_up().await?;
        assert_eq!(count().await?, 0);
        c.redo(&doc.key(), "global").await?;
        processor.reset().await?;
        processor.catch_up().await?;
        assert_eq!(count().await?, 1);
        c.delete(&doc.key(), ph_api::sdk::Propagation::Orphan)
            .await?;
        assert_eq!(count().await?, 0);
        server.stop().await
    }
}
