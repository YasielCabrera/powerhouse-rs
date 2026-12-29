//! The TS Reactor publishes the full code-first type catalog in both
//! introspection and the federation service document. async-graphql only
//! traverses types reachable from executable roots in introspection. Use
//! Apollo's introspection executor for the catalog while leaving every
//! application field, including mixed queries, with its normal resolver.
mod scale;
use crate::http::room::Answer;
use crate::weight::{BAD_USER_INPUT, RESOLUTION_FAILED, VALIDATION_FAILED, refusal};
use crate::{FieldRequest, RequestContext, Subgraph};
use anyhow::{Result, anyhow, ensure};
use apollo_compiler::{
    ExecutableDocument, Name, Schema, collections::HashMap, introspection,
    request::coerce_variable_values, schema::Implementers, validation::Valid,
};
use async_graphql::{
    Response, ServerResult, Value, Variables,
    extensions::{Extension, ExtensionContext, ExtensionFactory, NextExecute, NextParseQuery},
};
use async_trait::async_trait;
use serde_json::json;
use std::sync::{Arc, OnceLock};

const FEDERATION: &str = r#"
    scalar _FieldSet
    directive @extends on OBJECT | INTERFACE
    directive @external on FIELD_DEFINITION
    directive @key(fields: _FieldSet!) on OBJECT | INTERFACE
    directive @provides(fields: _FieldSet!) on FIELD_DEFINITION
    directive @requires(fields: _FieldSet!) on FIELD_DEFINITION
    directive @tag(name: String!) on FIELD_DEFINITION | INTERFACE | OBJECT | UNION | ARGUMENT_DEFINITION | SCALAR | ENUM | ENUM_VALUE | INPUT_OBJECT | INPUT_FIELD_DEFINITION
    type _Service {sdl: String}
    extend type Query { _service: _Service! }
"#;

struct Service {
    route: String,
    declarations: String,
    source: String,
}
#[async_trait]
impl Subgraph for Service {
    fn name(&self) -> &str {
        &self.route
    }
    fn sdl(&self) -> &str {
        &self.declarations
    }
    async fn resolve(&self, _: &RequestContext, field: FieldRequest) -> Result<serde_json::Value> {
        ensure!(field.field == "_service", "unknown discovery field");
        Ok(json!({"sdl":self.source}))
    }
}

/// Whether this query can ask for the schema.
pub(crate) fn introspects(query: &str) -> bool {
    query.contains("__schema")
        || query
            .match_indices("__type")
            .any(|(i, _)| !query[i..].starts_with("__typename"))
}

pub(crate) struct Discovery {
    service: Arc<Service>,
    index: Arc<Index>,
}
struct Index {
    schema: Valid<Schema>,
    implementers: HashMap<Name, Implementers>,
}
impl Discovery {
    pub(crate) fn new(graph: &dyn Subgraph, registry: &ph_model::Registry) -> Result<Self> {
        use apollo_compiler::ast::Document;
        let endpoint = Document::parse(graph.sdl().to_owned(), "endpoint.graphql")
            .map_err(|e| anyhow!("{}", e.errors))?;
        let mut documents = Document::parse(crate::shared_types(registry)?, "catalog.graphql")
            .map_err(|e| anyhow!("{}", e.errors))?;
        // The typed graph already owns its state declarations and scalar
        // catalog. Never shadow one of its types with a second declaration.
        let owned = endpoint
            .definitions
            .iter()
            .filter_map(|d| d.name())
            .collect::<std::collections::HashSet<_>>();
        documents
            .definitions
            .retain(|d| d.name().is_none_or(|n| !owned.contains(n)));
        let source = format!("{}\n{documents}", graph.sdl());
        let schema =
            Schema::parse_and_validate(format!("{source}\n{FEDERATION}"), "reactor.graphql")
                .map_err(|e| anyhow!("Reactor schema: {}", e.errors))?;
        let implementers = schema.implementers_map();
        Ok(Self {
            service: Arc::new(Service {
                route: graph.name().to_owned(),
                declarations: format!("{documents}\n{FEDERATION}"),
                source,
            }),
            index: Arc::new(Index {
                schema,
                implementers,
            }),
        })
    }
    pub(crate) fn service(&self) -> Arc<dyn Subgraph> {
        self.service.clone()
    }
}
impl ExtensionFactory for Discovery {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Inspect {
            index: self.index.clone(),
            request: OnceLock::new(),
        })
    }
}
struct Inspect {
    index: Arc<Index>,
    request: OnceLock<(String, Variables)>,
}
impl Inspect {
    fn execute_fields(
        &self,
        name: Option<&str>,
        answer: Option<&Answer>,
    ) -> ServerResult<Option<(Response, bool)>> {
        let refuse = |code| move |message: String| refusal(message, code, None);
        let (invalid, unusable) = (refuse(VALIDATION_FAILED), refuse(BAD_USER_INPUT));
        let internal = |error: serde_json::Error| {
            tracing::warn!("introspection failed: {error}");
            refusal("Internal server error", "INTERNAL_SERVER_ERROR", None)
        };
        let Some((query, variables)) = self.request.get() else {
            return Ok(None);
        };
        let schema = &self.index.schema;
        let doc = ExecutableDocument::parse_and_validate(schema, query.clone(), "request.graphql")
            .map_err(|e| invalid(e.errors.to_string()))?;
        let op = doc
            .operations
            .get(name)
            .map_err(|e| refusal(e.message().to_string(), RESOLUTION_FAILED, None))?;
        if !op.operation_type.is_query()
            || !op
                .root_fields(&doc)
                .any(|f| matches!(f.name.as_str(), "__schema" | "__type"))
        {
            return Ok(None);
        }
        introspection::check_max_depth(&doc, op).map_err(|e| invalid(e.message().to_string()))?;
        let vars = serde_json::to_value(variables)
            .and_then(serde_json::from_value)
            .map_err(internal)?;
        let vars = coerce_variable_values(schema, op, &vars)
            .map_err(|e| unusable(e.message().to_string()))?;
        if let Some(answer) = answer {
            let (index, doc) = (&*self.index, &*doc);
            let scale = scale::Scale {
                index,
                doc,
                answer,
                weight: 0,
            };
            scale.count(op, &vars).map_err(|full| full.error())?;
        }
        let result =
            introspection::partial_execute(schema, &self.index.implementers, &doc, op, &vars)
                .map_err(|e| unusable(e.message().to_string()))?;
        let result = serde_json::to_value(result)
            .and_then(serde_json::from_value)
            .map_err(internal)?;
        Ok(Some((result, op.is_introspection(&doc))))
    }
}
#[async_trait]
impl Extension for Inspect {
    async fn parse_query(
        &self,
        ctx: &ExtensionContext<'_>,
        query: &str,
        variables: &Variables,
        next: NextParseQuery<'_>,
    ) -> ServerResult<async_graphql_parser::types::ExecutableDocument> {
        let parsed = next.run(ctx, query, variables).await?;
        if introspects(query) {
            let _ = self.request.set((query.to_owned(), variables.clone()));
        }
        Ok(parsed)
    }
    async fn execute(
        &self,
        ctx: &ExtensionContext<'_>,
        name: Option<&str>,
        next: NextExecute<'_>,
    ) -> Response {
        match self.execute_fields(name, ctx.data_opt()) {
            Ok(None) => next.run(ctx, name).await,
            Ok(Some((result, true))) => result,
            Ok(Some((result, false))) => {
                let mut data = next.run(ctx, name).await;
                if let (Value::Object(fields), Value::Object(extra)) = (&mut data.data, result.data)
                {
                    fields.extend(extra);
                }
                data.errors.extend(result.errors);
                data
            }
            Err(error) => Response::from_errors(vec![error]),
        }
    }
}
