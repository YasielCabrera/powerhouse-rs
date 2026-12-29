//! Generate model-specific GraphQL input and result types directly from
//! structured declarations. Only the registered reducer determines behavior.
mod folders;
mod types;
use crate::{
    FieldRequest, RequestContext, Subgraph,
    reactor::{gql_document, id, query},
};
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use heck::ToKebabCase;
use ph_model::Model;
use ph_reactor::{Action, Creation, DocumentKey};
use serde_json::{Value, json};
use std::collections::BTreeMap;
pub(crate) use types::scalar_catalog;

pub struct ModelGraph {
    model: Model,
    route: String,
    namespace: String,
    schema: String,
    operations: BTreeMap<String, types::Operation>,
    /// The declared types by name.
    types: BTreeMap<String, Value>,
    abstracts: Abstracts,
}

fn fields(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().into_iter().flatten()
}
fn text<'a>(item: &'a Value, name: &str) -> Result<&'a str> {
    let value = if name.is_empty() { item } else { &item[name] };
    identifier(value.as_str().context("model field missing")?)
}
fn identifier(text: &str) -> Result<&str> {
    ensure!(
        text.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && !text.starts_with("__")
            && text.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "invalid GraphQL identifier {text}"
    );
    Ok(text)
}

type Abstracts = BTreeMap<String, Vec<types::Member>>;
pub(crate) struct DocumentTypes {
    pub sdl: String,
    pub abstracts: Abstracts,
}

/// Standalone Reactor endpoints include the registered document state types
/// in introspection. They are generated from the same model definitions as
/// the executable model subgraphs, including after a live package change.
pub(crate) fn document_types(registry: &ph_model::Registry) -> Result<DocumentTypes> {
    let fields = "id: String! name: String! documentType: String! revision: Int!
        createdAtUtcIso: DateTime! lastModifiedAtUtcIso: DateTime!
        operations(skip: Int, first: Int): [Operation!]! stateJSON: JSONObject";
    let mut schema = format!(
        r#"
        interface IDocument {{ {fields} }}
        type DriveDocument implements IDocument {{ {fields} }}
        type GqlDocument implements IDocument {{ {fields} }}
        type Operation {{
            id: String! index: Int! type: String! timestampUtcMs: DateTime!
            inputText: String error: String skip: Int hash: String! context: PHOperationContext
        }}
        type PHOperationContext {{ signer: Signer }}
        type Signer {{ app: SignerApp user: SignerUser signatures: [String!]! }}
        type SignerApp {{ key: String! name: String! }}
        type SignerUser {{ address: String! chainId: Int! networkId: String! }}
    "#
    );
    let mut scalars = scalar_catalog();
    let mut abstracts = Abstracts::new();
    for model in registry.registered() {
        if registry.latest(model.id()).map(Model::version) != Some(model.version()) {
            continue;
        }
        let prefix = text(&model.definition()["model"], "graphQLName")?;
        let spec = model.specification();
        let state = types::state_declarations(prefix, spec)?;
        schema.push_str(&state.declarations);
        scalars.extend(state.scalars);
        abstracts.extend(state.abstracts);
        let state = match spec["state"]["global"]["root"]["name"].as_str() {
            Some(name) => format!("{prefix}_{}", identifier(name)?),
            None => "JSONObject".to_owned(),
        };
        schema.push_str(&format!("type {prefix} implements IDocument {{ {fields} initialState: {state}! state: {state}! }}\n"));
    }
    for name in scalars {
        schema.push_str(&format!("scalar {name}\n"));
    }
    Ok(DocumentTypes {
        sdl: schema,
        abstracts,
    })
}
/// The type of a value with one of these members as its type.
pub(crate) fn concrete_type(members: &[types::Member], value: &Value) -> Option<String> {
    let declared = value["__typename"].as_str();
    let item = members
        .iter()
        .find(|m| declared.is_some_and(|ty| m.name == ty || m.qualified == ty))
        .or_else(|| {
            members
                .iter()
                .find(|m| m.unique.iter().any(|key| value.get(key).is_some()))
        })
        .or_else(|| members.first())?;
    Some(item.qualified.clone())
}
impl ModelGraph {
    pub fn new(model: &Model) -> Result<Self> {
        let prefix = text(&model.definition()["model"], "graphQLName")?;
        let mut spec = model.specification().clone();
        if model.id() == ph_drive::DRIVE
            && let Some(modules) = spec["modules"].as_array_mut()
        {
            modules.push(folders::module());
        }
        let types::Projection {
            declarations,
            mutations,
            operations,
            abstracts,
            ..
        } = types::project(prefix, &spec)?;
        let root = |scope: &str, initial: bool| {
            if let Some(name) = spec["state"][scope]["root"]["name"].as_str() {
                format!("{prefix}_{name}{}", if initial { "Input" } else { "" })
            } else {
                "JSONObject".into()
            }
        };
        let global = root("global", false);
        let local = root("local", false);
        let global_input = root("global", true);
        let local_input = root("local", true);
        let schema = format!(
            r#"
            {declarations}
            type Revision {{scope: String!, revision: Int!}}
            type {prefix}_PHHashConfig {{algorithm: String!, encoding: String!}}
            type {prefix}_PHDocumentScopeState {{
                version: Int!, hash: {prefix}_PHHashConfig!, isDeleted: Boolean, deletedAtUtcIso: String, deletedBy: String, deletionReason: String
            }}
            type {prefix}_FullState {{
                document:{prefix}_PHDocumentScopeState!, auth: JSONObject!, global: {global}!, local: {local}!
            }}
            input {prefix}_InitialStateInput {{ global:{global_input}, local:{local_input} }}
            input {prefix}_PagingInput {{limit:Int,offset:Int,cursor:String}}
            input {prefix}_ViewFilterInput {{branch:String,scopes:[String!]}}
            input {prefix}_SearchFilterInput {{parentId:String, identifiers:[String!] @deprecated(reason: "Ignored. Filter by parentId.")}}
            type {prefix}MutationResult {{
                id: String!, slug: String, preferredEditor: String, name:String!, documentType:String!,
                state:{prefix}_FullState!, revisionsList:[Revision!]!, createdAtUtcIso:DateTime!,lastModifiedAtUtcIso:DateTime!
            }}
            type {prefix}_DocumentWithChildren {{document:{prefix}MutationResult!,childIds:[String!]!}}
            type {prefix}_DocumentResultPage {{items:[{prefix}MutationResult!]!,hasNextPage:Boolean!,hasPreviousPage:Boolean!,cursor:String}}
            type {prefix}Queries {{
                document(idOrSlug:String,identifier:String @deprecated(reason: "Use idOrSlug."),view:{prefix}_ViewFilterInput):{prefix}_DocumentWithChildren
                documents(paging:{prefix}_PagingInput):{prefix}_DocumentResultPage!
                findDocuments(search:{prefix}_SearchFilterInput,view:{prefix}_ViewFilterInput,paging:{prefix}_PagingInput):{prefix}_DocumentResultPage!
                documentOutgoingRelationships(sourceIdOrSlug:String,sourceIdentifier:String @deprecated(reason: "Use sourceIdOrSlug."),relationshipType:String!,view:{prefix}_ViewFilterInput,paging:{prefix}_PagingInput):{prefix}_DocumentResultPage!
                documentIncomingRelationships(targetIdOrSlug:String,targetIdentifier:String @deprecated(reason: "Use targetIdOrSlug."),relationshipType:String!,view:{prefix}_ViewFilterInput,paging:{prefix}_PagingInput):{prefix}_DocumentResultPage!
            }}
            type {prefix}Mutations {{
                createDocument(name:String!,parentIdOrSlug:String,parentIdentifier:String @deprecated(reason: "Use parentIdOrSlug."),slug:String,preferredEditor:String,initialState:{prefix}_InitialStateInput):{prefix}MutationResult!
                createEmptyDocument(parentIdOrSlug:String,parentIdentifier:String @deprecated(reason: "Use parentIdOrSlug.")):{prefix}MutationResult!
                {mutations}
            }}
            type Query {{ {prefix}: {prefix}Queries! }}
            type Mutation {{ {prefix}: {prefix}Mutations! }}
        "#
        );
        Ok(Self {
            route: prefix.to_kebab_case(),
            namespace: prefix.into(),
            model: model.clone(),
            schema,
            operations,
            types: fields(&spec["types"])
                .map(|ty| Ok((text(ty, "name")?.to_owned(), ty.clone())))
                .collect::<Result<_>>()?,
            abstracts,
        })
    }
    /// Remove the `_empty` fields, which exist only because GraphQL has no
    /// input type without fields.
    fn without_placeholders(&self, declared: &Value, input: &mut Value) {
        if let Value::Array(items) = input {
            let items = items.iter_mut();
            return items.for_each(|item| self.without_placeholders(&declared["item"], item));
        }
        let declared = match declared["kind"].as_str() {
            Some("named") => declared["name"].as_str().and_then(|n| self.types.get(n)),
            _ => Some(declared),
        };
        let (Some(declared), Value::Object(input)) = (declared, input) else {
            return;
        };
        if declared["kind"] == "input" && fields(&declared["fields"]).next().is_none() {
            input.remove(types::PLACEHOLDER);
        }
        for field in fields(&declared["fields"]) {
            if let Some(value) = field["name"].as_str().and_then(|name| input.get_mut(name)) {
                self.without_placeholders(&field["type"], value);
            }
        }
    }
    async fn initial(&self, ctx: &RequestContext, input: &Value) -> Result<Value> {
        let mut state = json!({"document":{"version":self.model.version(),"hash":{"algorithm":"sha1","encoding":"base64"}},
            "auth":ph_policy::default_auth(),"global":self.model.initial("global"),"local":self.model.initial("local")});
        for scope in ["global", "local"] {
            if let Some(fields) = input[scope].as_object() {
                for (name, value) in fields {
                    state[scope][name] = value.clone();
                }
            }
        }
        let model = self.model.clone();
        ctx.compute_for(self.model.id(), move || {
            for scope in ["global", "local"] {
                model.validate(scope, &state[scope])?;
            }
            Ok(state.clone())
        })
        .await
    }
}

fn mismatch(id: &str, kind: &str) -> String {
    format!("Document with id {id} is not of type {kind}")
}

#[async_trait]
impl Subgraph for ModelGraph {
    fn name(&self) -> &str {
        &self.route
    }
    fn sdl(&self) -> &str {
        &self.schema
    }
    fn document_catalog(&self) -> bool {
        true
    }
    fn concrete_type(&self, name: &str, value: &Value) -> Option<String> {
        concrete_type(self.abstracts.get(name)?, value)
    }
    fn custom_field(&self, parent: &str, _: &str) -> bool {
        parent == format!("{}Queries", self.namespace)
            || parent == format!("{}Mutations", self.namespace)
    }
    async fn resolve(&self, ctx: &RequestContext, req: FieldRequest) -> Result<Value> {
        let args = &req.arguments;
        if req.field == self.namespace && matches!(req.parent_type.as_str(), "Query" | "Mutation") {
            return Ok(json!({}));
        }
        let kind = self.model.id();
        match req.field.as_str() {
            "documents" | "findDocuments" => {
                let mut search = args.clone();
                search["search"]["type"] = json!(kind);
                query::resolve(ctx, "findDocuments", &search, &req.selection).await
            }
            "document" => {
                let output = query::resolve(ctx, "document", args, &req.selection).await?;
                let asked = id(args, &["idOrSlug", "identifier"])?;
                ensure!(
                    output["document"]["documentType"] == kind,
                    mismatch(asked, kind)
                );
                Ok(output)
            }
            "documentOutgoingRelationships" | "documentIncomingRelationships" => {
                let mut output = query::resolve(ctx, &req.field, args, &req.selection).await?;
                if req.field == "documentOutgoingRelationships"
                    && let Some(items) = output["items"].as_array_mut()
                {
                    items.retain(|v| v["documentType"] == kind);
                }
                Ok(output)
            }
            "createEmptyDocument" | "createDocument" => {
                let parent = crate::reactor::parent(args)?;
                let options = Creation {
                    name: args["name"].as_str().unwrap_or_default().into(),
                    slug: args["slug"].as_str().unwrap_or_default().into(),
                    meta: args["preferredEditor"]
                        .as_str()
                        .map(|editor| json!({"preferredEditor":editor})),
                    initial_state: Some(self.initial(ctx, &args["initialState"]).await?),
                    ..Default::default()
                };
                let draft = ctx.draft(kind, Some(self.model.version()), options)?;
                let doc = crate::reactor::store_draft(ctx, &draft, parent.as_ref()).await?;
                Ok(gql_document(doc))
            }
            other => {
                let operation = self.operations.get(other).context("unknown operation")?;
                let doc_id = id(args, &["documentIdOrSlug", "docId"])?;
                let doc = ctx.outline(&DocumentKey::main(doc_id)).await?;
                ensure!(doc.header.document_type == kind, mismatch(doc_id, kind));
                let mut input = args.get("input").cloned().unwrap_or_else(|| json!({}));
                self.without_placeholders(&operation.input, &mut input);
                let command = Action::scoped(&operation.scope, &operation.action, input);
                if operation.is_async {
                    return Ok(json!(ctx.submit(&doc.key(), vec![command]).await?.id));
                }
                Ok(gql_document(
                    ctx.execute_bare(&doc.key(), vec![command]).await?,
                ))
            }
        }
    }
}
