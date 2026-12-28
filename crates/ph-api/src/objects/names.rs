//! What a request names, so that it finds the object that has it.
use super::Names;
use async_graphql::Request;
use async_graphql_parser::types::{
    ExecutableDocument, Field, OperationDefinition, OperationType, Selection, SelectionSet,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// The arguments with IDs or slugs of documents, in all generated graphs.
const DOCUMENTS: [&str; 26] = [
    "connectionId",
    "docId",
    "documentId",
    "documentIdOrSlug",
    "documentIdentifier",
    "driveId",
    "idOrSlug",
    "identifier",
    "identifiers",
    "idsOrSlugs",
    "parentId",
    "parentIdOrSlug",
    "parentIdentifier",
    "sourceDocumentId",
    "sourceId",
    "sourceIdOrSlug",
    "sourceIdentifier",
    "sourceParentIdOrSlug",
    "sourceParentIdentifier",
    "targetDocumentId",
    "targetId",
    "targetIdOrSlug",
    "targetIdentifier",
    "targetParentIdOrSlug",
    "targetParentIdentifier",
    "workflowId",
];
/// Arguments with content. A text in it can be equal to an ID.
const CONTENT: [&str; 7] = [
    "candidates",
    "credential",
    "initialState",
    "metadata",
    "operations",
    "state",
    "view",
];
/// The fields of an action on the scope `document` that name documents.
const LINKS: [&str; 4] = ["documentId", "parentId", "sourceId", "targetId"];
/// The graphs of the models of drives.
const DRIVES: [&str; 2] = ["DocumentDrive", "ReactorDrive"];
/// The graph of the model of groups.
const GROUPS: &str = "ReactorGroup";
/// Fields about what only the first object has.
const OF_HOME: [&str; 5] = [
    "Packages",
    "addRemoteDrive",
    "identityCredentials",
    "identityGrantCredential",
    "identityRevokeCredential",
];
/// Fields about the place of a drive. The first object asks the others.
const MOVES: [&str; 3] = ["cancelDriveMove", "driveMove", "moveDrive"];
/// Fields whose answer needs all objects and that nothing joins.
const PARTIAL: [&str; 2] = ["documentChanges", "userDocumentPermissions"];

/// What the operation of a request needs.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Asked {
    pub names: Names,
    /// The ID of a new drive without a parent, if the caller chose one.
    pub new_drive: Option<Option<String>>,
    pub of_home: bool,
    /// A list of all documents of a type.
    pub lists: bool,
    pub partial: bool,
    /// It can change something.
    pub writes: bool,
}

/// Read the operation that the request selects. A request that is not valid
/// asks for nothing, and its answer is the same in each object.
pub(crate) fn asked(request: &mut Request) -> Asked {
    let variables = serde_json::to_value(&request.variables).unwrap_or_default();
    let chosen = request.operation_name.clone();
    let Ok(document) = crate::text::parse(request) else {
        return Asked::default();
    };
    let operation = document.operations.iter().find(|(name, _)| {
        chosen
            .as_deref()
            .is_none_or(|chosen| name.is_some_and(|name| name.as_str() == chosen))
    });
    let Some((_, operation)) = operation else {
        return Asked::default();
    };
    let mut reader = Reader {
        document,
        variables: values(&operation.node, variables),
        asked: Asked::default(),
        spreads: BTreeSet::new(),
    };
    reader.set(&operation.node.selection_set.node, 0, "");
    let mut asked = reader.asked;
    asked.writes = operation.node.ty == OperationType::Mutation;
    asked.partial |= operation.node.ty == OperationType::Subscription && asked.names.is_empty();
    asked
}
fn values(operation: &OperationDefinition, given: Value) -> BTreeMap<String, Value> {
    let defaults = operation.variable_definitions.iter().filter_map(|v| {
        let value = v.node.default_value.as_ref()?;
        let value = serde_json::to_value(&value.node).ok()?;
        Some((v.node.name.node.to_string(), value))
    });
    let mut values: BTreeMap<_, _> = defaults.collect();
    if let Value::Object(given) = given {
        values.extend(given);
    }
    values
}

struct Reader<'a> {
    document: &'a ExecutableDocument,
    variables: BTreeMap<String, Value>,
    asked: Asked,
    /// The fragments that were read. One can name itself.
    spreads: BTreeSet<&'a str>,
}
impl<'a> Reader<'a> {
    fn set(&mut self, set: &'a SelectionSet, depth: usize, parent: &str) {
        for item in &set.items {
            match &item.node {
                Selection::Field(field) => {
                    self.field(&field.node, depth, parent);
                    let name = field.node.name.node.as_str();
                    self.set(&field.node.selection_set.node, depth + 1, name);
                }
                Selection::InlineFragment(part) => {
                    self.set(&part.node.selection_set.node, depth, parent);
                }
                Selection::FragmentSpread(part) => {
                    let name = part.node.fragment_name.node.as_str();
                    let fragment = self.document.fragments.get(name);
                    if let Some(fragment) = fragment.filter(|_| self.spreads.insert(name)) {
                        self.set(&fragment.node.selection_set.node, depth, parent);
                    }
                }
            }
        }
    }
    fn field(&mut self, field: &Field, depth: usize, parent: &str) {
        let mut arguments = serde_json::Map::new();
        for (name, value) in &field.arguments {
            let value = value.node.clone().into_const_with(|name| {
                let value = self.variables.get(name.as_str()).cloned();
                async_graphql::Value::from_json(value.unwrap_or_default())
            });
            let value = value
                .ok()
                .and_then(|value| serde_json::to_value(value).ok());
            arguments.insert(name.node.to_string(), value.unwrap_or_default());
        }
        let names = &mut self.asked.names;
        let name = field.name.node.as_str();
        // The graph of a model has its fields one level deeper.
        if depth <= 1 {
            self.asked.of_home |= OF_HOME.contains(&name);
            self.asked.partial |= PARTIAL.contains(&name);
            match name {
                _ if MOVES.contains(&name) => {
                    self.asked.of_home = true;
                    return;
                }
                "pushSyncEnvelopes" => {
                    let envelopes = arguments.get("envelopes").and_then(Value::as_array);
                    let ids = envelopes.into_iter().flatten();
                    let ids = ids.filter_map(|envelope| envelope["channelMeta"]["id"].as_str());
                    names.channels.extend(ids.map(str::to_owned));
                    return;
                }
                "findDocuments" | "documents" => {
                    let parent = &arguments.get("search").unwrap_or(&Value::Null)["parentId"];
                    self.asked.lists |= parent.as_str().unwrap_or_default().is_empty();
                }
                "createDocument" | "createEmptyDocument" => self.creation(&arguments, parent),
                "executeBatch" => self.batch(&arguments),
                "reactorDrive" => {
                    let id = arguments.get("id").and_then(Value::as_str);
                    names.documents.extend(id.map(str::to_owned));
                }
                _ => {}
            }
        }
        for (name, value) in &arguments {
            self.asked.names.read(name, value);
        }
    }
    fn creation(&mut self, arguments: &serde_json::Map<String, Value>, graph: &str) {
        let absent = |name: &&str| arguments.get(*name).is_none_or(Value::is_null);
        let header = arguments.get("document").map(|draft| &draft["header"]);
        let id = header.and_then(|header| header["id"].as_str());
        let kind = header.map(|header| &header["documentType"]);
        let kind = kind
            .or(arguments.get("documentType"))
            .and_then(Value::as_str);
        // Nothing may be there twice.
        self.asked.names.documents.extend(id.map(str::to_owned));
        self.asked.of_home |= graph == GROUPS || kind == Some(ph_policy::GROUP_DOCUMENT_TYPE);
        let alone = ["parentIdOrSlug", "parentIdentifier"].iter().all(absent);
        if alone && (DRIVES.contains(&graph) || kind.is_some_and(crate::drives::is_drive)) {
            self.asked.new_drive = Some(id.map(str::to_owned));
        }
    }
    /// A batch can create one document, which is the only job in it.
    fn batch(&mut self, arguments: &serde_json::Map<String, Value>) {
        let jobs = arguments.get("jobs").and_then(Value::as_array);
        let actions = jobs.into_iter().flatten();
        let actions = actions.flat_map(|job| job["actions"].as_array().into_iter().flatten());
        let (mut drive, mut linked) = (None, false);
        for action in actions {
            let input = &action["input"];
            match action["type"].as_str() {
                Some("CREATE_DOCUMENT") => {
                    let model = input["model"].as_str().unwrap_or_default();
                    self.asked.of_home |= model == ph_policy::GROUP_DOCUMENT_TYPE;
                    if crate::drives::is_drive(model) {
                        drive = input["documentId"].as_str().map(str::to_owned);
                    }
                }
                Some("ADD_RELATIONSHIP") => linked = true,
                _ => {}
            }
        }
        if drive.is_some() && !linked {
            self.asked.new_drive = Some(drive);
        }
    }
}
impl Names {
    fn read(&mut self, name: &str, value: &Value) {
        let texts = |value: &Value| -> Vec<String> {
            let one = value.as_str().into_iter();
            let many = value
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str);
            let texts = one.chain(many).filter(|text| !text.is_empty());
            texts.map(str::to_owned).collect()
        };
        match name {
            "jobId" => self.jobs.extend(texts(value)),
            "channelId" => self.channels.extend(texts(value)),
            // `drive.<branch>.<id>`
            "collectionId" => {
                let ids = texts(value);
                let ids = ids.iter().filter_map(|id| id.splitn(3, '.').nth(2));
                self.documents.extend(ids.map(str::to_owned));
            }
            _ if DOCUMENTS.contains(&name) => self.documents.extend(texts(value)),
            // The document of an action, and those that it links.
            "actions" => {
                let actions = value.as_array().into_iter().flatten();
                for action in actions.filter(|action| action["scope"] == ph_wire::DOCUMENT) {
                    let links = LINKS.iter().flat_map(|link| texts(&action["input"][link]));
                    self.documents.extend(links);
                }
            }
            _ if CONTENT.contains(&name) => {}
            _ => self.inside(value),
        }
    }
    fn inside(&mut self, value: &Value) {
        match value {
            Value::Object(fields) => {
                for (name, value) in fields {
                    self.read(name, value);
                }
            }
            Value::Array(items) => items.iter().for_each(|item| self.inside(item)),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn read(query: &str, variables: Value) -> Asked {
        let variables = async_graphql::Variables::from_json(variables);
        asked(&mut Request::new(query).variables(variables))
    }
    fn documents(asked: &Asked) -> Vec<&str> {
        asked.names.documents.iter().map(String::as_str).collect()
    }

    #[test]
    fn a_request_names_documents_in_arguments_variables_and_fragments() {
        let asked = read(
            r#"query($id: String!, $other: String = "c") { ...all jobStatus(jobId: "j") { id } }
               fragment all on Query {
                 document(idOrSlug: $id) { document { id } }
                 documentOperations(filter: {documentId: "b"}) { items { id } }
                 again: document(idOrSlug: $other) { document { id } }
                 ...all
               }"#,
            json!({"id": "a"}),
        );
        assert_eq!(documents(&asked), ["a", "b", "c"]);
        assert_eq!(asked.names.jobs, ["j".to_owned()].into());
        assert!(!asked.lists && !asked.partial && !asked.of_home);
    }
    #[test]
    fn content_names_no_document() {
        let asked = read(
            r#"mutation($actions: [JSONObject!]!) {
                 mutateDocument(documentIdentifier: "a", actions: $actions) { id } }"#,
            json!({"actions": [{"input": {"documentId": "b"}}]}),
        );
        assert_eq!(documents(&asked), ["a"]);
    }
    #[test]
    fn an_action_names_the_documents_that_it_links() {
        let execute = r#"mutation($actions: [JSONObject!]!) {
            execute(documentIdOrSlug: "a", actions: $actions) { id } }"#;
        let input = json!({"sourceId": "a", "targetId": "b", "relationshipType": "x"});
        let link = json!({"type": "ADD_RELATIONSHIP", "scope": "document", "input": input});
        let asked = read(execute, json!({ "actions": [link] }));
        assert_eq!(documents(&asked), ["a", "b"]);
    }
    #[test]
    fn a_batch_can_create_a_drive() {
        let batch =
            r#"mutation($jobs: [JSONObject!]!) { executeBatch(jobs: $jobs) { jobs { key } } }"#;
        let input = json!({"documentId": "d", "model": "powerhouse/reactor-drive"});
        let create = json!({"type": "CREATE_DOCUMENT", "scope": "document", "input": input});
        let job = |actions: Value| json!({"jobs": [{"documentIdOrSlug": "d", "actions": actions}]});
        let asked = read(batch, job(json!([create])));
        assert_eq!(asked.new_drive, Some(Some("d".to_owned())));
        let input = json!({"sourceId": "p", "targetId": "d"});
        let link = json!({"type": "ADD_RELATIONSHIP", "scope": "document", "input": input});
        let asked = read(batch, job(json!([create, link])));
        assert_eq!(documents(&asked), ["d", "p"]);
        assert_eq!(asked.new_drive, None);
    }
    #[test]
    fn the_graph_of_a_model_says_what_it_creates() {
        let create = r#"mutation { ReactorDrive { createDocument(name: "a") { id } } }"#;
        assert_eq!(read(create, Value::Null).new_drive, Some(None));
        let create = r#"mutation { ReactorGroup { createDocument(name: "a") { id } } }"#;
        assert!(read(create, Value::Null).of_home);
        let drive = read(r#"{ reactorDrive(id: "a") { name } }"#, Value::Null);
        assert_eq!(documents(&drive), ["a"]);
    }
    #[test]
    fn a_channel_belongs_to_its_drive() {
        let asked = read(
            r#"mutation($input: TouchChannelInput!) { touchChannel(input: $input) { success } }"#,
            json!({"input": {"id": "x", "name": "n", "collectionId": "drive.main.a.b", "filter": {"documentId": []}}}),
        );
        assert_eq!(documents(&asked), ["a.b"]);
        let push = json!({"envelopes": [{"channelMeta": {"id": "x"},
            "operations": [{"context": {"documentId": "new"}}]}]});
        let asked = read(
            "mutation($envelopes: [SyncEnvelopeInput!]!) { pushSyncEnvelopes(envelopes: $envelopes) }",
            push,
        );
        assert_eq!(asked.names.channels, ["x".to_owned()].into());
        assert!(asked.names.documents.is_empty());
    }
    #[test]
    fn only_a_drive_without_a_parent_is_a_new_drive() {
        let create = r#"mutation($document: JSONObject!, $parent: String) {
            createDocument(document: $document, parentIdOrSlug: $parent) { id } }"#;
        let draft = json!({"header": {"id": "d", "documentType": "powerhouse/reactor-drive"}});
        let asked = read(create, json!({"document": draft}));
        assert_eq!(asked.new_drive, Some(Some("d".to_owned())));
        assert_eq!(documents(&asked), ["d"]);
        let asked = read(create, json!({"document": draft, "parent": "p"}));
        assert_eq!(documents(&asked), ["d", "p"]);
        assert_eq!(asked.new_drive, None);
        let empty =
            r#"mutation { createEmptyDocument(documentType: "powerhouse/reactor-group") { id } }"#;
        let asked = read(empty, Value::Null);
        assert!(asked.of_home && asked.new_drive.is_none());
    }
    #[test]
    fn a_list_and_a_subscription_can_need_every_object() {
        assert!(
            read(
                r#"{ findDocuments(search: {type: "a"}) { items { id } } }"#,
                Value::Null
            )
            .lists
        );
        assert!(
            !read(
                r#"{ findDocuments(search: {parentId: "a"}) { items { id } } }"#,
                Value::Null
            )
            .lists
        );
        assert!(read("{ TodoList { documents { items { id } } } }", Value::Null).lists);
        assert!(read("subscription { documentChanges { type } }", Value::Null).partial);
        assert!(
            !read(
                r#"subscription { jobChanges(jobId: "a") { status } }"#,
                Value::Null
            )
            .partial
        );
    }
}
