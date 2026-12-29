//! What a request names, so that it finds the object that has it.
use super::{
    Lost, MOST_NAMES, Names, TOO_MANY,
    values::{Argument, Known},
};
use async_graphql::Request;
use async_graphql_parser::types::{
    ExecutableDocument, Field, OperationType, Selection, SelectionSet,
};
use async_graphql_value::Value as Input;
use std::collections::{BTreeSet, HashSet};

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

/// Read the operation that the request selects. A request that is not valid or
/// too large asks for nothing, and its answer is the same in each object.
pub(crate) fn asked(request: &mut Request) -> Result<Asked, Lost> {
    // The syntax tree borrows the request.
    let variables = std::mem::take(&mut request.variables);
    let asked = read(request, &variables);
    request.variables = variables;
    match asked.names.count() > MOST_NAMES {
        true => Err(TOO_MANY),
        false => Ok(asked),
    }
}
fn read(request: &mut Request, variables: &async_graphql::Variables) -> Asked {
    let chosen = request.operation_name.clone();
    let Ok(document) = crate::text::parse(request) else {
        return Asked::default();
    };
    let Ok(operation) = crate::weight::operation(document, chosen.as_deref()) else {
        return Asked::default();
    };
    if crate::weight::bound(document, variables).is_err() {
        return Asked::default();
    }
    let known = &Known::new(variables, Some(operation));
    let mut reader = Reader {
        document,
        known,
        asked: Asked::default(),
        spreads: BTreeSet::new(),
        seen: HashSet::new(),
    };
    reader.set(&operation.selection_set.node, 0, "");
    let mut asked = reader.asked;
    asked.writes = operation.ty == OperationType::Mutation;
    asked.partial |= operation.ty == OperationType::Subscription && asked.names.is_empty();
    asked
}

struct Reader<'a> {
    document: &'a ExecutableDocument,
    known: &'a Known<'a>,
    asked: Asked,
    /// The fragments that were read.
    spreads: BTreeSet<&'a str>,
    /// The arguments that were read, with the variable that each one is.
    seen: HashSet<(&'a str, &'a str)>,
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
    fn field(&mut self, field: &'a Field, depth: usize, parent: &str) {
        // The request is refused.
        if self.asked.names.count() > MOST_NAMES {
            return;
        }
        let known = self.known;
        let argument = |name: &str| {
            let mut given = field.arguments.iter().rev();
            let (_, value) = given.find(|(given, _)| given.node == name)?;
            Some(Argument::new(&value.node, known))
        };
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
                    let envelopes = argument("envelopes").into_iter().flat_map(Argument::items);
                    for envelope in envelopes {
                        let id = envelope.get("channelMeta").get("id").text();
                        names.add(Kind::Channel, id);
                    }
                    return;
                }
                "findDocuments" | "documents" => {
                    let parent =
                        argument("search").and_then(|search| search.get("parentId").text());
                    self.asked.lists |= parent.unwrap_or_default().is_empty();
                }
                "createDocument" | "createEmptyDocument" => self.creation(argument, parent),
                "executeBatch" => self.batch(argument("jobs")),
                "reactorDrive" => {
                    names.add(Kind::Document, argument("id").and_then(Argument::text))
                }
                _ => {}
            }
        }
        for (name, value) in &field.arguments {
            let name = name.node.as_str();
            let new = match &value.node {
                Input::Variable(variable) => self.seen.insert((name, variable.as_str())),
                _ => true,
            };
            if new {
                let value = Argument::new(&value.node, known);
                self.asked.names.read(name, value);
            }
        }
    }
    fn creation(&mut self, argument: impl Fn(&str) -> Option<Argument<'a>>, graph: &str) {
        let absent = |name: &&str| argument(name).is_none_or(Argument::is_null);
        let header = argument("document").map(|draft| draft.get("header"));
        let id = header.and_then(|header| header.get("id").text());
        let kind = header.map(|header| header.get("documentType"));
        let kind = kind
            .or_else(|| argument("documentType"))
            .and_then(Argument::text);
        // Nothing may be there twice.
        self.asked.names.add(Kind::Document, id);
        self.asked.of_home |= graph == GROUPS || kind == Some(ph_policy::GROUP_DOCUMENT_TYPE);
        let alone = ["parentIdOrSlug", "parentIdentifier"].iter().all(absent);
        if alone && (DRIVES.contains(&graph) || kind.is_some_and(crate::drives::is_drive)) {
            self.asked.new_drive = Some(id.map(str::to_owned));
        }
    }
    /// A batch can create one document, which is the only job in it.
    fn batch(&mut self, jobs: Option<Argument>) {
        let jobs = jobs.into_iter().flat_map(Argument::items);
        let (mut drive, mut linked) = (None, false);
        for action in jobs.flat_map(|job| job.get("actions").items()) {
            let input = action.get("input");
            match action.get("type").text() {
                Some("CREATE_DOCUMENT") => {
                    let model = input.get("model").text().unwrap_or_default();
                    self.asked.of_home |= model == ph_policy::GROUP_DOCUMENT_TYPE;
                    if crate::drives::is_drive(model) {
                        drive = input.get("documentId").text().map(str::to_owned);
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
#[derive(Clone, Copy)]
enum Kind {
    Document,
    Job,
    Channel,
}
impl Names {
    fn count(&self) -> usize {
        self.sets().iter().map(|names| names.len()).sum()
    }
    /// Add these. A request with too many is refused, so the rest does not
    /// matter.
    fn add<'a>(&mut self, kind: Kind, names: impl IntoIterator<Item = &'a str>) {
        for name in names {
            if self.count() > MOST_NAMES {
                return;
            }
            let set = match kind {
                Kind::Document => &mut self.documents,
                Kind::Job => &mut self.jobs,
                Kind::Channel => &mut self.channels,
            };
            if !set.contains(name) {
                set.insert(name.to_owned());
            }
        }
    }
    fn read(&mut self, name: &str, value: Argument) {
        fn texts(value: Argument<'_>) -> impl Iterator<Item = &str> {
            let many = value.items().filter_map(Argument::text);
            let texts = value.text().into_iter().chain(many);
            texts.filter(|text| !text.is_empty())
        }
        match name {
            "jobId" => self.add(Kind::Job, texts(value)),
            "channelId" => self.add(Kind::Channel, texts(value)),
            // `drive.<branch>.<id>`
            "collectionId" => {
                let ids = texts(value).filter_map(|id| id.splitn(3, '.').nth(2));
                self.add(Kind::Document, ids);
            }
            _ if DOCUMENTS.contains(&name) => self.add(Kind::Document, texts(value)),
            // The document of an action, and those that it links.
            "actions" => {
                for action in value.items() {
                    if action.get("scope").text() == Some(ph_wire::DOCUMENT) {
                        let input = action.get("input");
                        let links = LINKS.iter().flat_map(|link| texts(input.get(link)));
                        self.add(Kind::Document, links);
                    }
                }
            }
            _ if CONTENT.contains(&name) => {}
            _ => self.inside(value),
        }
    }
    fn inside(&mut self, value: Argument) {
        for (name, value) in value.fields() {
            self.read(name, value);
        }
        for item in value.items() {
            self.inside(item);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn read(query: &str, variables: Value) -> Asked {
        let variables = async_graphql::Variables::from_json(variables);
        asked(&mut Request::new(query).variables(variables)).unwrap()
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
