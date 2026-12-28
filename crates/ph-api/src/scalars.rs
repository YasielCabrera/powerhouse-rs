//! The scalars that packages export. graphql-js checks their values before a
//! resolver runs, and gives the resolvers the value that the scalar returned.
//! Their code runs outside of this program, so a request asks for all of its
//! values at once.
use crate::{Subgraph, variables::shorten, weight};
use anyhow::{Result, ensure};
use async_graphql::{
    Name, Pos, ServerError, Variables,
    registry::{MetaType, MetaTypeName, Registry},
};
use async_graphql_parser::types::{
    ExecutableDocument, OperationDefinition, OperationType, Selection, SelectionSet,
    TypeDefinition, TypeKind,
};
use async_graphql_value::{ConstValue, Value as Literal};
use async_trait::async_trait;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, OnceLock},
};

/// The code behind the scalars in the schema of a [`Subgraph`].
#[async_trait]
pub trait Scalars: Send + Sync {
    /// For each scalar and value, the value for the resolvers, or why it is
    /// refused.
    async fn parse(
        &self,
        values: Vec<(String, Value)>,
    ) -> Result<Vec<std::result::Result<Value, String>>>;
}

/// The subgraph behind each scalar of a schema.
pub(crate) type Owners = BTreeMap<String, Arc<dyn Subgraph>>;

/// The resolver of a scalar whose own code reads its values.
const PARSE: &str = "parseValue";

/// Who checks the scalars of a schema.
#[derive(Default)]
pub(crate) struct Checks {
    pub owners: Owners,
    /// The scalars that a field leaves to the code of its own subgraph, by
    /// `Type.field`.
    own: BTreeMap<String, Arc<BTreeSet<String>>>,
}
impl Checks {
    pub fn new(owners: Owners) -> Self {
        Self {
            owners,
            own: BTreeMap::new(),
        }
    }
    /// The scalars that this subgraph reads itself.
    pub fn own(&self, graph: &dyn Subgraph) -> Arc<BTreeSet<String>> {
        let names = self.owners.keys().map(String::as_str);
        let names = names.chain(["JSONObject"]);
        let own = names.filter(|name| graph.custom_field(name, PARSE));
        Arc::new(own.map(str::to_owned).collect())
    }
    pub fn insert(&mut self, ty: &TypeDefinition, own: &Arc<BTreeSet<String>>) {
        let TypeKind::Object(object) = &ty.kind else {
            return;
        };
        if !own.is_empty() {
            let name = |field: &str| format!("{}.{field}", ty.name.node);
            let fields = object.fields.iter().map(|field| &field.node.name.node);
            self.own
                .extend(fields.map(|field| (name(field), own.clone())));
        }
    }
}

/// A value of a scalar in a request.
pub(crate) struct Found {
    pub scalar: String,
    pub value: Value,
    /// The text before the reason why it is refused.
    pub before: String,
    pub code: &'static str,
    pub at: Pos,
}

/// The values that the resolvers of a request receive instead of the given ones.
#[derive(Clone, Default)]
pub(crate) struct Parsed(Arc<OnceLock<HashMap<(String, String), Value>>>);

impl Parsed {
    fn get(&self, scalar: &str, value: &ConstValue) -> Option<ConstValue> {
        // As in `fill`: the order of the fields of an object has no meaning.
        let text = value.clone().into_json().ok()?.to_string();
        let parsed = self.0.get()?.get(&(scalar.to_owned(), text))?;
        ConstValue::from_json(parsed.clone()).ok()
    }

    /// Ask the packages about these values. The answer has the refused ones.
    pub async fn fill(&self, found: &[Found], owners: &Owners) -> Vec<ServerError> {
        let mut values: BTreeMap<&str, BTreeMap<(&str, String), &Value>> = BTreeMap::new();
        let key = |item: &Found| item.value.to_string();
        for item in found {
            if let Some(owner) = owners.get(&item.scalar) {
                let values = values.entry(owner.name()).or_default();
                values.insert((&item.scalar, key(item)), &item.value);
            }
        }
        let asked = values.into_values().map(|values| async move {
            let owner = values.keys().next().and_then(|(name, _)| owners.get(*name));
            let scalars = owner.and_then(|owner| owner.scalars());
            let scalars = scalars.ok_or_else(|| anyhow::anyhow!("no code for a scalar"))?;
            let question = values
                .iter()
                .map(|((scalar, _), value)| ((*scalar).to_owned(), (*value).clone()));
            let answers = scalars.parse(question.collect()).await?;
            ensure!(answers.len() == values.len(), "a scalar has no answer");
            let keys = values.into_keys();
            Ok::<_, anyhow::Error>(keys.map(|(s, text)| (s.to_owned(), text)).zip(answers))
        });
        let mut parsed = HashMap::new();
        let mut refused = HashMap::new();
        for answer in futures::future::join_all(asked).await {
            match answer {
                Ok(answers) => {
                    for (key, answer) in answers {
                        match answer {
                            Ok(value) => drop(parsed.insert(key, value)),
                            Err(reason) => drop(refused.insert(key, reason)),
                        }
                    }
                }
                Err(error) => {
                    let error = crate::engine::graphql_error(error);
                    return vec![error.into_server_error(Pos::default())];
                }
            }
        }
        let _ = self.0.set(parsed);
        let errors = found.iter().filter_map(|item| {
            let reason = refused.get(&(item.scalar.clone(), key(item)))?;
            let text = shorten(format!("{}{reason}", item.before));
            Some(weight::refusal(text, item.code, Some(item.at)))
        });
        errors.take(crate::variables::MAX_ERRORS).collect()
    }
}

/// What the resolvers of one subgraph receive.
pub(crate) struct Given<'a> {
    pub parsed: &'a Parsed,
    pub graph: &'a dyn Subgraph,
}
impl Given<'_> {
    pub fn get(&self, scalar: &str, value: &ConstValue) -> Option<ConstValue> {
        match self.graph.custom_field(scalar, PARSE) {
            true => None,
            false => self.parsed.get(scalar, value),
        }
    }
}

/// The scalars that nobody checks for the uses of each variable.
pub(crate) type Uses = HashMap<Name, BTreeSet<String>>;

/// The values in the text of a request.
pub(crate) struct Literals<'a> {
    pub registry: &'a Registry,
    pub operation: &'a OperationDefinition,
    pub variables: &'a Variables,
    pub checks: &'a Checks,
    pub uses: Uses,
    /// Whether the operation is the one that runs.
    pub runs: bool,
    pub found: Vec<Found>,
    pub errors: Vec<ServerError>,
}
/// Where a value is.
#[derive(Clone, Copy)]
struct Place<'a> {
    at: Pos,
    /// The scalars that the code of the subgraph reads itself.
    own: Option<&'a BTreeSet<String>>,
    /// Below one object that stands for a list. The library does not look at
    /// the types of variables there.
    unseen: bool,
}
impl<'a> Literals<'a> {
    /// Read each fragment once, however often the operation uses it. The text
    /// of the other operations has to be valid too.
    pub fn read(&mut self, document: &'a ExecutableDocument) {
        let operation = self.operation;
        let others = document.operations.iter().map(|(_, other)| &other.node);
        for other in others.filter(|other| !std::ptr::eq(*other, operation)) {
            (self.operation, self.runs) = (other, false);
            self.operation();
            self.defaults();
        }
        (self.operation, self.runs) = (operation, true);
        self.operation();
        for fragment in document.fragments.values() {
            let on = &fragment.node.type_condition.node.on.node;
            self.selections(on, &fragment.node.selection_set.node);
        }
        self.defaults();
        self.found.sort_by_key(|found| found.at);
    }
    fn defaults(&mut self) {
        for definition in &self.operation.variable_definitions {
            if let Some(default) = &definition.node.default_value {
                let ty = definition.node.var_type.node.to_string();
                let own = self.uses.get(&definition.node.name.node).cloned();
                let place = Place {
                    at: default.pos,
                    own: own.as_ref(),
                    unseen: false,
                };
                self.value(&ty, &default.node.clone().into_value(), place);
            }
        }
    }
    fn operation(&mut self) {
        self.uses.clear();
        let root = match self.operation.ty {
            OperationType::Query => Some(&self.registry.query_type),
            OperationType::Mutation => self.registry.mutation_type.as_ref(),
            OperationType::Subscription => self.registry.subscription_type.as_ref(),
        };
        if let Some(root) = root {
            self.selections(root, &self.operation.selection_set.node);
        }
    }

    fn selections(&mut self, parent: &str, set: &SelectionSet) {
        // The library reports an unknown type or field.
        let Some(ty) = self.registry.types.get(parent) else {
            return;
        };
        for selection in &set.items {
            match &selection.node {
                Selection::Field(field) => {
                    let field = &field.node;
                    let Some(declared) = ty.field_by_name(&field.name.node) else {
                        continue;
                    };
                    let own = &self.checks.own;
                    let own = match own.is_empty() {
                        true => None,
                        false => own.get(&format!("{}.{}", ty.name(), field.name.node)),
                    };
                    for (name, value) in &field.arguments {
                        if let Some(argument) = declared.args.get(name.node.as_str()) {
                            let place = Place {
                                at: value.pos,
                                own: own.map(|own| &**own),
                                unseen: false,
                            };
                            self.value(&argument.ty, &value.node, place);
                        }
                    }
                    let below = MetaTypeName::concrete_typename(&declared.ty);
                    self.selections(below, &field.selection_set.node);
                }
                Selection::InlineFragment(inline) => {
                    let on = inline.node.type_condition.as_ref();
                    let on = on.map_or(parent, |on| on.node.on.node.as_str());
                    self.selections(on, &inline.node.selection_set.node);
                }
                Selection::FragmentSpread(_) => {}
            }
        }
    }

    /// The type of a variable has to fit to its place.
    fn position(&mut self, name: &Name, ty: &str, at: Pos) {
        let definitions = &self.operation.variable_definitions;
        let Some(definition) = definitions.iter().find(|v| v.node.name.node == *name) else {
            return;
        };
        let given = definition.node.var_type.node.to_string();
        let filled = match definition.node.default_value {
            Some(_) => format!("{}!", given.trim_end_matches('!')),
            None => given.clone(),
        };
        if !MetaTypeName::create(ty).is_subtype(&MetaTypeName::create(&filled)) {
            let text = format!(
                "Variable \"${name}\" of type \"{given}\" used in position expecting type \"{ty}\"."
            );
            let error = weight::refusal(shorten(text), weight::VALIDATION_FAILED, Some(at));
            self.errors.push(error);
        }
    }

    fn value(&mut self, ty: &str, value: &Literal, place: Place<'_>) {
        let Place { at, own, unseen } = place;
        match value {
            Literal::Null => return,
            Literal::Variable(name) => {
                let known = self.uses.entry(name.clone());
                let known = known.or_insert_with(|| own.cloned().unwrap_or_default());
                known.retain(|scalar| own.is_some_and(|own| own.contains(scalar)));
                if unseen {
                    self.position(name, ty, at);
                }
                return;
            }
            _ => {}
        }
        let name = match MetaTypeName::create(ty.trim_end_matches('!')) {
            MetaTypeName::List(item) => {
                return match value {
                    Literal::List(items) => {
                        items
                            .iter()
                            .for_each(|value| self.value(item, value, place));
                    }
                    // One value stands for a list of one.
                    value => self.value(
                        item,
                        value,
                        Place {
                            unseen: true,
                            ..place
                        },
                    ),
                };
            }
            MetaTypeName::NonNull(name) | MetaTypeName::Named(name) => name,
        };
        if let Some(MetaType::InputObject { input_fields, .. }) = self.registry.types.get(name) {
            let Literal::Object(given) = value else {
                return;
            };
            for (field, value) in given {
                if let Some(declared) = input_fields.get(field.as_str()) {
                    self.value(&declared.ty, value, place);
                }
            }
            return;
        }
        if own.is_some_and(|own| own.contains(name)) {
            return;
        }
        let before = || shorten(format!("Expected value of type \"{ty}\", found {value}; "));
        if name == "JSONObject" {
            let reason = match value {
                Literal::Object(_) => {
                    enum_in(value).map(|name| format!("JSONObject cannot represent value: {name}"))
                }
                _ => Some(format!(
                    "JSONObject cannot represent non-object value: {value}"
                )),
            };
            self.errors.extend(reason.map(|reason| {
                let text = shorten(before() + &reason);
                weight::refusal(text, weight::VALIDATION_FAILED, Some(at))
            }));
        } else if self.checks.owners.contains_key(name)
            && let Some(given) = self.given(value)
            && let Ok(given) = given.into_json()
        {
            self.found.push(Found {
                scalar: name.into(),
                value: given,
                before: before(),
                code: weight::VALIDATION_FAILED,
                at,
            });
        }
    }
}

impl Literals<'_> {
    /// The value of a scalar. Nobody gave the variables of another operation.
    fn given(&self, value: &Literal) -> Option<ConstValue> {
        match self.runs {
            true => substitute(self.operation, self.variables, value),
            false => value.clone().into_const(),
        }
    }
}

/// JSON has no enums.
fn enum_in(value: &Literal) -> Option<&Name> {
    match value {
        Literal::Enum(name) => Some(name),
        Literal::List(items) => items.iter().find_map(enum_in),
        Literal::Object(fields) => fields.values().find_map(enum_in),
        _ => None,
    }
}

/// The value of an argument, or `None` if it is a variable without a value.
pub(crate) fn substitute(
    operation: &OperationDefinition,
    variables: &Variables,
    value: &Literal,
) -> Option<ConstValue> {
    let below = |value| substitute(operation, variables, value);
    Some(match value {
        Literal::Variable(name) => {
            let definitions = &operation.variable_definitions;
            let default = || {
                let definition = definitions.iter().find(|v| v.node.name.node == *name)?;
                Some(&definition.node.default_value.as_ref()?.node)
            };
            variables.get(name).or_else(default)?.clone()
        }
        Literal::List(values) => ConstValue::List(
            values
                .iter()
                .map(|value| below(value).unwrap_or_default())
                .collect(),
        ),
        Literal::Object(fields) => ConstValue::Object(
            fields
                .iter()
                .filter_map(|(name, value)| Some((name.clone(), below(value)?)))
                .collect(),
        ),
        value => value.clone().into_const()?,
    })
}
