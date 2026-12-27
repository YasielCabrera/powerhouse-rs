//! What the answer of an introspection will weigh, before it is made. The
//! executor builds the whole answer at once, and a query can ask for each name
//! many times.
use super::Index;
use crate::http::{Answer, NoAnswer};
use apollo_compiler::{
    ExecutableDocument, Name,
    ast::{DirectiveDefinition, FieldDefinition, InputValueDefinition, Type},
    executable::{Operation, Selection, SelectionSet},
    schema::ExtendedType,
};
use ph_wire::Weight;

/// So much is counted before the answer grows, so that the walk ends soon if it
/// is too large.
const STEP: usize = 64 * 1024;

/// An object of the answer.
#[derive(Clone, Copy)]
enum Node<'a> {
    Schema,
    Type(&'a ExtendedType),
    /// A list, or a type that cannot be null.
    Wrapped(&'a Type),
    Field(&'a FieldDefinition),
    Input(&'a InputValueDefinition),
    Directive(&'a DirectiveDefinition),
    /// One that has no other objects below.
    Value(usize),
}

pub(super) struct Scale<'a> {
    pub index: &'a Index,
    pub doc: &'a ExecutableDocument,
    pub answer: &'a Answer,
    /// What the answer does not count yet.
    pub weight: usize,
}
impl<'a> Scale<'a> {
    pub fn operation(mut self, op: &'a Operation) -> Result<(), NoAnswer> {
        for field in op.root_fields(self.doc) {
            let node = match field.name.as_str() {
                "__schema" => Some(Node::Schema),
                "__type" => {
                    let name = field.specified_argument_by_name("name");
                    // A variable can name each type.
                    let largest = || {
                        let types = self.index.schema.types.values();
                        types.max_by_key(|def| children(def))
                    };
                    match name.and_then(|name| name.as_str()) {
                        Some(name) => self.index.schema.types.get(name),
                        None => largest(),
                    }
                    .map(Node::Type)
                }
                _ => None,
            };
            if let Some(node) = node {
                self.object(node, &field.selection_set)?;
            }
        }
        self.answer.add(self.weight)
    }
    fn add(&mut self, weight: usize) -> Result<(), NoAnswer> {
        self.weight += weight;
        match self.weight > STEP {
            true => self.answer.add(std::mem::take(&mut self.weight)),
            false => Ok(()),
        }
    }
    fn object(&mut self, node: Node<'a>, selected: &'a SelectionSet) -> Result<(), NoAnswer> {
        self.add(Weight::OBJECT)?;
        self.fields(node, selected)
    }
    fn fields(&mut self, node: Node<'a>, selected: &'a SelectionSet) -> Result<(), NoAnswer> {
        for selection in &selected.selections {
            // A spread counts too, so that no walk is long and weighs nothing.
            self.add(Weight::VALUE)?;
            match selection {
                Selection::InlineFragment(part) => self.fields(node, &part.selection_set)?,
                Selection::FragmentSpread(part) => {
                    if let Some(part) = part.fragment_def(self.doc) {
                        self.fields(node, &part.selection_set)?;
                    }
                }
                Selection::Field(field) => {
                    self.add(field.response_key().len())?;
                    match field.selection_set.is_empty() {
                        true => self.add(text(node, &field.name))?,
                        false => self.below(node, &field.name, &field.selection_set)?,
                    }
                }
            }
        }
        Ok(())
    }
    fn below(
        &mut self,
        node: Node<'a>,
        field: &str,
        selected: &'a SelectionSet,
    ) -> Result<(), NoAnswer> {
        let schema = &self.index.schema;
        let named = |name: &Name| schema.types.get(name).map(Node::Type);
        let wrapped = |ty: &'a Type| match ty {
            Type::Named(name) => named(name),
            _ => Some(Node::Wrapped(ty)),
        };
        let root = &schema.schema_definition;
        let mut nodes: Box<dyn Iterator<Item = Node<'a>> + 'a> = match (node, field) {
            (Node::Schema, "types") => Box::new(schema.types.values().map(Node::Type)),
            (Node::Schema, "directives") => {
                let all = schema.directive_definitions.values();
                Box::new(all.map(|def| Node::Directive(def)))
            }
            (Node::Schema, name) => {
                let of = match name {
                    "queryType" => &root.query,
                    "mutationType" => &root.mutation,
                    _ => &root.subscription,
                };
                Box::new(of.as_ref().and_then(|name| named(name)).into_iter())
            }
            (Node::Type(ExtendedType::Object(def)), "fields") => {
                Box::new(def.fields.values().map(|def| Node::Field(def)))
            }
            (Node::Type(ExtendedType::Interface(def)), "fields") => {
                Box::new(def.fields.values().map(|def| Node::Field(def)))
            }
            (Node::Type(ExtendedType::InputObject(def)), "inputFields") => {
                Box::new(def.fields.values().map(|def| Node::Input(def)))
            }
            (Node::Type(ExtendedType::Enum(def)), "enumValues") => {
                let text = |text: &Option<_>| text.as_ref().map_or(0, |t: &apollo_compiler::Node<str>| t.len());
                Box::new(def.values.values().map(move |def| {
                    Node::Value(def.value.len() + text(&def.description))
                }))
            }
            (Node::Type(ExtendedType::Union(def)), "possibleTypes") => {
                Box::new(def.members.iter().filter_map(move |name| schema.types.get(&name.name)).map(Node::Type))
            }
            _ => todo!(),
        };
        nodes.try_for_each(|node| self.object(node, selected))
    }
}
