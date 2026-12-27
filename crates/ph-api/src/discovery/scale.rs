//! What the answer of an introspection weighs, before it is made. The executor
//! makes all of it at once, and a query can ask for each name many times.
use super::Index;
use crate::http::room::{Answer, NoAnswer};
use apollo_compiler::{
    ExecutableDocument, Name,
    ast::{self, DirectiveList, InputValueDefinition, Value},
    executable::{Operation, Selection, SelectionSet},
    response::JsonMap,
    schema::{DirectiveDefinition, EnumValueDefinition, ExtendedType, FieldDefinition},
};
use ph_wire::Weight;

/// So much is counted together. The walk ends soon if the answer is too large.
const STEP: usize = 64 * 1024;
/// The text of a value that is always short, such as a kind.
const SHORT: usize = 24;

/// An object of the answer.
#[derive(Clone, Copy)]
enum Node<'a> {
    Schema,
    Type(&'a ExtendedType),
    /// So many lists and types that cannot be null, around the type of this name.
    Around(&'a Name, usize),
    Field(&'a FieldDefinition),
    Input(&'a InputValueDefinition),
    Enum(&'a EnumValueDefinition),
    Directive(&'a DirectiveDefinition),
}

pub(super) struct Scale<'a> {
    pub index: &'a Index,
    pub doc: &'a ExecutableDocument,
    pub answer: &'a Answer,
    /// What the answer does not count yet.
    pub weight: usize,
}
impl<'a> Scale<'a> {
    pub fn count(mut self, op: &'a Operation, vars: &JsonMap) -> Result<(), NoAnswer> {
        for field in op.root_fields(self.doc) {
            let name = field.specified_argument_by_name("name");
            let name = name.and_then(|name| match &**name {
                Value::Variable(name) => vars.get(name.as_str())?.as_str(),
                name => name.as_str(),
            });
            let node = match field.name.as_str() {
                "__schema" => Some(Node::Schema),
                "__type" => name.and_then(|name| self.named(name)),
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
        match self.weight < STEP {
            true => Ok(()),
            false => self.answer.add(std::mem::take(&mut self.weight)),
        }
    }
    fn object(&mut self, node: Node<'a>, selected: &'a SelectionSet) -> Result<(), NoAnswer> {
        self.add(Weight::OBJECT)?;
        self.fields(node, selected)
    }
    fn fields(&mut self, node: Node<'a>, selected: &'a SelectionSet) -> Result<(), NoAnswer> {
        for selection in &selected.selections {
            // Also a fragment, so that a long walk always weighs something.
            self.add(Weight::VALUE)?;
            match selection {
                Selection::InlineFragment(part) => self.fields(node, &part.selection_set)?,
                Selection::FragmentSpread(part) => {
                    if let Some(part) = part.fragment_def(self.doc) {
                        self.fields(node, &part.selection_set)?;
                    }
                }
                Selection::Field(field) if field.selection_set.is_empty() => {
                    self.add(field.response_key().len() + text(node, &field.name))?;
                }
                Selection::Field(field) => {
                    self.add(field.response_key().len())?;
                    for node in self.below(node, &field.name) {
                        self.object(node, &field.selection_set)?;
                    }
                }
            }
        }
        Ok(())
    }
    fn named(&self, name: &str) -> Option<Node<'a>> {
        self.index.schema.types.get(name).map(Node::Type)
    }
    /// Deprecated ones too, which is more than some answers have.
    fn below(&self, node: Node<'a>, field: &str) -> Vec<Node<'a>> {
        let schema = &self.index.schema;
        let root = &schema.schema_definition;
        let around = |name: &'a Name, left| match left {
            0 => self.named(name),
            left => Some(Node::Around(name, left)),
        };
        let of = |ty: &'a ast::Type| around(ty.inner_named_type(), depth(ty));
        let one = match (node, field) {
            (Node::Schema, "types") => return schema.types.values().map(Node::Type).collect(),
            (Node::Schema, "directives") => {
                let all = schema.directive_definitions.values();
                return all.map(|def| Node::Directive(def)).collect();
            }
            (Node::Schema, "queryType") => root.query.as_ref().and_then(|n| self.named(n)),
            (Node::Schema, "mutationType") => root.mutation.as_ref().and_then(|n| self.named(n)),
            (Node::Schema, _) => root.subscription.as_ref().and_then(|n| self.named(n)),
            (Node::Around(name, left), "ofType") => around(name, left - 1),
            (Node::Field(def), "type") => of(&def.ty),
            (Node::Input(def), "type") => of(&def.ty),
            (Node::Field(FieldDefinition { arguments, .. }), "args")
            | (Node::Directive(DirectiveDefinition { arguments, .. }), "args") => {
                return arguments.iter().map(|def| Node::Input(def)).collect();
            }
            (Node::Type(def), field) => return self.members(def, field),
            _ => None,
        };
        one.into_iter().collect()
    }
    fn members(&self, def: &'a ExtendedType, field: &str) -> Vec<Node<'a>> {
        let fields = match def {
            ExtendedType::Object(def) => Some((&def.fields, &def.implements_interfaces)),
            ExtendedType::Interface(def) => Some((&def.fields, &def.implements_interfaces)),
            _ => None,
        };
        match (field, def, fields) {
            ("fields", _, Some((fields, _))) => {
                fields.values().map(|def| Node::Field(def)).collect()
            }
            ("interfaces", _, Some((_, names))) => {
                names.iter().filter_map(|n| self.named(n)).collect()
            }
            ("possibleTypes", ExtendedType::Interface(def), _) => {
                let all = self.index.implementers.get(&def.name).into_iter();
                let all = all.flat_map(|all| &all.objects);
                all.filter_map(|n| self.named(n)).collect()
            }
            ("possibleTypes", ExtendedType::Union(def), _) => {
                def.members.iter().filter_map(|n| self.named(n)).collect()
            }
            ("enumValues", ExtendedType::Enum(def), _) => {
                def.values.values().map(|def| Node::Enum(def)).collect()
            }
            ("inputFields", ExtendedType::InputObject(def), _) => {
                def.fields.values().map(|def| Node::Input(def)).collect()
            }
            _ => Vec::new(),
        }
    }
}
fn depth(ty: &ast::Type) -> usize {
    match ty {
        ast::Type::Named(_) => 0,
        ast::Type::NonNullNamed(_) => 1,
        ast::Type::List(inner) => 1 + depth(inner),
        ast::Type::NonNullList(inner) => 2 + depth(inner),
    }
}
/// The length of a value without fields.
fn text(node: Node<'_>, field: &str) -> usize {
    let (name, description, directives) = match node {
        Node::Schema | Node::Around(..) => return SHORT,
        Node::Type(def) => (def.name(), def.description(), None),
        Node::Field(def) => (&def.name, def.description.as_ref(), Some(&def.directives)),
        Node::Input(def) => (&def.name, def.description.as_ref(), Some(&def.directives)),
        Node::Enum(def) => (&def.value, def.description.as_ref(), Some(&def.directives)),
        Node::Directive(def) => (&def.name, def.description.as_ref(), None),
    };
    match (field, node) {
        ("name", _) => name.len(),
        ("description", _) => description.map_or(0, |text| text.len()),
        ("deprecationReason", _) => directives.map_or(0, reasons),
        ("defaultValue", Node::Input(def)) => {
            let value = def.default_value.as_ref();
            value.map_or(0, |value| value.serialize().no_indent().to_string().len())
        }
        ("locations", Node::Directive(def)) => def.locations.len() * (Weight::VALUE + SHORT),
        _ => SHORT,
    }
}
fn reasons(all: &DirectiveList) -> usize {
    let texts = all.iter().flat_map(|directive| &directive.arguments);
    texts
        .map(|arg| arg.value.as_str().map_or(0, str::len))
        .sum()
}
