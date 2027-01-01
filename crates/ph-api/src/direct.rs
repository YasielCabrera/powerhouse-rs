//! Write the fields of a value without a resolver for each of them.
//!
//! The library runs each field of an object and each item of a list as a future
//! of its own, through all extensions. Most fields only read a part of the value
//! that a resolver returned. Their answer is made here in one walk, and it counts
//! what the extensions and [`super::engine`] count for the same fields: the place
//! of the answer and the turns of other requests.
//!
//! Only the usual case is here. A field with a resolver of its own or with
//! arguments, a value that does not fit its type and an answer that finds no
//! place give everything back, and the library runs the fields. So each error
//! comes from one place.
use crate::{
    engine::{Catalog, Item, Source, same},
    http::room::{Answer, Held, weigh},
    pace::{self, Turn},
    paths::Copies,
};
use async_graphql::{Context, dynamic::TypeRef, indexmap::IndexMap, registry::MetaType};
use async_graphql_parser::{
    Positioned,
    types::{Field, FragmentDefinition, Selection, SelectionSet},
};
use async_graphql_value::{ConstValue, Name};
use futures::future::BoxFuture;
use ph_wire::Weight;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

/// Where the library waits for an answer.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Spot {
    /// The address of the path of a field, as long as the field runs.
    Field(usize),
    /// The address of the field of a subscription in the query. Its event has
    /// another path each time.
    Event(usize),
}
/// What the fields of one operation share.
#[derive(Clone, Default)]
pub(crate) struct Finished(Arc<Mutex<State>>);
#[derive(Default)]
struct State {
    /// The answers that are complete. The library has no way for an object that is
    /// done, so its extension in [`crate::paths`] takes the answer from here.
    answers: Vec<(Spot, ConstValue)>,
    /// The fields of the query, by their address, with a resolver somewhere below.
    /// Nobody tries the next row again.
    library: HashSet<usize>,
}
impl Finished {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn put(&self, spot: Spot, value: ConstValue) {
        #[cfg(test)]
        MADE.set(MADE.get() + 1);
        self.state().answers.push((spot, value));
    }
    pub fn take(&self, spot: Spot) -> Option<ConstValue> {
        let all = &mut self.state().answers;
        let at = all.iter().position(|(other, _)| *other == spot)?;
        Some(all.remove(at).1)
    }
    fn runs(&self, field: &Field) -> bool {
        let at = std::ptr::from_ref(field).addr();
        self.state().library.contains(&at)
    }
    fn set_runs(&self, field: &Field) {
        let at = std::ptr::from_ref(field).addr();
        self.state().library.insert(at);
    }
}

/// Why the library has to run the fields.
enum Ordinary {
    /// One of them has a resolver or arguments, or is a part of the schema.
    Runs,
    /// Something is wrong with the value, or it has no place.
    Value,
}
type Direct<T> = Result<T, Ordinary>;

type Fragments = HashMap<Name, Positioned<FragmentDefinition>>;
/// What the names of all fields in a selection weigh in each object.
pub(crate) fn names(fragments: &Fragments, set: &SelectionSet) -> usize {
    let parts = set.items.iter().map(|item| match &item.node {
        Selection::Field(field) => Weight::VALUE + field.node.response_key().node.len(),
        Selection::InlineFragment(part) => names(fragments, &part.node.selection_set.node),
        Selection::FragmentSpread(part) => fragments
            .get(&part.node.fragment_name.node)
            .map_or(0, |part| names(fragments, &part.node.selection_set.node)),
    });
    parts.sum()
}

enum Shape<'a> {
    Scalar,
    Enum(&'a MetaType),
    Object(&'a str),
    /// An interface or union.
    Abstract(&'a str, &'a MetaType),
}
/// How to write one field. It is the same for each row of a list and for each
/// event of a subscription.
pub(crate) struct Plan<'a> {
    ty: &'a TypeRef,
    shape: Shape<'a>,
    field: &'a Field,
    /// What each object weighs without its values, after the first one.
    below: Option<usize>,
    /// How many fields run in each object.
    fields: Option<usize>,
    /// The types of the objects that were here.
    objects: Vec<(&'a str, Parts<'a>)>,
}
struct Parts<'a> {
    parts: Vec<Part<'a>>,
    /// The object with all names and without the values.
    empty: IndexMap<Name, ConstValue>,
}
struct Part<'a> {
    at: usize,
    /// An earlier part has the same name.
    again: bool,
    kind: Kind<'a>,
}
enum Kind<'a> {
    Typename,
    Value {
        name: &'a str,
        /// The value of this alias, from code outside of this program.
        own: Option<String>,
        plan: Plan<'a>,
    },
}

fn is_leaf(catalog: &Catalog, mut ty: &TypeRef) -> bool {
    loop {
        ty = match ty {
            TypeRef::NonNull(inner) | TypeRef::List(inner) => inner,
            TypeRef::Named(name) => return !catalog.has_fields(name),
        };
    }
}
fn required(mut ty: &TypeRef) -> &TypeRef {
    while let TypeRef::NonNull(inner) = ty {
        ty = inner;
    }
    ty
}

/// What the answer holds for a value that is not complete. Dropping it gives it
/// back.
struct Taken<'a> {
    answer: Option<&'a Answer>,
    weight: usize,
    /// Small values are counted together.
    next: usize,
}
impl Taken<'_> {
    const STEP: usize = 4 * 1024;
    fn add(&mut self, weight: usize) -> Direct<()> {
        self.next = self.next.saturating_add(weight);
        match self.next < Self::STEP {
            true => Ok(()),
            false => self.count(),
        }
    }
    fn count(&mut self) -> Direct<()> {
        let weight = std::mem::take(&mut self.next);
        if let Some(answer) = self.answer.filter(|_| weight > 0) {
            answer.take(weight).ok_or(Ordinary::Value)?;
            self.weight += weight;
        }
        Ok(())
    }
}
impl Drop for Taken<'_> {
    fn drop(&mut self) {
        if let Some(answer) = self.answer.filter(|_| self.weight > 0) {
            answer.give(self.weight);
        }
    }
}

struct Writer<'a, 'v> {
    ctx: &'a Context<'a>,
    catalog: &'a Catalog,
    finished: &'a Finished,
    source: &'v Source,
    turn: Option<&'a Turn>,
    taken: Taken<'a>,
    /// The work that the turn does not know yet.
    work: usize,
}
impl<'a> Writer<'a, '_> {
    /// The turn looks at the clock, so it does not get every field.
    const STEP: usize = 64 * pace::FIELD;

    fn plan(&self, ty: &'a TypeRef, field: &'a Field) -> Direct<Plan<'a>> {
        let types = &self.ctx.schema_env.registry.types;
        let mut name = ty;
        let name = loop {
            name = match name {
                TypeRef::NonNull(inner) | TypeRef::List(inner) => inner,
                TypeRef::Named(name) => break name.as_ref(),
            };
        };
        let shape = match (self.catalog.has_fields(name), types.get(name)) {
            (true, Some(MetaType::Object { .. })) => Shape::Object(name),
            (true, Some(ty)) => Shape::Abstract(name, ty),
            (true, None) => return Err(Ordinary::Value),
            (false, Some(ty @ MetaType::Enum { .. })) => Shape::Enum(ty),
            (false, _) => Shape::Scalar,
        };
        let leaf = matches!(shape, Shape::Scalar | Shape::Enum(_));
        let copies = || Copies::of(self.ctx.data_opt(), field);
        Ok(Plan {
            ty,
            shape,
            field,
            below: None,
            fields: (!leaf).then(copies).flatten(),
            objects: vec![],
        })
    }
    fn below(&self, plan: &mut Plan<'a>) -> usize {
        let set = &plan.field.selection_set.node;
        let names = || Weight::OBJECT + names(&self.ctx.query_env.fragments, set);
        *plan.below.get_or_insert_with(names)
    }
    fn parts(&self, object: &'a str, set: &'a SelectionSet) -> Direct<Parts<'a>> {
        let mut parts = Parts {
            parts: vec![],
            empty: IndexMap::new(),
        };
        self.collect(object, set, &mut parts)?;
        Ok(parts)
    }
    fn collect(&self, object: &str, set: &'a SelectionSet, all: &mut Parts<'a>) -> Direct<()> {
        let implements = || {
            let registry = &self.ctx.schema_env.registry;
            registry.implements.get(object)
        };
        for item in &set.items {
            let (on, set) = match &item.node {
                Selection::Field(field) => {
                    let field = &field.node;
                    let name = field.name.node.as_str();
                    let kind = match name {
                        "__typename" => Kind::Typename,
                        _ => {
                            let member = self.catalog.member(object, name);
                            let member = member.ok_or(Ordinary::Runs)?;
                            let owner = member.owner(Some(&self.source.graph));
                            if owner.custom || !field.arguments.is_empty() {
                                return Err(Ordinary::Runs);
                            }
                            let alias = field.alias.as_ref();
                            Kind::Value {
                                name: &member.name,
                                own: alias.map(|alias| format!("{}:{name}", alias.node)),
                                plan: self.plan(&member.ty, field)?,
                            }
                        }
                    };
                    let key = field.response_key().node.clone();
                    let (at, before) = all.empty.insert_full(key, ConstValue::Null);
                    #[cfg(test)]
                    PLANNED.set(PLANNED.get() + 1);
                    all.parts.push(Part {
                        at,
                        again: before.is_some(),
                        kind,
                    });
                    continue;
                }
                Selection::InlineFragment(part) => (
                    part.node.type_condition.as_ref(),
                    &part.node.selection_set.node,
                ),
                Selection::FragmentSpread(part) => {
                    let fragments = &self.ctx.query_env.fragments;
                    let part = fragments.get(&part.node.fragment_name.node);
                    let part = &part.ok_or(Ordinary::Value)?.node;
                    (Some(&part.type_condition), &part.selection_set.node)
                }
            };
            let on = on.map(|on| on.node.on.node.as_str());
            if on.is_none_or(|on| on == object || implements().is_some_and(|all| all.contains(on)))
            {
                self.collect(object, set, all)?;
            }
        }
        Ok(())
    }

    /// Let others work if it is their turn.
    async fn pause(&mut self) {
        if self.work >= Self::STEP
            && let Some(turn) = self.turn
        {
            turn.start(std::mem::take(&mut self.work)).await;
        }
    }
    /// Hold the place of the fields of an object while they run.
    fn run(&self, plan: &Plan<'_>) -> Direct<Option<Held>> {
        let run = self.taken.answer.zip(plan.fields);
        let held = run.map(|(answer, fields)| answer.try_runs(fields).ok_or(Ordinary::Value));
        held.transpose()
    }
    fn leaf(&mut self, shape: &Shape<'_>, value: &Value) -> Direct<ConstValue> {
        if self.taken.answer.is_some() {
            self.taken.add(match value {
                Value::Array(_) | Value::Object(_) => self.source.weigh(value),
                Value::String(text) if text.len() > Source::SMALL => self.source.weigh(value),
                value => weigh(value),
            })?;
        }
        let answer = match shape {
            Shape::Enum(MetaType::Enum { enum_values, .. }) => {
                let name = value.as_str();
                let name = name.filter(|name| enum_values.contains_key(*name));
                ConstValue::Enum(Name::new(name.ok_or(Ordinary::Value)?))
            }
            _ => constant(value),
        };
        self.work += pace::bytes(&answer);
        Ok(answer)
    }
    /// One field of an object.
    async fn field(&mut self, plan: &mut Plan<'a>, value: &Value) -> Direct<ConstValue> {
        self.work += pace::FIELD;
        match (value, plan.ty) {
            (Value::Null, TypeRef::NonNull(_)) => Err(Ordinary::Value),
            (Value::Null, ty) => {
                // The fields of an object need their place before its value is known.
                if let TypeRef::Named(_) = ty {
                    self.run(plan)?;
                }
                Ok(ConstValue::Null)
            }
            (value, ty) => match (required(ty), &plan.shape) {
                (TypeRef::Named(_), Shape::Scalar | Shape::Enum(_)) => {
                    self.leaf(&plan.shape, value)
                }
                _ => self.nested(ty, plan, value, true).await,
            },
        }
    }
    /// A list or an object. `runs` tells whether the place for its fields is still
    /// to be held.
    fn nested<'f>(
        &'f mut self,
        ty: &'f TypeRef,
        plan: &'f mut Plan<'a>,
        value: &'f Value,
        runs: bool,
    ) -> BoxFuture<'f, Direct<ConstValue>> {
        Box::pin(async move {
            let answer = self.whole(ty, plan, value, runs).await;
            if let Err(Ordinary::Runs) = answer {
                self.finished.set_runs(plan.field);
            }
            answer
        })
    }
    async fn whole(
        &mut self,
        ty: &TypeRef,
        plan: &mut Plan<'a>,
        value: &Value,
        runs: bool,
    ) -> Direct<ConstValue> {
        let TypeRef::List(inner) = required(ty) else {
            self.taken.add(self.below(plan))?;
            let running = runs.then(|| self.run(plan)).transpose()?;
            let object = self.object(plan, value).await?;
            // The place of the fields is a part of the sum.
            self.taken.count()?;
            drop(running);
            return Ok(object);
        };
        let rows = value.as_array().ok_or(Ordinary::Value)?;
        let mut list = Vec::with_capacity(rows.len());
        match (required(inner), &plan.shape) {
            (TypeRef::Named(_), Shape::Scalar | Shape::Enum(_)) => {
                self.work += rows.len();
                for row in rows {
                    if row.is_null() {
                        // An enum has no such value, also if it is not required.
                        let Shape::Scalar = plan.shape else {
                            return Err(Ordinary::Value);
                        };
                        list.push(ConstValue::Null);
                        continue;
                    }
                    self.taken.add(Weight::VALUE)?;
                    let before = self.work;
                    list.push(self.leaf(&plan.shape, row)?);
                    // The whole list is the value of a field too.
                    self.work += self.work - before + pace::FIELD;
                    self.pause().await;
                }
            }
            (TypeRef::Named(_), _) => {
                if rows.iter().any(Value::is_null) {
                    return Err(Ordinary::Value);
                }
                if !rows.is_empty() {
                    let below = self.below(plan);
                    self.taken.add(rows.len().saturating_mul(below))?;
                    let running = self.run(plan)?;
                    for row in rows {
                        self.work += pace::ROW + pace::FIELD;
                        list.push(self.object(plan, row).await?);
                        self.pause().await;
                    }
                    self.taken.count()?;
                    drop(running);
                }
            }
            _ => {
                for row in rows {
                    if row.is_null() {
                        return Err(Ordinary::Value);
                    }
                    self.work += pace::ROW + pace::FIELD;
                    list.push(self.nested(inner, plan, row, true).await?);
                    self.pause().await;
                }
            }
        }
        Ok(ConstValue::List(list))
    }
    async fn object(&mut self, plan: &mut Plan<'a>, value: &Value) -> Direct<ConstValue> {
        let object = match plan.shape {
            Shape::Object(name) => name,
            Shape::Abstract(name, ty) => {
                let graphs = self.catalog.owners_of(name).ok_or(Ordinary::Value)?;
                let graph = graphs.iter().find(|graph| same(graph, &self.source.graph));
                let concrete = graph.unwrap_or(&graphs[0]).concrete_type(name, value);
                let concrete = concrete.ok_or(Ordinary::Value)?;
                let possible = ty.possible_types().and_then(|all| all.get(&concrete));
                possible.ok_or(Ordinary::Value)?.as_str()
            }
            _ => return Err(Ordinary::Value),
        };
        let known = plan.objects.iter().position(|(name, _)| *name == object);
        let at = match known {
            Some(at) => at,
            None => {
                let parts = self.parts(object, &plan.field.selection_set.node)?;
                plan.objects.push((object, parts));
                plan.objects.len() - 1
            }
        };
        let (name, Parts { parts, empty }) = &mut plan.objects[at];
        let mut object = empty.clone();
        for Part { at, again, kind } in parts {
            let answer = match kind {
                Kind::Typename => ConstValue::String(name.to_string()),
                Kind::Value { name, own, plan } => {
                    let own = own.as_ref().and_then(|own| value.get(own));
                    let value = own.or_else(|| value.get(*name)).unwrap_or(&Value::Null);
                    let answer = self.field(plan, value).await?;
                    self.pause().await;
                    answer
                }
            };
            let (_, place) = object.get_index_mut(*at).ok_or(Ordinary::Value)?;
            match again {
                true => merge(place, answer),
                false => *place = answer,
            }
        }
        Ok(match object.is_empty() {
            true => ConstValue::Null,
            false => ConstValue::Object(object),
        })
    }
}
/// The same value as the one that the library reads from JSON.
fn constant(value: &Value) -> ConstValue {
    match value {
        Value::Null => ConstValue::Null,
        Value::Bool(value) => ConstValue::Boolean(*value),
        Value::Number(number) => ConstValue::Number(number.clone()),
        Value::String(text) => ConstValue::String(text.clone()),
        Value::Array(items) => ConstValue::List(items.iter().map(constant).collect()),
        Value::Object(fields) => {
            let field = |(name, value)| (Name::new(name), constant(value));
            ConstValue::Object(fields.iter().map(field).collect())
        }
    }
}
/// A field that is there twice has the parts of both, and the first one of each.
fn merge(place: &mut ConstValue, more: ConstValue) {
    match (place, more) {
        (ConstValue::Object(fields), ConstValue::Object(more)) => {
            for (name, value) in more {
                match fields.get_mut(&name) {
                    Some(place) => merge(place, value),
                    None => drop(fields.insert(name, value)),
                }
            }
        }
        (ConstValue::List(rows), ConstValue::List(more)) => {
            for (place, more) in rows.iter_mut().zip(more) {
                if matches!(place, ConstValue::Object(_)) {
                    merge(place, more);
                }
            }
        }
        _ => {}
    }
}

/// The answer for a field of this type with this value. `None` if the library has
/// to run its fields. An event keeps its plan for the next one.
pub(crate) async fn answer<'a>(
    ctx: &'a Context<'a>,
    finished: &'a Finished,
    catalog: &'a Catalog,
    ty: &'a TypeRef,
    item: &Item,
    event: Option<&mut Option<Plan<'a>>>,
) -> Option<ConstValue> {
    let field = &ctx.item.node;
    if is_leaf(catalog, ty) || item.source.is_ordinary() || finished.runs(field) {
        return None;
    }
    let mut writer = Writer {
        ctx,
        catalog,
        finished,
        source: &item.source,
        turn: ctx.data_opt(),
        taken: Taken {
            answer: ctx.data_opt(),
            weight: 0,
            next: 0,
        },
        work: 0,
    };
    // The extension holds the place for the fields of this object. For an event,
    // it begins later.
    let runs = event.is_some();
    let mut own = None;
    let plan = event.unwrap_or(&mut own);
    let answer = async {
        let plan = match plan {
            Some(plan) => plan,
            none => none.insert(writer.plan(ty, field)?),
        };
        let answer = writer.nested(ty, plan, item.value(), runs).await?;
        writer.taken.count()?;
        Ok(answer)
    };
    let answer = answer.await;
    if let Some(turn) = writer.turn {
        turn.add(writer.work);
    }
    match answer {
        Ok(answer) => {
            // It stays in the answer.
            writer.taken.weight = 0;
            Some(answer)
        }
        Err(Ordinary::Runs) => None,
        Err(Ordinary::Value) => {
            item.source.runs_all();
            None
        }
    }
}

/// A request with this is for the library alone. Tests compare the answers.
#[cfg(test)]
pub(crate) struct Library;
#[cfg(test)]
thread_local! {
    /// How many answers this thread made without the library.
    static MADE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many fields it planned.
    static PLANNED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Api, ApiBuilder, Events, FieldRequest, Host, Identity, Request, RequestContext, Room,
        Subgraph, json,
    };
    use anyhow::Result;
    use async_trait::async_trait;
    use futures::StreamExt;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    /// How often its only resolver below the root ran.
    #[derive(Clone, Default)]
    struct Shop(Arc<AtomicUsize>);
    const SDL: &str = r#"
        scalar JSON
        enum Size { SMALL LARGE }
        interface Thing { id: ID! name: String }
        type Box implements Thing {
            id: ID! name: String size: Size sizes: [Size] inside: [Thing!]! grid: [[Box!]!]
            tags: [String!] data: JSON first: Thing any: Any owner: Person! late: Int root: Query
            with(n: Int): Int
        }
        type Person implements Thing { id: ID! name: String boxes: [Box] age: Int! }
        union Any = Box | Person
        type Query { box(kind: String): Box boxes(kind: String): [Box!]! any: [Any!] things: [Thing] }
        type Mutation { change: Box! }
        type Subscription { news(kind: String): Box! more: [Box!]! }
    "#;
    fn person(id: usize) -> Value {
        json!({"__typename": "Person", "id": id.to_string(), "name": "é\"\\\n", "age": id})
    }
    fn thing(id: usize, kind: &str) -> Value {
        let inner =
            json!({"__typename": "Box", "id": "i", "name": null, "inside": [], "owner": person(7)});
        let mut made = json!({
            "__typename": "Box", "id": format!("b{id}"), "name": "x".repeat(id * 7), "size": "LARGE",
            "sizes": ["SMALL", "LARGE"], "inside": [person(1), inner], "grid": [[inner, inner], []],
            "tags": ["a", null, "c"], "data": {"b": [1, -2, 2.5, null, true], "a": {"deep": "text"}},
            "first": person(2), "any": inner, "owner": {"id": "o", "name": "n", "age": 3, "boxes": [inner]},
            "second:name": "of the alias",
        });
        match kind {
            "no owner" => made["owner"] = Value::Null,
            "no age" => made["owner"]["age"] = Value::Null,
            "size" => made["size"] = json!("HUGE"),
            "sizes" => made["sizes"] = json!(["SMALL", null]),
            "type" => made["first"] = json!({"id": "?"}),
            "other type" => made["first"] = json!({"__typename": "Query", "id": "?"}),
            "no list" => made["inside"] = json!({"id": 1}),
            "no row" => made["inside"] = json!([person(1), null]),
            "no object" => made["owner"] = json!("text"),
            "no first" => made["first"] = Value::Null,
            "root" => made["root"] = json!({}),
            "large" => made["data"] = json!("y".repeat(20_000)),
            _ => {}
        }
        made
    }
    #[async_trait]
    impl Subgraph for Shop {
        fn name(&self) -> &str {
            "shop"
        }
        fn sdl(&self) -> &str {
            SDL
        }
        fn custom_field(&self, parent: &str, field: &str) -> bool {
            (parent, field) == ("Box", "late")
        }
        async fn resolve(&self, _: &RequestContext, field: FieldRequest) -> Result<Value> {
            let kind = field.arguments["kind"].as_str().unwrap_or_default();
            Ok(match field.field.as_str() {
                "box" | "change" => thing(1, kind),
                "boxes" if kind == "many" => (0..30_000)
                    .map(|_| json!({"id": "i", "grid": [], "first": null}))
                    .collect(),
                "boxes" => (0..5)
                    .map(|id| thing(id, if id == 3 { kind } else { "" }))
                    .collect(),
                "any" => json!([thing(1, ""), person(2)]),
                "things" => json!([person(1), thing(2, "")]),
                "late" => {
                    self.0.fetch_add(1, Relaxed);
                    json!(field.parent["name"].as_str().map(str::len))
                }
                _ => unreachable!("no resolver"),
            })
        }
        async fn subscribe(&self, _: RequestContext, field: FieldRequest) -> Result<Events> {
            let kind = field.arguments["kind"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let event = move |id| match field.field.as_str() {
                "more" => Ok(json!([thing(id, ""), thing(id + 1, "")])),
                _ => Ok(thing(id, if id == 2 { &kind } else { "" })),
            };
            Ok(futures::stream::iter((0..4).map(event)).boxed())
        }
    }

    struct Same {
        answer: Value,
        weight: usize,
        /// How many parts did not come from the library.
        made: usize,
    }
    /// The answer with this much room, which has to be the one of the library.
    async fn both(api: &Api, query: &str, room: usize) -> Result<Same> {
        let mut answers = vec![];
        let schema = api.schema("shop")?;
        for library in [true, false] {
            MADE.set(0);
            let answer = Answer::new(Room::new(room));
            let caller = api.host.request(Identity::default());
            let mut request = Request::new(query).data(caller).data(answer.clone());
            if library {
                request = request.data(Library);
            }
            let found = match query.starts_with("subscription") {
                true => schema.execute_stream(request).collect().await,
                false => vec![schema.execute(request).await],
            };
            // The same values, also those that JSON does not tell apart.
            let data: Vec<_> = found.iter().map(|one| format!("{:?}", one.data)).collect();
            answers.push((json!(found), data, answer.weight(), MADE.get()));
        }
        let (ours, library) = (answers.pop().unwrap(), answers.pop().unwrap());
        assert_eq!(library.3, 0);
        assert_eq!(ours.0, library.0, "{query} with {room}");
        assert_eq!(ours.1, library.1, "{query} with {room}");
        assert_eq!(ours.2, library.2, "the weight of {query} with {room}");
        let (answer, _, weight, made) = ours;
        Ok(Same {
            answer,
            weight,
            made,
        })
    }
    fn api(shop: Shop) -> Result<Api> {
        let reactor = ph_sdk::Reactor::memory(ph_examples::registry()?)?;
        ApiBuilder::new(Host::open(reactor)).graph(shop)?.build()
    }
    const FULL: usize = 1024 * 1024;
    const ALL: &str = "__typename id name size sizes tags data grid{id sizes} owner{id age boxes{id}}
        inside{__typename id ...on Person{age} ...Inner} first{id name} any{...on Box{id size} ...on Person{age}}";
    const INNER: &str = "fragment Inner on Box{size owner{name}}";

    #[tokio::test]
    async fn an_answer_is_the_one_of_the_library() -> Result<()> {
        let api = api(Shop::default())?;
        for query in [
            format!("{{box{{{ALL}}}}} {INNER}"),
            format!("{{boxes{{{ALL}}}}} {INNER}"),
            format!("{{any{{__typename ...on Thing{{id}} ...on Box{{{ALL}}}}} things{{id name}}}} {INNER}"),
            format!("mutation{{change{{{ALL}}}}} {INNER}"),
            format!("subscription{{news{{{ALL}}}}} {INNER}"),
            "subscription{a:more{id inside{id}}}".into(),
            // The same names again, and other names for the same fields.
            "{box{id id b:id owner{id} owner{age x:id} inside{id} inside{name} name inside{id}}}".into(),
            "{box{second:name third:name} again:box{second:name}}".into(),
            "query($no:Boolean!=false){box{id @include(if:$no) name @skip(if:$no) owner{age @include(if:$no)}}}".into(),
        ] {
            let Same { answer, made, .. } = both(&api, &query, FULL).await?;
            assert!(made > 0, "the library ran {query}");
            assert!(!answer.to_string().contains("errors"), "{answer}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn the_library_tells_what_is_wrong() -> Result<()> {
        let api = api(Shop::default())?;
        for kind in [
            "no owner",
            "no age",
            "size",
            "sizes",
            "type",
            "other type",
            "no list",
            "no row",
            "no object",
        ] {
            for query in [
                format!("{{box(kind:\"{kind}\"){{{ALL}}}}} {INNER}"),
                format!("{{boxes(kind:\"{kind}\"){{{ALL}}}}} {INNER}"),
                format!("subscription{{news(kind:\"{kind}\"){{{ALL}}}}} {INNER}"),
            ] {
                let answer = both(&api, &query, FULL).await?.answer;
                let usual = both(&api, &query.replace(kind, ""), FULL).await?.answer;
                assert_ne!(answer, usual, "{kind}");
            }
        }
        Ok(())
    }

    /// A refusal comes at the same size, for the same field and with the same text.
    #[tokio::test]
    async fn each_limit_is_the_one_of_the_library() -> Result<()> {
        let api = api(Shop::default())?;
        for query in [
            format!("{{box{{{ALL}}}}} {INNER}"),
            format!("{{boxes{{{ALL}}} other:boxes{{id}}}} {INNER}"),
            format!("{{boxes(kind:\"large\"){{{ALL} late}}}} {INNER}"),
            format!("mutation{{change{{{ALL}}}}} {INNER}"),
            format!("subscription{{news(kind:\"large\"){{{ALL}}}}} {INNER}"),
        ] {
            // It needs more on the way, and it can have four times its room.
            let most = both(&api, &query, FULL).await?.weight;
            let (mut refused, mut made) = (0, 0);
            for room in (100..most).step_by(most / 500) {
                let same = both(&api, &query, room).await?;
                let full = same.answer.to_string().contains("ANSWER_TOO_LARGE");
                refused += usize::from(full);
                made += usize::from(!full && same.made > 0);
            }
            assert!(refused > 20 && made > 20, "{refused} and {made} of {query}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_resolver_below_the_root_still_runs() -> Result<()> {
        let shop = Shop::default();
        let api = api(shop.clone())?;
        for (query, runs) in [
            ("{boxes{id late owner{id}}}", 5),
            ("{boxes{id ...L}} fragment L on Box{a:late b:late}", 10),
            ("{boxes{inside{...on Box{late}}}}", 5),
            ("{any{...on Box{late}}}", 1),
        ] {
            shop.0.store(0, Relaxed);
            both(&api, query, FULL).await?;
            assert_eq!(shop.0.load(Relaxed), 2 * runs, "{query}");
        }
        // Its value needs no resolver, and the other fields of the row neither.
        let same = both(&api, "{boxes{late owner{id boxes{id}}}}", FULL).await?;
        assert_eq!(same.made, 5);
        Ok(())
    }

    /// The library also answers questions about the schema below the root.
    #[tokio::test]
    async fn an_object_named_query_has_the_schema() -> Result<()> {
        let api = api(Shop::default())?;
        for query in [
            "{box(kind:\"root\"){root{__schema{queryType{name}}}}}",
            "{box(kind:\"root\"){id root{__typename __type(name:\"Box\"){name}}}}",
        ] {
            let answer = both(&api, query, FULL).await?.answer.to_string();
            assert!(answer.contains(r#"{"name":"#), "{answer}");
        }
        Ok(())
    }

    /// The fields of an object need their place before anybody knows that it is null.
    #[tokio::test]
    async fn an_object_that_is_null_needs_the_same_place() -> Result<()> {
        let api = api(Shop::default())?;
        let fields: String = (0..40).map(|n| format!("a{n}:id ")).collect();
        let query = format!("{{box(kind:\"no first\"){{id first{{{fields}}}}}}}");
        let (mut refused, mut made) = (0, 0);
        for room in (1_000..12_000).step_by(200) {
            let same = both(&api, &query, room).await?;
            let full = same.answer.to_string().contains("ANSWER_TOO_LARGE");
            refused += usize::from(full);
            made += usize::from(!full && same.made > 0);
        }
        assert!(refused > 5 && made > 5, "{refused} and {made}");
        Ok(())
    }

    /// A long list lets other requests run, also if its rows have no values.
    #[tokio::test]
    async fn a_long_list_pauses() -> Result<()> {
        let api = api(Shop::default())?;
        let schema = api.schema("shop")?;
        for fields in ["__typename", "...on Box{__typename}", "id", "grid{id}"] {
            let request = Request::new(format!("{{boxes(kind:\"many\"){{{fields}}}}}"))
                .data(api.host.request(Identity::default()))
                .data(Answer::new(Room::new(64 * FULL)));
            MADE.set(0);
            let mut answer = std::pin::pin!(schema.execute(request));
            let mut pauses = 0;
            let answer = std::future::poll_fn(|cx| {
                let poll = answer.as_mut().poll(cx);
                pauses += usize::from(poll.is_pending());
                poll
            });
            assert!(answer.await.is_ok());
            assert_eq!(MADE.get(), 1);
            // 30,000 rows with the work of at least 1 KiB each, and 4 MiB in a turn.
            assert!(pauses >= 6, "{pauses} pauses for {fields}");
        }
        Ok(())
    }

    /// Rows that the library runs do not plan the same fields again and again.
    #[tokio::test]
    async fn the_fields_are_planned_once() -> Result<()> {
        let api = api(Shop::default())?;
        let schema = api.schema("shop")?;
        let wide: String = (0..50).map(|n| format!("a{n}:id ")).collect();
        for (query, planned) in [
            // Nothing in the list needs a plan.
            (
                format!("{{boxes(kind:\"many\"){{late grid{{{wide}}}}}}}"),
                0,
            ),
            // The first row finds the resolver, after `owner`, `id` and `boxes`.
            ("{boxes{owner{id boxes{late}}}}".into(), 3),
            ("{boxes{owner{id boxes{id}}}}".into(), 4),
        ] {
            let request = Request::new(&query)
                .data(api.host.request(Identity::default()))
                .data(Answer::new(Room::new(64 * FULL)));
            PLANNED.set(0);
            let answer = schema.execute(request).await;
            assert!(answer.is_ok(), "{:?}", answer.errors);
            assert_eq!(PLANNED.get(), planned, "{query}");
        }
        Ok(())
    }
}
