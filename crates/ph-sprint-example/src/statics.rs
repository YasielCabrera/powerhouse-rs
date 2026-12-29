//! Models that a batch could answer in another way than single calls. The first
//! one breaks the rules: its reducer looks at values that are not in the state.
//! Each action then finds them as in a new instance of the guest.
use ph_model::{
    DomainError, Model, ModelBuilder, ModelType, Representation, Result, Scalar, TypeSet, Usage,
    Value,
};
use serde::{Deserialize, Serialize};
use std::{
    cell::Cell,
    collections::HashSet,
    sync::{
        Mutex,
        atomic::{AtomicU32, Ordering::Relaxed},
    },
};

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Seen {
    steps: u32,
    calls: Vec<u32>,
    /// The order of a set, which depends on how many sets there were.
    order: Vec<u32>,
    notes: Vec<String>,
    data: Data,
}

/// Values that cost a different amount of work for each byte.
#[derive(Default, Serialize, Deserialize, ModelType)]
struct Data {
    texts: Vec<String>,
    numbers: Vec<f64>,
    parts: Vec<Part>,
    codes: Vec<Code>,
    #[ph(scalar = "URL")]
    links: Vec<String>,
    shapes: Vec<Shape>,
    #[ph(scalar = "DateTime")]
    dates: Vec<String>,
    lists: Vec<Vec<u32>>,
    maps: Vec<Value>,
    wide: Vec<Wide>,
}

/// A record with many fields.
#[derive(Default, Serialize, Deserialize, ModelType)]
struct Wide {
    one: u32,
    two: Option<String>,
    three: bool,
    four: Option<Code>,
    five: String,
    six: Vec<u32>,
    seven: Option<bool>,
    eight: f64,
    nine: Option<Part>,
    ten: u32,
}

#[derive(Serialize, Deserialize, ModelType)]
struct Grow {
    texts: Vec<String>,
    numbers: Vec<f64>,
    parts: Vec<Part>,
    codes: Vec<Code>,
    #[ph(scalar = "URL")]
    links: Vec<String>,
    #[ph(scalar = "DateTime")]
    dates: Vec<String>,
    lists: Vec<Vec<u32>>,
    maps: Vec<Value>,
    /// So many more shapes and wide records.
    shapes: u32,
    wide: u32,
    /// More for the end of the last text and the last link.
    tail: String,
    /// So many values of each list go away first.
    drop: u32,
}

/// An enum with many values.
#[derive(Clone, Serialize, Deserialize)]
struct Code(String);
impl ModelType for Code {
    fn reference(types: &mut TypeSet, _: Usage) -> Value {
        let names: Vec<_> = (0..250).map(|n| format!("CODE_{n}")).collect();
        let names: Vec<_> = names.iter().map(String::as_str).collect();
        types.enumeration::<Self>("Code", &names)
    }
}

macro_rules! shapes {
    ($($name:ident)+) => {
        $(#[derive(Serialize, Deserialize, ModelType)]
        struct $name {
            side: u32,
        })+
        /// A union with many members.
        #[derive(Serialize, Deserialize, ModelType)]
        #[serde(tag = "__typename")]
        enum Shape {
            $($name($name),)+
        }
    };
}
shapes!(Arc Bow Box2 Cone Cube Disc Dot Egg Fan Grid Heart Hexagon Kite Line Oval Pie Ring Star);

#[derive(Serialize, Deserialize, ModelType)]
struct Part {
    id: String,
    on: bool,
}

#[derive(Serialize, Deserialize, ModelType)]
struct Look {
    note: String,
    /// More work for the reducer.
    turns: u32,
}

static CALLS: AtomicU32 = AtomicU32::new(0);
static NOTES: Mutex<Vec<String>> = Mutex::new(Vec::new());
thread_local!(static LOCAL: Cell<u32> = const { Cell::new(0) });

pub fn model() -> Result<Model> {
    ModelBuilder::new("lab/statics", "Statics", 1, Seen::default())
        .global::<Look>("look", "look", |state, input, _| {
            let calls = CALLS.fetch_add(1, Relaxed) + 1;
            LOCAL.set(LOCAL.get() + 1);
            let mut notes = NOTES.lock().unwrap_or_else(|e| e.into_inner());
            notes.push(input.note.clone());
            let turns = (0..input.turns).fold(0_u32, |sum, n| std::hint::black_box(sum ^ n));
            if input.note.starts_with("refuse") {
                return Err(DomainError::new(
                    "REFUSED",
                    format!("refused at call {calls}"),
                ));
            }
            if input.note == "wrong" {
                state.data.codes.push(Code("UNKNOWN".into()));
            }
            state.steps += 1;
            state.calls = vec![calls, LOCAL.get(), notes.len() as u32, turns & 1];
            state.order = (0..20).collect::<HashSet<u32>>().into_iter().collect();
            state.notes.push(input.note);
            let old = state.notes.len().saturating_sub(5);
            state.notes.drain(..old);
            Ok(())
        })
        .global::<Grow>("grow", "grow", |state, input, _| {
            fn turn<T>(list: &mut Vec<T>, drop: u32, more: impl IntoIterator<Item = T>) {
                list.drain(..list.len().min(drop as usize));
                list.extend(more);
            }
            let (data, drop) = (&mut state.data, input.drop);
            turn(&mut data.texts, drop, input.texts);
            turn(&mut data.numbers, drop, input.numbers);
            turn(&mut data.parts, drop, input.parts);
            turn(&mut data.codes, drop, input.codes);
            turn(&mut data.links, drop, input.links);
            turn(&mut data.dates, drop, input.dates);
            turn(&mut data.lists, drop, input.lists);
            turn(&mut data.maps, drop, input.maps);
            let star = |side| Shape::Star(Star { side });
            turn(&mut data.shapes, drop, (0..input.shapes).map(star));
            let wide = |_| Wide::default();
            turn(&mut data.wide, drop, (0..input.wide).map(wide));
            for text in [data.texts.last_mut(), data.links.last_mut()] {
                text.into_iter().for_each(|text| text.push_str(&input.tail));
            }
            Ok(())
        })
        .build()
}

/// The package itself checks one member of a union that is like another one.
#[derive(Serialize, Deserialize, ModelType)]
#[serde(untagged)]
enum Item {
    Marked(Marked),
    Plain(Plain),
}
#[derive(Serialize, Deserialize, ModelType)]
struct Marked {
    #[ph(scalar = "Mark")]
    value: String,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Plain {
    value: String,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Marks {
    item: Item,
    marks: Vec<Marked>,
}

pub fn marks() -> Result<Model> {
    let item = Item::Plain(Plain {
        value: "first".into(),
    });
    let first = Marks {
        item,
        marks: vec![],
    };
    ModelBuilder::new("lab/marks", "Marks", 1, first)
        .scalar(Scalar::new("Mark", Representation::String, |value| {
            value != "wrong"
        }))
        .global::<Plain>("marks", "setItem", |state, input, _| {
            state.item = Item::Plain(input);
            Ok(())
        })
        .global::<Plain>("marks", "addMark", |state, input, _| {
            let value = input.value;
            state.marks.push(Marked { value });
            Ok(())
        })
        .build()
}

/// A list of any values.
#[derive(Default, Serialize, Deserialize, ModelType)]
struct Values {
    items: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last: Option<Value>,
}
/// Take some values away, and put others in their place.
#[derive(Serialize, Deserialize, ModelType)]
struct Replace {
    at: u32,
    remove: u32,
    /// Where the removed values go, if anywhere.
    to: Option<u32>,
    items: Vec<Value>,
}
fn replace(state: &mut Values, input: Replace) -> std::result::Result<(), DomainError> {
    let size = state.items.len();
    let at = input.at as usize;
    let end = at + input.remove as usize;
    if end > size {
        return Err(DomainError::new("MISSING", format!("only {size} values")));
    }
    let removed: Vec<_> = state.items.splice(at..end, input.items).collect();
    state.last = removed.first().cloned();
    if let Some(to) = input.to {
        let to = state.items.len().min(to as usize);
        state.items.splice(to..to, removed);
    }
    Ok(())
}

pub fn values() -> Result<Model> {
    ModelBuilder::new("lab/values", "Values", 1, Values::default())
        .local_state(Values::default())
        .global::<Replace>("global", "replace", |state, input, _| replace(state, input))
        .local::<Replace>("local", "replaceLocal", |state, input, _| {
            replace(state, input)
        })
        .build()
}

/// A tree, with changes far below its root.
#[derive(Default, Serialize, Deserialize, ModelType)]
struct Node {
    name: String,
    nodes: Vec<Node>,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Plant {
    levels: u32,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Rename {
    level: u32,
    name: String,
}

pub fn tree() -> Result<Model> {
    ModelBuilder::new("lab/tree", "Tree", 1, Node::default())
        .global::<Plant>("tree", "plant", |state, input, _| {
            *state = (0..input.levels).fold(Node::default(), |node, _| Node {
                name: String::new(),
                nodes: vec![node],
            });
            Ok(())
        })
        .global::<Rename>("tree", "rename", |state, input, _| {
            let mut node = state;
            for _ in 0..input.level {
                let missing = || DomainError::new("MISSING", "no such level".to_owned());
                node = node.nodes.first_mut().ok_or_else(missing)?;
            }
            node.name = input.name;
            Ok(())
        })
        .build()
}

pub fn models() -> Result<Vec<Model>> {
    Ok(vec![model()?, marks()?, values()?, tree()?])
}
