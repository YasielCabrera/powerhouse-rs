//! Models whose code runs on another computer.
//!
//! The first run of a job finds no answers. It then goes on with a placeholder
//! for the state after each action, which shows all calls of the job in their
//! order. One message has all of them with the first state, and the other side
//! reduces them one after the other with `chain.mjs`. The next run of the job
//! gets the answers and changes its own state with them.
//!
//! A placeholder can lead the job to a call that it does not make with the real
//! state. So each call is compared with the one that was answered, and an answer
//! to another call is thrown away and asked for again.
use crate::{Calls, bind_calls, change::Change, decode_reply, valid_input, valid_scalars};
use ph_model::{
    Model, ModelError, Result, Transition, Value, json,
    run::{Answers, Run, Script},
};
use serde::Deserialize;
use serde_json::Map;
use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
};

/// The program for the other side. It runs like the one of a native server,
/// and also reduces a chain.
pub const REMOTE_HOST: &str = concat!(
    include_str!("../runtime.mjs"),
    "\n",
    include_str!("../loader.mjs"),
    "\n",
    include_str!("../lines.mjs"),
    "\n",
    include_str!("../chain.mjs"),
    "\n",
    include_str!("../host.mjs"),
    "\n",
    include_str!("../chain-serve.mjs")
);

/// The calls for one message.
pub struct RemoteChain {
    /// The fields `values`, `actions` and `steps` of the message, as JSON.
    pub text: String,
    pub steps: usize,
}
/// Each text is one line of `chain.mjs`, in the order of the steps.
pub type Replies<'a> = Pin<Box<dyn Future<Output = Result<Vec<String>>> + Send + 'a>>;

/// The way to the other side.
pub trait Remote: Send + Sync + 'static {
    /// Get the answer to the first step, and to as many of the next ones as
    /// possible. The rest comes with another chain. An error means that the
    /// first step has no answer.
    fn answer(&self, chain: RemoteChain) -> Replies<'_>;
}

/// Bind the models that a remote described. This calls nobody, so the caller
/// has to [check](check_initial) a description that is new.
pub fn bind_remote(descriptions: Value, remote: Arc<dyn Remote>) -> Result<Vec<Model>> {
    let calls = Arc::new(Distant {
        remote,
        bound: AtomicBool::new(false),
    });
    let models = bind_calls(descriptions, calls.clone())?;
    calls.bound.store(true, Relaxed);
    Ok(models)
}
/// The checks of the first states that a local host does while it binds.
pub async fn check_initial(models: &[Model]) -> Result<()> {
    Run::complete(|| {
        for model in models {
            for scope in ["global", "local"] {
                model.validate(scope, model.initial(scope))?;
            }
        }
        Ok(())
    })
    .await
}

struct Distant {
    remote: Arc<dyn Remote>,
    bound: AtomicBool,
}
impl Distant {
    fn play<T>(&self, play: impl FnOnce(&mut Chain) -> Result<T>) -> Result<T> {
        let host = Arc::as_ptr(&self.remote).cast::<()>() as usize;
        Run::with(host, || Chain::new(self.remote.clone()), play)
            .unwrap_or_else(|| Err(no_answer()))
    }
    /// A call without a state. Until its answer is there, it is `guess`.
    fn ask<T>(&self, call: Value, guess: T, read: impl FnOnce(Value) -> Result<T>) -> Result<T> {
        self.play(|chain| {
            let (digest, _) = chain.seed.digest(&call);
            if let Some(reply) = chain.next(digest, &[])? {
                return read(reply.value()?);
            }
            chain.add(digest, vec![], |_| call)?;
            Ok(guess)
        })
    }
}
/// The work of a run that asks has no result, so nobody sees this there.
fn no_answer() -> ModelError {
    ModelError::Host("the caller of the model does not wait for its companion".into())
}
fn invalid(what: impl std::fmt::Display) -> ModelError {
    ModelError::Host(format!("invalid answer of the companion: {what}"))
}

/// The most bytes of the answers for one piece of work.
const ANSWERS: usize = 16 * 1024 * 1024;
/// A chain takes no more actions after this many bytes of them.
const ACTIONS: usize = 2 * 1024 * 1024;
/// A placeholder has the first state in it if its text is not longer. A rule
/// of a policy that reads the document then decides right most of the time.
const SMALL: usize = 16 * 1024;
/// The field of a placeholder. A server refuses this name in its own actions.
const PLACE: &str = "\0step";

/// Where a state of a call comes from.
#[derive(Clone, Copy, PartialEq)]
enum Place {
    /// The digest of the value itself.
    Value(u64),
    /// The state after this step.
    After(usize),
}
struct Step {
    digest: u64,
    places: Vec<Place>,
    reply: String,
    /// The digest of the state after it, in this run of the work.
    after: Option<u64>,
}
/// The calls that nobody answered yet.
#[derive(Default)]
struct Open {
    /// The values that several steps can use, and their numbers.
    values: Vec<String>,
    known: HashMap<u64, usize>,
    /// The same for the actions. A retraction reduces the earlier ones again.
    actions: Vec<String>,
    known_actions: HashMap<u64, usize>,
    /// The bytes of the actions and the steps.
    size: usize,
    steps: Vec<(u64, Vec<Place>)>,
    texts: String,
    /// The header of the last step.
    header: Option<Value>,
    /// The steps whose state is not as JavaScript writes it.
    odd: Vec<bool>,
    small: bool,
    /// The next call depends on an answer.
    full: bool,
}
struct Chain {
    remote: Arc<dyn Remote>,
    seed: Seed,
    done: Vec<Step>,
    next: usize,
    open: Option<Open>,
    /// Where the last message began.
    asked: Option<usize>,
    /// How many more began there.
    again: usize,
}
impl Chain {
    fn new(remote: Arc<dyn Remote>) -> Self {
        Self {
            remote,
            seed: Seed::new(),
            done: vec![],
            next: 0,
            open: None,
            asked: None,
            again: 0,
        }
    }
    /// The number of the step of the next message that this state waits for. A
    /// peer can send a state with this field too. It names no such step, or its
    /// answer does not fit in the next run.
    fn placeholder(&self, value: &Value) -> Option<usize> {
        let steps = self.open.as_ref()?.steps.len();
        let step = value.as_object()?.get(PLACE)?.as_u64()?;
        let step = usize::try_from(step).ok()?;
        let first = self.done.len();
        (first..first + steps).contains(&step).then_some(step)
    }
    fn place(&self, value: &Value) -> (Place, bool) {
        if let Some(step) = self.placeholder(value) {
            return (Place::After(step), false);
        }
        let (digest, odd) = self.seed.digest(value);
        (Place::Value(digest), odd)
    }
    /// The answer to this call, if it is the next one.
    fn next(&mut self, digest: u64, places: &[Place]) -> Result<Option<Reply>> {
        let step = self.done.get(self.next);
        let Some(step) = step.filter(|_| self.open.is_none()) else {
            return Ok(None);
        };
        let own = step.places.iter().map(|place| match place {
            Place::Value(digest) => Some(*digest),
            Place::After(step) => self.done.get(*step).and_then(|step| step.after),
        });
        let given = places.iter().map(|place| match place {
            Place::Value(digest) => Some(*digest),
            Place::After(_) => None,
        });
        if step.digest == digest && own.eq(given) {
            self.next += 1;
            return serde_json::from_str(&step.reply).map(Some).map_err(invalid);
        }
        self.done.truncate(self.next);
        Ok(None)
    }
    /// Remember the state after the step that `next` answered.
    fn came_to(&mut self, state: Option<u64>) {
        self.done[self.next - 1].after = state;
    }
    /// Note a call for the next message, unless there is no place in it.
    fn add(
        &mut self,
        digest: u64,
        places: Vec<Place>,
        step: impl FnOnce(&mut Open) -> Value,
    ) -> Result<usize> {
        let first = self.done.len();
        if self.open.is_none() {
            // The first call of a message has real values, so its answer fits.
            // Another process can have changed the document meanwhile.
            self.again = match self.asked == Some(first) {
                true => self.again + 1,
                false => 0,
            };
            if self.again > 8 {
                return Err(ModelError::Host(
                    "the same work asked the model for something else".into(),
                ));
            }
            self.asked = Some(first);
        }
        let open = self.open.get_or_insert_default();
        if open.full {
            return Err(no_answer());
        }
        let text = step(open).to_string();
        open.size += text.len();
        if !open.texts.is_empty() {
            open.texts.push(',');
        }
        open.texts.push_str(&text);
        open.steps.push((digest, places));
        open.full |= open.size > ACTIONS;
        Ok(first + open.steps.len() - 1)
    }
    async fn ask_remote(&mut self) -> Result<()> {
        let Some(open) = self.open.take() else {
            return Ok(());
        };
        let Open {
            values,
            actions,
            steps,
            texts,
            ..
        } = open;
        let text = format!(
            "\"values\":[{}],\"actions\":[{}],\"steps\":[{texts}]",
            values.join(","),
            actions.join(",")
        );
        drop((values, actions, texts));
        let count = steps.len();
        let remote = self.remote.clone();
        let chain = RemoteChain { text, steps: count };
        let replies = remote.answer(chain).await?;
        if replies.is_empty() || replies.len() > count {
            return Err(invalid("the number of the answers"));
        }
        for ((digest, places), reply) in steps.into_iter().zip(replies) {
            self.done.push(Step {
                digest,
                places,
                reply,
                after: None,
            });
        }
        let size: usize = self.done.iter().map(|step| step.reply.len()).sum();
        if size > ANSWERS {
            return Err(ModelError::Host(format!(
                "the actions of one job change more than {} MB in the state. Send fewer actions in one job, or bundle the models for QuickJS with `ph-rs package bundle --models`",
                ANSWERS >> 20
            )));
        }
        Ok(())
    }
}
impl Script for Chain {
    fn begin(&mut self) {
        self.next = 0;
        self.open = None;
    }
    fn asks(&self) -> bool {
        self.open.is_some()
    }
    fn ask(&mut self) -> Answers<'_> {
        Box::pin(self.ask_remote())
    }
}

/// A line of `chain.mjs`.
#[derive(Deserialize)]
struct Reply {
    #[serde(default)]
    value: Option<Value>,
    #[serde(default)]
    change: Option<Change>,
    #[serde(default)]
    dispatches: Vec<Value>,
    #[serde(default)]
    error: Option<Value>,
}
impl Reply {
    fn failure(&mut self) -> Result<()> {
        match self.error.take() {
            Some(error) => decode_reply(json!({ "error": error })).map(drop),
            None => Ok(()),
        }
    }
    fn value(mut self) -> Result<Value> {
        self.failure()?;
        self.value.ok_or_else(|| invalid("it has no value"))
    }
}

impl Open {
    /// How a step names a state: a value of the message, or the state after an
    /// earlier step of it.
    fn name(&mut self, first: usize, place: Place, value: &Value) -> i64 {
        match place {
            Place::After(step) => first as i64 - 1 - step as i64,
            Place::Value(digest) => {
                let next = self.values.len();
                let number = *self.known.entry(digest).or_insert(next);
                if number == next {
                    self.values.push(value.to_string());
                }
                number as i64
            }
        }
    }
    fn action(&mut self, digest: u64, action: &Value) -> usize {
        let next = self.actions.len();
        let number = *self.known_actions.entry(digest).or_insert(next);
        if number == next {
            let text = action.to_string();
            self.size += text.len();
            self.actions.push(text);
        }
        number
    }
}

impl Calls for Distant {
    fn reduce(
        &self,
        index: usize,
        state: &Value,
        action: &Value,
        context: &Value,
    ) -> Result<Transition> {
        self.play(|chain| {
            let own = action["scope"]
                .as_str()
                .filter(|scope| *scope != "document");
            // The states, in the order of their names in the step.
            let (from, odd) = chain.place(state);
            let mut places = vec![from];
            let seed = chain.seed;
            let mut hasher = seed.hasher();
            (index, "reduce").hash(&mut hasher);
            let own_action = seed.digest(action).0;
            own_action.hash(&mut hasher);
            let fields = context.as_object();
            for (name, value) in fields.into_iter().flatten() {
                name.hash(&mut hasher);
                match (name.as_str(), value) {
                    ("state", Value::Object(scopes)) => {
                        for (scope, state) in
                            scopes.iter().filter(|(name, _)| Some(name.as_str()) != own)
                        {
                            scope.hash(&mut hasher);
                            places.push(chain.place(state).0);
                        }
                    }
                    ("initialState", value) => places.push(chain.place(value).0),
                    ("operation", Value::Object(fields)) => {
                        // It has the action once more.
                        for (name, value) in fields.iter().filter(|(name, _)| *name != "action") {
                            name.hash(&mut hasher);
                            feed(value, &mut hasher, &mut false);
                        }
                    }
                    (_, value) => feed(value, &mut hasher, &mut false),
                }
            }
            let digest = hasher.finish();
            if let Some(mut reply) = chain.next(digest, &places)? {
                let before = match from {
                    Place::Value(digest) => Some(digest),
                    Place::After(_) => None,
                };
                if let Err(error) = reply.failure() {
                    chain.came_to(before);
                    return Err(error);
                }
                let mut next = state.clone();
                let after = match reply.change {
                    None => before,
                    Some(change) => {
                        change
                            .apply(&mut next)
                            .ok_or_else(|| invalid("its change belongs to another state"))?;
                        Some(seed.digest(&next).0)
                    }
                };
                chain.came_to(after);
                return Ok(Transition {
                    state: next,
                    dispatches: reply.dispatches,
                });
            }
            let first = chain.done.len();
            let small = chain.placeholder(state).is_some();
            let mut names = places.clone().into_iter();
            let number = chain.add(digest, places, |open| {
                let mut step = Map::new();
                let mut named = |open: &mut Open, value: &Value| match names.next() {
                    Some(place) => json!(open.name(first, place, value)),
                    None => Value::Null,
                };
                step.insert("method".into(), json!("reduce"));
                step.insert("index".into(), json!(index));
                step.insert("action".into(), json!(open.action(own_action, action)));
                step.insert("state".into(), named(open, state));
                let odd = match from {
                    Place::After(step) => {
                        step.checked_sub(first).and_then(|n| open.odd.get(n)) == Some(&true)
                    }
                    Place::Value(_) => odd,
                };
                open.odd.push(odd);
                if odd {
                    step.insert("whole".into(), json!(true));
                }
                let mut rest = Map::new();
                for (name, value) in fields.into_iter().flatten() {
                    match (name.as_str(), value) {
                        ("state", Value::Object(scopes)) => {
                            let scopes =
                                scopes.iter().filter(|(name, _)| Some(name.as_str()) != own);
                            let scopes =
                                scopes.map(|(scope, state)| (scope.clone(), named(open, state)));
                            step.insert("scopes".into(), Value::Object(scopes.collect()));
                        }
                        ("initialState", value) => {
                            step.insert("initial".into(), named(open, value));
                        }
                        ("operation", Value::Object(fields)) => {
                            let fields = fields.iter().filter(|(name, _)| *name != "action");
                            let fields = fields.map(|(name, value)| (name.clone(), value.clone()));
                            step.insert("operation".into(), Value::Object(fields.collect()));
                        }
                        ("header", Value::Object(header)) => {
                            let (changed, gone) = open.header(header);
                            step.insert("header".into(), Value::Object(changed));
                            if !gone.is_empty() {
                                step.insert("gone".into(), json!(gone));
                            }
                        }
                        (_, value) => {
                            rest.insert(name.clone(), value.clone());
                        }
                    }
                }
                if !rest.is_empty() {
                    step.insert("rest".into(), Value::Object(rest));
                }
                if let Place::Value(digest) = from {
                    let text = open.known.get(&digest).and_then(|n| open.values.get(*n));
                    open.small = text.is_some_and(|text| text.len() <= SMALL);
                }
                Value::Object(step)
            })?;
            let small = small || chain.open.as_ref().is_some_and(|open| open.small);
            let mut next = match state {
                Value::Object(fields) if small => fields.clone(),
                _ => Map::new(),
            };
            next.insert(PLACE.into(), json!(number));
            Ok(Transition::new(Value::Object(next)))
        })
    }
    fn validate_input(&self, index: usize, creator: &Value, input: &Value) -> Result<()> {
        let call = json!({"method":"validateInput","index":index,"creator":creator,"input":input});
        self.ask(call, (), valid_input)
    }
    fn validate_scalars(&self, index: usize, checks: &[(&str, &Value)]) -> Result<bool> {
        if !self.bound.load(Relaxed) {
            return Ok(true);
        }
        let call = json!({"method":"validateScalars","index":index,"checks":checks});
        self.ask(call, true, valid_scalars)
    }
    fn upgrade(&self, index: usize, document: &Value, action: &Value) -> Result<Value> {
        self.play(|chain| {
            let mut hasher = chain.seed.hasher();
            (index, "upgrade").hash(&mut hasher);
            feed(action, &mut hasher, &mut false);
            feed(document, &mut hasher, &mut false);
            let digest = hasher.finish();
            if let Some(reply) = chain.next(digest, &[])? {
                return reply.value();
            }
            // It needs the whole document, and changes all of it.
            if let Some(open) = &mut chain.open {
                open.full = true;
                return Err(no_answer());
            }
            chain.add(digest, vec![], |open| {
                open.full = true;
                json!({"method":"upgrade","index":index,"document":document,"action":action})
            })?;
            Err(no_answer())
        })
    }
}
impl Open {
    /// What changed in the header since the last step.
    fn header(&mut self, header: &Map<String, Value>) -> (Map<String, Value>, Vec<String>) {
        let before = self.header.take();
        let before = before.as_ref().and_then(Value::as_object);
        let old = |name: &String| before.and_then(|before| before.get(name));
        let changed = header
            .iter()
            .filter(|(name, value)| old(name) != Some(value));
        let changed = changed.map(|(name, value)| (name.clone(), value.clone()));
        let gone = before.into_iter().flat_map(Map::keys);
        let gone = gone.filter(|name| !header.contains_key(*name)).cloned();
        let change = (changed.collect(), gone.collect());
        self.header = Some(Value::Object(header.clone()));
        change
    }
}

/// The numbers of the values are different in each chain. So nobody can look
/// for two actions with the same number, and get the answer of one for the
/// other.
#[derive(Clone, Copy)]
struct Seed(u128);
impl Seed {
    fn new() -> Self {
        Self(uuid::Uuid::new_v4().as_u128())
    }
    fn hasher(self) -> DefaultHasher {
        let mut hasher = DefaultHasher::new();
        self.0.hash(&mut hasher);
        hasher
    }
    /// A number for a value, and whether JavaScript would write one of its
    /// numbers in another way.
    fn digest(self, value: &Value) -> (u64, bool) {
        let (mut hasher, mut odd) = (self.hasher(), false);
        feed(value, &mut hasher, &mut odd);
        (hasher.finish(), odd)
    }
}
fn feed(value: &Value, hasher: &mut DefaultHasher, odd: &mut bool) {
    match value {
        Value::Null => hasher.write_u8(0),
        Value::Bool(value) => hasher.write_u8(1 + u8::from(*value)),
        Value::Number(number) => {
            const EXACT: u64 = 1 << 53;
            hasher.write_u8(3);
            let (kind, bits) = match (number.as_u64(), number.as_i64(), number.as_f64()) {
                (Some(n), ..) => {
                    *odd |= n > EXACT;
                    (0, n)
                }
                (_, Some(n), _) => {
                    *odd |= n.unsigned_abs() > EXACT;
                    (1, n as u64)
                }
                (.., n) => {
                    let n = n.unwrap_or_default();
                    // JavaScript writes it without a point.
                    *odd |= n.fract() == 0.0 && n.abs() < 2f64.powi(64);
                    (2, n.to_bits())
                }
            };
            hasher.write_u8(kind);
            hasher.write_u64(bits);
        }
        Value::String(text) => {
            hasher.write_u8(4);
            text.hash(hasher);
        }
        Value::Array(items) => {
            hasher.write_u8(5);
            hasher.write_usize(items.len());
            for item in items {
                feed(item, hasher, odd);
            }
        }
        Value::Object(fields) => {
            hasher.write_u8(6);
            hasher.write_usize(fields.len());
            for (name, value) in fields {
                name.hash(hasher);
                feed(value, hasher, odd);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::Write,
        process::{Command, Stdio},
    };

    /// A small generator, so that a failure comes again.
    struct Numbers(u64);
    impl Numbers {
        fn below(&mut self, end: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) % end
        }
        fn text(&mut self) -> String {
            let parts = [
                "a",
                "ü",
                "🍰",
                "🍪",
                "\u{ffff}",
                "\"",
                "x".repeat(300).leak(),
            ];
            let length = self.below(6);
            (0..length).map(|_| parts[self.below(7) as usize]).collect()
        }
        fn value(&mut self, depth: u64) -> Value {
            match self.below(if depth == 0 { 5 } else { 8 }) {
                0 => Value::Null,
                1 => json!(self.below(2) == 0),
                2 => json!(self.below(4)),
                3 => json!(self.below(9) as f64 / 8.0 + 0.0625),
                4 => json!(self.text()),
                5 => (0..self.below(6)).map(|_| self.value(depth - 1)).collect(),
                _ => {
                    let names = ["b", "1", "\u{ffff}", "🍰", "__proto__", "a"];
                    let fields = 0..self.below(6);
                    let fields = fields.map(|_| {
                        (
                            names[self.below(6) as usize].to_owned(),
                            self.value(depth - 1),
                        )
                    });
                    Value::Object(fields.collect())
                }
            }
        }
        /// Another value, which has most of this one.
        fn edit(&mut self, value: &mut Value, depth: u64) {
            match value {
                Value::Array(items) if self.below(4) > 0 => {
                    for _ in 0..self.below(3) {
                        let at = self.below(items.len() as u64 + 1) as usize;
                        match self.below(3) {
                            0 => items.insert(at, self.value(depth)),
                            1 if at < items.len() => drop(items.remove(at)),
                            _ if at < items.len() => self.edit(&mut items[at], depth),
                            _ => {}
                        }
                    }
                }
                Value::Object(fields) if self.below(4) > 0 => {
                    for name in fields.keys().cloned().collect::<Vec<_>>() {
                        match self.below(4) {
                            0 => drop(fields.remove(&name)),
                            1 => self.edit(&mut fields[&name], depth),
                            _ => {}
                        }
                    }
                }
                Value::String(text) if self.below(4) > 0 => {
                    let mut letters: Vec<_> = text.chars().collect();
                    let at = self.below(letters.len() as u64 + 1) as usize;
                    letters.splice(at..at, self.text().chars());
                    *text = letters.into_iter().collect();
                }
                value => *value = self.value(depth),
            }
        }
    }

    /// The other side also keeps the result, so it must have the same one.
    #[test]
    fn a_change_gives_the_whole_result() {
        let mut numbers = Numbers(1);
        let pairs: Vec<_> = (0..4000)
            .map(|_| {
                let before = numbers.value(3);
                let mut after = before.clone();
                numbers.edit(&mut after, 2);
                [before, after]
            })
            .collect();
        let script = concat!(
            include_str!("../runtime.mjs"),
            "\n",
            include_str!("../chain.mjs"),
            "\n",
            "import { readFileSync } from 'node:fs';
            const pairs = JSON.parse(readFileSync(0, 'utf8'));
            const answers = pairs.map(([before, after]) => {
              const { change, value } = compare(after, before);
              if (JSON.stringify(value) !== JSON.stringify(sorted(after))) throw new Error('other');
              return change ?? null;
            });
            process.stdout.write(JSON.stringify(answers));"
        );
        let mut node = Command::new("node")
            .args(["--input-type=module", "--eval", script])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = node.stdin.take().unwrap();
        input
            .write_all(json!(pairs).to_string().as_bytes())
            .unwrap();
        drop(input);
        let output = node.wait_with_output().unwrap();
        assert!(output.status.success());
        let changes: Vec<Option<Change>> = serde_json::from_slice(&output.stdout).unwrap();
        for ([before, after], change) in pairs.into_iter().zip(changes) {
            let mut value = before.clone();
            let text = format!("{change:?}");
            if let Some(change) = change {
                assert!(change.apply(&mut value).is_some(), "{before} {text}");
            }
            assert_eq!(value, after, "{before} {text}");
        }
    }

    #[test]
    fn numbers_that_javascript_writes_in_another_way_are_known() {
        let odd = |text: &str| Seed(0).digest(&serde_json::from_str(text).unwrap()).1;
        for number in [
            "1.0",
            "-0.0",
            "9007199254740993",
            "-9007199254740993",
            "1e15",
        ] {
            assert!(odd(number), "{number}");
        }
        for number in ["1", "-1", "0.5", "9007199254740992", "1e300", "1e21"] {
            assert!(!odd(number), "{number}");
        }
    }
}
