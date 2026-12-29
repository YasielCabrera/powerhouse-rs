//! JSONPath (RFC 9535) with a limit for the work of one query.
//!
//! Each step counts, and a query can do about [`PASSES`] times the work of one
//! look at the whole value.
use anyhow::{Result, bail, ensure};
use regex::{Regex, RegexBuilder};
use regex_syntax::hir::{Hir, HirKind};
use serde_json::Value;
use std::cell::Cell;

/// The longest query. No value of it can need much stack.
const LONGEST: usize = 512;
/// Expressions in each other, such as brackets and filters.
const DEEPEST: usize = 16;
/// So many steps are free for each query, before the size of the value counts.
const FREE: usize = 100_000;
const PASSES: usize = 20;
/// Bytes of a text that a comparison reads in one step.
const TEXT: usize = 64;
/// The same for a pattern with one state. One with more states reads less.
const PATTERN_TEXT: usize = 16;
/// The memory for one compiled pattern.
const PATTERN: usize = 2 * 1024 * 1024;

#[derive(Debug)]
pub(crate) struct Path(Query);
#[derive(Debug)]
struct Query {
    /// Begins at `$`, and not at `@`.
    root: bool,
    segments: Vec<Segment>,
}
#[derive(Debug)]
struct Segment {
    /// Also all values below.
    deep: bool,
    selectors: Vec<Selector>,
}
#[derive(Debug)]
enum Selector {
    Name(String),
    Index(i64),
    Slice(Option<i64>, Option<i64>, i64),
    Every,
    Filter(Test),
}
#[derive(Debug)]
enum Test {
    Any(Vec<Test>),
    All(Vec<Test>),
    Not(Box<Test>),
    Exists(Query),
    Compare(Operand, Order, Operand),
    /// With the number of states of the pattern.
    Matches(Operand, Regex, usize),
}
#[derive(Clone, Copy, Debug)]
enum Order {
    Equal,
    NotEqual,
    Less,
    AtMost,
    More,
    AtLeast,
}
#[derive(Debug)]
enum Operand {
    Literal(Value),
    /// The value of a query that has exactly one.
    Only(Query),
    Length(Box<Operand>),
    Count(Query),
}
/// What an operand gives.
enum Given<'a> {
    Nothing,
    Known(&'a Value),
    Made(Value),
}
impl Given<'_> {
    fn value(&self) -> Option<&Value> {
        match self {
            Self::Nothing => None,
            Self::Known(value) => Some(value),
            Self::Made(value) => Some(value),
        }
    }
}

impl Path {
    pub fn parse(text: &str) -> Result<Self> {
        ensure!(text.len() <= LONGEST, "it has more than {LONGEST} bytes");
        let text = text.trim();
        let mut parser = Parser { text, depth: 0 };
        ensure!(parser.takes("$"), "it must start with $");
        let segments = parser.segments()?;
        ensure!(parser.text.is_empty(), "unexpected {}", parser.near());
        Ok(Self(Query {
            root: true,
            segments,
        }))
    }
    /// Whether it can only select one value.
    pub fn is_definite(&self) -> bool {
        self.0.is_singular()
    }
    /// The selected values in the order of the document.
    pub fn select<'a>(&self, root: &'a Value) -> Result<Vec<&'a Value>> {
        let work = Work {
            root,
            left: Cell::new(FREE),
            measured: Cell::new(false),
        };
        work.query(&self.0, root)
    }
}
impl Query {
    fn is_singular(&self) -> bool {
        self.segments.iter().all(|segment| {
            let one = matches!(
                segment.selectors[..],
                [Selector::Name(_) | Selector::Index(_)]
            );
            one && !segment.deep
        })
    }
}

struct Parser<'a> {
    /// What is left.
    text: &'a str,
    depth: usize,
}
impl<'a> Parser<'a> {
    fn near(&self) -> String {
        match self.text.chars().take(16).collect::<String>() {
            rest if rest.is_empty() => "end".into(),
            rest => format!("\"{rest}\""),
        }
    }
    fn space(&mut self) {
        self.text = self.text.trim_start();
    }
    fn takes(&mut self, token: &str) -> bool {
        self.space();
        let rest = self.text.strip_prefix(token);
        self.text = rest.unwrap_or(self.text);
        rest.is_some()
    }
    fn needs(&mut self, token: &str) -> Result<()> {
        ensure!(
            self.takes(token),
            "expected {token} and not {}",
            self.near()
        );
        Ok(())
    }
    fn next_is(&mut self, token: &str) -> bool {
        self.space();
        self.text.starts_with(token)
    }
    /// The longest begin whose characters are like that.
    fn run(&mut self, is: impl Fn(char) -> bool) -> &'a str {
        let end = self.text.find(|c| !is(c)).unwrap_or(self.text.len());
        let (run, rest) = self.text.split_at(end);
        self.text = rest;
        run
    }
    fn inside<T>(&mut self, read: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.depth += 1;
        ensure!(self.depth <= DEEPEST, "it is nested too deep");
        let inner = read(self);
        self.depth -= 1;
        inner
    }

    fn segments(&mut self) -> Result<Vec<Segment>> {
        let mut segments = vec![];
        loop {
            let deep = self.takes("..");
            let selectors = if self.takes("[") {
                self.selectors()?
            } else if deep || self.takes(".") {
                match self.text.strip_prefix('*') {
                    Some(rest) => {
                        self.text = rest;
                        vec![Selector::Every]
                    }
                    None => vec![Selector::Name(self.name()?)],
                }
            } else {
                return Ok(segments);
            };
            segments.push(Segment { deep, selectors });
        }
    }
    /// Like TypeScript, also with `$` and `-`.
    fn name(&mut self) -> Result<String> {
        let first = |c: char| c.is_ascii_alphabetic() || "_$".contains(c) || !c.is_ascii();
        ensure!(
            self.text.starts_with(first),
            "expected a name and not {}",
            self.near()
        );
        Ok(self
            .run(|c| first(c) || c.is_ascii_digit() || c == '-')
            .into())
    }
    /// The rest of `[a, b]`.
    fn selectors(&mut self) -> Result<Vec<Selector>> {
        let mut selectors = vec![self.selector()?];
        while self.takes(",") {
            selectors.push(self.selector()?);
        }
        self.needs("]")?;
        Ok(selectors)
    }
    fn selector(&mut self) -> Result<Selector> {
        if self.takes("*") {
            return Ok(Selector::Every);
        }
        if self.takes("?") {
            return Ok(Selector::Filter(self.inside(Self::any)?));
        }
        if self.next_is("'") || self.next_is("\"") {
            return Ok(Selector::Name(self.string()?));
        }
        // An older way to count from the end.
        if self.takes("(") {
            self.needs("@")?;
            self.needs(".length")?;
            self.needs("-")?;
            let back = self.integer()?;
            let back = back.filter(|back| *back >= 0);
            let Some(back) = back else {
                bail!("expected a number and not {}", self.near());
            };
            self.needs(")")?;
            // No item is after the last one.
            let index = if back == 0 { i64::MAX } else { -back };
            return Ok(Selector::Index(index));
        }
        let start = self.integer()?;
        if !self.takes(":") {
            return match start {
                Some(index) => Ok(Selector::Index(index)),
                None => bail!("expected a selector and not {}", self.near()),
            };
        }
        let end = self.integer()?;
        let step = match self.takes(":") {
            true => self.integer()?,
            false => None,
        };
        Ok(Selector::Slice(start, end, step.unwrap_or(1)))
    }
    fn integer(&mut self) -> Result<Option<i64>> {
        self.space();
        let digits = self.run(|c| c.is_ascii_digit() || c == '-');
        Ok(match digits {
            "" => None,
            digits => {
                let number: i64 = digits.parse()?;
                ensure!(number.to_string() == digits, "{digits} is no index");
                Some(number)
            }
        })
    }
    fn string(&mut self) -> Result<String> {
        self.space();
        ensure!(
            self.text.starts_with(['\'', '"']),
            "expected a text in quotes and not {}",
            self.near()
        );
        let mut chars = self.text.char_indices();
        let quote = chars.next().map(|(_, quote)| quote);
        // The same text for the parser of JSON.
        let mut json = String::from('"');
        while let Some((at, c)) = chars.next() {
            match c {
                _ if Some(c) == quote => {
                    self.text = &self.text[at + c.len_utf8()..];
                    json.push('"');
                    return Ok(serde_json::from_str(&json)?);
                }
                '\\' => match chars.next() {
                    Some((_, '\'')) if quote == Some('\'') => json.push('\''),
                    Some((_, escaped)) => json.extend(['\\', escaped]),
                    None => break,
                },
                '"' => json.push_str("\\\""),
                c => json.push(c),
            }
        }
        bail!("a text has no end")
    }

    fn any(&mut self) -> Result<Test> {
        let mut tests = vec![self.all()?];
        while self.takes("||") {
            tests.push(self.all()?);
        }
        Ok(match tests.len() {
            1 => tests.remove(0),
            _ => Test::Any(tests),
        })
    }
    fn all(&mut self) -> Result<Test> {
        let mut tests = vec![self.test()?];
        while self.takes("&&") {
            tests.push(self.test()?);
        }
        Ok(match tests.len() {
            1 => tests.remove(0),
            _ => Test::All(tests),
        })
    }
    fn test(&mut self) -> Result<Test> {
        if self.takes("!") {
            let whole = self.next_is("(");
            let test = self.inside(Self::test)?;
            ensure!(
                whole || !matches!(test, Test::Compare(..)),
                "a comparison after ! needs brackets"
            );
            return Ok(Test::Not(Box::new(test)));
        }
        if self.takes("(") {
            let test = self.inside(Self::any)?;
            self.needs(")")?;
            return Ok(test);
        }
        for (name, whole) in [("match(", true), ("search(", false)] {
            if self.takes(name) {
                let text = self.inside(Self::operand)?;
                self.needs(",")?;
                let pattern = self.string()?;
                self.needs(")")?;
                let pattern = match whole {
                    true => format!("^(?:{pattern})$"),
                    false => pattern,
                };
                let states = states(&regex_syntax::parse(&pattern)?);
                // A dot stops at both ends of a line, as in the standard.
                let pattern = RegexBuilder::new(&pattern)
                    .crlf(true)
                    .size_limit(PATTERN)
                    .dfa_size_limit(PATTERN)
                    .build()?;
                return Ok(Test::Matches(text, pattern, states));
            }
        }
        if let Some(query) = self.query()? {
            return Ok(match self.order() {
                Some(order) => Test::Compare(only(query)?, order, self.operand()?),
                None => Test::Exists(query),
            });
        }
        let left = self.operand()?;
        let Some(order) = self.order() else {
            bail!("expected a comparison and not {}", self.near());
        };
        Ok(Test::Compare(left, order, self.operand()?))
    }
    fn order(&mut self) -> Option<Order> {
        // The longer ones first.
        let orders = [
            ("==", Order::Equal),
            ("!=", Order::NotEqual),
            ("<=", Order::AtMost),
            (">=", Order::AtLeast),
            ("<", Order::Less),
            (">", Order::More),
        ];
        let mut orders = orders.into_iter();
        orders.find_map(|(token, order)| self.takes(token).then_some(order))
    }
    fn query(&mut self) -> Result<Option<Query>> {
        let root = self.takes("$");
        if !root && !self.takes("@") {
            return Ok(None);
        }
        let segments = self.segments()?;
        Ok(Some(Query { root, segments }))
    }
    fn nodes(&mut self) -> Result<Query> {
        match self.query()? {
            Some(query) => Ok(query),
            None => bail!("expected a query and not {}", self.near()),
        }
    }
    fn operand(&mut self) -> Result<Operand> {
        if let Some(query) = self.query()? {
            return only(query);
        }
        if self.next_is("'") || self.next_is("\"") {
            return Ok(Operand::Literal(self.string()?.into()));
        }
        let call = if self.takes("length(") {
            Operand::Length(Box::new(self.inside(Self::operand)?))
        } else if self.takes("count(") {
            Operand::Count(self.inside(Self::nodes)?)
        } else if self.takes("value(") {
            Operand::Only(self.inside(Self::nodes)?)
        } else {
            let literal = self.run(|c| c.is_ascii_alphanumeric() || "+-.".contains(c));
            let literal = serde_json::from_str::<Value>(literal);
            return match literal {
                Ok(literal) => Ok(Operand::Literal(literal)),
                Err(_) => bail!("unexpected value before {}", self.near()),
            };
        };
        self.needs(")")?;
        Ok(call)
    }
}
fn only(query: Query) -> Result<Operand> {
    ensure!(
        query.is_singular(),
        "a comparison needs a query for one value"
    );
    Ok(Operand::Only(query))
}

/// The places in a pattern where a search can be at the same time.
fn states(pattern: &Hir) -> usize {
    let sum = |parts: &[Hir]| parts.iter().map(states).fold(1, usize::saturating_add);
    match pattern.kind() {
        HirKind::Empty | HirKind::Look(_) | HirKind::Class(_) => 1,
        HirKind::Literal(text) => text.0.len(),
        HirKind::Capture(group) => states(&group.sub),
        HirKind::Concat(parts) | HirKind::Alternation(parts) => sum(parts),
        HirKind::Repetition(part) => {
            let times = part.max.unwrap_or(part.min).max(1);
            states(&part.sub).saturating_mul(times as usize)
        }
    }
}

/// The steps to look at all of a value once.
fn size(value: &Value) -> usize {
    1 + match value {
        Value::String(text) => text.len() / TEXT,
        Value::Array(items) => items.iter().map(size).sum(),
        Value::Object(fields) => {
            let field = |(name, value): (&String, _)| name.len() / TEXT + size(value);
            fields.iter().map(field).sum()
        }
        _ => 0,
    }
}

struct Work<'a> {
    root: &'a Value,
    left: Cell<usize>,
    /// Whether the size of the root is in `left`. Most queries need no look at it.
    measured: Cell<bool>,
}
impl<'a> Work<'a> {
    fn spend(&self, steps: usize) -> Result<()> {
        if self.left.get() < steps && !self.measured.replace(true) {
            let more = size(self.root).saturating_mul(PASSES);
            self.left.set(self.left.get().saturating_add(more));
        }
        let left = self.left.get().checked_sub(steps);
        let Some(left) = left else {
            bail!("filter too complex: it needs too many steps for this value");
        };
        self.left.set(left);
        Ok(())
    }
    fn query(&self, query: &Query, current: &'a Value) -> Result<Vec<&'a Value>> {
        let mut values = vec![if query.root { self.root } else { current }];
        for segment in &query.segments {
            let mut next = vec![];
            for value in values {
                self.segment(segment, value, &mut next)?;
            }
            values = next;
        }
        Ok(values)
    }
    fn segment(
        &self,
        segment: &Segment,
        value: &'a Value,
        found: &mut Vec<&'a Value>,
    ) -> Result<()> {
        for selector in &segment.selectors {
            self.spend(1)?;
            self.selector(selector, value, found)?;
        }
        if segment.deep {
            for child in children(value) {
                self.spend(1)?;
                self.segment(segment, child, found)?;
            }
        }
        Ok(())
    }
    fn selector(
        &self,
        selector: &Selector,
        value: &'a Value,
        found: &mut Vec<&'a Value>,
    ) -> Result<()> {
        match selector {
            Selector::Name(name) => {
                found.extend(value.as_object().and_then(|fields| fields.get(name)))
            }
            Selector::Index(index) => {
                let items = value.as_array().map_or(&[][..], Vec::as_slice);
                let at = usize::try_from(place(*index, items.len())).ok();
                found.extend(at.and_then(|at| items.get(at)));
            }
            Selector::Every => {
                for child in children(value) {
                    self.spend(1)?;
                    found.push(child);
                }
            }
            Selector::Slice(start, end, step) => {
                let items = value.as_array().map_or(&[][..], Vec::as_slice);
                for at in slice(*start, *end, *step, items.len()) {
                    self.spend(1)?;
                    found.push(&items[at]);
                }
            }
            Selector::Filter(test) => {
                for child in children(value) {
                    self.spend(1)?;
                    if self.test(test, child)? {
                        found.push(child);
                    }
                }
            }
        }
        Ok(())
    }
    fn test(&self, test: &Test, current: &'a Value) -> Result<bool> {
        self.spend(1)?;
        Ok(match test {
            Test::Any(tests) => {
                for test in tests {
                    if self.test(test, current)? {
                        return Ok(true);
                    }
                }
                false
            }
            Test::All(tests) => {
                for test in tests {
                    if !self.test(test, current)? {
                        return Ok(false);
                    }
                }
                true
            }
            Test::Not(test) => !self.test(test, current)?,
            Test::Exists(query) => !self.query(query, current)?.is_empty(),
            Test::Compare(left, order, right) => {
                let left = self.operand(left, current)?;
                let right = self.operand(right, current)?;
                self.compare(left, *order, right)?
            }
            Test::Matches(text, pattern, states) => match self.operand(text, current)? {
                Given::Known(Value::String(text)) => {
                    self.spend(text.len().saturating_mul(*states) / PATTERN_TEXT)?;
                    pattern.is_match(text)
                }
                _ => false,
            },
        })
    }
    fn operand<'b>(&self, operand: &'b Operand, current: &'a Value) -> Result<Given<'b>>
    where
        'a: 'b,
    {
        let number = |number: usize| Given::Made(number.into());
        Ok(match operand {
            Operand::Literal(value) => Given::Known(value),
            Operand::Only(query) => match self.query(query, current)?[..] {
                [value] => Given::Known(value),
                _ => Given::Nothing,
            },
            Operand::Count(query) => number(self.query(query, current)?.len()),
            Operand::Length(operand) => match self.operand(operand, current)? {
                Given::Known(Value::String(text)) => {
                    self.spend(text.len() / TEXT)?;
                    number(text.chars().count())
                }
                Given::Known(Value::Array(items)) => number(items.len()),
                Given::Known(Value::Object(fields)) => number(fields.len()),
                _ => Given::Nothing,
            },
        })
    }
    fn compare(&self, left: Given, order: Order, right: Given) -> Result<bool> {
        let both_or_none = match (left.value(), right.value()) {
            (Some(left), Some(right)) => return self.order(left, order, right),
            (left, right) => left.is_none() && right.is_none(),
        };
        Ok(match order {
            Order::Equal | Order::AtMost | Order::AtLeast => both_or_none,
            Order::NotEqual => !both_or_none,
            Order::Less | Order::More => false,
        })
    }
    fn order(&self, left: &Value, order: Order, right: &Value) -> Result<bool> {
        Ok(match order {
            Order::Equal => self.equal(left, right)?,
            Order::NotEqual => !self.equal(left, right)?,
            Order::Less => self.less(left, right)?,
            Order::More => self.less(right, left)?,
            Order::AtMost => self.less(left, right)? || self.equal(left, right)?,
            Order::AtLeast => self.less(right, left)? || self.equal(left, right)?,
        })
    }
    fn less(&self, left: &Value, right: &Value) -> Result<bool> {
        Ok(match (left, right) {
            (Value::Number(left), Value::Number(right)) => left.as_f64() < right.as_f64(),
            (Value::String(left), Value::String(right)) => {
                self.spend(left.len().min(right.len()) / TEXT)?;
                left < right
            }
            _ => false,
        })
    }
    fn equal(&self, left: &Value, right: &Value) -> Result<bool> {
        self.spend(1)?;
        Ok(match (left, right) {
            (Value::Number(left), Value::Number(right)) => left.as_f64() == right.as_f64(),
            (Value::String(left), Value::String(right)) => {
                self.spend(left.len().min(right.len()) / TEXT)?;
                left == right
            }
            (Value::Array(left), Value::Array(right)) => {
                if left.len() != right.len() {
                    return Ok(false);
                }
                for (left, right) in left.iter().zip(right) {
                    if !self.equal(left, right)? {
                        return Ok(false);
                    }
                }
                true
            }
            (Value::Object(left), Value::Object(right)) => {
                if left.len() != right.len() {
                    return Ok(false);
                }
                for (name, left) in left {
                    self.spend(name.len() / TEXT)?;
                    match right.get(name) {
                        Some(right) if self.equal(left, right)? => {}
                        _ => return Ok(false),
                    }
                }
                true
            }
            (left, right) => left == right,
        })
    }
}
fn children(value: &Value) -> impl Iterator<Item = &Value> {
    let items = value.as_array().into_iter().flatten();
    let fields = value.as_object().into_iter().flat_map(|all| all.values());
    items.chain(fields)
}
/// The place of an index, which counts from the end if it is negative.
fn place(index: i64, length: usize) -> i64 {
    match index {
        0.. => index,
        _ => index.saturating_add(length as i64),
    }
}
fn slice(
    start: Option<i64>,
    end: Option<i64>,
    step: i64,
    length: usize,
) -> impl Iterator<Item = usize> {
    let most = length as i64;
    let within = |index: Option<i64>, usual: i64, least: i64, most: i64| {
        index.map_or(usual, |index| place(index, length).clamp(least, most))
    };
    let (mut at, end) = match step {
        0.. => (within(start, 0, 0, most), within(end, most, 0, most)),
        _ => (
            within(start, most - 1, -1, most - 1),
            within(end, -1, -1, most - 1),
        ),
    };
    std::iter::from_fn(move || {
        let inside = (step > 0 && at < end) || (step < 0 && at > end);
        let now = inside.then_some(at as usize);
        at = at.saturating_add(step);
        now
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::{Duration, Instant};

    fn ask(value: &Value, path: &str) -> Value {
        let path = Path::parse(path).unwrap_or_else(|error| panic!("{path}: {error}"));
        json!(path.select(value).unwrap())
    }

    /// The cases of the TypeScript helper, with the same answers.
    #[test]
    fn the_queries_of_typescript_have_its_answers() {
        let spec = json!({
            "modules": [
                {"name": "base", "operations": [
                    {"name": "SET_NAME", "scope": "global"},
                    {"name": "SET_ICON", "scope": "global"}
                ]},
                {"name": "items", "operations": [{"name": "ADD_ITEM", "scope": "local"}]}
            ],
            "versions": [1, 2, 3]
        });
        for (path, expected) in [
            ("$.modules[0].name", json!(["base"])),
            ("$['modules'][1]['name']", json!(["items"])),
            ("$.modules[*].name", json!(["base", "items"])),
            ("$.modules.*.name", json!(["base", "items"])),
            ("$.versions[-1]", json!([3])),
            ("$.versions[(@.length-2)]", json!([2])),
            ("$.versions[(@.length-0)]", json!([])),
            ("$.versions[0,2]", json!([1, 3])),
            (
                "$..operations[*].name",
                json!(["SET_NAME", "SET_ICON", "ADD_ITEM"]),
            ),
            (
                "$.modules[*].operations[?(@.scope=='local')].name",
                json!(["ADD_ITEM"]),
            ),
            ("$.modules[?(@.name=='none')].name", json!([])),
            (
                r#"$..operations[?(@.name != "SET_NAME")].name"#,
                json!(["SET_ICON", "ADD_ITEM"]),
            ),
            ("$.versions[?(@ > 1)]", json!([2, 3])),
            ("$.modules[?(@.operations)].name", json!(["base", "items"])),
            ("$.missing", json!([])),
        ] {
            assert_eq!(ask(&spec, path), expected, "{path}");
        }
    }

    #[test]
    fn the_rest_of_the_standard_works() {
        let value = json!({
            "wanted": "b",
            "items": [
                {"id": "a", "tags": ["x", "it's"], "done": false, "rank": 1},
                {"id": "b", "tags": [], "done": true, "rank": 2.0},
                {"id": "c", "tags": ["y"], "rank": null, "same": ["y"]}
            ],
            "numbers": [0, 1, 2, 3, 4, 5]
        });
        for (path, expected) in [
            ("$.items[?@.id == $.wanted].rank", json!([2.0])),
            ("$.items[?@.tags[?@ == 'x']].id", json!(["a"])),
            ("$.items[?@.tags == @.same].id", json!(["c"])),
            (r"$.items[?@.tags[1] == 'it\'s'].id", json!(["a"])),
            (
                "$.items[?@.done == false || @.rank == 2].id",
                json!(["a", "b"]),
            ),
            ("$.items[?@.rank > 0 && !(@.id == 'a')].id", json!(["b"])),
            ("$.items[?!@.done].id", json!(["c"])),
            ("$.items[?@.none == @.other].id", json!(["a", "b", "c"])),
            ("$.items[?@.none != 1 && @.none < 1]", json!([])),
            ("$.items[?length(@.tags) >= 1].id", json!(["a", "c"])),
            ("$.items[?count(@.tags[*]) == 2].id", json!(["a"])),
            ("$.items[?value(@.tags[*]) == 'y'].id", json!(["c"])),
            ("$.items[?match(@.id, '[ab]')].id", json!(["a", "b"])),
            ("$.items[? search( @.tags[1], \"t's\" ) ].id", json!(["a"])),
            ("$.numbers[1:3]", json!([1, 2])),
            ("$.numbers[-2:]", json!([4, 5])),
            ("$.numbers[4:0:-2]", json!([4, 2])),
            ("$.numbers[::-3]", json!([5, 2])),
            ("$.numbers[::0]", json!([])),
            ("$['items'][0]['id', \"rank\"]", json!(["a", 1])),
            (r#"$["wa\u006eted"]"#, json!(["b"])),
        ] {
            assert_eq!(ask(&value, path), expected, "{path}");
        }
        let long = format!("$.{}", "a".repeat(LONGEST));
        let deep = format!("$[?{}@.a{}]", "(".repeat(100), ")".repeat(100));
        for wrong in [
            "",
            "items",
            "$.items[0",
            "$.",
            "$[?(eval())]",
            "$[?@.a == ]",
            "$[?@.* == 1]",
            "$[?@.a = 1]",
            "$['a]",
            "$.a b",
            "$[?match(@.a, '(')]",
            "$[?!@.a == 1]",
            "$[01]",
            "$[-0]",
            "$[?search(@.a, xabcx)]",
            "$[?match(@.a, @.b)]",
            &long,
            &deep,
        ] {
            assert!(Path::parse(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn the_work_of_a_query_has_a_limit() {
        let list = json!({"global": {"items": Vec::from_iter(0..10_000)}});
        let twice = "[*,*]".repeat(4);
        for path in [
            "$..[?$.global.items[?$.global.items[*]]]",
            "$.global.items[?count($..*) == 1]",
            "$.global.items[?$.global == $.global]",
        ] {
            let started = Instant::now();
            let error = Path::parse(path).unwrap().select(&list).unwrap_err();
            assert!(error.to_string().contains("too complex"), "{path}");
            // It takes some milliseconds.
            assert!(started.elapsed() < Duration::from_secs(5), "{path}");
        }
        let nested = [[[[[[1; 10]; 10]; 10]; 10]; 10]; 2];
        let path = format!("$..[?$[?${twice}{twice}]]");
        assert!(Path::parse(&path).unwrap().select(&json!(nested)).is_err());
        // Each state of a pattern can need a look at each character.
        let texts = json!({"items": Vec::from_iter(0..100), "text": "ab".repeat(1_000)});
        for (count, fits) in [(5, true), (2_000, false)] {
            let path = format!("$.items[?search($.text, 'a[ab]{{{count}}}c')]");
            let found = Path::parse(&path).unwrap();
            assert_eq!(found.select(&texts).is_ok(), fits, "{count}");
        }
        let texts = json!(Vec::from_iter(
            (0..10_000).map(|n| format!("Task number {n}"))
        ));
        let named = ask(&texts, r"$[?match(@, '\\w+ [a-z]+ [0-9]{1,4}')]");
        assert_eq!(named.as_array().map(Vec::len), Some(10_000));
        // `\\w` has many ranges, so such a pattern needs much memory.
        let id = "0b7f9a52-7a43-4a4e-9a63-0c1df6b1a111";
        let ids = r"$[?match(@, '\\w{8}-\\w{4}-\\w{4}-\\w{4}-\\w{12}')]";
        assert_eq!(ask(&json!([id, "other"]), ids), json!([id]));
        // One look at each value is always fine, also at a long list or text.
        let large = json!({"items": Vec::from_iter(0..300_000), "text": "é".repeat(20_000_000)});
        assert_eq!(
            ask(&large, "$..[?@ == 299999 || @ == 'x']"),
            json!([299_999])
        );
        assert_eq!(
            ask(&large, "$[?length(@) == 20000000 && search(@, 'x')]"),
            json!([])
        );
    }
}
