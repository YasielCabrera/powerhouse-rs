//! Data-only workflow expressions. No JavaScript execution or host globals.
use crate::{
    Failure, Step,
    conditions::asks_existence,
    ecma,
    redact::{unavailable, withheld},
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Value};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

/// Why an expression has no value.
#[derive(Debug)]
enum Mistake {
    /// The text of the expression has an error.
    Syntax(String),
    /// The value that a path names does not exist.
    Unresolved(String),
    /// The value exists, but nobody can read it any more.
    Unavailable(String),
}
impl Mistake {
    /// The name that TypeScript gives to this error.
    fn name(&self) -> &'static str {
        match self {
            Self::Syntax(_) => "ExpressionSyntaxError",
            Self::Unresolved(_) => "UnresolvedReferenceError",
            Self::Unavailable(_) => UNAVAILABLE_VALUE,
        }
    }
}
impl std::fmt::Display for Mistake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unresolved(path) => write!(f, "Unresolved reference {{{{{path}}}}}"),
            Self::Syntax(why) | Self::Unavailable(why) => f.write_str(why),
        }
    }
}
impl std::error::Error for Mistake {}
fn is_unresolved(error: &anyhow::Error) -> bool {
    matches!(error.downcast_ref(), Some(Mistake::Unresolved(_)))
}
/// The name of the error of a step that reads a value which is gone.
pub(crate) const UNAVAILABLE_VALUE: &str = "UnavailableValueError";

enum Part {
    Key(String),
    Index(usize),
}
enum Term {
    Path {
        parts: Vec<Part>,
        /// With `?`, a value that does not exist is null.
        optional: bool,
        source: String,
    },
    Text(String),
}
/// Reads the terms of an expression as `parseExpression` of TypeScript does.
struct Parser<'a> {
    source: &'a str,
    rest: &'a str,
}
impl<'a> Parser<'a> {
    fn terms(source: &'a str) -> Result<Vec<Term>> {
        let mut parser = Self {
            source,
            rest: source,
        };
        let mut terms = vec![parser.term()?];
        loop {
            parser.skip_space();
            if parser.rest.is_empty() {
                return Ok(terms);
            }
            if !parser.take("||") {
                return parser.fail("expected || or the end");
            }
            terms.push(parser.term()?);
        }
    }
    fn fail<T>(&self, detail: &str) -> Result<T> {
        let read = &self.source[..self.source.len() - self.rest.len()];
        let at = read.encode_utf16().count();
        bail!(Mistake::Syntax(format!(
            "Invalid expression {{{{{}}}}}: {detail} at position {at}",
            self.source
        )))
    }
    fn skip_space(&mut self) {
        self.rest = self.rest.trim_start_matches(ecma::is_space);
    }
    fn take(&mut self, token: &str) -> bool {
        let rest = self.rest.strip_prefix(token);
        self.rest = rest.unwrap_or(self.rest);
        rest.is_some()
    }
    /// The start of the text for which `belongs` is true.
    fn take_while(&mut self, belongs: impl Fn(char) -> bool) -> &'a str {
        let end = self.rest.find(|c| !belongs(c));
        let (found, rest) = self.rest.split_at(end.unwrap_or(self.rest.len()));
        self.rest = rest;
        found
    }
    /// A backslash only keeps the character after it, so `\n` is an `n`.
    fn quoted(&mut self) -> Result<Option<String>> {
        let mut chars = self.rest.char_indices();
        let Some((_, quote @ ('\'' | '"'))) = chars.next() else {
            return Ok(None);
        };
        let mut text = String::new();
        while let Some((at, c)) = chars.next() {
            if c == quote {
                self.rest = &self.rest[at + 1..];
                return Ok(Some(text));
            }
            match c {
                '\\' => text.extend(chars.next().map(|(_, c)| c)),
                c => text.push(c),
            }
        }
        self.fail("unterminated string")
    }
    fn name(&mut self) -> Result<Part> {
        let name = self.take_while(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '$'));
        if name.is_empty() {
            return self.fail("expected a name");
        }
        Ok(Part::Key(name.to_owned()))
    }
    fn term(&mut self) -> Result<Term> {
        self.skip_space();
        if let Some(text) = self.quoted()? {
            return Ok(Term::Text(text));
        }
        let start = self.rest;
        let mut parts = vec![self.name()?];
        loop {
            if parts.len() > 64 {
                return self.fail("the path is too deep");
            }
            if self.take(".") {
                parts.push(self.name()?);
            } else if self.take("[") {
                self.skip_space();
                parts.push(match self.quoted()? {
                    Some(key) => Part::Key(key),
                    None => match self.take_while(|c| c.is_ascii_digit()).parse() {
                        Ok(index) => Part::Index(index),
                        Err(_) => return self.fail("a bracket takes a quoted key or an index"),
                    },
                });
                self.skip_space();
                if !self.take("]") {
                    return self.fail("expected ]");
                }
            } else {
                break;
            }
        }
        let source = &start[..start.len() - self.rest.len()];
        self.skip_space();
        Ok(Term::Path {
            parts,
            optional: self.take("?"),
            source: source.to_owned(),
        })
    }
}
enum Segment<'a> {
    Text(&'a str),
    Expression(&'a str),
}
/// The text and the expressions of a template. A `\{{` is the text `{{`, and
/// so is one without its end. A `}}` in a quoted text does not end one.
fn segments(template: &str) -> Vec<Segment<'_>> {
    let mut found = vec![];
    let mut rest = template;
    let mut searched = 0;
    while let Some(open) = rest[searched..].find("{{").map(|at| at + searched) {
        if rest[..open].ends_with('\\') {
            found.push(Segment::Text(&rest[..open - 1]));
            rest = &rest[open..];
            searched = 2;
            continue;
        }
        let body = &rest[open + 2..];
        let Some(end) = end_of(body) else {
            break;
        };
        found.push(Segment::Text(&rest[..open]));
        found.push(Segment::Expression(&body[..end]));
        rest = &body[end + 2..];
        searched = 0;
    }
    found.push(Segment::Text(rest));
    found.retain(|segment| !matches!(segment, Segment::Text("")));
    found
}
fn end_of(body: &str) -> Option<usize> {
    let mut quote = None;
    let mut chars = body.char_indices();
    while let Some((at, c)) = chars.next() {
        match quote {
            Some(_) if c == '\\' => {
                chars.next();
            }
            Some(open) if c == open => quote = None,
            Some(_) => {}
            None if matches!(c, '\'' | '"') => quote = Some(c),
            None if body[at..].starts_with("}}") => return Some(at),
            None => {}
        }
    }
    None
}
/// What an object or a list of JavaScript has under this name. A list also has
/// its `length`, and a text has nothing.
fn member<'a>(value: &'a Value, part: &Part) -> Option<Cow<'a, Value>> {
    let found = match (value, part) {
        (Value::Array(items), Part::Key(key)) if key == "length" => {
            return Some(Cow::Owned(items.len().into()));
        }
        (Value::Array(items), Part::Key(key)) => {
            let index: usize = key.parse().ok()?;
            items.get(index).filter(|_| index.to_string() == *key)
        }
        (Value::Object(fields), Part::Index(index)) => fields.get(&index.to_string()),
        (value, Part::Key(key)) => value.get(key),
        (value, Part::Index(index)) => value.get(index),
    };
    found.map(Cow::Borrowed)
}
fn read<'a>(scope: &'a Value, path: &[Part]) -> Result<Option<Cow<'a, Value>>> {
    let mut current = Some(Cow::Borrowed(scope));
    for part in path {
        if let Some(why) = current.as_deref().and_then(withheld) {
            bail!(Mistake::Unavailable(why.into()));
        }
        current = match current {
            Some(Cow::Borrowed(value)) => member(value, part),
            // Only a length, and a number has no parts.
            _ => None,
        };
    }
    if let Some(why) = current.as_deref().and_then(unavailable) {
        bail!(Mistake::Unavailable(why.into()));
    }
    Ok(current)
}
/// What the expressions of a block read from the blocks before it.
#[derive(Default)]
pub(crate) struct References {
    pub trigger: bool,
    /// `{{steps}}` reads every step before this one.
    pub every_step: bool,
    /// For each key of a step the fields, or `*` for the whole step.
    pub steps: BTreeMap<String, BTreeSet<String>>,
}
impl References {
    /// An expression with a mistake reads nothing here. The step fails with it.
    pub fn of(config: &Value) -> Self {
        let mut found = Self::default();
        found.collect(config);
        found
    }
    fn collect(&mut self, value: &Value) {
        match value {
            Value::Array(items) => items.iter().for_each(|item| self.collect(item)),
            Value::Object(map) => map.values().for_each(|item| self.collect(item)),
            Value::String(text) => self.scan(text),
            _ => {}
        }
    }
    fn scan(&mut self, text: &str) {
        for segment in segments(text) {
            let Segment::Expression(code) = segment else {
                continue;
            };
            for term in Parser::terms(code).unwrap_or_default() {
                let Term::Path { parts, .. } = term else {
                    continue;
                };
                let mut path = parts.into_iter().map(|part| match part {
                    Part::Key(key) => key,
                    Part::Index(index) => index.to_string(),
                });
                match path.next().as_deref() {
                    Some("trigger") => self.trigger = true,
                    Some("steps") => match path.next() {
                        Some(key) => {
                            let field = path.next().unwrap_or_else(|| "*".into());
                            self.steps.entry(key).or_default().insert(field);
                        }
                        None => self.every_step = true,
                    },
                    _ => {}
                }
            }
        }
    }
}
fn eval(scope: &Value, code: &str) -> Result<Value> {
    let mut missing = None;
    let mut found = Value::Null;
    for term in Parser::terms(code)? {
        missing = None;
        found = match term {
            Term::Text(text) => text.into(),
            Term::Path {
                parts,
                optional,
                source,
            } => match read(scope, &parts)? {
                Some(value) => value.into_owned(),
                None if optional => Value::Null,
                None => {
                    missing = Some(source);
                    continue;
                }
            },
        };
        if !found.is_null() && found != "" {
            return Ok(found);
        }
    }
    // Only the last one has to exist.
    match missing {
        Some(source) => bail!(Mistake::Unresolved(source)),
        None => Ok(found),
    }
}
fn template(scope: &Value, text: &str, limit: usize) -> Result<Value> {
    let segments = segments(text);
    let mut shown = segments.iter().filter(|segment| match segment {
        Segment::Text(text) => !ecma::trim(text).is_empty(),
        Segment::Expression(_) => true,
    });
    if let (Some(Segment::Expression(code)), None) = (shown.next(), shown.next()) {
        return eval(scope, code);
    }
    let mut out = String::new();
    for segment in segments {
        match segment {
            Segment::Text(text) => out.push_str(text),
            Segment::Expression(code) => match eval(scope, code)? {
                Value::String(text) => out.push_str(&text),
                Value::Null => {}
                value => out.push_str(&ecma::exact_json(&value)),
            },
        }
        ensure!(out.len() <= limit, "resolved input exceeds {limit} bytes");
    }
    Ok(Value::String(out))
}
/// Fails if the values of the result have more than `limit` bytes.
pub fn resolve(scope: &Value, config: &Value, limit: usize) -> Result<Value> {
    fn walk(
        scope: &Value,
        v: &Value,
        depth: usize,
        limit: usize,
        budget: &mut usize,
    ) -> Result<Value> {
        ensure!(depth < 60, "input too deep");
        Ok(match v {
            Value::Object(map) => Value::Object(
                map.iter()
                    .map(|(k, v)| Ok((k.clone(), walk(scope, v, depth + 1, limit, budget)?)))
                    .collect::<Result<_>>()?,
            ),
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|v| walk(scope, v, depth + 1, limit, budget))
                    .collect::<Result<_>>()?,
            ),
            _ => {
                let val = if let Some(s) = v.as_str() {
                    template(scope, s, limit)?
                } else {
                    v.clone()
                };
                *budget = budget
                    .checked_sub(serde_json::to_vec(&val)?.len())
                    .with_context(|| format!("resolved input exceeds {limit} bytes"))?;
                val
            }
        })
    }
    walk(scope, config, 0, limit, &mut { limit })
}
/// The configuration of a step with the values of its expressions. In a
/// condition that asks whether a value exists, that value can be missing.
pub(crate) fn step_input(
    scope: &Value,
    step: &Step,
    limit: usize,
) -> std::result::Result<Value, Failure> {
    let input = match &step.config {
        Value::Object(config) if step.is_core("branch") => resolve_condition(scope, config, limit),
        Value::Object(config)
            if step.is_core("router") && config.get("branches").is_some_and(Value::is_array) =>
        {
            resolve_router(scope, config, limit)
        }
        config => resolve(scope, config, limit),
    };
    input.map_err(|error| {
        // TypeScript has none of the limits, so their error has its own name.
        let name = error
            .downcast_ref()
            .map_or("ExpressionError", Mistake::name);
        Failure::new(name, error.to_string())
    })
}
fn resolve_router(scope: &Value, config: &Map<String, Value>, limit: usize) -> Result<Value> {
    let mut rest = config.clone();
    let branches = rest.remove("branches").unwrap_or_default();
    let mut input = resolve(scope, &Value::Object(rest), limit)?;
    let branches = branches.as_array().into_iter().flatten();
    input["branches"] = branches
        .map(|branch| match branch {
            Value::Object(branch) => resolve_condition(scope, branch, limit),
            branch => resolve(scope, branch, limit),
        })
        .collect::<Result<_>>()?;
    Ok(input)
}
fn resolve_condition(scope: &Value, config: &Map<String, Value>, limit: usize) -> Result<Value> {
    let mut rest = config.clone();
    let operator = resolve(scope, config.get("operator").unwrap_or(&Value::Null), limit)?;
    let left = rest.remove("left").filter(|_| asks_existence(&operator));
    let Some(left) = left else {
        return resolve(scope, &Value::Object(config.clone()), limit);
    };
    let mut input = resolve(scope, &Value::Object(rest), limit)?;
    match resolve(scope, &left, limit) {
        Ok(value) => input["left"] = value,
        Err(error) if is_unresolved(&error) => {}
        Err(error) => return Err(error),
    }
    Ok(input)
}
/// For the text of a condition, which names only small values.
const LIMIT: usize = 1024 * 1024;
pub fn condition(scope: &Value, s: &str) -> Result<bool> {
    let v = template(scope, s, LIMIT)?;
    Ok(!v.is_null()
        && v != false
        && v.as_f64() != Some(0.)
        && !matches!(v.as_str(), Some("" | "false" | "0")))
}
#[test]
fn template_rules() -> Result<()> {
    use serde_json::json;
    let s = json!({"trigger":{"payload":{"items":[{"a.b":4}]}},"variables":{"n":null,"empty":"","flag":false}});
    let refs = json!([
        r#" {{trigger.payload.items[0]["a.b"]}} "#,
        r"hello \{{name}}",
        "{{variables.flag || 'ok'}}",
        "{{missing?}}",
        "{{x || variables.empty || 'a||b'}}",
        "raw {{variables.n}}"
    ]);
    assert_eq!(
        resolve(&s, &refs, LIMIT)?,
        json!([4, "hello {{name}}", false, null, "a||b", "raw "])
    );
    assert!(resolve(&s, &json!("{{x}}"), LIMIT).is_err());
    assert!(!condition(&s, "{{variables.flag}}")?);
    Ok(())
}
#[test]
fn a_text_and_a_path_read_values_as_in_javascript() -> Result<()> {
    use serde_json::json;
    let scope = json!({"n":5.0,"id":1_234_567_890_123_456_789_u64,"big":1e21,"half":0.5,"list":[7,{"n":2.0}],
        "map":{"0":"zero","length":"own"},"text":"four"});
    let cases = [
        ("n: {{n}}", json!("n: 5")),
        ("{{big}} {{half}}", json!("1e+21 0.5")),
        ("id {{id}}", json!("id 1234567890123456789")),
        ("{{list}}!", json!(r#"[7,{"n":2}]!"#)),
        ("{{list.length}}", json!(2)),
        ("{{list['length']}} items", json!("2 items")),
        ("{{list.0}} {{list.1.n}}", json!("7 2")),
        ("{{map[0]}} {{map.length}}", json!("zero own")),
    ];
    for (text, value) in cases {
        assert_eq!(resolve(&scope, &json!(text), LIMIT)?, value, "{text}");
    }
    // Alone, the expression is the value itself.
    assert_eq!(resolve(&scope, &json!("{{list}}"), LIMIT)?, scope["list"]);
    for text in [
        "{{list.00}}",
        "{{list.2}}",
        "{{list.length.x}}",
        "{{text.length}}",
        "{{text[0]}}",
    ] {
        let error = resolve(&scope, &json!(text), LIMIT).unwrap_err();
        assert!(is_unresolved(&error), "{text}: {error}");
    }
    Ok(())
}
/// Each value is the result of `resolveExpressions` of TypeScript.
#[test]
fn quoted_texts_are_read_as_in_typescript() -> Result<()> {
    use serde_json::json;
    let scope = json!({"empty":"","n":5,"o":{"a}}b":1,"it's":2,"n":3,"a||b":4}});
    let cases = [
        (r"{{'a\nb\tc\rd'}}", json!("anbtcrd")),
        (r"{{'\u0041\x41\0'}}", json!("u0041x410")),
        ("{{'a\nb'}}", json!("a\nb")),
        (r#"{{'it\'s' || "x"}}"#, json!("it's")),
        (r#"{{"say \"hi\" \\ 'x'"}}"#, json!(r#"say "hi" \ 'x'"#)),
        ("{{'\\\u{1f600}'}}", json!("\u{1f600}")),
        ("{{'}}'}}", json!("}}")),
        ("<{{empty || '}} {{'}}>", json!("<}} {{>")),
        (r"{{'\'}}'}} end", json!("'}} end")),
        ("{{o['a}}b']}}", json!(1)),
        (r"{{ o[ 'it\'s' ] }}", json!(2)),
        (r"{{o['\n']}}", json!(3)),
        ("{{o['a||b']}}", json!(4)),
        ("{{''}}", json!("")),
        // Without an end it is text.
        ("a {{ b", json!("a {{ b")),
        ("{{n}} {{'}}", json!("5 {{'}}")),
        (r"{{n\'}}", json!(r"{{n\'}}")),
        (r"\{{n}} {{n", json!("{{n}} {{n")),
        (r"\{{{{n}}", json!("{{5")),
        // Two expressions are a text, also when the first one is empty.
        ("{{empty}}{{n}}", json!("5")),
        ("\u{feff}{{n}}\u{a0}", json!(5)),
    ];
    for (text, value) in cases {
        let found = resolve(&scope, &json!(text), LIMIT);
        assert_eq!(found.with_context(|| text.to_owned())?, value, "{text}");
    }
    for text in [
        r"{{\'n'}}'}}",
        "{{'a' 'b'}}",
        "{{'a'?}}",
        "{{'a' || }}",
        "{{o['n'}}",
        "{{o[+1]}}",
        "{{}}",
    ] {
        let error = resolve(&scope, &json!(text), LIMIT)
            .unwrap_err()
            .to_string();
        assert!(
            error.starts_with("Invalid expression {{"),
            "{text}: {error}"
        );
    }
    Ok(())
}
#[test]
fn the_references_of_a_step() {
    use serde_json::json;
    let config = json!({"a":"{{trigger.payload.id}} and \\{{steps.no}}",
        "b":["{{steps.one.output.x || steps['two words'].error?}}"],"c":"{{steps.three}}",
        "d":"{{steps.broken","quoted":"{{'}}' || steps.four.output}}","e":"{{'steps.text'}} {{variables.steps}}"});
    let found = References::of(&config);
    assert!(found.trigger && !found.every_step);
    assert_eq!(
        json!(found.steps),
        json!({"four":["output"],"one":["output"],"three":["*"],"two words":["error"]})
    );
    assert!(References::of(&json!("{{ steps }}")).every_step);
}
