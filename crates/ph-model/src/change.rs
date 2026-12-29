use crate::Value;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// What a reducer changed in a state. The host of the JavaScript models and a
/// WebAssembly model write it as JSON.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Change {
    /// Another value.
    #[serde(rename = "=")]
    Set(Value),
    /// The bytes from the first number on, as many as the second one, become
    /// this text.
    #[serde(rename = "s")]
    Text(usize, usize, String),
    /// The same for the elements of a list.
    #[serde(rename = "l")]
    List(usize, usize, Vec<Value>),
    /// Changes inside of some elements, in the order of the list.
    #[serde(rename = "a")]
    Each(Vec<(usize, Change)>),
    /// Changes of fields, and the names of those that are gone.
    #[serde(rename = "o")]
    Fields(BTreeMap<String, Change>, Vec<String>),
}

/// The shortest text that is worth a change of a part.
const LONG: usize = 256;
/// The most changes of elements that are not compared with a new list.
const FEW: usize = 8;

/// Whether both have the same JSON text. `==` takes `-0.0` for `0.0`.
fn same(one: &Value, other: &Value) -> bool {
    match (one, other) {
        (Value::Number(a), Value::Number(b)) => {
            let bits = |n: &serde_json::Number| n.as_f64().map(f64::to_bits);
            a == b && (!a.is_f64() || bits(a) == bits(b))
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            let equal = |(name, a): (&String, &Value)| b.get(name).is_some_and(|b| same(a, b));
            a.len() == b.len() && a.iter().all(equal)
        }
        _ => one == other,
    }
}

/// How much of the start and of the end is equal. They do not overlap.
fn ends<T>(one: &[T], other: &[T], equal: impl Fn(&T, &T) -> bool) -> (usize, usize) {
    let pairs = one.iter().zip(other);
    let start = pairs.take_while(|(a, b)| equal(a, b)).count();
    let pairs = one[start..].iter().rev().zip(other[start..].iter().rev());
    (start, pairs.take_while(|(a, b)| equal(a, b)).count())
}

fn text(before: &str, after: &str) -> Change {
    let (mut start, mut end) = ends(before.as_bytes(), after.as_bytes(), |a, b| a == b);
    while !before.is_char_boundary(start) {
        start -= 1;
    }
    while !before.is_char_boundary(before.len() - end) {
        end -= 1;
    }
    let added = &after[start..after.len() - end];
    Change::Text(start, before.len() - start - end, added.to_owned())
}

fn list(old: &[Value], new: &[Value]) -> Change {
    let (start, end) = ends(old, new, same);
    let added = new[start..new.len() - end].to_vec();
    Change::List(start, old.len() - start - end, added)
}

/// The bytes of this change as JSON.
fn length(change: &Change) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    match serde_json::to_writer(&mut count, change) {
        Ok(()) => count.0,
        Err(_) => usize::MAX,
    }
}

impl Change {
    /// What makes the second value out of the first one. `None` if both are the
    /// same.
    pub fn between(before: &Value, after: &Value) -> Option<Self> {
        Some(match (before, after) {
            (Value::Object(old), Value::Object(new)) => {
                let changes = new.iter().filter_map(|(name, value)| {
                    let change = match old.get(name) {
                        Some(before) => Self::between(before, value)?,
                        None => Self::Set(value.clone()),
                    };
                    Some((name.clone(), change))
                });
                let changes: BTreeMap<_, _> = changes.collect();
                let gone = old.keys().filter(|name| !new.contains_key(*name));
                let gone: Vec<_> = gone.cloned().collect();
                if changes.is_empty() && gone.is_empty() {
                    return None;
                }
                Self::Fields(changes, gone)
            }
            (Value::Array(old), Value::Array(new)) if old.len() == new.len() => {
                let pairs = old.iter().zip(new).enumerate();
                let changes = pairs.filter_map(|(n, (a, b))| Some((n, Self::between(a, b)?)));
                let changes: Vec<_> = changes.collect();
                if changes.is_empty() {
                    return None;
                }
                // A list that lost its first element changes everywhere.
                let part = (changes.len() > FEW).then(|| list(old, new));
                let each = Self::Each(changes);
                match part {
                    Some(part) if length(&part) < length(&each) => part,
                    _ => each,
                }
            }
            (Value::Array(old), Value::Array(new)) => list(old, new),
            (one, other) if same(one, other) => return None,
            (Value::String(old), Value::String(new)) if old.len().min(new.len()) >= LONG => {
                text(old, new)
            }
            _ => Self::Set(after.clone()),
        })
    }

    /// Change this value. `None` if this belongs to another one, which can have
    /// a part of the change then.
    pub fn apply(self, value: &mut Value) -> Option<()> {
        match (self, value) {
            (Self::Set(next), value) => *value = next,
            (Self::Text(start, removed, text), Value::String(value)) => {
                let end = start.checked_add(removed)?;
                value.get(start..end)?;
                value.replace_range(start..end, &text);
            }
            (Self::List(start, removed, added), Value::Array(items)) => {
                let end = start.checked_add(removed)?;
                items.get(start..end)?;
                items.splice(start..end, added);
            }
            (Self::Each(changes), Value::Array(items)) => {
                let mut next = 0;
                for (index, change) in changes {
                    // One change for each, so the work ends with the list.
                    if index < next {
                        return None;
                    }
                    change.apply(items.get_mut(index)?)?;
                    next = index + 1;
                }
            }
            (Self::Fields(fields, gone), Value::Object(value)) => {
                for (name, change) in fields {
                    match change {
                        Self::Set(next) => drop(value.insert(name, next)),
                        change => change.apply(value.get_mut(&name)?)?,
                    }
                }
                for name in gone {
                    value.remove(&name)?;
                }
            }
            _ => return None,
        }
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json;

    /// A value of a few kinds, so that two of them are often alike.
    fn value(random: &mut impl FnMut(usize) -> usize, depth: usize) -> Value {
        const NAMES: [&str; 4] = ["a", "é", "\"", ""];
        match random(if depth > 3 { 6 } else { 8 }) {
            0 => [Value::Null, json!(true), json!(false)][random(3)].clone(),
            1 => json!([1, -1, 0, 1_i64 << 60][random(4)]),
            2 => json!([1.0, 0.0, -0.0, 0.1][random(4)]),
            3 => json!(["", "1", "é"][random(3)]),
            4 | 5 => {
                let mut text = "süß ✅ ".repeat(40);
                let mut at = random(text.len());
                while !text.is_char_boundary(at) {
                    at -= 1;
                }
                text.insert_str(at, ["", "ß", "Ã", "✅✅"][random(4)]);
                json!(text)
            }
            6 => (0..random(5)).map(|_| value(random, depth + 1)).collect(),
            _ => {
                let fields = (0..random(4)).map(|n| {
                    let name = NAMES[(n + random(2)) % 4].to_owned();
                    (name, value(random, depth + 1))
                });
                Value::Object(fields.collect())
            }
        }
    }

    #[test]
    fn a_change_makes_the_second_state() {
        let mut seed = 7_u64;
        let mut random = |limit: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % limit as u64) as usize
        };
        for round in 0..20_000 {
            let before = value(&mut random, 0);
            let mut after = before.clone();
            match (&mut after, round % 4) {
                (Value::Array(items), 1..) => {
                    let at = random(items.len() + 1);
                    items.insert(at, value(&mut random, 2));
                }
                (Value::Object(fields), 1..) => {
                    fields.insert("a".into(), value(&mut random, 2));
                }
                (after, _) => *after = value(&mut random, 0),
            }
            let change = Change::between(&before, &after);
            let [one, two] = [&before, &after].map(Value::to_string);
            let same = one == two;
            assert_eq!(change.is_none(), same, "{before} {after}");
            let mut next = before.clone();
            if let Some(change) = change {
                let sent = serde_json::to_string(&change).unwrap();
                let got: Change = serde_json::from_str(&sent).unwrap();
                got.apply(&mut next).unwrap();
            }
            assert_eq!(next.to_string(), after.to_string());
        }
        // A small edit of a large state is small.
        let before = json!({"text":"é".repeat(1000),"list":vec![json!({"id":1});1000]});
        let mut after = before.clone();
        after["text"] = json!(format!("{}ê", "é".repeat(999)));
        after["list"][500]["id"] = json!(2);
        let change = Change::between(&before, &after).unwrap();
        let expected = json!({"o":[{
            "list":{"a":[[500,{"o":[{"id":{"=":2}},[]]}]]}, "text":{"s":[1998,2,"ê"]}
        },[]]});
        assert_eq!(json!(change), expected);

        // Each element is another one, and that is not longer than the list.
        let items = |from: usize| -> Vec<_> {
            let item = |n| json!({"id":n, "title":format!("title {n}"), "done":n % 2 == 0});
            (from..from + 300).map(item).collect()
        };
        let (before, after) = (json!(items(0)), json!(items(1)));
        let change = Change::between(&before, &after).unwrap();
        assert!(json!(change).to_string().len() < after.to_string().len() + 50);
        let mut next = before;
        change.apply(&mut next).unwrap();
        assert_eq!(next, after);
    }

    #[test]
    fn a_change_belongs_to_one_state() {
        let state = json!({"a":[1,2,3],"b":"süß und lang","c":{"d":1},"e":0});
        let change = |value: &Value| serde_json::from_value::<Change>(value.clone()).unwrap();
        let mut next = state.clone();
        let own = json!({"o":[{
            "a":{"l":[1,1,[7,8]]}, "b":{"s":[6,3,"&"]}, "c":{"o":[{"f":{"=":null}},["d"]]}
        },["e"]]});
        change(&own).apply(&mut next).unwrap();
        assert_eq!(next, json!({"a":[1,7,8,3],"b":"süß & lang","c":{"f":null}}));
        for other in [
            json!({"o":[{"a":{"l":[4,1,[]]}},[]]}),
            json!({"o":[{"b":{"s":[2,1,""]}},[]]}),
            json!({"o":[{"none":{"o":[{},[]]}},[]]}),
            json!({"a":[]}),
            json!({"o":[{"a":{"a":[[1,{"=":0}],[1,{"=":0}]]}},[]]}),
        ] {
            assert!(
                change(&other).apply(&mut state.clone()).is_none(),
                "{other}"
            );
        }
    }
}
