use crate::Value;
use serde::Deserialize;
use std::collections::BTreeMap;

/// What a reducer changed in a state. The host of the JavaScript models writes
/// it as JSON.
#[derive(Clone, Debug, PartialEq, Deserialize)]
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
    /// Changes inside of some elements.
    #[serde(rename = "a")]
    Each(Vec<(usize, Change)>),
    /// Changes of fields, and the names of those that are gone.
    #[serde(rename = "o")]
    Fields(BTreeMap<String, Change>, Vec<String>),
}

impl Change {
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
                for (index, change) in changes {
                    change.apply(items.get_mut(index)?)?;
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
        ] {
            assert!(
                change(&other).apply(&mut state.clone()).is_none(),
                "{other}"
            );
        }
    }
}
