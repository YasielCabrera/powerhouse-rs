use serde::Serialize;
use serde_json::Value;
use std::io;

/// How much memory a JSON text needs as a value, for hosts that have little of
/// it. The text alone does not tell it: a list of a million small numbers has
/// 2 MB as text and many times as much in the memory. So each value counts for
/// 32 bytes more, and each object for 320.
#[derive(Clone, Copy, Debug, Default)]
pub struct Weight {
    bytes: usize,
    values: usize,
    in_string: bool,
    escaped: bool,
}
impl Weight {
    /// What one value counts for, next to its bytes.
    pub const VALUE: usize = 32;
    /// The same for an object. The map for its fields has room for some of them
    /// from the start.
    pub const OBJECT: usize = 10 * Self::VALUE;

    /// The weight of a complete text.
    pub fn of(text: &[u8]) -> Self {
        let mut weight = Self::default();
        weight.add(text);
        weight
    }
    /// The weight of a value, without a copy of its text.
    pub fn measure(value: &impl Serialize) -> serde_json::Result<Self> {
        let mut weight = Self::default();
        serde_json::to_writer(&mut weight, value)?;
        Ok(weight)
    }
    /// What a value leaves of this limit, or nothing if it weighs more. This does
    /// not write the text, so numbers and escaped characters count only about as
    /// much as in `total`.
    pub fn leaves(value: &Value, limit: usize) -> Option<usize> {
        // Each item has a comma or bracket, and each name two quotes and a colon.
        let items = |count: usize| count.max(1) * (Self::VALUE + 1) + 1;
        match value {
            Value::Null | Value::Bool(_) | Value::Number(_) => limit.checked_sub(4),
            Value::String(text) => limit.checked_sub(text.len() + 2),
            Value::Array(all) => {
                let limit = limit.checked_sub(items(all.len()))?;
                all.iter()
                    .try_fold(limit, |limit, one| Self::leaves(one, limit))
            }
            Value::Object(all) => {
                let own = items(all.len()) + Self::OBJECT - Self::VALUE;
                let limit = limit.checked_sub(own)?;
                all.iter().try_fold(limit, |limit, (name, one)| {
                    Self::leaves(one, limit.checked_sub(name.len() + 3)?)
                })
            }
        }
    }
    /// The next part of the text.
    pub fn add(&mut self, part: &[u8]) {
        self.bytes += part.len();
        for byte in part {
            match byte {
                _ if self.escaped => self.escaped = false,
                b'\\' if self.in_string => self.escaped = true,
                b'"' => self.in_string = !self.in_string,
                // Each list, and all items of a list or an object but the first.
                b',' | b'[' if !self.in_string => self.values += 1,
                b'{' if !self.in_string => self.values += Self::OBJECT / Self::VALUE,
                _ => {}
            }
        }
    }
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn total(&self) -> usize {
        self.bytes + self.values * Self::VALUE
    }
}
impl io::Write for Weight {
    fn write(&mut self, part: &[u8]) -> io::Result<usize> {
        self.add(part);
        Ok(part.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const VALUE: usize = Weight::VALUE;
    const OBJECT: usize = Weight::OBJECT / VALUE;

    #[test]
    fn a_value_weighs_more_than_its_text() {
        for (text, values) in [
            (r#""a, [b] {c}""#, 0),
            (r#""a \", [""#, 0),
            (r#"["\\",1]"#, 2),
            (r#"{"a":[1,2],"b":{}}"#, 3 + 2 * OBJECT),
        ] {
            let whole = Weight::of(text.as_bytes());
            assert_eq!(whole.bytes(), text.len());
            assert_eq!(whole.total(), text.len() + values * VALUE, "{text}");
            let mut parts = Weight::default();
            text.bytes().for_each(|byte| parts.add(&[byte]));
            assert_eq!(parts.total(), whole.total(), "{text}");
        }
        let value = json!({"a": [1, 2, "x,"]});
        let measured = Weight::measure(&value).unwrap();
        let text = serde_json::to_vec(&value).unwrap();
        assert_eq!(measured.total(), Weight::of(&text).total());
        let value = json!({"a": ["x,", null, []], "b": {}, "c": [{"d": "é", "e": true}]});
        let total = Weight::measure(&value).unwrap().total();
        assert_eq!(Weight::leaves(&value, total), Some(0));
        assert_eq!(Weight::leaves(&value, total - 1), None);
    }
}
