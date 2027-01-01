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
    /// Only the bytes, which needs less time.
    pub fn bytes_of(value: &impl Serialize) -> serde_json::Result<usize> {
        struct Bytes(usize);
        impl io::Write for Bytes {
            fn write(&mut self, part: &[u8]) -> io::Result<usize> {
                self.0 += part.len();
                Ok(part.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut bytes = Bytes(0);
        serde_json::to_writer(&mut bytes, value)?;
        Ok(bytes.0)
    }
    /// The same as [`Self::measure`] for a value in the memory. It writes no
    /// text, so it needs a fraction of the time.
    pub fn of_value(value: &Value) -> Self {
        let mut weight = Self::default();
        weight.count(value);
        weight
    }
    fn count(&mut self, value: &Value) {
        match value {
            Value::Null => self.bytes += 4,
            Value::Bool(value) => self.bytes += if *value { 4 } else { 5 },
            Value::Number(number) => {
                let digits = |number: u64| number.checked_ilog10().unwrap_or(0) as usize + 1;
                self.bytes += match (number.as_u64(), number.as_i64()) {
                    (Some(number), _) => digits(number),
                    (_, Some(number)) => 1 + digits(number.unsigned_abs()),
                    _ => number.to_string().len(),
                };
            }
            Value::String(text) => self.bytes += quoted(text),
            Value::Array(items) => {
                // Each list, and all items but the first.
                self.values += items.len().max(1);
                self.bytes += items.len().max(1) + 1;
                items.iter().for_each(|item| self.count(item));
            }
            Value::Object(fields) => {
                self.values += Self::OBJECT / Self::VALUE + fields.len().saturating_sub(1);
                self.bytes += fields.len().max(1) + 1;
                for (name, value) in fields {
                    self.bytes += quoted(name) + 1;
                    self.count(value);
                }
            }
        }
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
/// The length of a text in JSON.
fn quoted(text: &str) -> usize {
    let more = |byte: u8| match byte {
        b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 1,
        0..0x20 => 5,
        _ => 0,
    };
    // Most blocks have no such byte, and then this is one comparison for many.
    let blocks = text.as_bytes().chunks(32).map(|block| {
        let plain = |plain, byte: &u8| plain & (*byte >= 0x20 && *byte != b'"' && *byte != b'\\');
        match block.iter().fold(true, plain) {
            true => 0,
            false => block.iter().map(|byte| more(*byte)).sum(),
        }
    });
    text.len() + 2 + blocks.sum::<usize>()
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

    #[test]
    fn a_value_in_the_memory_weighs_the_same() {
        let controls: String = (0..0x80_u8).map(char::from).collect();
        let numbers = json!([
            0,
            9,
            10,
            -1,
            -10,
            99,
            100,
            u64::MAX,
            i64::MIN,
            i64::MAX,
            0.0,
            -0.0,
            1.0,
            2.5,
            1e300,
            1e-7,
            123_456_789.125
        ]);
        for value in [
            json!(null),
            json!([true, false, null, [], [[]], {}, {"a": {}}]),
            json!({"": 1, "a\"b": "é\u{2028}😀", "c": ["[{,", "\\"], "d": {"e": 1, "f": [1, 2]}}),
            json!(format!("{}{controls}{}", "x".repeat(31), "y".repeat(70))),
            json!({controls: 1}),
            numbers,
        ] {
            let (ours, text) = (Weight::of_value(&value), Weight::measure(&value).unwrap());
            assert_eq!(ours.bytes(), text.bytes(), "{value}");
            assert_eq!(Weight::bytes_of(&value).unwrap(), text.bytes(), "{value}");
            assert_eq!(ours.total(), text.total(), "{value}");
        }
    }
}
