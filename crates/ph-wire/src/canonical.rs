//! The canonical JSON of RFC 8785, written directly to its target. The text is
//! the one of `serde_json_canonicalizer`, which copies each object once for
//! every level above it.
use serde_json::{Map, Number, Value};
use std::io::{self, Write};

/// JavaScript has every integer up to this one, so its text has all digits.
const EXACT: u64 = 1 << 53;

/// A value that is not in memory as one piece.
pub enum Canonical<'a> {
    Value(&'a Value),
    List(Vec<Canonical<'a>>),
    /// The names can be in any order. Each one is there once.
    Object(Vec<(&'a str, Canonical<'a>)>),
    /// A list with the canonical text of each item.
    Texts(Box<dyn Iterator<Item = &'a str> + 'a>),
}
impl<'a> From<&'a Value> for Canonical<'a> {
    fn from(value: &'a Value) -> Self {
        Self::Value(value)
    }
}
impl<'a> Canonical<'a> {
    /// The fields of an object, to add others that are elsewhere.
    pub fn fields(object: &'a Map<String, Value>) -> Vec<(&'a str, Self)> {
        let fields = object.iter();
        fields
            .map(|(name, value)| (name.as_str(), value.into()))
            .collect()
    }
    pub(crate) fn write(self, to: &mut impl Write) -> io::Result<()> {
        match self {
            Self::Value(value) => write(value, to),
            Self::List(items) => list(items, to, |item, to| item.write(to)),
            Self::Texts(items) => list(items, to, |item, to| to.write_all(item.as_bytes())),
            Self::Object(mut fields) => {
                fields.sort_by(|a, b| a.0.encode_utf16().cmp(b.0.encode_utf16()));
                object(fields, to, |value, to| value.write(to))
            }
        }
    }
}

/// The canonical text of a value.
pub fn canonical(value: &Value) -> io::Result<Vec<u8>> {
    let mut text = Vec::with_capacity(128);
    write(value, &mut text)?;
    Ok(text)
}

fn write(value: &Value, to: &mut impl Write) -> io::Result<()> {
    match value {
        Value::Null => to.write_all(b"null"),
        Value::Bool(true) => to.write_all(b"true"),
        Value::Bool(false) => to.write_all(b"false"),
        Value::Number(number) => write_number(number, to),
        Value::String(text) => write_text(text, to),
        Value::Array(items) => list(items, to, write),
        Value::Object(map) => {
            let names = || map.keys().map(|name| name.encode_utf16());
            // The map has the order of UTF-8. That of UTF-16 is another one
            // only for characters above U+FFFF.
            if names().is_sorted_by(|a, b| a.clone().le(b.clone())) {
                return object(map, to, write);
            }
            let mut fields: Vec<_> = map.iter().collect();
            fields.sort_by(|a, b| a.0.encode_utf16().cmp(b.0.encode_utf16()));
            object(fields, to, write)
        }
    }
}
fn list<T, W: Write>(
    items: impl IntoIterator<Item = T>,
    to: &mut W,
    write: impl Fn(T, &mut W) -> io::Result<()>,
) -> io::Result<()> {
    to.write_all(b"[")?;
    for (n, item) in items.into_iter().enumerate() {
        if n > 0 {
            to.write_all(b",")?;
        }
        write(item, to)?;
    }
    to.write_all(b"]")
}
fn object<N: AsRef<str>, T, W: Write>(
    fields: impl IntoIterator<Item = (N, T)>,
    to: &mut W,
    write: impl Fn(T, &mut W) -> io::Result<()>,
) -> io::Result<()> {
    to.write_all(b"{")?;
    for (n, (name, value)) in fields.into_iter().enumerate() {
        if n > 0 {
            to.write_all(b",")?;
        }
        write_text(name.as_ref(), to)?;
        to.write_all(b":")?;
        write(value, to)?;
    }
    to.write_all(b"}")
}
fn write_text(text: &str, to: &mut impl Write) -> io::Result<()> {
    Ok(serde_json::to_writer(to, text)?)
}
fn write_number(number: &Number, to: &mut impl Write) -> io::Result<()> {
    match number.as_i64() {
        Some(whole) if whole.unsigned_abs() <= EXACT => Ok(serde_json::to_writer(to, &whole)?),
        // The text of the other numbers is the difficult part of the standard.
        _ => Ok(serde_json_canonicalizer::to_writer(number, to)?),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The same numbers in each run.
    struct Random(u64);
    impl Random {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mixed = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            mixed ^ (mixed >> 31)
        }
        fn below(&mut self, sides: u64) -> u64 {
            self.next() % sides
        }
        fn text(&mut self) -> String {
            const PARTS: [&str; 20] = [
                "a",
                "b",
                "Z",
                "0",
                "\"",
                "\\",
                "/",
                "\n",
                "\u{0}",
                "\u{1f}",
                "\u{7f}",
                "\u{80}",
                "é",
                "\u{2028}",
                "\u{d7ff}",
                "\u{e000}",
                "\u{ffff}",
                "\u{10000}",
                "😀",
                "\u{10ffff}",
            ];
            (0..self.below(4))
                .map(|_| PARTS[self.below(20) as usize])
                .collect()
        }
        fn number(&mut self) -> Value {
            let bits = self.next();
            let size = self.below(64);
            match self.below(6) {
                0 => json!(bits >> size),
                1 => json!((bits >> size) as i64),
                2 => json!(-((bits >> 1 >> size) as i64)),
                3 => json!((1_u64 << 53).wrapping_add(self.below(5)).wrapping_sub(2)),
                4 => json!((self.below(2000) as f64 - 1000.0) / 8.0),
                // Null for the ones that JSON does not have.
                _ => json!(f64::from_bits(bits)),
            }
        }
        fn value(&mut self, depth: u64) -> Value {
            match self.below(if depth > 0 { 8 } else { 5 }) {
                0 => Value::Null,
                1 => json!(self.below(2) == 0),
                2 => json!(self.text()),
                3 | 4 => self.number(),
                5 => (0..self.below(4)).map(|_| self.value(depth - 1)).collect(),
                _ => {
                    let fields = (0..self.below(6)).map(|_| (self.text(), self.value(depth - 1)));
                    Value::Object(fields.collect())
                }
            }
        }
    }
    fn same(value: &Value) {
        let library = serde_json_canonicalizer::to_vec(value).unwrap();
        let (own, library) = (canonical(value).unwrap(), library);
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        assert_eq!(text(&own), text(&library));
    }

    #[test]
    fn the_text_is_the_one_of_the_library() {
        for value in [
            json!({}),
            json!([]),
            json!({"":{},"a":[[],{}]}),
            json!([-0.0, 0.0, 1e21, 1e20, 1e-7, 1e300, 5e-324, 0.1]),
            json!([u64::MAX, i64::MIN, i64::MAX, 9007199254740993_u64]),
            // UTF-16 has the emoji before the other one, and UTF-8 after it.
            json!({"\u{e000}":1,"😀":2,"a\u{ffff}":3,"a\u{10000}":4}),
        ] {
            same(&value);
        }
        let keys = json!({"\u{e000}":1,"😀":2});
        assert_eq!(
            canonical(&keys).unwrap(),
            "{\"😀\":2,\"\u{e000}\":1}".as_bytes()
        );
        let mut random = Random(5);
        for _ in 0..30_000 {
            same(&random.value(4));
        }
    }
    #[test]
    fn a_value_in_pieces_has_the_same_text() {
        let whole = json!({"😀":[1,{"b":2,"a":null}],"\u{e000}":{"x":[]},"c":[3.5,"d"]});
        let rest = json!({"\u{e000}":{"x":[]},"😀":[1,{"b":2,"a":null}]});
        let mut fields = Canonical::fields(rest.as_object().unwrap());
        fields.push((
            "c",
            Canonical::Texts(Box::new(["3.5", "\"d\""].into_iter())),
        ));
        let mut text = vec![];
        let pieces = vec![Canonical::Object(fields), Canonical::Value(&whole)];
        Canonical::List(pieces).write(&mut text).unwrap();
        let library = serde_json_canonicalizer::to_vec(&json!([whole, whole])).unwrap();
        assert_eq!(text, library);
    }
}
