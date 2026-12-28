//! Compares a typed value with JSON without a copy of either.
use serde::ser::{self, Impossible, Serialize, Serializer};
use serde_json::{Map, Number, Value};
use std::{cell::Cell, fmt};

/// How the JSON of a typed value relates to the JSON that it was read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Likeness {
    /// They are the same.
    Same,
    /// Only some numbers have another form, such as `5.0` for `5`.
    Numbers,
    /// Something else differs, or this cannot be told without a copy.
    Different,
}

pub(crate) fn likeness(typed: &impl Serialize, raw: &Value) -> Likeness {
    let numbers = Cell::new(false);
    let numbers = &numbers;
    match typed.serialize(Against { raw, numbers }) {
        Ok(()) if numbers.get() => Likeness::Numbers,
        Ok(()) => Likeness::Same,
        Err(Different) => Likeness::Different,
    }
}

/// Whether a number of a typed value is the one of the JSON, such as the float
/// `5.0` for `5`. An integer is compared as an integer, because many large ones
/// are the same float.
pub(crate) fn one_number(raw: &Number, typed: &Number) -> bool {
    raw == typed || (typed.is_f64() && raw.as_f64() == typed.as_f64())
}

/// Whether a typed value is equal to the JSON apart from the form of its
/// numbers.
pub(crate) fn alike(raw: &Value, typed: &Value) -> bool {
    match (raw, typed) {
        (Value::Number(a), Value::Number(b)) => one_number(a, b),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| alike(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, a)| b.get(key).is_some_and(|b| alike(a, b)))
        }
        _ => raw == typed,
    }
}

#[derive(Debug)]
struct Different;
impl fmt::Display for Different {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("different")
    }
}
impl std::error::Error for Different {}
impl ser::Error for Different {
    fn custom<T: fmt::Display>(_: T) -> Self {
        Self
    }
}
type Result<T = ()> = std::result::Result<T, Different>;

fn same(is: bool) -> Result {
    if is { Ok(()) } else { Err(Different) }
}

/// Serializes into nothing, and fails at the first difference.
#[derive(Clone, Copy)]
struct Against<'a> {
    raw: &'a Value,
    numbers: &'a Cell<bool>,
}
impl<'a> Against<'a> {
    fn number(self, typed: Number) -> Result {
        same(self.raw == &Value::Number(typed))
    }
    fn list(self) -> Result<Items<'a>> {
        let items = self.raw.as_array().ok_or(Different)?.iter();
        Ok(Items {
            items,
            numbers: self.numbers,
        })
    }
    fn fields(self) -> Result<Fields<'a>> {
        let raw = self.raw.as_object().ok_or(Different)?;
        Ok(Fields {
            raw,
            left: raw.len(),
            next: None,
            numbers: self.numbers,
        })
    }
}

impl<'a> Serializer for Against<'a> {
    type Ok = ();
    type Error = Different;
    type SerializeSeq = Items<'a>;
    type SerializeTuple = Items<'a>;
    type SerializeTupleStruct = Items<'a>;
    type SerializeTupleVariant = Impossible<(), Different>;
    type SerializeMap = Fields<'a>;
    type SerializeStruct = Fields<'a>;
    type SerializeStructVariant = Impossible<(), Different>;

    fn serialize_bool(self, v: bool) -> Result {
        same(self.raw.as_bool() == Some(v))
    }
    fn serialize_i8(self, v: i8) -> Result {
        self.number(v.into())
    }
    fn serialize_i16(self, v: i16) -> Result {
        self.number(v.into())
    }
    fn serialize_i32(self, v: i32) -> Result {
        self.number(v.into())
    }
    fn serialize_i64(self, v: i64) -> Result {
        self.number(v.into())
    }
    fn serialize_u8(self, v: u8) -> Result {
        self.number(v.into())
    }
    fn serialize_u16(self, v: u16) -> Result {
        self.number(v.into())
    }
    fn serialize_u32(self, v: u32) -> Result {
        self.number(v.into())
    }
    fn serialize_u64(self, v: u64) -> Result {
        self.number(v.into())
    }
    fn serialize_f32(self, v: f32) -> Result {
        self.serialize_f64(v.into())
    }
    fn serialize_f64(self, v: f64) -> Result {
        // There is a negative zero, which equals the other one.
        if v == 0.0 || !self.raw.is_f64() {
            self.numbers.set(true);
        }
        same(self.raw.as_f64() == Some(v))
    }
    fn serialize_char(self, v: char) -> Result {
        self.serialize_str(v.encode_utf8(&mut [0; 4]))
    }
    fn serialize_str(self, v: &str) -> Result {
        same(self.raw.as_str() == Some(v))
    }
    fn serialize_bytes(self, _: &[u8]) -> Result {
        Err(Different)
    }
    fn serialize_none(self) -> Result {
        self.serialize_unit()
    }
    fn serialize_some<T: ?Sized + Serialize>(self, v: &T) -> Result {
        v.serialize(self)
    }
    fn serialize_unit(self) -> Result {
        same(self.raw.is_null())
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result {
        self.serialize_unit()
    }
    fn serialize_unit_variant(self, _: &'static str, _: u32, name: &'static str) -> Result {
        self.serialize_str(name)
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(self, _: &'static str, v: &T) -> Result {
        v.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result {
        Err(Different)
    }
    fn serialize_seq(self, _: Option<usize>) -> Result<Items<'a>> {
        self.list()
    }
    fn serialize_tuple(self, _: usize) -> Result<Items<'a>> {
        self.list()
    }
    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Items<'a>> {
        self.list()
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant> {
        Err(Different)
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Fields<'a>> {
        self.fields()
    }
    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Fields<'a>> {
        self.fields()
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant> {
        Err(Different)
    }
}

struct Items<'a> {
    items: std::slice::Iter<'a, Value>,
    numbers: &'a Cell<bool>,
}
impl Items<'_> {
    fn item(&mut self, v: &(impl ?Sized + Serialize)) -> Result {
        let raw = self.items.next().ok_or(Different)?;
        let numbers = self.numbers;
        v.serialize(Against { raw, numbers })
    }
    fn finish(self) -> Result {
        same(self.items.len() == 0)
    }
}
impl ser::SerializeSeq for Items<'_> {
    type Ok = ();
    type Error = Different;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, v: &T) -> Result {
        self.item(v)
    }
    fn end(self) -> Result {
        self.finish()
    }
}
impl ser::SerializeTuple for Items<'_> {
    type Ok = ();
    type Error = Different;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, v: &T) -> Result {
        self.item(v)
    }
    fn end(self) -> Result {
        self.finish()
    }
}
impl ser::SerializeTupleStruct for Items<'_> {
    type Ok = ();
    type Error = Different;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, v: &T) -> Result {
        self.item(v)
    }
    fn end(self) -> Result {
        self.finish()
    }
}

struct Fields<'a> {
    raw: &'a Map<String, Value>,
    /// How many fields the typed value did not name yet.
    left: usize,
    next: Option<&'a Value>,
    numbers: &'a Cell<bool>,
}
impl Fields<'_> {
    fn field(&mut self, key: &str, v: &(impl ?Sized + Serialize)) -> Result {
        let raw = self.raw.get(key).ok_or(Different)?;
        self.left = self.left.checked_sub(1).ok_or(Different)?;
        let numbers = self.numbers;
        v.serialize(Against { raw, numbers })
    }
    fn finish(self) -> Result {
        same(self.left == 0)
    }
}
impl ser::SerializeStruct for Fields<'_> {
    type Ok = ();
    type Error = Different;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, key: &'static str, v: &T) -> Result {
        self.field(key, v)
    }
    fn end(self) -> Result {
        self.finish()
    }
}
impl ser::SerializeMap for Fields<'_> {
    type Ok = ();
    type Error = Different;
    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result {
        // The key can be a number, which is a text in JSON.
        let key = match serde_json::to_value(key) {
            Ok(Value::String(key)) => key,
            Ok(Value::Number(key)) if !key.is_f64() => key.to_string(),
            _ => return Err(Different),
        };
        self.next = Some(self.raw.get(&key).ok_or(Different)?);
        self.left = self.left.checked_sub(1).ok_or(Different)?;
        Ok(())
    }
    fn serialize_value<T: ?Sized + Serialize>(&mut self, v: &T) -> Result {
        let raw = self.next.take().ok_or(Different)?;
        let numbers = self.numbers;
        v.serialize(Against { raw, numbers })
    }
    fn end(self) -> Result {
        self.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serialize;
    use serde_json::json;
    use std::collections::BTreeMap;

    #[derive(Serialize)]
    struct Item {
        id: &'static str,
        #[serde(skip_serializing_if = "Option::is_none")]
        note: Option<char>,
        points: f64,
        count: i32,
        tags: BTreeMap<u8, (bool, Option<()>)>,
        kind: Kind,
    }
    #[derive(Serialize)]
    #[serde(rename_all = "UPPERCASE")]
    enum Kind {
        Small,
        Sized(u8),
    }
    fn item() -> Item {
        Item {
            id: "a",
            note: None,
            points: 1.5,
            count: -2,
            tags: BTreeMap::from([(7, (true, None))]),
            kind: Kind::Small,
        }
    }
    fn raw() -> Value {
        json!({"id":"a","points":1.5,"count":-2,"tags":{"7":[true,null]},"kind":"SMALL"})
    }

    /// It has the answer of a comparison with a copy.
    #[test]
    fn a_typed_value_is_compared_as_its_copy() {
        let check = |typed: &Item, raw: &Value| {
            let copy = serde_json::to_value(typed).unwrap();
            let found = likeness(typed, raw);
            let expected = match (&copy == raw, alike(raw, &copy)) {
                (true, _) => Likeness::Same,
                (false, true) => Likeness::Numbers,
                (false, false) => Likeness::Different,
            };
            assert_eq!(found, expected, "{raw}");
            found
        };
        assert_eq!(check(&item(), &raw()), Likeness::Same);
        let whole = Item {
            points: 3.0,
            ..item()
        };
        let mut other = raw();
        other["points"] = json!(3);
        assert_eq!(check(&whole, &other), Likeness::Numbers);
        for (path, value) in [
            ("/id", json!("b")),
            ("/id", json!(1)),
            ("/points", json!(1.25)),
            ("/count", json!(2)),
            ("/count", json!("-2")),
            ("/tags", json!({})),
            ("/tags", json!({"8":[true,null]})),
            ("/tags", json!({"7":[true,null],"8":[true,null]})),
            ("/tags/7", json!([true])),
            ("/tags/7", json!([true, null, null])),
            ("/tags/7/0", json!(false)),
            ("/tags/7/1", json!(0)),
            ("/kind", json!("LARGE")),
        ] {
            let mut other = raw();
            *other.pointer_mut(path).unwrap() = value;
            assert_eq!(check(&item(), &other), Likeness::Different);
        }
        let mut more = raw();
        more["later"] = json!(null);
        assert_eq!(check(&item(), &more), Likeness::Different);
        let noted = Item {
            note: Some('é'),
            ..item()
        };
        assert_eq!(check(&noted, &raw()), Likeness::Different);
        more = raw();
        more["note"] = json!("é");
        assert_eq!(check(&noted, &more), Likeness::Same);
    }

    #[test]
    fn what_needs_a_copy_is_different() {
        assert_eq!(
            likeness(&Kind::Sized(1), &json!({"SIZED":1})),
            Likeness::Different
        );
        // An equal zero can have another sign.
        assert_eq!(likeness(&-0.0, &json!(0.0)), Likeness::Numbers);
        assert_eq!(likeness(&f64::NAN, &json!(null)), Likeness::Different);
    }
}
