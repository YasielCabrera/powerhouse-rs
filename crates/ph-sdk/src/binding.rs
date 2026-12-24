//! Versioned bindings for code-first applications. These interfaces can be
//! implemented by hand or generated from an approved model with ph-rs bindings.
use crate::{
    Action, Client, Creation, DispatchOutcome, Document, DocumentKey, GLOBAL, LOCAL, WriteHandle,
};
use anyhow::{Result, ensure};
use ph_model::ModelVersion;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::DeserializeOwned};
use std::marker::PhantomData;

/// Unlike Option, a nullable input can distinguish an omitted value (apply
/// the declared default) from a present null (clear the value).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub enum Field<T> {
    /// The field is not in the input.
    #[default]
    Missing,
    /// The field is `null`.
    Null,
    /// The field has a value.
    Value(T),
}
impl<T> Field<T> {
    /// Whether the field is not in the input.
    pub fn is_missing(&self) -> bool {
        matches!(self, Self::Missing)
    }
}
impl<T> From<T> for Field<T> {
    fn from(value: T) -> Self {
        Self::Value(value)
    }
}
impl<T: Serialize> Serialize for Field<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Missing => Err(serde::ser::Error::custom("a missing field must be omitted")),
            Self::Null => serializer.serialize_none(),
            Self::Value(v) => v.serialize(serializer),
        }
    }
}
impl<'de, T: Deserialize<'de>> Deserialize<'de> for Field<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        Ok(Option::<T>::deserialize(deserializer)?.map_or(Self::Null, Self::Value))
    }
}

/// Read a value of an interface or union, and add `__typename` if it is missing.
///
/// `members` has each type with the fields that no other member has. A value
/// with such fields of exactly one type is of that type. TypeScript takes the
/// first type when several fit, and this function returns an error that names
/// them. A `__typename` in the value always wins, also with the name of the
/// model before it, as in GraphQL. Generated bindings call this.
pub fn with_typename<'de, D: Deserializer<'de>>(
    deserializer: D,
    model: &str,
    name: &str,
    members: &[(&str, &[&str])],
) -> std::result::Result<serde_json::Value, D::Error> {
    let mut value = serde_json::Value::deserialize(deserializer)?;
    let Some(fields) = value.as_object_mut() else {
        return Ok(value);
    };
    if let Some(declared) = fields.get("__typename").and_then(|v| v.as_str()) {
        let own = declared
            .strip_prefix(model)
            .and_then(|name| name.strip_prefix('_'));
        let known = |name: &str| members.iter().any(|(member, _)| *member == name);
        if let Some(own) = own.filter(|own| !known(declared) && known(own)) {
            let own = own.into();
            fields.insert("__typename".into(), own);
        }
        return Ok(value);
    }
    let names = |found: &[&(&str, &[&str])]| {
        let names: Vec<_> = found.iter().map(|(name, _)| *name).collect();
        names.join(", ")
    };
    let all: Vec<_> = members.iter().collect();
    let found: Vec<_> = members
        .iter()
        .filter(|(_, own)| own.iter().any(|key| fields.contains_key(*key)))
        .collect();
    let member = match (&found[..], &all[..]) {
        ([member], _) | ([], [member]) => member.0,
        ([], _) => {
            return Err(serde::de::Error::custom(format!(
                "a value of {name} has no __typename and no field that only one type has. It can be: {}",
                names(&all)
            )));
        }
        _ => {
            return Err(serde::de::Error::custom(format!(
                "a value of {name} has no __typename and has fields of several types: {}",
                names(&found)
            )));
        }
    };
    fields.insert("__typename".into(), member.into());
    Ok(value)
}

/// A typed action of a generated binding.
pub trait Command {
    /// The action for the Reactor.
    fn into_action(self) -> serde_json::Result<Action>;
}
/// A model with generated Rust types. `ph-rs bindings` writes the
/// implementation.
pub trait DocumentModel {
    /// The document type.
    const ID: &'static str;
    /// The version of the model.
    const VERSION: u32;
    /// The digest of the specification that the types came from.
    const SPECIFICATION_SHA256: &'static str;
    /// The global state.
    type Global: DeserializeOwned;
    /// The local state.
    type Local: DeserializeOwned;
    /// The actions.
    type Command: Command;

    /// The version that the store must have.
    fn binding() -> ModelVersion {
        ModelVersion {
            id: Self::ID.into(),
            version: Self::VERSION,
            specification_sha256: Self::SPECIFICATION_SHA256.into(),
        }
    }
}

/// The state of a document in Rust types.
pub struct BoundState<M: DocumentModel> {
    /// The state of the scope `global`.
    pub global: M::Global,
    /// The state of the scope `local`.
    pub local: M::Local,
}
impl<M: DocumentModel> BoundState<M> {
    /// Read the state of a document. Another model is an error.
    pub fn decode(document: &Document) -> Result<Self> {
        ensure!(
            document.header.document_type == M::ID && document.version() == M::VERSION,
            "ModelVersionMismatchError: expected {} v{}, found {} v{}",
            M::ID,
            M::VERSION,
            document.header.document_type,
            document.version()
        );
        Ok(Self {
            global: M::Global::deserialize(&document.state[GLOBAL])?,
            local: M::Local::deserialize(&document.state[LOCAL])?,
        })
    }
}
/// An open document with typed actions and states.
pub struct BoundDocument<M: DocumentModel> {
    client: Client,
    key: DocumentKey,
    model: PhantomData<fn() -> M>,
}

impl<M: DocumentModel> BoundDocument<M> {
    /// Open a document of this model.
    pub async fn open(client: &Client, key: &DocumentKey) -> Result<Self> {
        M::binding().resolve(&client.reactor().registry())?;
        let doc = client.read().require(key).await?;
        BoundState::<M>::decode(&doc)?;
        Ok(Self {
            client: client.clone(),
            key: doc.key(),
            model: PhantomData,
        })
    }
    /// Create a document of this model.
    pub async fn create(client: &Client, creation: Creation) -> Result<Self> {
        let registry = client.reactor().registry();
        let expected = M::binding();
        let model = expected.resolve(&registry)?;
        let draft = creation.prepare(model, client.reactor().identity())?;
        let doc = client
            .execute(&draft.key, draft.actions)
            .await?
            .document()
            .await?;
        Self::open(client, &doc.key()).await
    }
    /// The ID and the branch.
    pub fn key(&self) -> &DocumentKey {
        &self.key
    }
    /// Read the current state.
    pub async fn state(&self) -> Result<BoundState<M>> {
        M::binding().resolve(&self.client.reactor().registry())?;
        BoundState::decode(&self.client.read().require(&self.key).await?)
    }
    /// Send actions as one job.
    pub async fn submit(
        &self,
        commands: impl IntoIterator<Item = M::Command>,
    ) -> Result<WriteHandle> {
        let actions = commands
            .into_iter()
            .map(Command::into_action)
            .collect::<serde_json::Result<_>>()?;
        self.client
            .reactor()
            .submit_bound(&self.key, M::binding(), actions)
            .await
    }
    /// Send one action and read the state after it.
    pub async fn send(&self, command: M::Command) -> Result<BoundState<M>> {
        BoundState::decode(&self.submit([command]).await?.document().await?)
    }
    /// Preserve domain rejections and policy decisions for an editor.
    pub async fn dispatch(
        &self,
        commands: impl IntoIterator<Item = M::Command>,
    ) -> Result<DispatchOutcome> {
        let handle = self.submit(commands).await?;
        let job = handle.readable().await?;
        job.ensure_success()?;
        let doc = self.client.read().require(&self.key).await?;
        Ok(DispatchOutcome::from_job(doc, &job))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn nullable_fields_preserve_omissions_and_explicit_null() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct Input {
            #[serde(default, skip_serializing_if = "Field::is_missing")]
            owner: Field<String>,
        }
        for (raw, expected) in [
            (json!({}), Field::Missing),
            (json!({"owner":null}), Field::Null),
            (json!({"owner":"Kai"}), Field::Value("Kai".into())),
        ] {
            let parsed = serde_json::from_value::<Input>(raw.clone()).unwrap();
            assert_eq!(parsed.owner, expected);
            assert_eq!(serde_json::to_value(parsed).unwrap(), raw);
        }
    }

    fn read(value: serde_json::Value) -> std::result::Result<serde_json::Value, String> {
        let members: &[(&str, &[&str])] = &[
            ("Circle", &["radius"]),
            ("Group", &["first"]),
            ("Point", &[]),
        ];
        with_typename(value, "Drawing", "Shape", members).map_err(|e| e.to_string())
    }

    #[test]
    fn a_field_that_only_one_type_has_selects_the_type() {
        let circle = read(json!({"id":"a","radius":1})).unwrap();
        assert_eq!(circle["__typename"], "Circle");
        // TypeScript asks if the field is there, not if it has a value.
        let group = read(json!({"id":"a","first":null,"__typename":null})).unwrap();
        assert_eq!(group["__typename"], "Group");
        // The type in the value wins.
        let point = json!({"__typename":"Point","radius":1});
        assert_eq!(read(point.clone()).unwrap(), point);
        // The name of the type in the GraphQL API.
        let circle = read(json!({"__typename":"Drawing_Circle","radius":1})).unwrap();
        assert_eq!(circle["__typename"], "Circle");
        let only = with_typename(
            json!({"id":"a"}),
            "Drawing",
            "Shape",
            &[("Circle", &["id"])],
        );
        assert_eq!(only.unwrap()["__typename"], "Circle");
    }

    #[test]
    fn a_value_that_fits_several_types_is_an_error_that_names_them() {
        let error = read(json!({"id":"a"})).unwrap_err();
        assert!(error.contains("Circle, Group, Point"), "{error}");
        let error = read(json!({"radius":1,"first":null})).unwrap_err();
        assert!(error.contains("several types: Circle, Group"), "{error}");
    }
}
