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
    #[default]
    Missing,
    Null,
    Value(T),
}
impl<T> Field<T> {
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

pub trait Command {
    fn into_action(self) -> serde_json::Result<Action>;
}
pub trait DocumentModel {
    const ID: &'static str;
    const VERSION: u32;
    const SPECIFICATION_SHA256: &'static str;
    type Global: DeserializeOwned;
    type Local: DeserializeOwned;
    type Command: Command;

    fn binding() -> ModelVersion {
        ModelVersion {
            id: Self::ID.into(),
            version: Self::VERSION,
            specification_sha256: Self::SPECIFICATION_SHA256.into(),
        }
    }
}

pub struct BoundState<M: DocumentModel> {
    pub global: M::Global,
    pub local: M::Local,
}
impl<M: DocumentModel> BoundState<M> {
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
pub struct BoundDocument<M: DocumentModel> {
    client: Client,
    key: DocumentKey,
    model: PhantomData<fn() -> M>,
}

impl<M: DocumentModel> BoundDocument<M> {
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
    pub fn key(&self) -> &DocumentKey {
        &self.key
    }
    pub async fn state(&self) -> Result<BoundState<M>> {
        M::binding().resolve(&self.client.reactor().registry())?;
        BoundState::decode(&self.client.read().require(&self.key).await?)
    }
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
}
