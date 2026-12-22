//! Write a Connect document editor in Rust. The host owns selection, signed
//! writes, subscriptions and undo. A component receives the latest snapshot
//! as props and can keep a separate, unsaved draft in its own state.
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::rc::Rc;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use yew::{Properties, Renderer, html::BaseComponent};

pub use js_sys::Function;
#[doc(hidden)]
pub use serde_json::json;
pub use web_sys::Element;

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Header {
    pub id: String,
    pub document_type: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub branch: Option<String>,
}

/// Snapshot delivered to the editor. Operation history stays in the worker.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct Document {
    pub header: Header,
    pub state: Value,
}

impl Document {
    pub fn scope<S: DeserializeOwned>(&self, scope: &str) -> Result<S, String> {
        let value = self
            .state
            .get(scope)
            .ok_or_else(|| format!("Missing scope {scope}"))?;
        S::deserialize(value).map_err(|e| e.to_string())
    }

    pub fn global<S: DeserializeOwned>(&self) -> Result<S, String> {
        self.scope("global")
    }
}

/// Only the action type, scope and typed input cross from UI to host.
/// The active Connect session supplies signing context and assigns IDs.
#[derive(Clone, Debug, Serialize)]
pub struct Action {
    #[serde(rename = "type")]
    kind: String,
    scope: String,
    input: Value,
}
impl Action {
    pub fn new(kind: &str, input: &impl Serialize) -> Result<Self, String> {
        Self::scoped("global", kind, input)
    }
    pub fn scoped(scope: &str, kind: &str, input: &impl Serialize) -> Result<Self, String> {
        if scope.trim().is_empty() || kind.trim().is_empty() {
            return Err("An action needs a scope and type".into());
        }
        Ok(Self {
            kind: kind.into(),
            scope: scope.into(),
            input: serde_json::to_value(input).map_err(|e| e.to_string())?,
        })
    }
}

#[derive(Clone, PartialEq)]
pub struct Dispatcher(Function);

fn message(value: JsValue) -> String {
    value
        .as_string()
        .or_else(|| {
            js_sys::Reflect::get(&value, &JsValue::from_str("message"))
                .ok()
                .and_then(|text| text.as_string())
        })
        .unwrap_or_else(|| "Could not submit the edit.".into())
}

impl Dispatcher {
    /// Completes after the host acknowledges the write. A rejected operation
    /// returns an error, even when its enclosing Reactor job succeeded.
    pub async fn send(&self, kind: &str, input: &impl Serialize) -> Result<Document, String> {
        self.batch(&[Action::new(kind, input)?]).await
    }

    /// A batch can be partially applied. On failure read the next props,
    /// then decide which edits to retry.
    pub async fn batch(&self, actions: &[Action]) -> Result<Document, String> {
        if actions.is_empty() {
            return Err("No actions to submit".into());
        }
        let body = serde_json::to_string(actions).map_err(|e| e.to_string())?;
        let call = self
            .0
            .call1(&JsValue::UNDEFINED, &JsValue::from_str(&body))
            .map_err(message)?;
        let result = JsFuture::from(js_sys::Promise::resolve(&call))
            .await
            .map_err(message)?;
        let text = result.as_string().ok_or("Missing dispatch receipt")?;
        serde_json::from_str(&text).map_err(|e| e.to_string())
    }
}

#[derive(Properties, Clone, PartialEq)]
pub struct EditorProps {
    pub document: Rc<Document>,
    pub dispatch: Dispatcher,
}

fn snapshot(data: &str) -> Result<Rc<Document>, JsValue> {
    serde_json::from_str(data)
        .map(Rc::new)
        .map_err(|e| JsValue::from_str(&e.to_string()))
}

#[wasm_bindgen]
pub struct EditorHandle {
    document: (String, Option<String>),
    apply: Box<dyn FnMut(Option<Rc<Document>>)>,
}

#[wasm_bindgen]
impl EditorHandle {
    pub fn update(&mut self, data: &str) -> Result<(), JsValue> {
        let doc = snapshot(data)?;
        if self.document.0 != doc.header.id || self.document.1 != doc.header.branch {
            return Err(JsValue::from_str(
                "Cannot switch documents in a mounted editor",
            ));
        }
        (self.apply)(Some(doc));
        Ok(())
    }
}

impl Drop for EditorHandle {
    fn drop(&mut self) {
        (self.apply)(None);
    }
}

#[doc(hidden)]
pub fn render<C: BaseComponent<Properties = EditorProps> + 'static>(
    root: Element,
    kind: &str,
    data: &str,
    callback: Function,
) -> Result<EditorHandle, JsValue> {
    let doc = snapshot(data)?;
    if doc.header.document_type != kind {
        return Err(JsValue::from_str("Unexpected document type"));
    }
    let dispatch = Dispatcher(callback);
    let props = move |document| EditorProps {
        document,
        dispatch: dispatch.clone(),
    };
    let document = (doc.header.id.clone(), doc.header.branch.clone());
    let mut app = Some(Renderer::<C>::with_root_and_props(root, props(doc)).render());
    Ok(EditorHandle {
        document,
        apply: Box::new(move |value| match value {
            Some(doc) => {
                if let Some(handle) = &mut app {
                    handle.update(props(doc));
                }
            }
            None => {
                if let Some(handle) = app.take() {
                    handle.destroy();
                }
            }
        }),
    })
}

/// Export one or more Yew components from a `cdylib` using wasm-bindgen.
/// Each tuple is `(component, document_type, editor_id, display_name)`.
/// Everything after the component is a constant string.
/// `ph-rs connect build` checks the document types against the app's model inventory.
#[macro_export]
macro_rules! export_editors {
    ($(($view:ty, $kind:expr, $id:expr, $name:expr)),+ $(,)?) => {
        #[::wasm_bindgen::prelude::wasm_bindgen]
        pub fn editors() -> String {
            $crate::json!([$({"id":$id,"name":$name,"documentType":$kind}),+]).to_string()
        }

        #[::wasm_bindgen::prelude::wasm_bindgen]
        pub fn mount(id:&str, root:$crate::Element, data:&str, send:$crate::Function)
            -> Result<$crate::EditorHandle, ::wasm_bindgen::JsValue> {
            $(if id == $id {
                return $crate::render::<$view>(root, $kind, data, send);
            })+
            Err(::wasm_bindgen::JsValue::from_str("Unknown editor"))
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scopes_and_action_payload() {
        let doc: Document = serde_json::from_value(json!({"header":{"id":"a","documentType":"sample/note","name":"First"},"state":{"global":{"value":40},"personal":true}})).unwrap();
        #[derive(Deserialize, Serialize)]
        struct Counter {
            value: u32,
        }
        let mut state: Counter = doc.global().unwrap();
        assert!(doc.scope::<bool>("personal").unwrap());
        assert!(doc.scope::<bool>("unused").is_err());
        state.value += 2;
        assert_eq!(
            serde_json::to_value(Action::new("UPDATE", &state).unwrap()).unwrap(),
            json!({"type":"UPDATE","input":{"value":42},"scope":"global"})
        );
        assert!(Action::scoped("", "UPDATE", &state).is_err());
    }
}
