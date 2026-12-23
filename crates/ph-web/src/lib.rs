//! Write a Connect document editor in Rust. The host owns selection, signed
//! writes, subscriptions and undo. A component receives the latest snapshot
//! as props and can keep a separate, unsaved draft in its own state. The
//! optional [`EditorContext`] gives it undo, files, the user, the theme and the
//! open drive.
mod context;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::rc::Rc;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use yew::{Properties, Renderer, html::BaseComponent};

#[doc(hidden)]
pub use context::Bridge;
pub use context::{Blob, ContextState, DRIVE, Drive, EditorContext, Node, NodeKind, Theme, User};
use context::{Page, Parsed};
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
        .unwrap_or_else(|| "The page could not complete the request.".into())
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
    /// Connect always sets it. It is optional so that a component that passes
    /// only the other two properties to another component still compiles.
    #[prop_or_default]
    pub context: Option<EditorContext>,
}

#[wasm_bindgen]
pub struct EditorHandle {
    document: Parsed<Document>,
    page: Option<Page>,
    apply: Box<dyn FnMut(Option<Props>)>,
}

type Props = (Rc<Document>, Option<EditorContext>);

#[wasm_bindgen]
impl EditorHandle {
    /// Render again with this snapshot and the current state of the page.
    pub fn update(&mut self, data: &str) -> Result<(), JsValue> {
        let mut next = self.document.clone();
        next.replace(data.into())?;
        let (old, new) = (&self.document.1.header, &next.1.header);
        if old.id != new.id || old.branch != new.branch {
            return Err(JsValue::from_str(
                "Cannot switch documents in a mounted editor",
            ));
        }
        self.document = next;
        if let Some(page) = &self.page {
            page.refresh()?;
        }
        let context = self.page.as_ref().map(Page::context);
        (self.apply)(Some((self.document.1.clone(), context)));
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
    bridge: Option<Bridge>,
) -> Result<EditorHandle, JsValue> {
    let document = Parsed::<Document>::new(data.into())?;
    let actual = &document.1.header.document_type;
    if actual != kind && !(context::is_drive(actual) && context::is_drive(kind)) {
        return Err(JsValue::from_str("Unexpected document type"));
    }
    let page = bridge.map(Page::new).transpose()?;
    let dispatch = Dispatcher(callback);
    let props = move |(document, context)| EditorProps {
        document,
        dispatch: dispatch.clone(),
        context,
    };
    let first = props((document.1.clone(), page.as_ref().map(Page::context)));
    let mut app = Some(Renderer::<C>::with_root_and_props(root, first).render());
    Ok(EditorHandle {
        document,
        page,
        apply: Box::new(move |value| match value {
            Some(value) => {
                if let Some(handle) = &mut app {
                    handle.update(props(value));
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
/// Everything after the component is a constant string. Use [`DRIVE`] as the
/// document type of a drive app.
/// `ph-rs connect build` checks the document types against the app's model inventory.
#[macro_export]
macro_rules! export_editors {
    ($(($view:ty, $kind:expr, $id:expr, $name:expr)),+ $(,)?) => {
        #[::wasm_bindgen::prelude::wasm_bindgen]
        pub fn editors() -> String {
            $crate::json!([$({"id":$id,"name":$name,"documentType":$kind}),+]).to_string()
        }

        #[::wasm_bindgen::prelude::wasm_bindgen]
        pub fn mount(id:&str, root:$crate::Element, data:&str, send:$crate::Function, page:Option<$crate::Bridge>)
            -> Result<$crate::EditorHandle, ::wasm_bindgen::JsValue> {
            $(if id == $id {
                return $crate::render::<$view>(root, $kind, data, send, page);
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
