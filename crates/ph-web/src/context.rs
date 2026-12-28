//! What a component can use of the page besides its document. Each call runs
//! in Connect with the session of the page, so the worker checks the same
//! rights as for a React editor.
use crate::{Action, Document, message};
use serde::{Deserialize, de::DeserializeOwned};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};
use wasm_bindgen::prelude::*;
pub use web_sys::Blob;

/// The document type to export a drive app with. The app opens the drives of
/// both kinds, `powerhouse/document-drive` and `powerhouse/reactor-drive`.
pub const DRIVE: &str = "powerhouse/document-drive";

pub(crate) fn is_drive(kind: &str) -> bool {
    [DRIVE, "powerhouse/reactor-drive"].contains(&kind)
}

#[wasm_bindgen]
extern "C" {
    /// The calls of `crates/ph-connect/js/context.mjs`.
    #[doc(hidden)]
    #[derive(Clone)]
    pub type Bridge;

    #[wasm_bindgen(method, structural, catch)]
    fn state(this: &Bridge) -> Result<String, JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    fn nodes(this: &Bridge) -> Result<String, JsValue>;
    #[wasm_bindgen(method, structural)]
    fn list(this: &Bridge);
    #[wasm_bindgen(method, structural, catch)]
    fn open(this: &Bridge, id: Option<&str>) -> Result<(), JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    async fn undo(this: &Bridge) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    async fn redo(this: &Bridge) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    async fn allowed(this: &Bridge, actions: &str) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    async fn upload(this: &Bridge, name: &str, file: &Blob) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    async fn download(this: &Bridge, reference: &str) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    async fn save(this: &Bridge, reference: &str, name: &str) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    async fn read(this: &Bridge, id: &str) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    async fn create(
        this: &Bridge,
        kind: &str,
        name: &str,
        folder: Option<&str>,
    ) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch, js_name = addFolder)]
    async fn add_folder(
        this: &Bridge,
        name: &str,
        folder: Option<&str>,
    ) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    async fn rename(this: &Bridge, id: &str, name: &str) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch, js_name = moveTo)]
    async fn move_to(this: &Bridge, id: &str, folder: Option<&str>) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    async fn copy(this: &Bridge, id: &str, folder: Option<&str>) -> Result<JsValue, JsValue>;
    #[wasm_bindgen(method, structural, catch)]
    async fn delete(this: &Bridge, id: &str) -> Result<JsValue, JsValue>;
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ContextState {
    /// Connect shows an earlier revision, or the site does not let this user
    /// edit. It does not include the policy of the document. Ask
    /// [`EditorContext::allowed`] for that.
    pub read_only: bool,
    pub can_undo: bool,
    pub can_redo: bool,
    /// The site has a store for attached files.
    pub attachments: bool,
    /// The signed-in user.
    pub user: Option<User>,
    pub theme: Theme,
    /// The open drive.
    pub drive: Option<Drive>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct User {
    pub address: String,
    pub did: String,
    pub name: Option<String>,
    /// The address of an image.
    pub avatar: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Theme {
    Light,
    Dark,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Drive {
    pub id: String,
    pub name: String,
    /// The folder that is open in Connect. At the root it is `None`.
    pub folder: Option<String>,
}

/// A folder or a document of the open drive.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Node {
    pub id: String,
    pub name: String,
    pub kind: NodeKind,
    /// The folder that contains the node.
    pub parent_folder: Option<String>,
    /// The type of a document. A folder has none.
    pub document_type: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum NodeKind {
    File,
    Folder,
}

/// A parsed value and its source, so that an update with the same text keeps
/// the value.
#[derive(Clone)]
pub(crate) struct Parsed<T>(String, pub Rc<T>);

impl<T: DeserializeOwned> Parsed<T> {
    pub fn new(text: String) -> Result<Self, String> {
        let value = serde_json::from_str(&text).map_err(|e| e.to_string())?;
        Ok(Self(text, Rc::new(value)))
    }
    pub fn replace(&mut self, text: String) -> Result<(), String> {
        if self.0 != text {
            *self = Self::new(text)?;
        }
        Ok(())
    }
}

/// The current values, and which of them the component has read.
struct Live {
    bridge: Bridge,
    state: RefCell<Parsed<ContextState>>,
    nodes: RefCell<Parsed<Nodes>>,
    reads_state: Cell<bool>,
    reads_nodes: Cell<bool>,
}
type Nodes = Option<Vec<Node>>;

pub(crate) struct Page(Rc<Live>);

impl Page {
    pub fn new(bridge: Bridge) -> Result<Self, String> {
        Ok(Self(Rc::new(Live {
            state: RefCell::new(Parsed::new(bridge.state().map_err(message)?)?),
            nodes: RefCell::new(Parsed::new(bridge.nodes().map_err(message)?)?),
            reads_state: Cell::default(),
            reads_nodes: Cell::default(),
            bridge,
        })))
    }
    pub fn refresh(&self) -> Result<(), String> {
        let Live {
            bridge,
            state,
            nodes,
            ..
        } = &*self.0;
        state
            .borrow_mut()
            .replace(bridge.state().map_err(message)?)?;
        nodes.borrow_mut().replace(bridge.nodes().map_err(message)?)
    }
    pub fn context(&self) -> EditorContext {
        EditorContext {
            state: self.0.state.borrow().1.clone(),
            nodes: self.0.nodes.borrow().1.clone(),
            live: self.0.clone(),
        }
    }
}

/// The page around an editor or a drive app. The component renders again when
/// a part changes that it has read: the [`state`](Self::state) or the
/// [`nodes`](Self::nodes). A component that reads neither only renders for its
/// document.
#[derive(Clone)]
pub struct EditorContext {
    // What the props of one render had. The methods read the live values.
    state: Rc<ContextState>,
    nodes: Rc<Nodes>,
    live: Rc<Live>,
}

fn unchanged<T: PartialEq>(read: bool, old: &Rc<T>, new: &Rc<T>) -> bool {
    !read || Rc::ptr_eq(old, new) || old == new
}

// Yew compares the props to decide about a render.
impl PartialEq for EditorContext {
    fn eq(&self, other: &Self) -> bool {
        let Live {
            reads_state,
            reads_nodes,
            ..
        } = &*self.live;
        Rc::ptr_eq(&self.live, &other.live)
            && unchanged(reads_state.get(), &self.state, &other.state)
            && unchanged(reads_nodes.get(), &self.nodes, &other.nodes)
    }
}

impl EditorContext {
    pub fn state(&self) -> Rc<ContextState> {
        self.live.reads_state.set(true);
        self.live.state.borrow().1.clone()
    }

    /// The folders and documents of the open drive. `None` until Connect has
    /// read them. The first call starts that.
    pub fn nodes(&self) -> Rc<Option<Vec<Node>>> {
        if !self.live.reads_nodes.replace(true) {
            self.live.bridge.list();
        }
        self.live.nodes.borrow().1.clone()
    }

    /// Retract the last edit in the `global` scope, as the button of a React
    /// editor does. Calls run one after another.
    pub async fn undo(&self) -> Result<(), String> {
        self.live.bridge.undo().await.map(drop).map_err(message)
    }

    /// Restore the edit that the last undo retracted.
    pub async fn redo(&self) -> Result<(), String> {
        self.live.bridge.redo().await.map(drop).map_err(message)
    }

    /// Whether the policy of the document lets this user send each action.
    /// `None` is no verdict: the site does not enforce policies, or its client
    /// cannot ask, as in the `remote` mode. The answer is for the user and the
    /// document of this moment, so ask again when one of them changes. Only
    /// the write itself decides.
    pub async fn allowed(&self, actions: &[Action]) -> Result<Option<Vec<bool>>, String> {
        let body = serde_json::to_string(actions).map_err(|e| e.to_string())?;
        let answer = self.live.bridge.allowed(&body).await.map_err(message)?;
        parse(&answer)
    }

    /// Store a file for this document and return its reference. Send the
    /// reference in an action, because only a document that names a file can
    /// read it.
    pub async fn upload(&self, name: &str, file: &Blob) -> Result<String, String> {
        let reference = self.live.bridge.upload(name, file).await.map_err(message)?;
        reference
            .as_string()
            .ok_or_else(|| "Missing attachment reference".into())
    }

    pub async fn download(&self, reference: &str) -> Result<Blob, String> {
        let file = self
            .live
            .bridge
            .download(reference)
            .await
            .map_err(message)?;
        file.dyn_into()
            .map_err(|_| "Missing attachment content".into())
    }

    /// Download a file and give it to the user as a browser download.
    pub async fn save(&self, reference: &str, name: &str) -> Result<(), String> {
        self.live
            .bridge
            .save(reference, name)
            .await
            .map(drop)
            .map_err(message)
    }

    /// Read the current state of another document. Nothing tells the
    /// component about later changes of it.
    pub async fn read(&self, id: &str) -> Result<Document, String> {
        parse(&self.live.bridge.read(id).await.map_err(message)?)
    }

    /// Create a document in the open drive and return its node, with the name
    /// that the drive gave it. No folder is the root of the drive. This and the
    /// other changes of the drive have the rules of Connect: a user who may not
    /// change it gets an error.
    pub async fn create(
        &self,
        document_type: &str,
        name: &str,
        folder: Option<&str>,
    ) -> Result<Node, String> {
        let bridge = &self.live.bridge;
        let node = bridge.create(document_type, name, folder).await;
        parse(&node.map_err(message)?)
    }

    /// Create a folder in a folder, or at the root of the drive.
    pub async fn add_folder(&self, name: &str, folder: Option<&str>) -> Result<Node, String> {
        let node = self.live.bridge.add_folder(name, folder).await;
        parse(&node.map_err(message)?)
    }

    /// Rename a folder, or a document and its entry in the drive.
    pub async fn rename(&self, id: &str, name: &str) -> Result<(), String> {
        let done = self.live.bridge.rename(id, name).await;
        done.map(drop).map_err(message)
    }

    /// Move a document or a folder. No folder is the root of the drive.
    pub async fn move_to(&self, id: &str, folder: Option<&str>) -> Result<(), String> {
        let done = self.live.bridge.move_to(id, folder).await;
        done.map(drop).map_err(message)
    }

    /// Copy a document, or a folder with its content. A name that the folder
    /// has already gets a number.
    pub async fn copy(&self, id: &str, folder: Option<&str>) -> Result<(), String> {
        let done = self.live.bridge.copy(id, folder).await;
        done.map(drop).map_err(message)
    }

    /// Delete a document, or a folder with its content. It does not ask the
    /// user first.
    pub async fn delete(&self, id: &str) -> Result<(), String> {
        let done = self.live.bridge.delete(id).await;
        done.map(drop).map_err(message)
    }

    /// Open a document or a folder of the open drive.
    pub fn open(&self, id: &str) -> Result<(), String> {
        self.live.bridge.open(Some(id)).map_err(message)
    }

    /// Go to the root of the drive.
    pub fn open_drive(&self) -> Result<(), String> {
        self.live.bridge.open(None).map_err(message)
    }
}

fn parse<T: DeserializeOwned>(value: &JsValue) -> Result<T, String> {
    let text = value.as_string().ok_or("Missing answer of the page")?;
    serde_json::from_str(&text).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn reads_the_page_and_keeps_an_unchanged_value() {
        let text = json!({
            "readOnly":false,"canUndo":true,"canRedo":false,"attachments":true,
            "user":{"address":"0x1","did":"did:pkh:1"},"theme":"dark",
            "drive":{"id":"d","name":"Work"}
        })
        .to_string();
        let mut state = Parsed::<ContextState>::new(text.clone()).unwrap();
        assert!(state.1.can_undo && state.1.theme == Theme::Dark);
        assert_eq!(state.1.drive.as_ref().unwrap().folder, None);
        assert_eq!(state.1.user.as_ref().unwrap().name, None);
        let first = state.1.clone();
        state.replace(text.clone()).unwrap();
        assert!(Rc::ptr_eq(&first, &state.1));
        state.replace(text.replace("dark", "light")).unwrap();
        assert_eq!(state.1.theme, Theme::Light);
        let nodes = Parsed::<Option<Vec<Node>>>::new(
            json!([
                {"id":"a","name":"Plans","kind":"folder","parentFolder":null},
                {"id":"b","name":"Trip","kind":"file","documentType":"lab/note","parentFolder":"a"}
            ])
            .to_string(),
        )
        .unwrap();
        let nodes = nodes.1.as_ref().as_ref().unwrap();
        assert_eq!(nodes[0].kind, NodeKind::Folder);
        assert_eq!(nodes[1].parent_folder.as_deref(), Some("a"));
        assert!(is_drive("powerhouse/reactor-drive") && !is_drive("lab/note"));
        // A part that the component has not read causes no render.
        let light = state.1.clone();
        assert!(unchanged(false, &first, &light));
        assert!(!unchanged(true, &first, &light));
        assert!(unchanged(true, &light, &Rc::new((*light).clone())));
    }
}
