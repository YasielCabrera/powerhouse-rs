//! The state of a document for a developer: `document-state-viewer` of
//! Connect, with a tab for each scope.
use super::*;
use crate::theme::json::{Face, Tree};
use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};

#[derive(Default)]
pub(super) struct States {
    scope: String,
    tree: Tree,
    /// The document and the scope of the tree.
    of: Option<(DocumentKey, String)>,
}
impl States {
    pub fn show(&mut self, ui: &mut Ui, doc: &Document) {
        let t = Tokens::of(ui);
        let Some(state) = doc.state.as_object() else {
            return;
        };
        let hidden = |scope: &str| matches!(scope, ph_sdk::AUTH | ph_sdk::DOCUMENT);
        let scopes: Vec<_> = state.keys().filter(|scope| !hidden(scope)).collect();
        if !scopes.contains(&&self.scope) {
            let first = scopes.iter().find(|scope| **scope == ph_sdk::GLOBAL);
            let Some(first) = first.or(scopes.first()) else {
                return muted(ui, "No state data");
            };
            self.scope = (*first).clone();
        }
        let mut names = vec![];
        for scope in &scopes {
            let mut chars = scope.chars();
            let first = chars.next().map(|c| c.to_uppercase().to_string());
            names.push(format!("{}{}", first.unwrap_or_default(), chars.as_str()));
        }
        let items: Vec<_> = names.iter().map(String::as_str).enumerate().collect();
        let mut place = scopes
            .iter()
            .position(|scope| **scope == self.scope)
            .unwrap_or_default();
        ui.push_id("scopes", |ui| tabs(ui, &mut place, &items));
        self.scope.clone_from(scopes[place]);
        let of = Some((doc.key(), self.scope.clone()));
        if self.of != of {
            self.of = of;
            self.tree.reset();
        }
        let hash = BuildHasherDefault::<DefaultHasher>::default();
        let stamp = hash.hash_one((&self.of, doc.revisions.get(&self.scope), &doc.hashes));
        ui.add_space(12.);
        let frame = Frame::new()
            .fill(t.background)
            .stroke(Stroke::new(1., t.border))
            .corner_radius(6)
            .inner_margin(12);
        frame.show(ui, |ui| {
            ui.set_width(ui.available_width());
            let value = &state[&self.scope];
            let room = ui.available_width();
            self.tree
                .show(ui, Face::State, stamp, value, u16::MAX, room);
        });
    }
}
