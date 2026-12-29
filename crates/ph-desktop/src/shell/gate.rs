//! The page of a drive that its server does not permit to this account:
//! `use-drive-auth-gate.ts` of Connect.
use super::*;
use crate::{account::Change, dialogs::no_access};

/// What the servers refused since the start or since the last sign-in.
#[derive(Default)]
pub(super) struct Gate {
    /// The connections whose last exchange was refused.
    refused: BTreeSet<String>,
    /// The drives whose message the person closed. The window leaves them out
    /// until another account is here, but not in offline mode.
    hidden: BTreeSet<DocumentKey>,
}
impl Gate {
    pub fn change(&mut self, channel: &str, refused: bool) {
        if refused {
            self.refused.insert(channel.to_owned());
        } else {
            self.refused.remove(channel);
        }
    }
}
impl Shell {
    /// Whether the message is in the place of the open drive.
    pub(super) fn gated(&self) -> bool {
        let Preferences { drive, offline, .. } = &self.data.prefs;
        // The list of all documents opens a document without its drive.
        let alone = self.data.selected.is_some() && self.opened_from.is_some();
        let refused = |drive| {
            let mut peers = self.data.prefs.of_drive(drive);
            peers.any(|peer| self.gate.refused.contains(&peer.id))
        };
        !offline && !alone && drive.as_ref().is_some_and(refused)
    }
    /// The drives of the strip, of the start screen and of the dialogs.
    pub(super) fn drives(&self) -> Arc<Vec<Arc<Item>>> {
        let drives = &self.data.drives;
        if self.gate.hidden.is_empty() || self.data.prefs.offline {
            return drives.clone();
        }
        let shown = |item: &&Arc<Item>| !self.gate.hidden.contains(&item.key);
        Arc::new(drives.iter().filter(shown).cloned().collect())
    }
    pub(super) fn refusal(&mut self, ui: &mut Ui) {
        let signed = self.data.account.signed_in();
        // Another account opens other documents.
        let kept = self.data.separate.then_some(if signed {
            "The copy on this computer and your edits stay with this account."
        } else {
            "The copy on this computer and your edits stay in the workspace without an account."
        });
        let place = ui.max_rect();
        let area = Area::new(Id::unique("refused-drive"))
            .order(Order::Middle)
            .pivot(Align2::CENTER_CENTER)
            .fixed_pos(place.center());
        let sheet = Sheet {
            margin: 32,
            lifted: true,
            ..Sheet::new(448_f32.min(place.width() - 32.))
        };
        let card = |ui: &mut Ui| sheet.body(ui, |ui| no_access(ui, signed, kept));
        let (closed, clicked) = area.show(ui.ctx(), card).inner;
        if clicked {
            let change = if signed {
                Change::Logout
            } else {
                Change::Browser
            };
            self.send(Command::Account(change));
        }
        if closed {
            self.gate.hidden.extend(self.data.prefs.drive.clone());
            self.go(None, None);
        }
    }
}
