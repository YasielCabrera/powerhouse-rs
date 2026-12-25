//! Native document sharing. The UI receives a view-filtered snapshot. Commands
//! carry the document key that was visible when the user made the decision.
use crate::{
    Command, Commands,
    egui::*,
    icons as icon,
    theme::*,
    workspace::{Snapshot, is_drive},
};
use anyhow::Result;
use ph_sdk::{AUTH, Client, Document, DocumentKey, GLOBAL, Grant, Principal, system_models::GROUP};
use serde_json::Value;

#[derive(Clone, Debug)]
pub enum Change {
    Protect,
    Grant(Grant),
    Revoke(String),
    Move(String, u32),
    AddMember(String),
    RemoveMember(String),
}
impl Change {
    pub(crate) async fn apply(self, client: &Client, key: &DocumentKey) -> Result<()> {
        let sharing = client.sharing(key);
        match self {
            Self::Protect => {
                sharing.protect().await?;
            }
            Self::Grant(grant) => {
                sharing.set(grant).await?;
            }
            Self::Revoke(id) => {
                sharing.remove(&id).await?;
            }
            Self::Move(id, index) => {
                sharing.move_to(&id, index).await?;
            }
            Self::AddMember(address) => {
                client.roster(key).add(&address).await?;
            }
            Self::RemoveMember(address) => {
                client.roster(key).remove(&address).await?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct Access {
    pub key: DocumentKey,
    pub name: String,
    pub model: String,
    pub policy: Value,
    pub can_protect: bool,
    pub can_share: bool,
    pub can_revoke: bool,
    pub can_reorder: bool,
    pub roster: Option<Vec<String>>,
    pub can_add_member: bool,
    pub can_remove_member: bool,
}

impl Access {
    pub fn protected(&self) -> bool {
        self.policy["version"] != 0
    }
    pub(crate) async fn read(c: &Client, doc: &Document) -> Result<Self> {
        let view = c.read();
        let key = doc.key();
        let model = doc.header.document_type.clone();
        let roster = if model == GROUP && key.branch == "main" {
            doc.state[GLOBAL]
                .get("members")
                .map(|m| serde_json::from_value(m.clone()))
                .transpose()?
        } else {
            None
        };
        let policy = doc.state[AUTH].clone();
        let mut result = Self {
            key: key.clone(),
            model,
            name: doc.header.name.clone(),
            policy,
            can_protect: c.can_protect(doc),
            can_share: false,
            can_revoke: false,
            can_reorder: false,
            roster,
            can_add_member: false,
            can_remove_member: false,
        };
        // These are hints only. The Reactor always checks each signed request.
        if !c.reactor().config().replay.auth_enforcement || doc.deleted() {
            return Ok(result);
        }
        if result.policy["version"] == 1 {
            result.can_share = view
                .evaluate(&key, AUTH, "SET_GRANT", None)
                .await
                .is_ok_and(|d| d.allowed());
            result.can_revoke = view
                .evaluate(&key, AUTH, "REMOVE_GRANT", None)
                .await
                .is_ok_and(|d| d.allowed());
            result.can_reorder = view
                .evaluate(&key, AUTH, "MOVE_GRANT", None)
                .await
                .is_ok_and(|d| d.allowed());
        }
        if result.roster.is_some() {
            result.can_add_member = view
                .evaluate(&key, GLOBAL, "ADD_MEMBER", None)
                .await
                .is_ok_and(|d| d.allowed());
            result.can_remove_member = view
                .evaluate(&key, GLOBAL, "REMOVE_MEMBER", None)
                .await
                .is_ok_and(|d| d.allowed());
        }
        Ok(result)
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Target {
    #[default]
    Account,
    Device,
    Team,
    Public,
}
#[derive(Default)]
pub(crate) struct Panel {
    target: Target,
    editor: bool,
    recipient: String,
    group_id: String,
    member: String,
    confirmation: Option<String>,
}

fn title(grant: &Value, snapshot: &Snapshot) -> String {
    let p = &grant["principal"];
    if let Some(address) = p["address"].as_str() {
        terse(address)
    } else if let Some(group) = p["group"].as_str() {
        snapshot
            .documents
            .iter()
            .find(|doc| doc.key.document_id == group)
            .map_or_else(|| terse(group), |doc| doc.title.clone())
    } else if p["anyone"] == true {
        "Everyone".into()
    } else if p["match"]["eq"][0]["attr"] == "subject.key"
        && let Some(k) = p["match"]["eq"][1]["lit"].as_str()
    {
        if k == snapshot.account.did {
            "This app key".into()
        } else {
            terse(k)
        }
    } else {
        "Conditional match".into()
    }
}
fn capability(grant: &Value) -> String {
    let cap = &grant["capability"];
    let scope = cap["scope"].as_str().unwrap_or("*");
    let action = match (grant["effect"].as_str(), cap["can"].as_str(), scope) {
        (Some("allow"), Some("execute"), "*") if cap.get("operation").is_none() => "Full access",
        (Some("allow"), Some("execute"), _) => "Execute",
        (Some("allow"), Some("read"), _) => "Read",
        (Some("deny"), Some("execute"), _) => "Deny execution",
        (Some("deny"), Some("read"), _) => "Deny read",
        _ => "Unknown",
    };
    let mut label = format!(
        "{action} · {}",
        if scope == "*" { "All scopes" } else { scope }
    );
    if let Some(ops) = cap["operation"].as_array() {
        label.push_str(&format!(" · {} actions", ops.len()));
    }
    if grant.get("where").is_some() {
        label.push_str(" · Conditional");
    }
    label
}
fn valid_address(s: &str) -> bool {
    s.strip_prefix("0x")
        .is_some_and(|v| v.len() == 40 && v.bytes().all(|b| b.is_ascii_hexdigit()))
}
fn input(ui: &mut Ui, value: &mut String, hint: &str) -> Response {
    Field::new(value).hint(hint).small(ui)
}

impl Panel {
    pub(crate) fn show(
        &mut self,
        ui: &mut Ui,
        access: &Access,
        data: &Snapshot,
        commands: &Commands,
    ) {
        let t = Tokens::of(ui);
        let send = |change| commands.send(Command::Share(access.key.clone(), change));
        ui.spacing_mut().item_spacing.y = 8.;
        group(ui).fill(t.muted).inner_margin(13).show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                let (symbol, status) = if access.protected() {
                    (icon::LOCK, "Restricted")
                } else {
                    (icon::GLOBE, "Open")
                };
                pill(ui, &format!("{symbol}  {status}"));
                ui.add(Label::new(weighted(&access.name, 14., 600., t.foreground)).truncate());
            });
            if is_drive(&access.model) {
                muted(
                    ui,
                    "These rules apply to the drive. Share each document separately.",
                );
            } else {
                muted(
                    ui,
                    "These rules apply to this document. A server can restrict access further.",
                );
            }
        });
        if !access.protected() {
            ui.add_space(4.);
            if access.can_protect {
                muted(
                    ui,
                    "Restricting starts a permanent policy with this app as the only editor. You can grant access again. Copies already shared stay on other devices.",
                );
                let restrict = primary(ui, "Restrict access");
                ui.data_mut(|d| {
                    d.insert_temp(Id::unique("protect-control"), restrict.rect.center())
                });
                if restrict.clicked() {
                    send(Change::Protect);
                }
            } else {
                muted(
                    ui,
                    "Only the app key that created this document can start a policy.",
                );
            }
        } else {
            ui.add_space(5.);
            label(ui, "Access rules");
            let grants = access.policy["grants"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            for (i, g) in grants.iter().enumerate() {
                let id = g["id"].as_str().unwrap_or_default();
                ui.push_id(id, |ui| {
                    ui.horizontal(|ui| {
                        let room = (ui.available_width() - 116.).max(136.);
                        ui.vertical(|ui| {
                            ui.set_width(room);
                            ui.add(
                                Label::new(weighted(title(g, data), 14., 600., t.foreground))
                                    .truncate(),
                            )
                            .on_hover_text(g["principal"].to_string());
                            ui.add(
                                Label::new(text(capability(g), 12., t.muted_foreground)).truncate(),
                            );
                        });
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            if access.can_revoke
                                && tool(ui, icon::TRASH, "Remove this rule").clicked()
                            {
                                self.confirmation = Some(id.into());
                            }
                            if access.can_reorder
                                && i + 1 < grants.len()
                                && tool(ui, icon::CHEVRON_DOWN, "Apply later").clicked()
                            {
                                send(Change::Move(id.into(), (i + 1) as u32));
                            }
                            if access.can_reorder
                                && i > 0
                                && tool(ui, icon::ARROW_UP, "Apply earlier").clicked()
                            {
                                send(Change::Move(id.into(), (i - 1) as u32));
                            }
                        });
                    });
                    if self.confirmation.as_deref() == Some(id) {
                        ui.label(text(
                            "Removing this rule changes future access and may lock you out.",
                            12.,
                            t.destructive,
                        ));
                        ui.horizontal(|ui| {
                            if secondary(ui, "Cancel").clicked() {
                                self.confirmation = None;
                            }
                            if secondary(ui, "Remove rule").clicked() {
                                send(Change::Revoke(id.into()));
                                self.confirmation = None;
                            }
                        });
                    }
                    CollapsingHeader::new(text("Rule details", 12., t.muted_foreground)).show(
                        ui,
                        |ui| {
                            ui.add(
                                Label::new(
                                    RichText::new(
                                        serde_json::to_string_pretty(g).unwrap_or_default(),
                                    )
                                    .monospace()
                                    .size(11.),
                                )
                                .wrap(),
                            );
                        },
                    );
                });
            }
            if grants.len() > 1 {
                muted(ui, "The last matching rule takes precedence.");
            }
            if access.can_share {
                divider(ui);
                if let Some(grant) = self.form(ui, data, access) {
                    send(Change::Grant(grant));
                }
            }
        }
        if let Some(roster) = &access.roster {
            divider(ui);
            label(ui, "Group members");
            if roster.is_empty() {
                muted(ui, "No members yet");
            }
            for address in roster {
                ui.horizontal(|ui| {
                    ui.add(Label::new(text(terse(address), 14., t.foreground)).truncate())
                        .on_hover_text(address);
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if access.can_remove_member
                            && tool(ui, icon::XMARK_LIGHT, "Remove from group").clicked()
                        {
                            send(Change::RemoveMember(address.clone()));
                        }
                    });
                });
            }
            if access.can_add_member {
                input(ui, &mut self.member, "Wallet address");
                ui.add_enabled_ui(valid_address(self.member.trim()), |ui| {
                    if secondary(ui, "Add member").clicked() {
                        send(Change::AddMember(self.member.trim().into()));
                        self.member.clear();
                    }
                });
            }
        }
    }
    fn form(&mut self, ui: &mut Ui, data: &Snapshot, access: &Access) -> Option<Grant> {
        let t = Tokens::of(ui);
        label(ui, "Share global content");
        let mut kinds = vec![(Target::Account, "Wallet"), (Target::Device, "App key")];
        if access.model != GROUP {
            kinds.push((Target::Team, "Group"));
        }
        kinds.push((Target::Public, "Everyone"));
        if tabs(ui, &mut self.target, &kinds) {
            self.recipient.clear();
        }
        let principal = match self.target {
            Target::Team => {
                let groups: Vec<_> = data
                    .documents
                    .iter()
                    .filter(|d| d.model == GROUP && d.key.branch == "main")
                    .collect();
                let items: Vec<_> = groups
                    .iter()
                    .map(|d| (d.key.document_id.clone(), d.title.clone()))
                    .collect();
                select(ui, "choose-group", &mut self.group_id, &items);
                if groups.is_empty() {
                    muted(ui, "Create a Reactor group and add members first.");
                }
                groups
                    .iter()
                    .any(|g| g.key.document_id == self.group_id)
                    .then(|| Principal::Group(self.group_id.clone()))
            }
            Target::Device => {
                input(ui, &mut self.recipient, "did:key:…");
                let value = self.recipient.trim();
                (value.starts_with("did:key:z")
                    && value.len() > 10
                    && !value.contains(char::is_whitespace))
                .then(|| Principal::Key(value.into()))
            }
            Target::Account => {
                let field = input(ui, &mut self.recipient, "Wallet address  ·  0x…");
                ui.data_mut(|d| d.insert_temp(Id::unique("grant-field"), field.rect.center()));
                let value = self.recipient.trim();
                valid_address(value).then(|| Principal::Address(value.into()))
            }
            Target::Public => {
                ui.label(text(
                    "Includes visitors without a signed account.",
                    12.,
                    t.destructive,
                ));
                Some(Principal::Anyone)
            }
        };
        let mut grant = None;
        ui.horizontal_wrapped(|ui| {
            checkbox(ui, &mut self.editor, "Can edit");
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.add_enabled_ui(principal.is_some(), |ui| {
                    let button = primary(ui, "Grant access");
                    ui.data_mut(|d| {
                        d.insert_temp(Id::unique("grant-control"), button.rect.center())
                    });
                    if button.clicked()
                        && let Some(recipient) = principal
                    {
                        let id = uuid::Uuid::new_v4().to_string();
                        grant = Some(if self.editor {
                            Grant::execute(&id, recipient, GLOBAL).description("Content editor")
                        } else {
                            Grant::read(&id, recipient, GLOBAL).description("Content viewer")
                        });
                        *self = Self::default();
                    }
                });
            });
        });
        grant
    }
}
