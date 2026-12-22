use crate::{
    Commands, ModelInfo,
    egui::*,
    theme::*,
    workspace::{Command, Snapshot, is_drive, peer_id},
};
use ph_runtime::Peer;
use ph_sdk::DocumentKey;
use std::collections::BTreeMap;

pub(crate) enum Dialog {
    Drive,
    New,
    Folder,
    Move(String),
    RenameFolder(String, String),
    RemoveFolder(String, String),
    Rename(DocumentKey, String),
    Duplicate(DocumentKey, String),
    Delete(DocumentKey, String),
    Network,
    Account,
    Sharing(DocumentKey),
}
pub(crate) struct DialogState {
    kind: Dialog,
    name: String,
    model: String,
    folder: Option<String>,
    url: String,
    drive: String,
    authenticate: bool,
    audience: String,
    focus: bool,
    account: crate::account::Panel,
    sharing: crate::sharing::Panel,
    protected: bool,
}
impl DialogState {
    pub(crate) fn new(kind: Dialog, models: &BTreeMap<String, ModelInfo>) -> Self {
        let name = match &kind {
            Dialog::Duplicate(_, name) => format!("{name} copy"),
            Dialog::Rename(_, name) | Dialog::RenameFolder(_, name) => name.clone(),
            _ => String::new(),
        };
        let model = if models.contains_key(ph_examples::SPRINT) {
            ph_examples::SPRINT.into()
        } else {
            models
                .keys()
                .find(|s| !is_drive(s))
                .cloned()
                .unwrap_or_default()
        };
        Self {
            kind,
            name,
            model,
            folder: None,
            url: "http://127.0.0.1:4001/graphql/r".into(),
            drive: String::new(),
            authenticate: false,
            audience: String::new(),
            focus: true,
            account: Default::default(),
            sharing: Default::default(),
            protected: false,
        }
    }
    pub(crate) fn show(
        &mut self,
        ctx: &Context,
        data: &Snapshot,
        models: &BTreeMap<String, ModelInfo>,
        commands: &Commands,
        sync: &BTreeMap<String, Result<String, String>>,
    ) -> bool {
        let mut close = false;
        let modal=Modal::new(Id::unique("workspace-dialog")).frame(Frame::new().fill(WHITE).corner_radius(14).inner_margin(24).stroke(Stroke::new(1.,LINE))).show(ctx,|ui|{
            ui.set_width((if matches!(self.kind,Dialog::Account|Dialog::Sharing(_)){478_f32}else{395.}).min((ctx.content_rect().width()-72.).max(260.)));
            let (heading,submit)=match self.kind{
                Dialog::Drive=>("New drive","Create drive"),
                Dialog::New=>("New document","Create document"),
                Dialog::Folder=>("New folder","Create folder"),
                Dialog::RenameFolder(..)|Dialog::Rename(..)=>("Rename","Rename"),
                Dialog::Move(_)=>("Move to folder","Move"),
                Dialog::Duplicate(..)=>("Duplicate document","Duplicate"),
                Dialog::Delete(..)=>("Delete document?","Delete"),
                Dialog::RemoveFolder(..)=>("Remove folder?","Remove"),
                Dialog::Network=>("Sync settings","Connect"),
                Dialog::Account=>("Account",""),
                Dialog::Sharing(_)=>("Manage access",""),
            };
            ui.horizontal(|ui|{
                ui.label(text(heading,21.,INK).strong());
                ui.with_layout(Layout::right_to_left(Align::Center),|ui|{if tool(ui,icon::X,"Close").clicked(){close=true;}});
            });
            ui.add_space(11.);
            if let Dialog::Sharing(key)=&self.kind {
                if let Some(access)=data.sharing.as_ref().filter(|s|s.key==*key) {
                    // Permit the centered area to grow after the policy changes.
                    // A max alone keeps the previous, shorter modal height.
                    let height=(ctx.content_rect().height()-125.).max(160.);
                    ScrollArea::vertical().min_scrolled_height(height).max_height(height).show(ui,|ui|{
                        self.sharing.show(ui,access,data,commands);
                    });
                } else {close=true;}
                return;
            }
            if matches!(self.kind,Dialog::Account){
                if ctx.content_rect().height()>=470.{
                    close|=self.account.show(ui,&data.account,commands);
                }else{
                    let height=(ctx.content_rect().height()-105.).max(180.);
                    ScrollArea::vertical().min_scrolled_height(height).max_height(height).show(ui,|ui|{
                        close|=self.account.show(ui,&data.account,commands);
                    });
                }
                return;
            }
            let mut valid=true;
            let mut enter=false;
            if matches!(self.kind,Dialog::New){
                label(ui,"Document model");
                let selected=models.get(&self.model).map(|v|v.name.as_str()).unwrap_or("Choose a model");
                ComboBox::from_id_salt("model").selected_text(selected).width(ui.available_width()).show_ui(ui,|ui|{
                    for (k,model) in models.iter().filter(|(k,_)|!is_drive(k)){
                        ui.selectable_value(&mut self.model,k.clone(),format!("{}  {}    v{}",glyph(k),model.name,model.version));
                    }
                });
                valid&=!self.model.is_empty();
            }
            match &self.kind{
                Dialog::Network=>{
                    if self.focus{self.drive=data.prefs.drive.as_ref().map(|k|k.document_id.clone()).unwrap_or_default();self.focus=false;}
                    let mut offline=data.prefs.offline;
                    if ui.checkbox(&mut offline,"Work offline").changed(){commands.send(Command::Offline(offline));}
                    if !data.prefs.peers.is_empty(){
                        ScrollArea::vertical().max_height(150.).show(ui,|ui|for peer in &data.prefs.peers{
                            group().show(ui,|ui|{
                                ui.set_width(ui.available_width());
                                ui.horizontal(|ui|{
                                    ui.add(Label::new(text(&peer.url,13.,INK)).truncate());
                                    ui.with_layout(Layout::right_to_left(Align::Center),|ui|if tool(ui,icon::X,"Disconnect this channel").clicked(){
                                        commands.send(Command::Disconnect(peer.id.clone()));
                                    });
                                });
                                muted(ui,format!("Drive  {}",terse(&peer.drive)));
                                if let Some(status)=sync.get(&peer.id){
                                    match status{Ok(ok)=>muted(ui,ok),Err(err)=>{ui.label(text(err,12.,WARN));}}
                                }
                            });
                        });
                        if secondary(ui,"Sync now").clicked(){commands.send(Command::Sync);}
                    }
                    divider(ui);
                    label(ui,"Drive link or Switchboard endpoint");ui.add(TextEdit::singleline(&mut self.url).desired_width(f32::INFINITY));
                    if !Peer::is_drive_link(self.url.trim()){
                        label(ui,"Drive ID");ui.add(TextEdit::singleline(&mut self.drive).desired_width(f32::INFINITY));
                    }
                    ui.checkbox(&mut self.authenticate,"Sign requests with this app key");
                    if self.authenticate{ui.add(TextEdit::singleline(&mut self.audience).hint_text("Audience (optional)").desired_width(f32::INFINITY));}
                    muted(ui,"Connect shares edits with this endpoint and turns on sync.");
                    valid=!self.url.trim().is_empty()&&(Peer::is_drive_link(self.url.trim())||!self.drive.trim().is_empty());
                }
                Dialog::Delete(_,name)=>{ui.label(format!("Delete “{name}” from this workspace and its replicas? Its signed history remains until a separate purge."));}
                Dialog::RemoveFolder(_,name)=>{ui.label(format!("Remove “{name}” from the drive? Documents are retained."));}
                Dialog::Move(id)=>{
                    label(ui,"Destination");
                    let chosen=data.folders.iter().find(|f|self.folder.as_ref()==Some(&f.id)).map(|f|f.name.as_str()).unwrap_or("Drive root");
                    ComboBox::from_id_salt("folder").width(ui.available_width()).selected_text(chosen).show_ui(ui,|ui|{
                        ui.selectable_value(&mut self.folder,None,"Drive root");
                        for folder in data.folders.iter().filter(|f|&f.id!=id){ui.selectable_value(&mut self.folder,Some(folder.id.clone()),&folder.name);}
                    });
                }
                _=>{
                    label(ui,"Name");
                    let r=ui.add(TextEdit::singleline(&mut self.name).desired_width(f32::INFINITY).margin(Margin::symmetric(10,9)));
                    if self.focus{r.request_focus();self.focus=false;}
                    enter=r.lost_focus()&&ui.input(|i|i.key_pressed(Key::Enter));
                    valid&=!self.name.trim().is_empty();
                }
            }
            if matches!(self.kind,Dialog::New|Dialog::Drive) {
                ui.add_space(8.);
                ui.checkbox(&mut self.protected,"Restrict access to this app key");
                if self.protected {
                    muted(ui,"You can add collaborators later in Manage access.");
                }
            }
            ui.add_space(14.);
            ui.with_layout(Layout::right_to_left(Align::Center),|ui|{
                let mut submit_now=enter;
                ui.add_enabled_ui(valid,|ui|{
                    if matches!(self.kind,Dialog::Delete(..)|Dialog::RemoveFolder(..)){
                        submit_now|=ui.add(Button::new(text(submit,14.,WHITE)).fill(WARN).corner_radius(7).min_size(vec2(85.,34.))).clicked();
                    }else{submit_now|=primary(ui,submit).clicked();}
                });
                if secondary(ui,"Cancel").clicked(){close=true;}
                if valid&&submit_now{
                    let name=self.name.trim().to_string();
                    let cmd=match &self.kind{
                        Dialog::Account|Dialog::Sharing(_)=>return,
                        Dialog::Drive if self.protected=>Command::NewProtected{model:ph_drive::DRIVE.into(),name},
                        Dialog::New if self.protected=>Command::NewProtected{model:self.model.clone(),name},
                        Dialog::Drive=>Command::New{model:ph_drive::DRIVE.into(),name},
                        Dialog::New=>Command::New{model:self.model.clone(),name},
                        Dialog::Folder=>Command::Folder(name),
                        Dialog::Rename(key,_)=>Command::Rename(key.clone(),name),
                        Dialog::Duplicate(key,_)=>Command::Duplicate(key.clone(),name),
                        Dialog::Delete(key,_)=>Command::Delete(key.clone()),
                        Dialog::Move(id)=>Command::Move{id:id.clone(),folder:self.folder.clone()},
                        Dialog::RenameFolder(id,_)=>Command::RenameNode{id:id.clone(),name},
                        Dialog::RemoveFolder(id,_)=>Command::RemoveNode{id:id.clone(),delete:false},
                        Dialog::Network=>{
                            let id=if Peer::is_drive_link(self.url.trim()){""}else{self.drive.trim()};
                            let mut peer=Peer::new(&peer_id(),self.url.trim(),id);
                            peer.authenticated=self.authenticate;
                            peer.audience=(!self.audience.trim().is_empty()).then(||self.audience.trim().into());
                            Command::Connect(peer)
                        },
                    };
                    commands.send(cmd);close=true;
                }
            });
        });
        close || modal.should_close()
    }
}
