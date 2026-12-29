//! Draw one screen and store it as a PNG file. `interop/look.mjs`
//! puts the same screen of Connect next to it.
use anyhow::{Context as _, Result, bail};
use clap::Parser;
use ph_desktop::{
    Config, Desktop, Picture, Pretend, Step, Still, eframe,
    egui::*,
    icons,
    runtime::Approved,
    theme::{self, Field, Look, Notice, Size, Tokens, Tone},
};
use std::path::PathBuf;

#[derive(Parser)]
struct Options {
    /// controls, dialog, icons or window.
    screen: String,
    #[arg(long)]
    dark: bool,
    #[arg(long, num_args = 2, default_values_t = [1200., 780.])]
    size: Vec<f32>,
    /// A drive of the workspace.
    #[arg(long)]
    drive: Vec<String>,
    /// The page of the window: settings, or a drive with the folders below it.
    #[arg(long)]
    page: Option<String>,
    /// A folder `Drive/Folder/`, a document `Drive/Name|lab/sprint`, or a file
    /// to import `Drive/Name|FILE.phd`.
    #[arg(long)]
    entry: Vec<String>,
    /// The installed version of a document type, such as `lab/sprint=2`,
    /// or `lab/sprint=none`.
    #[arg(long)]
    model: Vec<String>,
    #[arg(long)]
    without_editors: bool,
    #[arg(long)]
    developer: bool,
    #[arg(long)]
    broken: Option<String>,
    #[arg(long)]
    connection: Option<String>,
    /// Open this dialog, for example `drive-settings`.
    #[arg(long)]
    dialog: Option<String>,
    /// The manifest of a package that the app loads at the start.
    #[arg(long)]
    package: Vec<PathBuf>,
    /// The manifest of a package that a person can install.
    #[arg(long)]
    offer: Vec<PathBuf>,
    /// The profile is in a new folder and not in memory.
    #[arg(long)]
    stored: bool,
    /// The profile knows a server with two dead letters.
    #[arg(long, requires = "stored")]
    remote: bool,
    /// A document that the system opens with the app.
    #[arg(long)]
    open: Vec<PathBuf>,
    /// `NAME=ADDRESS` of a person who signed in.
    #[arg(long)]
    person: Option<String>,
    /// What the person does, for example `move 200 120`, `down` and `up`.
    #[arg(long)]
    step: Vec<Step>,
    #[arg(long)]
    output: PathBuf,
}
fn main() -> Result<()> {
    let options = Options::parse();
    let look = if options.dark {
        Look::Dark
    } else {
        Look::Light
    };
    let folder = options.stored.then(tempfile::tempdir).transpose()?;
    let folder = folder.as_ref().map(|folder| folder.path());
    let mut config = folder.map_or_else(Config::in_memory, Config::at);
    config.packages = options.package;
    let offers = options.offer.into_iter().map(|manifest| Approved {
        registry_url: "https://registry.example.com".into(),
        ..Approved::local(manifest)
    });
    config.catalog = offers.collect();
    if options.remote {
        tokio::runtime::Runtime::new()?.block_on(letters(config.clone()))?;
    }
    let desktop = Desktop::new(config)
        .window_size(options.size[0], options.size[1])
        .hidden()
        .open(options.open);
    if options.screen == "window" {
        return desktop
            .picture(Picture {
                file: options.output,
                look,
                drives: options.drive,
                page: options.page,
                entries: options.entry,
                steps: options.step,
                pretend: Pretend {
                    models: options
                        .model
                        .iter()
                        .map(|model| {
                            let (id, version) = model.split_once('=').context("ID=VERSION")?;
                            let version = match version {
                                "none" => None,
                                version => Some(version.parse()?),
                            };
                            Ok((id.to_owned(), version))
                        })
                        .collect::<Result<_>>()?,
                    without_editors: options.without_editors,
                    developer: options.developer,
                    broken: options.broken,
                    connection: options.connection,
                    dialog: options.dialog,
                    person: options.person.map(|person| {
                        let (name, address) = person.rsplit_once('=').unwrap_or_default();
                        (name.to_owned(), address.to_owned())
                    }),
                },
            })
            .run();
    }
    let draw: fn(&mut Ui) = match options.screen.as_str() {
        "controls" => controls,
        "dialog" => dialog,
        "icons" => all_icons,
        other => bail!("unknown screen {other}"),
    };
    desktop.run_window(
        async |_| Ok(()),
        move |cc, _| {
            look.apply(&cc.egui_ctx);
            let still = Still::new(options.output);
            Ok(Box::new(Screen { still, draw }))
        },
    )
}
/// Receive two documents before their model is there.
async fn letters(mut config: Config) -> Result<()> {
    use ph_desktop::runtime::Runtime;
    use ph_sdk::{Action, Client, Reactor};
    use ph_sync::{Envelope, Remote, Role, SyncManager};
    // The app does not have this model, so the letters stay.
    let mut models = ph_sdk::Registry::new();
    models.register(ph_examples::intake()?)?;
    let host: Client = Reactor::memory(models)?.into();
    let name = "team server";
    config.packages.clear();
    let runtime = Runtime::open(config).await?;
    let mut registry = ph_sdk::Registry::new();
    registry.register(ph_examples::drive()?)?;
    let store = runtime.client.reactor().store().clone();
    let sync = SyncManager::new(Reactor::builder(registry).store(store).build()?);
    let mut docs = vec![];
    for name in ["First plan", "Second plan"] {
        docs.push(host.create_named(ph_examples::INTAKE, name).await?.key());
    }
    let ids = docs.iter().map(|key| key.document_id.clone()).collect();
    sync.register(&Remote::drive(name, "hub").only(ids), None)
        .await?;
    for key in docs {
        let mark = serde_json::json!({"label":"a","n":1});
        host.apply(&key, Action::new("MARK", mark)).await?;
        let rows = host.read().operations(&key, &Default::default()).await?;
        let page = [Envelope::operations(name, key.document_id, vec![], rows)];
        sync.receive(Role::Request, name, &page).await?;
    }
    runtime.close().await
}
struct Screen {
    still: Still,
    draw: fn(&mut Ui),
}
impl eframe::App for Screen {
    fn ui(&mut self, ui: &mut Ui, _: &mut eframe::Frame) {
        let fill = Tokens::of(ui).background;
        let frame = Frame::new().fill(fill);
        CentralPanel::default().frame(frame).show(ui, self.draw);
        self.still.step(ui.ctx());
    }
    fn logic(&mut self, ctx: &Context, _: &mut eframe::Frame) {
        Still::draw_hidden(ctx);
    }
    fn raw_input_hook(&mut self, _: &Context, raw: &mut RawInput) {
        self.still.inject(raw);
    }
}

/// The same places as in `interop/look/connect.jsx`.
fn at<R>(ui: &mut Ui, x: f32, y: f32, width: f32, add: impl FnOnce(&mut Ui) -> R) -> R {
    let rect = Rect::from_min_size(pos2(x, y), vec2(width, 400.));
    let place = UiBuilder::new()
        .id_salt((x as i32, y as i32))
        .max_rect(rect);
    ui.scope_builder(place, |ui| {
        ui.spacing_mut().item_spacing = Vec2::ZERO;
        add(ui)
    })
    .inner
}
fn controls(ui: &mut Ui) {
    let tones = [Tone::Dark, Tone::Light, Tone::Red, Tone::Blue];
    for (row, size) in [(24., Size::Medium), (88., Size::Small)] {
        for (i, tone) in tones.into_iter().enumerate() {
            let x = 24. + 130. * i as f32;
            at(ui, x, row, 200., |ui| {
                theme::button(ui, tone, size, "Button")
            });
            at(ui, x + 540., row, 200., |ui| {
                ui.add_enabled_ui(false, |ui| theme::button(ui, tone, size, "Button"));
            });
        }
    }
    at(ui, 24., 140., 170., |ui| {
        theme::modal_button(ui, false, "Cancel")
    });
    at(ui, 206., 140., 170., |ui| {
        theme::modal_button(ui, true, "Create")
    });
    at(ui, 388., 140., 170., |ui| {
        ui.add_enabled_ui(false, |ui| theme::modal_button(ui, true, "Create"));
    });
    let mut value = "Product studio".to_owned();
    let mut empty = String::new();
    at(ui, 24., 212., 300., |ui| Field::new(&mut value).show(ui));
    at(ui, 340., 212., 300., |ui| {
        Field::new(&mut empty)
            .icon(icons::HDD)
            .hint("Drive name")
            .show(ui)
    });
    at(ui, 656., 212., 300., |ui| {
        let error = Some("Enter a name");
        Field::new(&mut value).error(error).show(ui)
    });
    at(ui, 24., 300., 300., |ui| Field::new(&mut value).small(ui));
    at(ui, 340., 300., 300., |ui| {
        Field::new(&mut empty).hint("Drive name").small(ui)
    });
    let items = ["Private", "Public", "Team"].map(|name| (name, name.to_owned()));
    let mut chosen = "Private";
    at(ui, 24., 360., 362., |ui| {
        theme::select(ui, "closed", &mut chosen, &items);
    });
    at(ui, 410., 360., 362., |ui| {
        let id = ui.make_persistent_id("open");
        ui.data_mut(|d| d.insert_temp(id, true));
        theme::select(ui, "open", &mut chosen, &items);
    });
    for (i, (mut on, enabled)) in [(false, true), (true, true), (false, false), (true, false)]
        .into_iter()
        .enumerate()
    {
        let x = 24. + 130. * i as f32;
        if enabled {
            at(ui, x, 540., 100., |ui| theme::toggle(ui, &mut on, "On"));
        }
        at(ui, x, 584., 120., |ui| {
            ui.add_enabled_ui(enabled, |ui| theme::checkbox(ui, &mut on, "Offline"));
        });
    }
    let mut tab = 0;
    at(ui, 24., 624., 420., |ui| {
        theme::tabs(
            ui,
            &mut tab,
            &[(0, "Drives"), (1, "Documents"), (2, "Packages")],
        );
    });
    let mut look = if ui.ctx().theme() == Theme::Dark {
        Look::Dark
    } else {
        Look::Light
    };
    at(ui, 480., 630., 200., |ui| {
        theme::theme_switch(ui, &mut look)
    });
    at(ui, 24., 700., 300., |ui| {
        theme::tip_body(ui, Tokens::of(ui), "Create a new drive");
    });
    at(ui, 200., 700., 300., |ui| {
        theme::menu_body(ui, |ui| {
            theme::menu_item(ui, Some(icons::PENCIL), "Rename");
            theme::menu_item(ui, Some(icons::DUPLICATED), "Duplicate");
            theme::menu_danger(ui, Some(icons::TRASH), "Delete");
        });
    });
    theme::toast(
        ui.ctx(),
        Id::unique("toast"),
        Notice::Success,
        "Document exported successfully",
    );
}
fn dialog(ui: &mut Ui) {
    let ctx = ui.ctx().clone();
    theme::modal(&ctx, Id::unique("dialog"), 400., |ui| {
        ui.spacing_mut().item_spacing = Vec2::ZERO;
        theme::modal_title(ui, "Delete drive");
        ui.add_space(24. + 8. + 16.);
        let color = Tokens::of(ui).foreground;
        ui.vertical_centered(|ui| {
            ui.set_max_width(326.);
            let body = "Are you sure you want to delete this drive? All files and subfolders within it will be removed.";
            ui.label(theme::text(body, 16., color).line_height(Some(24.)));
        });
        ui.add_space(16. + 32.);
        theme::modal_buttons(ui, "Cancel", "Delete", true);
    });
}
fn all_icons(ui: &mut Ui) {
    let color = Tokens::of(ui).foreground;
    for (i, (_, glyph)) in icons::ALL.iter().enumerate() {
        for (row, size) in [(0., 16.), (22., 24.), (52., 32.)] {
            let x = 24. + 46. * (i % 25) as f32;
            let y = 24. + 100. * (i / 25) as f32 + row;
            let center = pos2(x + 16., y + size / 2.);
            let font = FontId::proportional(size);
            ui.painter()
                .text(center, Align2::CENTER_CENTER, glyph, font, color);
        }
    }
}
