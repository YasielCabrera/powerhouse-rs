//! `integrity-inspector.tsx`: compare what the store keeps of a document with
//! a replay of its operations, and calculate it again.
use super::*;
use futures::FutureExt;
use ph_sdk::reactor::Validation;
use ph_wire::Fault;

enum Answer {
    Checked(Validation),
    /// The document, and the number of its scopes.
    Rebuilt(String, usize),
}
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Check,
    Keyframes,
    Snapshots,
}
#[derive(Default)]
pub(super) struct Integrity {
    document: String,
    branch: String,
    /// The person has to agree to this one.
    asked: Option<Kind>,
    answer: Load<Answer>,
}
impl Integrity {
    fn start(&mut self, ctx: &Context, around: &Around, kind: Kind) {
        self.asked = None;
        self.answer.shown = None;
        let branch = match self.branch.trim() {
            "" => "main",
            branch => branch,
        };
        let key = DocumentKey::new(self.document.trim(), branch);
        let reactor = around.client.reactor().clone();
        let work = async move {
            if kind == Kind::Check {
                let report = reactor.validate_document(&key).await?;
                return Ok(Answer::Checked(report));
            }
            // A replay makes the keyframes and the snapshots at once.
            let document = reactor.rebuild(&key).await?;
            let scopes = document.revisions.len();
            Ok(Answer::Rebuilt(document.header.id, scopes))
        };
        // Only a rebuild goes on after the page closed.
        let work = match kind {
            Kind::Check => work.boxed(),
            _ => detached(around, work).boxed(),
        };
        let id = self.document.trim().to_owned();
        let work = async move {
            let missing = |error: &anyhow::Error| {
                error.downcast_ref::<Fault>() == Some(&Fault::DOCUMENT_NOT_FOUND)
            };
            work.await.map_err(|error| match missing(&error) {
                true => anyhow::anyhow!("Document not found: {id}"),
                false => error,
            })
        };
        self.answer.start(ctx, around, work);
    }
}
impl Page for Integrity {
    fn show(&mut self, ui: &mut Ui, around: &mut Around) -> Option<Viewer> {
        let t = Tokens::of(ui);
        let ctx = ui.ctx().clone();
        self.answer.arrived();
        heading(ui, "Integrity Inspector", 28., |_| ());
        ui.add_space(12.);
        let size = vec2(ui.available_width(), 54.);
        let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
        let mut low = rect;
        low.min.y += 20.;
        let layout = Layout::right_to_left(Align::Center);
        let row = &mut ui.new_child(UiBuilder::new().max_rect(low).layout(layout));
        row.spacing_mut().item_spacing.x = 8.;
        let ready = !self.document.trim().is_empty();
        let free = ready && !self.answer.loading() && self.asked.is_none();
        let mut pressed = None;
        row.add_enabled_ui(free, |ui| {
            let buttons = [
                (
                    Kind::Snapshots,
                    icon::RELOAD,
                    "Rebuild Snapshots",
                    t.warning,
                ),
                (
                    Kind::Keyframes,
                    icon::RELOAD,
                    "Rebuild Keyframes",
                    t.warning,
                ),
                (Kind::Check, icon::CHECKMARK, "Validate", t.info),
            ];
            for (kind, glyph, name, color) in buttons {
                if button(ui, Some((glyph, 14.)), name, Paint::Edge(color)).clicked() {
                    pressed = Some(kind);
                }
            }
        });
        let right = row.min_rect().left() - 12.;
        let parts = [
            (
                "Document ID",
                "Enter document ID",
                rect.left()..right - 172.,
                &mut self.document,
            ),
            (
                "Branch (optional)",
                "main",
                right - 160.0..right,
                &mut self.branch,
            ),
        ];
        for (name, hint, across, value) in parts {
            let across = Rangef::new(across.start, across.end);
            let place = Rect::from_x_y_ranges(across, rect.y_range());
            let ui = &mut ui.new_child(UiBuilder::new().max_rect(place).id_salt(name));
            write(ui, name, Line::new(12., 500., t.foreground), 16.);
            ui.add_space(4.);
            let field = Field::new(value).hint(hint).low(ui, false);
            field.widget_info(|| WidgetInfo::labeled(Role::TextInput, true, name));
            if entered(ui, &field) && free {
                pressed = Some(Kind::Check);
            }
        }
        match pressed {
            Some(Kind::Check) => self.start(&ctx, around, Kind::Check),
            Some(kind) => self.asked = Some(kind),
            None => (),
        }
        ui.add_space(12.);
        if let Some(kind) = self.asked {
            let question = match kind {
                Kind::Keyframes => "This will delete all keyframes for this document. Continue?",
                _ => "This will invalidate all cached snapshots for this document. Continue?",
            };
            match ask(ui, question) {
                Some(true) => self.start(&ctx, around, kind),
                Some(false) => self.asked = None,
                None => (),
            }
            ui.add_space(12.);
        }
        let place = ui.available_rect_before_wrap();
        let edge = Stroke::new(1., t.border);
        ui.painter()
            .rect_stroke(place, 8., edge, StrokeKind::Inside);
        let ui = &mut ui.new_child(UiBuilder::new().max_rect(place.shrink(17.)));
        let idle = match (self.answer.loading(), &self.answer.shown) {
            (true, _) => Some("Running..."),
            (false, None) => Some("Enter a document ID and run an action"),
            _ => None,
        };
        if let Some(words) = idle {
            let color = t.muted_foreground;
            let galley = Line::new(14., 400., color).galley(ui, words);
            let at = place.center() - galley.rect.center().to_vec2();
            ui.painter().galley(at, galley, color);
        } else if let Some(error) = self.answer.error() {
            failure(ui, error);
        } else if let Some(answer) = self.answer.value() {
            ScrollArea::vertical()
                .auto_shrink(false)
                .show(ui, |ui| report(ui, answer));
        }
        None
    }
}
/// The question above the result, with its own buttons.
fn ask(ui: &mut Ui, question: &str) -> Option<bool> {
    let t = Tokens::of(ui);
    let size = vec2(ui.available_width(), 46.);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    let fill = t.warning.gamma_multiply(0.1);
    let edge = Stroke::new(1., t.warning);
    ui.painter().rect(rect, 4., fill, edge, StrokeKind::Inside);
    let layout = Layout::left_to_right(Align::Center);
    let place = rect.shrink2(vec2(13., 0.));
    let ui = &mut ui.new_child(UiBuilder::new().max_rect(place).layout(layout));
    ui.spacing_mut().item_spacing.x = 12.;
    write(ui, question, Line::new(14., 400., t.warning), 20.);
    let yes = button(ui, None, "Confirm", Paint::Edge(t.warning)).clicked();
    let no = button(ui, None, "Cancel", Paint::Plain).clicked();
    (yes || no).then_some(yes)
}
fn report(ui: &mut Ui, answer: &Answer) {
    let t = Tokens::of(ui);
    let (good, words, document) = match answer {
        Answer::Checked(report) => {
            let issues = report.keyframe_issues.len()
                + report.snapshot_issues.len()
                + report.stream_order_issues.len();
            let words = match report.is_consistent {
                true => "Document is consistent".into(),
                false => format!("Found {issues} issue(s)"),
            };
            (report.is_consistent, words, &report.document_id)
        }
        Answer::Rebuilt(document, _) => (true, "Rebuild complete".into(), document),
    };
    ui.horizontal(|ui| {
        let (dot, _) = ui.allocate_exact_size(vec2(12., 20.), Sense::hover());
        let color = if good { t.success } else { t.destructive };
        ui.painter().circle_filled(dot.center(), 6., color);
        ui.add_space(8.);
        write(ui, words, Line::new(14., 500., t.foreground), 20.);
    });
    ui.add_space(8.);
    let id = format!("Document: {document}");
    write(ui, id, Line::new(12., 400., t.muted_foreground), 16.);
    match answer {
        Answer::Rebuilt(_, scopes) => {
            ui.add_space(8.);
            let words = format!("Scopes invalidated: {scopes}");
            write(ui, words, Line::new(14., 400., t.foreground), 20.);
        }
        Answer::Checked(report) => {
            let parts = [
                ("Keyframe Issues", &report.keyframe_issues),
                ("Snapshot Issues", &report.snapshot_issues),
                ("Operation Issues", &report.stream_order_issues),
            ];
            for (name, issues) in parts {
                if !issues.is_empty() {
                    ui.add_space(12.);
                    write(ui, name, Line::new(14., 500., t.foreground), 20.);
                    ui.add_space(4.);
                    ui.push_id(name, |ui| table(ui, issues));
                }
            }
        }
    }
}
/// The issues of one kind. The Reactor tells the scope and the place only for
/// some of them.
fn table(ui: &mut Ui, issues: &[Value]) {
    const FIELDS: [(&str, &str); 4] = [
        ("Scope", "scope"),
        ("Revision", "revision"),
        ("Index", "index"),
        ("Reason", "reason"),
    ];
    let known = |(_, field): &&(&str, &str)| issues.iter().any(|issue| !issue[*field].is_null());
    let fields: Vec<_> = FIELDS.iter().filter(known).collect();
    let columns: Vec<_> = fields
        .iter()
        .map(|(name, _)| Column::new(name, 80.).fixed())
        .collect();
    let row = |i: usize| {
        let cell = |(_, field): &&(&str, &str)| match &issues[i][*field] {
            Value::Null => Cell::text("-"),
            Value::String(value) => Cell::text(value),
            value => Cell::text(value.to_string()),
        };
        fields.iter().map(cell).collect()
    };
    let room = HIGHEST;
    Grid::default().show(ui, &columns, issues.len(), "", room, row);
}
/// A long list of issues scrolls in its own table.
const HIGHEST: f32 = 360.;
