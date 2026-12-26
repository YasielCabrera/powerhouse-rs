//! `queue-inspector.tsx`: the jobs that wait and the ones that run.
use super::*;
use ph_sdk::{
    Reactor,
    reactor::{QueueEntry, QueueState},
};
use std::time::{Duration, Instant};

/// How often the page reads the queue.
const EVERY: Duration = Duration::from_secs(2);
/// The page has at most this number of jobs. Its text also has the total.
const JOBS: usize = 100;

/// The queue stops only as long as this page is open. A window with a stopped
/// queue would wait forever for the next change of a document.
struct Stopped {
    reactor: Reactor,
    executor: tokio::runtime::Handle,
}
impl Drop for Stopped {
    fn drop(&mut self) {
        // At once, so that a window that closes now can still end its jobs.
        self.reactor.release_queue();
        let reactor = self.reactor.clone();
        self.executor.spawn(async move {
            if let Err(error) = reactor.recover().await {
                tracing::warn!(%error, "the queue starts again with the next job");
            }
        });
    }
}

#[derive(Default)]
pub(super) struct Queue {
    jobs: Load<QueueState>,
    read: Option<Instant>,
    grid: Grid,
    stopped: Option<Stopped>,
}
impl Queue {
    fn read(&mut self, ctx: &Context, around: &Around) {
        let reactor = around.client.reactor().clone();
        self.jobs
            .start(ctx, around, async move { reactor.queue_page(JOBS).await });
    }
}
fn status(job: &QueueEntry) -> &'static str {
    match job.status {
        ph_sdk::reactor::JobStatus::Running => "executing",
        _ => "pending",
    }
}
/// The text of a cell of this column, and what the order of it compares.
fn text(job: &QueueEntry, column: usize) -> String {
    match column {
        1 => job.id.clone(),
        2 => job.kind.into(),
        3 => job.document_id.clone(),
        4 => job.scope.clone(),
        5 => job.branch.clone(),
        6 => job.created_at.clone(),
        _ => status(job).into(),
    }
}
impl Page for Queue {
    fn show(&mut self, ui: &mut Ui, around: &mut Around) -> Option<Viewer> {
        let t = Tokens::of(ui);
        let ctx = ui.ctx().clone();
        if self.jobs.arrived() {
            self.grid.changed();
            self.read = Some(Instant::now());
        }
        let rest = self.read.map(|at| EVERY.saturating_sub(at.elapsed()));
        if !self.jobs.loading() {
            match rest {
                Some(rest) if !rest.is_zero() => ctx.request_repaint_after(rest),
                _ => self.read(&ctx, around),
            }
        }
        let reactor = around.client.reactor();
        let paused = reactor.queue_paused();
        let mut turn = false;
        title(ui, "Queue Inspector", |ui| {
            if refresh(ui, false) {
                self.read = None;
            }
            let (glyph, name, color) = match paused {
                true => (icon::ARROW_FILLED_RIGHT, "Resume", t.success),
                false => (icon::ELLIPSIS, "Pause", t.warning),
            };
            turn = button(ui, Some((glyph, 14.)), name, Paint::Edge(color)).clicked();
        });
        if turn {
            // Dropping it lets the queue go on.
            self.stopped = (!paused).then(|| {
                reactor.pause_queue();
                Stopped {
                    reactor: reactor.clone(),
                    executor: around.executor.clone(),
                }
            });
            if paused {
                // Another tool can have stopped it.
                drop(Stopped {
                    reactor: reactor.clone(),
                    executor: around.executor.clone(),
                });
            }
            self.read = None;
        }
        ui.add_space(8.);
        if let Some(error) = self.jobs.error() {
            failure(ui, error);
            return None;
        }
        let state = self.jobs.value();
        let (waiting, running) = state.map_or((0, 0), |s| (s.total_pending, s.total_executing));
        let size = vec2(ui.available_width(), 36.);
        let (bar, _) = ui.allocate_exact_size(size, Sense::hover());
        ui.painter().rect_filled(bar, 8., t.muted);
        let layout = Layout::left_to_right(Align::Center);
        let place = bar.shrink2(vec2(16., 0.));
        let line = &mut ui.new_child(UiBuilder::new().max_rect(place).layout(layout));
        let (color, name) = match paused {
            true => (t.warning, "Paused"),
            false => (t.success, "Running"),
        };
        let (dot, _) = line.allocate_exact_size(Vec2::splat(8.), Sense::hover());
        line.painter().circle_filled(dot.center(), 4., color);
        line.add_space(8.);
        write(line, name, Line::new(14., 500., t.foreground), 20.);
        for (name, count) in [("Pending: ", waiting), ("Executing: ", running)] {
            line.add_space(16.);
            write(line, name, Line::new(14., 400., t.foreground), 20.);
            let count = count.to_string();
            write(line, count, Line::new(14., 500., t.foreground), 20.);
        }
        ui.add_space(8.);

        let jobs = state.map(|s| s.executing_jobs.iter().chain(&s.pending_jobs));
        let mut jobs: Vec<_> = jobs.into_iter().flatten().collect();
        self.grid.sort(&mut jobs, |a, b, column| match column {
            7 => a.retry_count.cmp(&b.retry_count),
            column => text(a, column).cmp(&text(b, column)),
        });
        let columns = [
            Column::new("", 60.).fixed(),
            Column::new("ID", 120.),
            Column::new("Kind", 80.),
            Column::new("Document ID", 150.),
            Column::new("Scope", 100.),
            Column::new("Branch", 100.),
            Column::new("Created At", 160.),
            Column::new("Retries", 70.),
            Column::new("Status", 100.),
        ];
        let row = |i: usize| {
            let job = jobs[i];
            let view = Action {
                name: "View",
                glyph: None,
                paint: Paint::Tint(t.info),
                opens: false,
            };
            let created = chrono::DateTime::parse_from_rfc3339(&job.created_at);
            let created = created.map_or_else(
                |_| job.created_at.clone(),
                |at| {
                    let at = at.with_timezone(&chrono::Local);
                    at.format("%x, %X").to_string()
                },
            );
            let status = status(job);
            let paint = match status {
                "executing" => Paint::Tint(t.success),
                _ => Paint::Muted,
            };
            let badge = |name: &str, paint| Cell::Badge {
                name: name.into(),
                paint,
                round: false,
            };
            vec![
                Cell::Actions(vec![view], format!("job {}", i + 1)),
                Cell::id(&job.id),
                badge(job.kind, Paint::Tint(t.info)),
                Cell::id(&job.document_id),
                Cell::text(&job.scope),
                Cell::text(&job.branch),
                Cell::text(created),
                Cell::text(job.retry_count.to_string()),
                badge(status, paint),
            ]
        };
        let nothing = match state {
            Some(_) => "No jobs in queue",
            None => "Loading...",
        };
        let room = ui.available_height() - 28.;
        let event = self.grid.show(ui, &columns, jobs.len(), nothing, room, row);
        ui.add_space(8.);
        let (shown, all) = (jobs.len(), waiting + running);
        let words = match shown < all {
            true => format!("Showing {shown} of {all} job(s)"),
            false => format!("Showing {shown} job(s)"),
        };
        write(ui, words, Line::new(14., 400., t.foreground), 20.);
        match event? {
            Event::Sort => None,
            Event::Press(row, _) => {
                let mut job = serde_json::to_value(jobs[row]).unwrap_or_default();
                job["status"] = status(jobs[row]).into();
                Some(Viewer::new("Job", job))
            }
        }
    }
}
