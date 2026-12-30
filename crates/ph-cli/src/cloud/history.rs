//! `deployments.json` in the project: what `ph-rs cloud deploy` uploaded, and
//! which form of the store each version of the server writes. It has no secret,
//! and a second person needs it to take a deployment back, so it belongs into
//! Git.
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use ph_store::sql::{EMBEDDED_MIGRATIONS, Migration, lowest_reader};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

pub const FILE: &str = "deployments.json";
/// A deployment of the platform can begin a little before its time.
const EARLIER: TimeDelta = TimeDelta::seconds(5);

/// The form of the store that a server writes. The package of the server has it
/// in its `package.json`, because `ph-rs` can have another version.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Form {
    /// The lowest form that a server must know to read the store after it.
    reads: u32,
    /// All of them since the first release.
    changes: Vec<Step>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Step {
    name: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    slow: bool,
}
impl Form {
    /// The one of a server with the version of this program.
    pub fn own() -> Self {
        Self::of(EMBEDDED_MIGRATIONS)
    }
    fn of(all: &[Migration]) -> Self {
        let step = |step: &Migration| Step {
            name: step.name.into(),
            slow: step.slow,
        };
        Self {
            reads: lowest_reader(all),
            changes: all.iter().map(step).collect(),
        }
    }
    fn number(&self) -> u32 {
        self.changes.len() as u32
    }
}
/// What the platform runs now.
#[derive(Clone, Debug, PartialEq)]
pub struct Running {
    pub version_id: String,
    /// Since then, by the clock of the platform.
    pub since: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Deployment {
    /// The one of the platform. None if nobody knows whether the upload ended.
    pub version_id: Option<String>,
    /// Only without that one: what ran before the upload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub over: Option<String>,
    /// The version of the server.
    pub server: String,
    /// The form of the store that this server writes.
    pub layout: u32,
    /// The lowest form that a server must know to read the store after it.
    pub reads: u32,
    /// A moment before this server began, by the clock of the platform.
    pub before: DateTime<Utc>,
    /// How many objects are the server. None if an earlier `ph-rs` wrote this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objects: Option<u32>,
    /// Somebody took it back, and the store kept what it had changed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub taken_back: bool,
}

#[derive(Default, Serialize, Deserialize)]
struct Content {
    deployments: Vec<Deployment>,
    /// The store went back for this version, which begins next.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    returned: Option<String>,
}
pub struct History {
    path: PathBuf,
    all: Vec<Deployment>,
    returned: Option<String>,
}

/// What a deployment does to the form of the store.
#[derive(Debug, PartialEq)]
pub struct Change {
    from: u32,
    to: u32,
    reads: u32,
    /// The version of the server before it.
    server: String,
    steps: Vec<Step>,
}
impl Change {
    fn between(last: &Deployment, form: &Form) -> Option<Self> {
        let to = form.number();
        let new = form.changes.get(last.layout as usize..);
        (last.layout != to).then(|| Self {
            from: last.layout,
            to,
            reads: form.reads,
            server: last.server.clone(),
            steps: new.unwrap_or_default().to_vec(),
        })
    }
    /// Whether the new server is the older one.
    pub fn is_back(&self) -> bool {
        self.to < self.from
    }
    pub fn lines(&self) -> Vec<String> {
        let mut lines = vec![format!(
            "changes the form of the store from {} to {}",
            self.from, self.to
        )];
        lines.extend(self.steps.iter().map(|Step { name, slow }| match slow {
            false => format!("{name} is a quick change. It is done when the server starts"),
            true => format!(
                "{name} is a slow change. The server works while it converts the documents, and `ph-rs maintenance status` shows how far it is"
            ),
        }));
        lines.push(if self.reads <= self.from {
            format!(
                "The server {} can read the store after that, so `ph-rs cloud rollback` loses nothing",
                self.server
            )
        } else {
            format!(
                "The server {} cannot read the store after that. `ph-rs cloud rollback` can then only take back the whole store with it, for 30 days",
                self.server
            )
        });
        lines
    }
    pub fn report(&self) -> Value {
        let step = |step: &Step| json!({"name": step.name, "kind": if step.slow { "slow" } else { "quick" }});
        json!({
            "from": self.from,
            "to": self.to,
            "reads": self.reads,
            "changes": self.steps.iter().map(step).collect::<Vec<_>>(),
        })
    }
}

/// Which version a rollback deploys, and what the store needs before it.
#[derive(Clone, Debug, PartialEq)]
pub struct Back {
    pub version_id: String,
    pub server: String,
    /// The store must go back to this moment, because this server could not
    /// read it otherwise.
    pub moment: Option<DateTime<Utc>>,
    /// How many objects this version has, if somebody noted it.
    pub objects: Option<u32>,
    /// The most that a version had. Each of them can have drives.
    pub most: u32,
}

impl History {
    pub fn read(folder: &Path) -> Result<Self> {
        let path = folder.join(FILE);
        let content: Content = match fs::read(&path) {
            Ok(text) => serde_json::from_slice(&text)
                .with_context(|| format!("{} is not valid", path.display()))?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Content::default(),
            Err(error) => return Err(error).context(FILE),
        };
        Ok(Self {
            path,
            all: content.deployments,
            returned: content.returned,
        })
    }
    fn write(&self) -> Result<()> {
        let folder = self.path.parent().context("no folder")?;
        let mut file = tempfile::NamedTempFile::new_in(folder)?;
        let content = Content {
            deployments: self.all.clone(),
            returned: self.returned.clone(),
        };
        serde_json::to_writer_pretty(&mut file, &content)?;
        file.write_all(b"\n")?;
        file.as_file().sync_all()?;
        file.persist(&self.path).context(FILE)?;
        Ok(())
    }
    pub fn is_empty(&self) -> bool {
        self.all.is_empty()
    }
    /// What a server with this form changes in the store of the present
    /// deployment.
    pub fn change(&self, form: &Form) -> Option<Change> {
        let last = self.all.iter().rfind(|one| !one.taken_back)?;
        Change::between(last, form)
    }
    /// Whether the last upload has an end. If not, somebody has to
    /// [settle](Self::settle) it before anything else.
    pub fn is_settled(&self) -> bool {
        self.all.last().is_none_or(|last| last.version_id.is_some())
    }
    /// Note that an upload begins now, over what runs.
    pub fn begin(
        &mut self,
        server: &str,
        form: &Form,
        objects: u32,
        over: Option<&Running>,
    ) -> Result<()> {
        ensure!(self.is_settled(), "the last upload has no end");
        self.returned = None;
        self.all.push(Deployment {
            version_id: None,
            over: over.map(|over| over.version_id.clone()),
            server: server.into(),
            layout: form.number(),
            reads: form.reads,
            before: Utc::now(),
            objects: Some(objects),
            taken_back: false,
        });
        self.write()
    }
    /// Find out from the platform how the last upload ended. If something else
    /// runs than before it, it is that upload.
    pub fn settle(&mut self, running: Option<&Running>) -> Result<()> {
        if self.is_settled() {
            return Ok(());
        }
        let last = self.all.last_mut().context("no upload began")?;
        match running {
            Some(running) if last.over.as_ref() != Some(&running.version_id) => {
                last.version_id = Some(running.version_id.clone());
                last.over = None;
                // The clock of this computer can be ahead, and then the way
                // back would lead to a moment after the change.
                last.before = running.since - EARLIER;
            }
            _ => drop(self.all.pop()),
        }
        self.write()
    }
    /// The way back to the version before the present one, or to this one.
    pub fn back(&self, to: Option<&str>) -> Result<Back> {
        let present = self.all.iter().rposition(|one| !one.taken_back);
        let present = present
            .with_context(|| format!("{FILE} has no deployment, so nobody can take one back"))?;
        let current = &self.all[present].version_id;
        let place = self.all[..present].iter().rposition(|one| {
            let id = one.version_id.as_deref();
            match to {
                Some(_) => id == to,
                None => id.is_some() && id != current.as_deref() && !one.taken_back,
            }
        });
        let place = place.with_context(|| match to {
            Some(id) => format!("{FILE} has no version {id} before the present one"),
            None => format!("{FILE} has no version before the present one"),
        })?;
        let target = &self.all[place];
        let later = self.all[place + 1..].iter();
        let most = self.all.iter().filter_map(|one| one.objects).max();
        Ok(Back {
            version_id: target.version_id.clone().context("no version")?,
            server: target.server.clone(),
            moment: later
                .filter(|one| one.reads > target.layout)
                .map(|one| one.before)
                .min(),
            objects: target.objects,
            most: most.unwrap_or(1),
        })
    }
    /// Note that the store went back for this version, before it begins.
    pub fn returns(&mut self, back: &Back) -> Result<()> {
        self.returned = Some(back.version_id.clone());
        self.write()
    }
    /// Whether this way is done, and only its note is missing. A person can also
    /// have deployed that version alone, and then the store has to go back.
    pub fn is_there(&self, back: &Back, running: Option<&Running>) -> bool {
        let id = Some(&back.version_id);
        running.map(|running| &running.version_id) == id
            && (back.moment.is_none() || self.returned.as_ref() == id)
    }
    /// Note that this way is done.
    pub fn went(&mut self, back: &Back) -> Result<()> {
        self.returned = None;
        let id = Some(&back.version_id);
        let place = self
            .all
            .iter()
            .rposition(|one| one.version_id.as_ref() == id);
        let place = place.context("no version")?;
        if back.moment.is_some() {
            // Nothing in the store is left of these.
            self.all.retain({
                let mut index = 0;
                move |_| {
                    index += 1;
                    index <= place + 1
                }
            });
        } else {
            for later in &mut self.all[place + 1..] {
                later.taken_back = true;
            }
        }
        self.write()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(hour: u32) -> DateTime<Utc> {
        format!("2026-01-01T{hour:02}:00:00Z").parse().unwrap()
    }
    fn deployment(id: &str, layout: u32, reads: u32, hour: u32) -> Deployment {
        Deployment {
            version_id: Some(id.into()),
            over: None,
            server: format!("0.{layout}.0"),
            layout,
            reads,
            before: at(hour),
            objects: None,
            taken_back: false,
        }
    }

    #[test]
    fn a_change_names_its_steps_and_whether_somebody_can_go_back() {
        const STEPS: &[Migration] = &[
            Migration::new("0001_first", ""),
            Migration::new("0002_column", "").readable_from(1),
            Migration::slow("0003_names", ""),
        ];
        let change = |layout, all: &[Migration]| {
            Change::between(&deployment("a", layout, layout, 1), &Form::of(all))
        };
        assert_eq!(change(3, STEPS), None);
        let quick = change(1, &STEPS[..2]).unwrap();
        let text = quick.lines().join("\n");
        assert!(text.contains("from 1 to 2") && text.contains("0002_column is a quick"));
        assert!(text.contains("loses nothing"), "{text}");
        let both = change(1, STEPS).unwrap();
        let text = both.lines().join("\n");
        assert!(text.contains("0003_names is a slow"), "{text}");
        assert!(text.contains("The server 0.1.0 cannot read"), "{text}");
        assert_eq!(both.report()["changes"][1]["kind"], "slow");
        assert!(change(3, &STEPS[..2]).unwrap().is_back());
    }

    #[test]
    fn the_store_goes_back_only_if_the_earlier_server_cannot_read_it() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let mut history = History::read(folder.path())?;
        assert!(history.is_empty() && history.back(None).is_err());
        history.all = vec![
            deployment("a", 6, 6, 1),
            deployment("b", 7, 6, 2),
            deployment("c", 8, 8, 3),
            deployment("d", 8, 8, 4),
        ];
        let way = |history: &History, to| {
            let back = history.back(to)?;
            anyhow::Ok((back.version_id, back.moment))
        };
        assert_eq!(way(&history, None)?, ("c".into(), None));
        // The first one that wrote what this server does not know.
        assert_eq!(way(&history, Some("b"))?, ("b".into(), Some(at(3))));
        assert_eq!(way(&history, Some("a"))?, ("a".into(), Some(at(3))));
        assert!(history.back(Some("d")).is_err());

        // Without the store, the change stays for the next way back.
        history.went(&history.back(None)?)?;
        let mut history = History::read(folder.path())?;
        assert_eq!(way(&history, None)?, ("b".into(), Some(at(3))));
        history.went(&history.back(None)?)?;
        let history = History::read(folder.path())?;
        assert_eq!(history.all.len(), 2);
        assert_eq!(way(&history, None)?, ("a".into(), None));
        Ok(())
    }

    fn running(id: &str, hour: u32) -> Option<Running> {
        Some(Running {
            version_id: id.into(),
            since: at(hour) + EARLIER,
        })
    }

    #[test]
    fn the_platform_knows_how_an_upload_ended() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let mut history = History::read(folder.path())?;
        let old = running("a", 1);
        history.all.push(deployment("a", 1, 1, 1));
        let form = Form::own();
        // Nothing came to the platform, so the store has its form still.
        history.begin("0.9.0", &form, 1, old.as_ref())?;
        let mut history = History::read(folder.path())?;
        assert!(!history.is_settled() && history.begin("0.9.0", &form, 1, None).is_err());
        history.settle(old.as_ref())?;
        assert_eq!(history.all, [deployment("a", 1, 1, 1)]);
        assert!(history.change(&form).is_some());
        // It came there, and the time is the one of the platform.
        history.begin("0.9.0", &form, 1, old.as_ref())?;
        let mut history = History::read(folder.path())?;
        history.settle(running("b", 2).as_ref())?;
        let history = History::read(folder.path())?;
        assert_eq!(history.back(None)?.moment, Some(at(2)));
        assert_eq!(history.all[1].version_id.as_deref(), Some("b"));
        assert!(history.change(&form).is_none());
        Ok(())
    }

    /// The store must not go back a second time.
    #[test]
    fn a_way_back_that_is_done_is_known() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let mut history = History::read(folder.path())?;
        history.all = vec![deployment("a", 6, 6, 1), deployment("b", 7, 7, 2)];
        let back = history.back(None)?;
        let (old, new) = (running("a", 3), running("b", 2));
        // Somebody deployed only the program.
        assert!(!history.is_there(&back, old.as_ref()));
        history.returns(&back)?;
        let mut history = History::read(folder.path())?;
        assert!(!history.is_there(&back, new.as_ref()));
        assert!(history.is_there(&back, old.as_ref()));
        history.went(&back)?;
        assert_eq!(History::read(folder.path())?.returned, None);
        Ok(())
    }

    #[test]
    fn the_package_of_the_server_has_the_form_of_its_store() -> Result<()> {
        let manifest = include_str!("../../../ph-worker/npm/package.json");
        let manifest: Value = serde_json::from_str(manifest)?;
        let own = json!(Form::own());
        assert_eq!(manifest["store"], own, "write this as `store`: {own}");
        Ok(())
    }
}
