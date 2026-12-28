//! Host-core v2 run records. A record is an observation, never permission to
//! signal a PID. A native host can also receive a stop through its own lease.
use super::{Export, Value, Verb};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};
use sysinfo::{Pid, ProcessRefreshKind, ProcessStatus, ProcessesToUpdate, System};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Reactor,
    Compound,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Member {
    pub host: String,
    pub runner_module: String,
    pub kind: Kind,
    pub verb: String,
    pub outputs: serde_json::Map<String, Value>,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Record {
    pub version: u8,
    pub host: String,
    pub project_name: String,
    pub kind: Kind,
    pub verb: String,
    pub pid: u32,
    pub started_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outputs: Option<serde_json::Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub members: Option<BTreeMap<String, Member>>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}
fn valid(name: &str) -> bool {
    name.len() <= 128
        && name
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}
impl Record {
    pub fn read(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() <= 8 * 1024 * 1024, "record exceeds 8 MiB");
        let r: Self = serde_json::from_slice(bytes)?;
        ensure!(
            r.version == 2 && valid(&r.host) && !r.verb.is_empty() && r.pid != 0,
            "invalid v2 host record"
        );
        for v in r.members.iter().flat_map(|m| m.values()) {
            ensure!(
                !v.runner_module.is_empty() && !v.host.is_empty() && !v.verb.is_empty(),
                "invalid v2 host member"
            );
        }
        Ok(r)
    }
    fn session(&self) -> Option<Uuid> {
        self.extra.get("rustSession")?.as_str()?.parse().ok()
    }
    pub fn live(&self) -> bool {
        let pid = Pid::from_u32(self.pid);
        let mut system = System::new();
        system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing(),
        );
        let Some(process) = system.process(pid) else {
            return false;
        };
        // Same five-second rounding allowance as host-core's PID reuse probe.
        ph_wire::parse_millis(&self.started_at).is_ok_and(|ms| {
            process.start_time().saturating_mul(1000) <= ms.saturating_add(5000).max(0) as u64
        })
    }
    pub fn status(&self, project: &str) -> &'static str {
        if !self.live() {
            "stale"
        } else if self.project_name != project {
            "foreign"
        } else {
            "live"
        }
    }
}

#[derive(Clone, Debug)]
pub struct Records {
    dir: PathBuf,
    project: String,
}
impl Records {
    /// Pass the project root or PH_USER_DATA_DIR. Both contain a .ph tree.
    pub fn new(base: &Path, project: &str) -> Self {
        Self {
            dir: base.join(".ph/run"),
            project: project.to_owned(),
        }
    }
    fn path(&self, name: &str) -> Result<PathBuf> {
        ensure!(valid(name), "invalid host name");
        Ok(self.dir.join(format!("{name}.json")))
    }
    pub fn get(&self, name: &str) -> Result<Option<Record>> {
        let path = self.path(name)?;
        let read = || {
            let found = fs::symlink_metadata(&path)?;
            let safe = found.is_file() && found.len() <= 8 * 1024 * 1024;
            // A host that ends can remove its record at any moment.
            safe.then(|| fs::read(&path)).transpose()
        };
        let bytes = match read() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            read => read?.context("unsafe run record")?,
        };
        let r = Record::read(&bytes)?;
        ensure!(r.host == name, "host name mismatch");
        Ok(Some(r))
    }
    pub fn list(&self) -> Result<BTreeMap<String, Value>> {
        let mut entries = BTreeMap::new();
        if !self.dir.try_exists()? {
            return Ok(entries);
        }
        for entry in fs::read_dir(&self.dir)? {
            let name = entry?.file_name();
            if let Some(host) = name.to_str().and_then(|s| s.strip_suffix(".json"))
                && let Ok(Some(r)) = self.get(host)
            {
                entries.insert(
                    host.to_owned(),
                    json!({"status":r.status(&self.project),"record":r}),
                );
            }
        }
        Ok(entries)
    }
    /// Take a process lock before preparing the server or running seeders.
    pub fn claim(&self, name: &str) -> Result<Lease> {
        self.path(name)?;
        fs::create_dir_all(&self.dir)?;
        let file = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.dir.join(format!(".{name}.lock")))?;
        file.try_lock()
            .context("host already starting or running")?;
        if let Some(r) = self.get(name)? {
            ensure!(r.project_name == self.project, "foreign run record");
            ensure!(!r.live(), "host already running");
        }
        Ok(Lease {
            records: self.clone(),
            name: name.to_owned(),
            session: Uuid::new_v4(),
            _lock: file,
            published: false,
        })
    }
    fn stop_file(&self, name: &str, session: Uuid) -> PathBuf {
        self.dir.join(format!(".{name}.{session}.stop"))
    }
    /// Only address the exact native launch. A delayed request cannot
    /// affect a later instance or an unrelated process using the same PID.
    pub async fn stop(&self, name: &str, timeout: Duration) -> Result<Value> {
        let r = self.get(name)?.context("host is not running")?;
        ensure!(r.project_name == self.project, "foreign run record");
        let session = r.session().context("use the owning host's stop command")?;
        ensure!(r.live(), "stale run record");
        let flag = self.stop_file(name, session);
        match File::create_new(&flag) {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
        let done = tokio::time::Instant::now() + timeout;
        loop {
            if self.get(name)?.and_then(|r| r.session()) != Some(session) {
                let _ = fs::remove_file(&flag);
                return Ok(json!({"host":name,"status":"stopped","pid":r.pid}));
            }
            if tokio::time::Instant::now() >= done {
                bail!("host has not finished draining");
            }
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
    }
}
/// A running program, and not a later one with the same PID.
pub struct Program {
    pid: Pid,
    started: u64,
}
impl Program {
    /// None if no such program runs.
    pub fn find(pid: u32) -> Option<Self> {
        let pid = Pid::from_u32(pid);
        let started = Self::look(pid, |process| process.start_time())?;
        Some(Self { pid, started })
    }
    fn look<T>(pid: Pid, read: impl FnOnce(&sysinfo::Process) -> T) -> Option<T> {
        let mut system = System::new();
        system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing(),
        );
        let process = system.process(pid)?;
        // One that ended stays in the list until its parent asks for the code.
        let ended = matches!(
            process.status(),
            ProcessStatus::Zombie | ProcessStatus::Dead
        );
        (!ended).then(|| read(process))
    }
    pub fn pid(&self) -> u32 {
        self.pid.as_u32()
    }
    pub fn runs(&self) -> bool {
        Self::look(self.pid, |process| self.is(process)) == Some(true)
    }
    /// Linux counts the start from the clock of the system, so it moves with a
    /// change of the clock.
    fn is(&self, process: &sysinfo::Process) -> bool {
        process.start_time().abs_diff(self.started) <= 5
    }
    /// End it at once. It cannot save anything.
    pub fn kill(&self) {
        Self::look(self.pid, |process| {
            if self.is(process) {
                process.kill();
            }
        });
    }
}

/// Ask a program that this process started to end, like Ctrl+C. False when it
/// does not listen for that yet.
pub fn interrupt(pid: u32) -> bool {
    #[cfg(windows)]
    {
        let pipe = format!(r"\\.\pipe\ph-stop-{pid}");
        File::options().write(true).open(pipe).is_ok()
    }
    #[cfg(not(windows))]
    signal(pid, sysinfo::Signal::Interrupt)
}
/// Ask a program that this process started to finish its work and end. False on
/// Windows, which has no such request.
pub fn terminate(pid: u32) -> bool {
    signal(pid, sysinfo::Signal::Term)
}
fn signal(pid: u32, signal: sysinfo::Signal) -> bool {
    let pid = Pid::from_u32(pid);
    let mut system = System::new();
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing(),
    );
    let process = system.process(pid);
    process.and_then(|p| p.kill_with(signal)) == Some(true)
}

pub struct Lease {
    records: Records,
    name: String,
    session: Uuid,
    _lock: File,
    published: bool,
}
impl Lease {
    /// Publish only after every advertised service is listening.
    pub fn publish(
        &mut self,
        export: &Export,
        server: Option<&Value>,
        browser: Option<&Value>,
    ) -> Result<Record> {
        self.publish_host(export, server, browser, Verb::Run, false)
    }

    /// The desktop dev verb owns a window while its member services
    /// continue to run under the ordinary headless verb.
    pub fn publish_host(
        &mut self,
        export: &Export,
        server: Option<&Value>,
        browser: Option<&Value>,
        verb: Verb,
        desktop: bool,
    ) -> Result<Record> {
        ensure!(
            !self.published
                && self.name == export.host.name
                && self.records.project == export.project.name,
            "run record owner mismatch"
        );
        let (verb, member_verb) = export.verbs(verb);
        let mut active = BTreeMap::new();
        for (key, host, member) in export.members()? {
            let verb = member_verb(&member).name().into();
            let module = member.module()?;
            let data = match module {
                "@powerhousedao/ph-cli/runners/switchboard" => server,
                "@powerhousedao/ph-cli/runners/connect" => browser,
                _ => bail!("unsupported runner {module}"),
            }
            .and_then(Value::as_object)
            .context("missing service output")?;
            active.insert(
                key,
                Member {
                    host,
                    runner_module: module.into(),
                    kind: Kind::Reactor,
                    verb,
                    outputs: data.clone(),
                },
            );
        }
        let (kind, outputs, members) = if export.host.children.is_some() {
            (Kind::Compound, None, Some(active))
        } else {
            (
                Kind::Reactor,
                Some(active.into_values().next().context("empty host")?.outputs),
                None,
            )
        };
        let verb = if desktop { "dev" } else { verb.name() };
        self.write(kind, verb, outputs, members)
    }

    /// An app of a Rust project. It has no exported host, and only a site tells
    /// where it listens.
    pub fn publish_app(&mut self, verb: Verb, outputs: Option<&Value>) -> Result<Record> {
        ensure!(!self.published, "run record owner mismatch");
        let outputs = outputs.and_then(Value::as_object).cloned();
        self.write(Kind::Reactor, verb.name(), outputs, None)
    }

    fn write(
        &mut self,
        kind: Kind,
        verb: &str,
        outputs: Option<serde_json::Map<String, Value>>,
        members: Option<BTreeMap<String, Member>>,
    ) -> Result<Record> {
        let record = Record {
            version: 2,
            host: self.name.clone(),
            project_name: self.records.project.clone(),
            kind,
            verb: verb.into(),
            pid: std::process::id(),
            started_at: ph_wire::timestamp(),
            outputs,
            members,
            extra: [("rustSession".to_owned(), json!(self.session.to_string()))]
                .into_iter()
                .collect(),
        };
        let path = self.records.path(&self.name)?;
        let mut tmp = tempfile::NamedTempFile::new_in(&self.records.dir)?;
        serde_json::to_writer(&mut tmp, &record)?;
        writeln!(tmp)?;
        tmp.as_file().sync_all()?;
        if let Some(existing) = self.records.get(&self.name)? {
            ensure!(
                existing.project_name == self.records.project && !existing.live(),
                "host ownership changed during startup"
            );
            if let Some(old) = existing.session() {
                let _ = fs::remove_file(self.records.stop_file(&self.name, old));
            }
            tmp.persist(path)?;
        } else {
            tmp.persist_noclobber(path)?;
        }
        self.published = true;
        Ok(record)
    }
    pub async fn requested(&self) {
        let path = self.records.stop_file(&self.name, self.session);
        loop {
            if path.is_file() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(120)).await;
        }
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        if self.published
            && let Ok(Some(current)) = self.records.get(&self.name)
            && current.session() == Some(self.session)
            && current.pid == std::process::id()
            && let Ok(path) = self.records.path(&self.name)
        {
            let _ = fs::remove_file(path);
        }
        let _ = fs::remove_file(self.records.stop_file(&self.name, self.session));
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn a_record_can_disappear_while_somebody_reads_it() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let records = Records::new(dir.path(), "demo");
        fs::create_dir_all(&records.dir)?;
        let (path, other) = (records.path("host")?, dir.path().join("next"));
        let record = json!({"version":2,"host":"host","projectName":"demo","kind":"reactor",
            "verb":"run","pid":1,"startedAt":"2026-01-01T00:00:00.000Z"});
        std::thread::scope(|scope| {
            let host = scope.spawn(|| -> Result<()> {
                for _ in 0..2000 {
                    fs::write(&other, record.to_string())?;
                    fs::rename(&other, &path)?;
                    fs::remove_file(&path)?;
                }
                Ok(())
            });
            while !host.is_finished() {
                records.get("host")?;
            }
            host.join().expect("the host panicked")
        })
    }
}
