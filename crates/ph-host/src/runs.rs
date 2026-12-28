//! Host-core v2 run records. A record is an observation, never permission to
//! signal a PID. A native host can also receive a stop through its own lease.
use super::{Export, Value, Verb};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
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
        let records = self.all()?.into_iter().map(|record| {
            let status = self.status(&record);
            let host = record.host.clone();
            (host, json!({"status":status,"record":record}))
        });
        Ok(records.collect())
    }
    /// A Rust host holds its lock until it ends. With a free lock, the process
    /// of its record is another one that got the same number. The start time
    /// does not always tell this, because Windows hides it.
    fn status(&self, record: &Record) -> &'static str {
        let status = record.status(&self.project);
        let lock = self.dir.join(format!(".{}.lock", record.host));
        let ended = status != "stale"
            && record.session().is_some()
            && File::open(lock).is_ok_and(|lock| lock.try_lock_shared().is_ok());
        if ended { "stale" } else { status }
    }
    fn all(&self) -> Result<Vec<Record>> {
        let mut records = vec![];
        if !self.dir.try_exists()? {
            return Ok(records);
        }
        for entry in fs::read_dir(&self.dir)? {
            let name = entry?.file_name();
            if let Some(host) = name.to_str().and_then(|s| s.strip_suffix(".json"))
                && let Ok(Some(record)) = self.get(host)
            {
                records.push(record);
            }
        }
        Ok(records)
    }
    /// Take a process lock before preparing the server or running seeders.
    pub fn claim(&self, name: &str) -> Result<Lease> {
        self.path(name)?;
        fs::create_dir_all(&self.dir)?;
        let lock = self.dir.join(format!(".{name}.lock"));
        let known = lock.try_exists()?;
        let free = || -> Result<()> {
            if let Some(r) = self.get(name)? {
                ensure!(r.project_name == self.project, "foreign run record");
                // The lock of a Rust host is free, so that host ended. A new
                // lock proves nothing.
                ensure!(
                    known && r.session().is_some() || !r.live(),
                    "host already running"
                );
            }
            Ok(())
        };
        if !known {
            // A refused start must not leave a free lock behind.
            free()?;
        }
        let file = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock)?;
        file.try_lock()
            .context("host already starting or running")?;
        free()?;
        Ok(Lease {
            records: self.clone(),
            name: name.to_owned(),
            session: Uuid::new_v4(),
            _lock: file,
            known,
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
        ensure!(self.status(&r) != "stale", "stale run record");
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

/// The whole path without `..`, like `path.resolve` of Node. It keeps the
/// names of links.
pub fn absolute(path: &Path) -> std::io::Result<PathBuf> {
    let mut absolute = PathBuf::new();
    for component in std::path::absolute(path)?.components() {
        if component == std::path::Component::ParentDir {
            absolute.pop();
        } else {
            absolute.push(component.as_os_str());
        }
    }
    Ok(absolute)
}

/// Where a host looks for the running hosts whose outputs it reads.
pub struct Producers {
    own: Records,
    /// The records of launchers that give each host its own folder.
    others: Vec<Records>,
}
impl Producers {
    /// Each folder is the parent of a `.ph` tree, as for [`Records::new`].
    pub fn new(
        own: &Path,
        project: &str,
        others: impl IntoIterator<Item = PathBuf>,
    ) -> Result<Self> {
        let mut folders = BTreeSet::new();
        for folder in others {
            folders.insert(absolute(&folder)?);
        }
        folders.remove(&absolute(own)?);
        let others = folders.iter().map(|folder| Records::new(folder, project));
        Ok(Self {
            others: others.collect(),
            own: Records::new(own, project),
        })
    }
    /// The outputs of the only running host from the folder `host`. `name` is
    /// the name inside its host file.
    pub fn find(
        &self,
        host: &str,
        name: &str,
        member: Option<&str>,
    ) -> Result<serde_json::Map<String, Value>> {
        let mut found = vec![];
        let mut reason = Absent::NoRecord;
        let all = || std::iter::once(&self.own).chain(&self.others);
        if member.is_none() {
            for (i, records) in all().enumerate() {
                // Like `list`, this ignores a file that is not a record.
                let Ok(Some(record)) = records.get(name) else {
                    continue;
                };
                let Some(outputs) = &record.outputs else {
                    continue;
                };
                match records.status(&record) {
                    "live" if i == 0 => return Ok(outputs.clone()),
                    "live" => {
                        let label = format!("{name:?} (process {})", record.pid);
                        found.push((label, outputs.clone()));
                    }
                    "foreign" => reason = Absent::Foreign(record.project_name),
                    _ => reason = Absent::Ended,
                }
            }
        }
        for records in all() {
            // As in TypeScript, a folder that cannot be read has no records.
            for record in records.all().unwrap_or_default() {
                let members = record.members.iter().flatten();
                let mut members = members
                    .filter(|(key, m)| m.host == host && member.is_none_or(|name| *key == name))
                    .peekable();
                if members.peek().is_none() || records.status(&record) != "live" {
                    continue;
                }
                for (key, member) in members {
                    let label = format!("the member {key:?} of {:?}", record.host);
                    found.push((label, member.outputs.clone()));
                }
            }
        }
        let host = host.to_owned();
        match found.len() {
            0 => Err(NoOutputs::NotRunning { host, reason }.into()),
            1 => Ok(found.remove(0).1),
            _ => {
                let labels: Vec<_> = found.into_iter().map(|(label, _)| label).collect();
                let labels = labels.join(" and ");
                Err(NoOutputs::Several { host, labels }.into())
            }
        }
    }
}

/// A host needs the outputs of another one, and there is no single answer.
#[derive(Debug, thiserror::Error)]
pub enum NoOutputs {
    #[error(
        "this host needs the outputs of the host {host:?}, which is not running{reason}. Start it first: ph-rs run {host}, or run its JSON export. You can also start a compound host that includes it, or use --outputs"
    )]
    NotRunning { host: String, reason: Absent },
    #[error(
        "this host needs the outputs of the host {host:?}, which runs as {labels}. Stop all but one, or start it on its own: ph-rs run {host}"
    )]
    Several { host: String, labels: String },
}
/// Why a host does not count as running.
#[derive(Debug)]
pub enum Absent {
    NoRecord,
    /// The process of its record is gone.
    Ended,
    /// The record belongs to this other project.
    Foreign(String),
}
impl std::fmt::Display for Absent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoRecord => Ok(()),
            Self::Ended => f.write_str(" any more"),
            Self::Foreign(project) => write!(
                f,
                " for this project. The one that runs with this name belongs to the project {project:?}, so stop that one or use another --user-data"
            ),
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
    /// The lock is older than this lease, see [`Records::claim`].
    known: bool,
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
                existing.project_name == self.records.project
                    && (self.known && existing.session().is_some() || !existing.live()),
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
