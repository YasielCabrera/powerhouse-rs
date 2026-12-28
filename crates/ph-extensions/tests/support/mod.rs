//! Runs a test on each host for the code of packages: the processes of Node,
//! the isolates of `workerd` on this computer, and the companion of a Worker.
use anyhow::{Context, Result};
use ph_extensions::{
    PackageEntry, Value,
    isolate::{self, IsolateCode, IsolateEvents, IsolateHost, IsolatePort, Isolates},
    json,
};
use ph_packages::{Artifact, Bundle, ExtensionEntry, PackageManifest, Runs};
use ph_store::{MemoryStore, Store};
use std::{
    collections::{BTreeMap, HashMap},
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Child, ChildStdin, Command, Stdio},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
        mpsc,
    },
};

/// Makes one test of each function for every host.
macro_rules! on_each_host {
    ($($name:ident,)*) => {
        mod node {
            $(#[tokio::test]
            async fn $name() -> anyhow::Result<()> {
                super::$name($crate::support::Place::Node).await
            })*
        }
        #[cfg(not(windows))]
        mod isolate {
            $(#[tokio::test]
            async fn $name() -> anyhow::Result<()> {
                super::$name($crate::support::Place::Isolate).await
            })*
        }
        #[cfg(not(windows))]
        mod companion {
            $(#[tokio::test]
            async fn $name() -> anyhow::Result<()> {
                super::$name($crate::support::Place::Companion).await
            })*
        }
    };
}
pub(crate) use on_each_host;

pub fn root() -> PathBuf {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    root.canonicalize().unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    Node,
    #[cfg_attr(windows, allow(dead_code))]
    Isolate,
    /// A process of Node behind the client of the Worker.
    #[cfg_attr(windows, allow(dead_code))]
    Companion,
}
impl Place {
    /// An export of the module at this path, which can be TypeScript.
    pub fn entry(
        self,
        path: &str,
        export: &str,
        kind: &str,
        options: Value,
    ) -> Result<PackageEntry> {
        if self == Self::Node {
            return Ok(PackageEntry::trusted(path, export, kind, options));
        }
        let store = Arc::new(MemoryStore::default());
        // Equal packages share an isolate, and a test that opens one ends the
        // calls of all others in it.
        let own = Bridge::get().number().to_string();
        let files = [("test.txt".into(), own)].into();
        let (entry, isolates) = self.export(files, path, export, kind, options, store)?;
        isolates.begin();
        Ok(entry)
    }
    /// An export on a host of its own, whose isolates cannot run yet. The same
    /// path gives the same isolate again.
    #[cfg_attr(windows, allow(dead_code))]
    pub fn isolate(
        self,
        path: &str,
        export: &str,
        kind: &str,
        options: Value,
        store: Arc<dyn Store>,
    ) -> Result<(PackageEntry, Arc<IsolateHost>)> {
        // Two tests can have the same code.
        let files = [("source.txt".into(), path.into())].into();
        self.export(files, path, export, kind, options, store)
    }
    fn export(
        self,
        mut files: BTreeMap<String, String>,
        path: &str,
        export: &str,
        kind: &str,
        options: Value,
        store: Arc<dyn Store>,
    ) -> Result<(PackageEntry, Arc<IsolateHost>)> {
        let bridge = Bridge::get();
        let companion = self == Self::Companion;
        files.extend(bridge.bundle(path, !companion)?);
        let runs = match companion {
            true => Runs::Node,
            false => Runs::Isolate,
        };
        let entry = package(files, runs, export, kind, options)?;
        let host = IsolateHost::new(
            bridge.clone(),
            match companion {
                true => isolate::Companion::On(Arc::new(Companion(bridge))),
                false => isolate::Companion::Off,
            },
            store,
        );
        Ok((entry.on(host.clone()), host))
    }
}
/// The companion of a Worker.
#[cfg(not(windows))]
pub fn companion() -> Arc<dyn Isolates> {
    Arc::new(Companion(Bridge::get()))
}
/// A package without a folder. Its code is `entry.js`.
pub fn package(
    files: BTreeMap<String, String>,
    runs: Runs,
    export: &str,
    kind: &str,
    options: Value,
) -> Result<PackageEntry> {
    let mut manifest = PackageManifest::new("fixture");
    manifest.artifacts = files
        .iter()
        .map(|(path, text)| Artifact {
            path: path.clone(),
            sha256: ph_packages::sha256(text.as_bytes()),
        })
        .collect();
    let bundle = Bundle { runs, node: vec![] };
    manifest.bundles.insert("entry.js".into(), bundle);
    manifest.extensions.push(ExtensionEntry {
        kind: kind.into(),
        path: "entry.js".into(),
        export: export.into(),
        options,
    });
    let package = ph_packages::verify_files(&serde_json::to_vec(&manifest)?, |path| {
        Ok(files[path].clone().into_bytes())
    })?;
    PackageEntry::approved(Arc::new(package), 0)
}

/// The program of the companion. The tests of another crate do not have it, so
/// they start themselves with the test `extension_host`, which is the program.
fn extension_host() -> Vec<PathBuf> {
    match option_env!("CARGO_BIN_EXE_ph-extension-host") {
        Some(program) => vec![program.into()],
        None => vec![
            std::env::current_exe().expect("this program"),
            "extension_host".into(),
            "--exact".into(),
            "--nocapture".into(),
        ],
    }
}

type Bundled = std::result::Result<BTreeMap<String, String>, String>;
struct Bridge {
    input: Mutex<ChildStdin>,
    next: AtomicU64,
    open: Mutex<HashMap<u64, (Arc<IsolateEvents>, tokio::runtime::Handle)>>,
    bundles: Mutex<HashMap<u64, mpsc::Sender<Bundled>>>,
}
impl Bridge {
    /// All tests of this program share one.
    fn get() -> Arc<Self> {
        static BRIDGE: OnceLock<Arc<Bridge>> = OnceLock::new();
        BRIDGE.get_or_init(Self::start).clone()
    }
    fn start() -> Arc<Self> {
        let mut child: Child = Command::new("node")
            .arg(root().join("crates/ph-extensions/tests/isolates/run.mjs"))
            .args(extension_host())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("the tests need Node");
        let bridge = Arc::new(Self {
            input: Mutex::new(child.stdin.take().unwrap()),
            next: AtomicU64::new(1),
            open: Default::default(),
            bundles: Default::default(),
        });
        let output = BufReader::new(child.stdout.take().unwrap());
        let events = bridge.clone();
        // It ends with this program, when its input closes.
        std::thread::spawn(move || {
            for line in output.lines() {
                let message = serde_json::from_str(&line.unwrap()).unwrap();
                events.receive(message);
            }
            events.bundles.lock().unwrap().clear();
            let _ = child.wait();
        });
        bridge
    }
    fn send(&self, message: Value) {
        let mut line = serde_json::to_vec(&message).unwrap();
        line.push(b'\n');
        // The test sees the end of the bridge at its next answer.
        let _ = self.input.lock().unwrap().write_all(&line);
    }
    fn number(&self) -> u64 {
        self.next.fetch_add(1, Relaxed)
    }
    fn bundle(&self, entry: &str, shimmed: bool) -> Result<BTreeMap<String, String>> {
        let (done, files) = mpsc::channel();
        let id = self.number();
        self.bundles.lock().unwrap().insert(id, done);
        self.send(json!({"op":"bundle","id":id,"entry":entry,"shimmed":shimmed}));
        let files = files.recv().context("the bridge to workerd ended")?;
        files.map_err(anyhow::Error::msg)
    }
    fn open(&self, code: Value, events: IsolateEvents) -> Result<Arc<dyn IsolatePort>> {
        let isolate = self.number();
        let runtime = tokio::runtime::Handle::current();
        let open = (Arc::new(events), runtime);
        self.open.lock().unwrap().insert(isolate, open);
        self.send(json!({"op":"open","isolate":isolate,"code":code}));
        Ok(Arc::new(Port(Self::get(), isolate)))
    }
    fn receive(self: &Arc<Self>, message: Value) {
        let text = message["text"].as_str().unwrap_or_default();
        let id = message["id"].as_u64().unwrap_or_default();
        if message["op"] == "bundle" {
            let bundled = match message["error"].as_str() {
                Some(error) => Err(error.to_owned()),
                None => Ok(serde_json::from_value::<Vec<_>>(message["files"].clone())
                    .unwrap()
                    .into_iter()
                    .collect()),
            };
            let waiting = self.bundles.lock().unwrap().remove(&id);
            let _ = waiting.unwrap().send(bundled);
            return;
        }
        let isolate = message["isolate"].as_u64().unwrap();
        let Some((events, runtime)) = self.open.lock().unwrap().get(&isolate).cloned() else {
            return;
        };
        match message["op"].as_str().unwrap() {
            "receive" => events.receive(id, text),
            "call" => {
                if let Err(error) = events.call(id, text) {
                    // The Worker throws this at once.
                    let call = &serde_json::from_str::<Value>(text).unwrap()["call"];
                    let answer = json!({"id":id,"call":call,"error":error.to_string()});
                    let text = answer.to_string();
                    self.send(json!({"op":"answer","isolate":isolate,"id":call,"text":text}));
                }
            }
            "note" => events.note(text).unwrap(),
            "log" => events.log(message["level"].as_str().unwrap(), text),
            "message" => events.message(text),
            "rest" | "leave" => {
                let _runtime = runtime.enter();
                match message["op"] == "rest" {
                    true => drop(events.rest()),
                    false => events.leave(),
                }
            }
            "away" => events.away(text),
            "lost" => events.lost(text),
            "reopen" => {
                let bridge = self.clone();
                runtime.spawn(async move {
                    let error = events.reopen().await.err().map(|error| error.to_string());
                    bridge.send(json!({"op":"reopened","isolate":isolate,"error":error}));
                });
            }
            other => panic!("unknown message {other}"),
        }
    }
}
/// The companion on the other side of the bridge.
struct Companion(Arc<Bridge>);
impl Isolates for Companion {
    fn open(&self, code: Arc<IsolateCode>, events: IsolateEvents) -> Result<Arc<dyn IsolatePort>> {
        let text = |digest: &str| -> Result<String> {
            Ok(String::from_utf8(code.file(digest)?.into_owned())?)
        };
        let digest = code.digest()?;
        let manifest: PackageManifest = serde_json::from_str(&text(&digest)?)?;
        let digests = manifest.artifacts.iter().map(|a| a.sha256.clone());
        let digests = digests.chain([digest.clone()]);
        let files = digests.map(|digest| Ok((digest.clone(), text(&digest)?)));
        let files = files.collect::<Result<BTreeMap<_, _>>>()?;
        self.0.open(
            json!({
                "digest": digest,
                "kind": code.kind(),
                "environment": code.environment(),
                "heapMb": code.heap_mb(),
                "limit": code.limit(),
                "log": code.log(),
                "files": files,
            }),
            events,
        )
    }
}
impl Isolates for Bridge {
    fn open(&self, code: Arc<IsolateCode>, events: IsolateEvents) -> Result<Arc<dyn IsolatePort>> {
        let modules: Vec<_> = code
            .modules()
            .into_iter()
            .map(|module| {
                let text = std::str::from_utf8(&module.bytes).unwrap();
                json!([module.name, {module.kind.name(): text}])
            })
            .collect();
        self.open(
            json!({
                "name": code.name(),
                "session": code.token(),
                "package": code.package(),
                "environment": code.environment(),
                "compute": code.compute().as_millis() as u64,
                "modules": modules,
            }),
            events,
        )
    }
}
struct Port(Arc<Bridge>, u64);
impl IsolatePort for Port {
    fn request(&self, id: u64, text: &str) {
        let isolate = self.1;
        self.0
            .send(json!({"op":"request","isolate":isolate,"id":id,"text":text}));
    }
    fn answer(&self, call: u64, text: &str) {
        let isolate = self.1;
        self.0
            .send(json!({"op":"answer","isolate":isolate,"id":call,"text":text}));
    }
    fn cancel(&self, id: u64) {
        self.0.send(json!({"op":"cancel","isolate":self.1,"id":id}));
    }
    fn close(&self) {
        self.0.send(json!({"op":"close","isolate":self.1}));
        self.0.open.lock().unwrap().remove(&self.1);
    }
}
