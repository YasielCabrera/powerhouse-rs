//! Runs a test on each host for the code of packages: the processes of Node,
//! and the isolates of `workerd` on this computer.
use anyhow::{Context, Result};
use ph_extensions::{
    PackageEntry, Value,
    isolate::{IsolateCode, IsolateEvents, IsolateHost, IsolatePort, Isolates},
    json,
};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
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
        let (entry, isolates) = Self::isolate(path, export, kind, options, store)?;
        isolates.begin();
        Ok(entry)
    }
    /// The same on a host of its own, whose isolates cannot run yet.
    pub fn isolate(
        path: &str,
        export: &str,
        kind: &str,
        options: Value,
        store: Arc<dyn Store>,
    ) -> Result<(PackageEntry, Arc<IsolateHost>)> {
        let bridge = Bridge::get();
        let mut files = bridge.bundle(path)?;
        // Equal packages share an isolate, and two tests can have the same code.
        files.insert("source.txt".into(), path.into());
        if kind == "piece" {
            // Their tests use the same file, and it has a state.
            files.insert("test.txt".into(), bridge.number().to_string());
        }
        let entry = package(files, export, kind, options)?;
        let host = IsolateHost::new(bridge, store);
        Ok((entry.on(host.clone()), host))
    }
}
/// A package without a folder. Its code is `entry.js`.
pub fn package(
    files: BTreeMap<String, String>,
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
    fn bundle(&self, entry: &str) -> Result<BTreeMap<String, String>> {
        let (done, files) = mpsc::channel();
        let id = self.number();
        self.bundles.lock().unwrap().insert(id, done);
        self.send(json!({"op":"bundle","id":id,"entry":entry}));
        let files = files.recv().context("the bridge to workerd ended")?;
        files.map_err(anyhow::Error::msg)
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
impl Isolates for Bridge {
    fn open(&self, code: Arc<IsolateCode>, events: IsolateEvents) -> Result<Arc<dyn IsolatePort>> {
        let isolate = self.number();
        let runtime = tokio::runtime::Handle::current();
        let open = (Arc::new(events), runtime);
        self.open.lock().unwrap().insert(isolate, open);
        let modules: Vec<_> = code
            .modules()
            .into_iter()
            .map(|module| {
                let text = std::str::from_utf8(&module.bytes).unwrap();
                json!([module.name, {module.kind.name(): text}])
            })
            .collect();
        self.send(json!({"op":"open","isolate":isolate,"code":{
            "name": code.name(),
            "session": code.token(),
            "package": code.package(),
            "environment": code.environment(),
            "compute": code.compute().as_millis() as u64,
            "modules": modules,
        }}));
        Ok(Arc::new(Port(Self::get(), isolate)))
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
