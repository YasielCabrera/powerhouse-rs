//! Powerhouse Hypercore adapter. The Rust journal decides and publishes
//! commits. The installed TypeScript operation store maintains its own
//! indexes under the same Hyperbee batch. Use one writer per directory.
//! Historical Hypercore blocks cannot provide physical erasure.
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use ph_identity::private;
use ph_store::{
    StoreError,
    journal::{Contents, Delta, Journal, JournalStore, Loaded},
};
use ph_wire::Row;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::Mutex,
    time::timeout,
};

const BRIDGE: &str = include_str!("../bridge.mjs");
// It is an argument, and a command line on Windows has at most 32,767 characters.
const _: () = assert!(BRIDGE.len() <= 12 * 1024);
const MAX_FRAME: u64 = 128 * 1024 * 1024;
const DEADLINE: Duration = Duration::from_secs(60);

struct Driver {
    proc: Child,
    tx: ChildStdin,
    rx: BufReader<ChildStdout>,
}
impl Driver {
    fn spawn(path: &Path) -> Result<Self> {
        let root = std::env::var_os("PH_HYPERCORE_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."));
        // Node also looks in the folders above.
        let mut folders = root.ancestors();
        ensure!(
            folders.any(|f| f
                .join("node_modules/@powerhousedao/reactor-hypercore")
                .is_dir()),
            "a Hypercore store needs the npm packages of the SDK, which {} does not have. Run `npm ci --ignore-scripts` in a checkout of the SDK, and set PH_HYPERCORE_ROOT to its folder",
            root.display()
        );
        let mut cmd = Command::new("node");
        cmd.env_clear().current_dir(root);
        for name in [
            "PATH",
            "SystemRoot",
            "SystemDrive",
            "TMPDIR",
            "TEMP",
            "TMP",
            "USERPROFILE",
            "HOME",
        ] {
            if let Some(value) = std::env::var_os(name) {
                cmd.env(name, value);
            }
        }
        let mut proc = cmd
            .args([
                "--max-old-space-size=512",
                "--input-type=module",
                "--eval",
                BRIDGE,
            ])
            .arg(std::fs::canonicalize(path)?)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .context("start the Hypercore Node adapter")?;
        let tx = proc.stdin.take().context("Hypercore input unavailable")?;
        let rx = BufReader::new(proc.stdout.take().context("Hypercore output unavailable")?);
        Ok(Self { proc, tx, rx })
    }
    async fn send(&mut self, message: Value) -> Result<()> {
        let mut frame = serde_json::to_vec(&message)?;
        ensure!(
            (frame.len() as u64) < MAX_FRAME,
            "Hypercore transaction exceeds frame limit"
        );
        frame.push(b'\n');
        self.tx.write_all(&frame).await?;
        self.tx.flush().await?;
        Ok(())
    }
    async fn response(&mut self) -> Result<Value> {
        let mut line = vec![];
        (&mut self.rx)
            .take(MAX_FRAME)
            .read_until(b'\n', &mut line)
            .await?;
        ensure!(
            line.last() == Some(&b'\n'),
            "Hypercore adapter ended or sent an oversized response. Check the Node installation and storage directory"
        );
        let mut reply: Value = serde_json::from_slice(&line)?;
        if let Some(err) = reply["error"].as_str() {
            bail!("Hypercore: {err}");
        }
        if reply["end"] == true {
            return Ok(Value::Null);
        }
        if let Some(kind) = reply["kind"].as_str() {
            return Ok(json!([kind, reply["data"]]));
        }
        reply
            .get_mut("data")
            .map(Value::take)
            .context("malformed Hypercore reply")
    }
    async fn load(&mut self) -> Result<Loaded> {
        self.send(json!({"method":"load"})).await?;
        let header = self.response().await?;
        let head: String = serde_json::from_value(header["head"].clone())?;
        let mut data = Contents::new(&head, Vec::new())?;
        loop {
            let mut frame = self.response().await?;
            if frame.is_null() {
                break;
            }
            let value = frame[1].take();
            match frame[0].as_str() {
                Some("r") => data.record(serde_json::from_value(value)?)?,
                Some("e") => data.event(serde_json::from_value(value)?)?,
                Some("p") => data.purged.push(serde_json::from_value(value)?),
                _ => bail!("invalid journal record type"),
            }
        }
        Ok(Loaded {
            version: serde_json::from_value(header["version"].clone())?,
            position: serde_json::from_value(header["position"].clone())?,
            data,
        })
    }
    async fn persist(&mut self, position: &str, delta: Delta) -> Result<String> {
        self.send(json!({"method":"persist","position":position,"delta":delta}))
            .await?;
        Ok(serde_json::from_value(self.response().await?)?)
    }
    async fn close(&mut self) -> Result<()> {
        if self.proc.try_wait()?.is_some() {
            return Ok(());
        }
        self.send(json!({"method":"close"})).await?;
        self.tx.shutdown().await?;
        ensure!(
            self.proc.wait().await?.success(),
            "Hypercore driver failed to shut down"
        );
        Ok(())
    }
}

struct Bee(Mutex<Driver>);
fn storage(e: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(e.to_string())
}
#[async_trait]
impl Journal for Bee {
    fn most_bytes(&self) -> Option<u64> {
        // The message has a few more names around the delta.
        Some(MAX_FRAME - 1024)
    }
    async fn close(&self) -> ph_store::Result<()> {
        timeout(DEADLINE, self.0.lock().await.close())
            .await
            .map_err(storage)?
            .map_err(storage)
    }
    async fn load(&self) -> ph_store::Result<Loaded> {
        timeout(DEADLINE, self.0.lock().await.load())
            .await
            .map_err(storage)?
            .map_err(storage)
    }
    async fn persist(&self, position: &str, delta: Delta) -> ph_store::Result<String> {
        timeout(DEADLINE, self.0.lock().await.persist(position, delta))
            .await
            .map_err(storage)?
            .map_err(storage)
    }
}

/// Open a private journal or create an empty one. External writes to a
/// TypeScript operation directory require an explicit signed import.
pub async fn open(path: impl AsRef<Path>) -> Result<JournalStore> {
    let path = path.as_ref();
    private::create_folder(path)?;
    if cfg!(windows) {
        private::warn_exposed(path, "the documents");
    }
    let bee = Bee(Mutex::new(Driver::spawn(path)?));
    Ok(JournalStore::open(Arc::new(bee)).await?)
}

/// A physical operation page, with the reference store's zero-based
/// ordinal. Pass the last returned ordinal to `page` to resume.
#[derive(Deserialize)]
pub struct Page {
    pub rows: Vec<Row>,
    pub more: bool,
}
pub struct Reader(Driver);
impl Reader {
    /// Use only on a quiescent source or its consistent copy.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        ensure!(path.as_ref().is_dir(), "missing Hypercore source");
        Ok(Self(Driver::spawn(path.as_ref())?))
    }
    pub async fn page(&mut self, after: Option<u64>, limit: u32) -> Result<Page> {
        ensure!((1..=10000).contains(&limit), "invalid page size");
        let cursor = after.map(i64::try_from).transpose()?.unwrap_or(-1);
        let mut page: Page = timeout(DEADLINE, async {
            self.0
                .send(json!({"method":"operations","after":cursor,"limit":limit}))
                .await?;
            Ok::<_, anyhow::Error>(serde_json::from_value(self.0.response().await?)?)
        })
        .await??;
        ensure!(
            page.rows.len() <= limit as usize && (!page.more || !page.rows.is_empty()),
            "invalid Hypercore page"
        );
        let mut prev = after;
        for row in &mut page.rows {
            let mut action = serde_json::to_value(&row.operation.action)?;
            row.operation.action = ph_wire::action_from_json(action.take())?;
            row.check()?;
            ensure!(
                prev.is_none_or(|n| row.context.ordinal > n),
                "Hypercore cursor did not advance"
            );
            prev = Some(row.context.ordinal);
        }
        Ok(page)
    }
    pub async fn close(mut self) -> Result<()> {
        timeout(DEADLINE, self.0.close()).await?
    }
}
