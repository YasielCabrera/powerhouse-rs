//! The pieces that this server has now. On a host without processes, packages
//! with pieces come and go while the engine runs.
use crate::{
    Action, CORE, Engine, Result, Step, Trigger, Workflow,
    pieces::{Block, Piece},
    runtime::Pieces,
};
use anyhow::ensure;
use ph_extensions::Node;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, OnceLock, RwLock},
};

/// The name of a piece, its version, and the name of the block.
pub(crate) type Key = (String, String, String);
/// The name of a piece and its version.
pub type PieceName = (String, String);

/// Why the code of a piece does not run, although its package is installed.
#[derive(Clone, Debug)]
pub struct Absent {
    pub reason: String,
    /// It starts soon, so nobody has to do anything.
    pub starts: bool,
}
#[derive(Clone)]
pub(crate) struct Installed {
    pub blocks: BTreeMap<Key, Arc<dyn Action>>,
    pub triggers: BTreeMap<Key, Arc<Block>>,
    /// One block of each piece in JavaScript.
    pub pieces: BTreeMap<PieceName, Arc<Block>>,
    /// The pieces of the host in Rust, for the editor.
    pub described: BTreeMap<PieceName, crate::Value>,
    /// What each package has that can go while the engine runs.
    owned: BTreeMap<String, Owned>,
    /// The pieces that stay until the server stops.
    nodes: Vec<Node>,
    catalog: OnceLock<Arc<Pieces>>,
}
#[derive(Clone, Default)]
struct Owned {
    pieces: BTreeSet<PieceName>,
    actions: Vec<Key>,
    triggers: Vec<Key>,
    absent: BTreeMap<PieceName, Absent>,
    /// The package cannot say which pieces it has.
    unknown: Option<Absent>,
}
impl Installed {
    fn new() -> Self {
        Self {
            blocks: BTreeMap::new(),
            triggers: BTreeMap::new(),
            pieces: BTreeMap::new(),
            described: BTreeMap::new(),
            owned: BTreeMap::new(),
            nodes: vec![],
            catalog: OnceLock::new(),
        }
    }
    pub fn action(&mut self, key: Key, block: Arc<dyn Action>) -> Result<()> {
        ensure!(
            key.0 != CORE && self.blocks.insert(key, block).is_none(),
            "reserved or duplicate workflow block"
        );
        Ok(())
    }
    pub fn trigger(&mut self, key: Key, block: Arc<Block>) -> Result<()> {
        ensure!(
            key.0 != CORE && self.triggers.insert(key, block).is_none(),
            "reserved or duplicate piece trigger"
        );
        Ok(())
    }
    /// Without the name of a package, the piece stays.
    pub fn add(&mut self, package: Option<&str>, piece: Piece) -> Result<()> {
        let mut owned = Owned::default();
        let name = piece.name;
        for block in piece.blocks {
            let block = Arc::new(block);
            let key = (name.0.clone(), name.1.clone(), block.name.clone());
            self.pieces
                .entry(name.clone())
                .or_insert_with(|| block.clone());
            if block.kind == "action" {
                owned.actions.push(key.clone());
                self.action(key, block)?;
            } else {
                owned.triggers.push(key.clone());
                self.trigger(key, block)?;
            }
        }
        match package {
            Some(package) => {
                let all = self.owned.entry(package.into()).or_default();
                all.pieces.insert(name);
                all.actions.append(&mut owned.actions);
                all.triggers.append(&mut owned.triggers);
            }
            None => self.nodes.push(piece.node),
        }
        Ok(())
    }
    /// The pieces that change with this.
    fn remove(&mut self, package: &str) -> BTreeSet<String> {
        let Some(owned) = self.owned.remove(package) else {
            return BTreeSet::new();
        };
        for key in &owned.actions {
            self.blocks.remove(key);
        }
        for key in &owned.triggers {
            self.triggers.remove(key);
        }
        for name in &owned.pieces {
            self.pieces.remove(name);
        }
        let names = owned.pieces.into_iter().chain(owned.absent.into_keys());
        names.map(|(name, _)| name).collect()
    }
    /// What the editor lists.
    pub fn catalog(&self) -> Arc<Pieces> {
        let catalog = || Arc::new(crate::runtime::pieces(self));
        self.catalog.get_or_init(catalog).clone()
    }
}

#[derive(Clone)]
pub(crate) struct Shared(Arc<RwLock<Arc<Installed>>>);
impl Shared {
    pub fn new() -> Self {
        Self(Arc::new(RwLock::new(Arc::new(Installed::new()))))
    }
    /// All of the change happens, or nothing.
    pub fn change<T>(&self, change: impl FnOnce(&mut Installed) -> Result<T>) -> Result<T> {
        let mut now = self.0.write().unwrap_or_else(|e| e.into_inner());
        let mut next = Installed {
            catalog: OnceLock::new(),
            ..Installed::clone(&now)
        };
        let result = change(&mut next)?;
        *now = Arc::new(next);
        Ok(result)
    }
}

impl Engine {
    pub(crate) fn installed(&self) -> Arc<Installed> {
        let installed = self.installed.0.read();
        installed.unwrap_or_else(|e| e.into_inner()).clone()
    }
    /// The processes of the pieces that stay until the server stops.
    pub fn piece_workers(&self) -> Vec<Node> {
        self.installed().nodes.clone()
    }
    /// Whether [`Engine::replace_pieces`] would accept these pieces.
    pub fn check_pieces(&self, package: &str, pieces: &[Piece]) -> Result<()> {
        let mut next = Installed::clone(&self.installed());
        next.remove(package);
        for piece in pieces {
            next.add(Some(package), piece.clone())?;
        }
        Ok(())
    }
    /// From now on, the workflows use these pieces of a package and no older
    /// ones. A step that runs keeps the piece that it has.
    pub fn replace_pieces(&self, package: &str, pieces: Vec<Piece>) -> Result<()> {
        let changed = self.installed.change(|installed| {
            let mut changed = installed.remove(package);
            for piece in pieces {
                if let Some(docs) = &self.documents {
                    piece.access.run_documents(docs);
                }
                changed.insert(piece.name.0.clone());
                installed.add(Some(package), piece)?;
            }
            Ok(changed)
        })?;
        self.pieces_changed(changed);
        Ok(())
    }
    /// The package is still installed, but the code of its pieces does not run.
    /// The triggers keep their positions until it does. None if nobody knows
    /// the pieces of the package.
    pub fn suspend_pieces(&self, package: &str, pieces: Option<Vec<PieceName>>, absent: Absent) {
        let changed = self.installed.change(|installed| {
            let mut changed = installed.remove(package);
            let unknown = pieces.is_none().then(|| absent.clone());
            let pieces = pieces.unwrap_or_default();
            changed.extend(pieces.iter().map(|(name, _)| name.clone()));
            let owned = Owned {
                absent: pieces.into_iter().map(|p| (p, absent.clone())).collect(),
                unknown,
                ..Default::default()
            };
            installed.owned.insert(package.into(), owned);
            Ok(changed)
        });
        if let Ok(changed) = changed {
            self.pieces_changed(changed);
        }
    }
    fn pieces_changed(&self, pieces: BTreeSet<String>) {
        if pieces.is_empty() {
            return;
        }
        if let Some(docs) = &self.documents {
            docs.recheck(pieces);
        }
        self.wake.notify_one();
        self.sources_wake.notify_one();
    }
    /// Write into the log which workflows of the settings cannot run, because
    /// a piece is not there or does not fit.
    pub fn report_unusable(&self) {
        for flow in self.flows.values() {
            let absent = self.absent_piece(flow);
            let reason = match &absent {
                Some(absent) if absent.starts => continue,
                Some(absent) => absent.reason.clone(),
                None => match self.check(flow) {
                    Err(error) => format!("{error:#}"),
                    Ok(()) => continue,
                },
            };
            tracing::warn!(workflow = flow.id, "a workflow cannot run now: {reason}");
        }
    }
    /// Why nothing runs a block, although its package is installed.
    fn absent(&self, kind: &str, (piece, version, name): (&str, &str, &str)) -> Option<Absent> {
        if piece == CORE {
            return None;
        }
        let installed = self.installed();
        let all = installed.owned.values().flat_map(|owned| &owned.absent);
        let same: Vec<_> = all.filter(|((name, _), _)| name == piece).collect();
        let mut unknown = installed.owned.values().filter_map(|o| o.unknown.as_ref());
        let unknown = unknown.next();
        if same.is_empty() && unknown.is_none() {
            return None;
        }
        let found = self.resolve_block(kind, piece, version, name).version;
        let mut same = same.into_iter();
        let same = same.find(|((_, own), _)| found.is_none() || own == version);
        let same = same.map(|(_, absent)| absent);
        same.or(unknown.filter(|_| found.is_none())).cloned()
    }
    pub(crate) fn absent_trigger(&self, t: &Trigger) -> Option<Absent> {
        self.absent(
            "trigger",
            (&t.piece_name, &t.piece_version, &t.trigger_name),
        )
    }
    pub(crate) fn absent_action(&self, step: &Step) -> Option<Absent> {
        let block = (&*step.piece_name, &*step.piece_version, &*step.action_name);
        self.absent("action", block)
            .filter(|_| step.skip != Some(true))
    }
    /// Whether a block of this workflow has to wait for the code of its piece.
    pub(crate) fn absent_piece(&self, flow: &Workflow) -> Option<Absent> {
        let d = &flow.definition;
        let trigger = d.trigger.iter().filter_map(|t| self.absent_trigger(t));
        let steps = d.steps.iter().filter_map(|step| self.absent_action(step));
        let all: Vec<_> = trigger.chain(steps).collect();
        // One that does not start decides.
        let failed = all.iter().find(|absent| !absent.starts);
        failed.or(all.first()).cloned()
    }
}
/// Whether a workflow has a block of one of these pieces.
pub(crate) fn uses(d: &crate::Definition, pieces: &BTreeSet<String>) -> bool {
    let trigger = d.trigger.iter().map(|t| &t.piece_name);
    let steps = d.steps.iter().map(|step| &step.piece_name);
    trigger.chain(steps).any(|name| pieces.contains(name))
}
