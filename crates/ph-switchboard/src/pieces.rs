//! The pieces of packages on a host without processes. Such a package can come
//! or go while the server runs, and its pieces do the same.
use anyhow::{Context, Result};
use ph_extensions::{NodeOptions, PackageEntry};
use ph_packages::VerifiedPackage;
use ph_workflow::{Absent, Engine, Limits, Piece, pieces::Access};

/// What a server with the workflow runtime does with pieces.
#[derive(Clone)]
pub(crate) struct Pieces {
    engine: Engine,
    access: Access,
    limits: Limits,
}
impl Pieces {
    pub fn new(engine: Engine, access: Access, limits: Limits) -> Self {
        Self {
            engine,
            access,
            limits,
        }
    }
    pub async fn open(&self, entry: PackageEntry, options: NodeOptions) -> Result<Piece> {
        Piece::open(entry, options, self.access.clone(), &self.limits).await
    }
    /// Whether the workflows can use these pieces next to those of others.
    pub fn check(&self, package: &str, pieces: &[Piece]) -> Result<()> {
        let fits = self.engine.check_pieces(package, pieces);
        fits.with_context(|| format!("the pieces of {package}"))
    }
    /// The workflows use exactly these pieces of the package from now on.
    pub fn replace(&self, package: &str, pieces: Vec<Piece>) -> Result<()> {
        self.engine.replace_pieces(package, pieces)
    }
    /// The code of this package starts soon.
    pub fn wait(&self, package: &VerifiedPackage) {
        self.suspend(package, true);
    }
    /// The code of this package does not start.
    pub fn set_aside(&self, package: &VerifiedPackage) {
        self.suspend(package, false);
    }
    fn suspend(&self, package: &VerifiedPackage, starts: bool) {
        let pieces = package.extensions.iter().filter(|e| e.kind == "piece");
        let names = pieces.filter_map(|piece| Piece::name_of(&piece.options).ok());
        let names: Vec<_> = names.collect();
        if !names.is_empty() {
            let absent = absent(&package.name, starts);
            self.engine
                .suspend_pieces(&package.name, Some(names), absent);
        }
    }
    /// This server could not even read the package, so nobody knows its pieces.
    pub fn unknown(&self, package: &str) {
        let absent = absent(package, false);
        self.engine.suspend_pieces(package, None, absent);
    }
    /// Write into the log which workflows of the settings cannot run now.
    pub fn report(&self) {
        self.engine.report_unusable();
    }
}
fn absent(package: &str, starts: bool) -> Absent {
    let what = match starts {
        true => "has not started yet",
        false => "did not start",
    };
    Absent {
        reason: format!("the code of the package {package} {what}"),
        starts,
    }
}
