//! The start of a package after the server, on a host that cannot run code
//! before that.
use crate::packages::Packages;
use anyhow::{Result, anyhow, ensure};
use ph_extensions::Task;
use ph_packages::VerifiedPackage;
use ph_rt::{
    async_trait,
    duty::{Budget, CancellationToken, Changes, Duty, Next, run},
};
use std::{sync::Arc, time::Duration};

/// The pause after a failure that came too late to count as one.
const PAUSE: Duration = Duration::from_secs(5 * 60);

/// Each package has a duty of its own. If the start of one ends the program
/// again and again, the host sets only this one aside.
#[derive(Clone)]
pub(crate) struct Late {
    packages: Packages,
    package: Arc<VerifiedPackage>,
    name: Arc<str>,
}
impl Late {
    pub fn new(packages: Packages, package: Arc<VerifiedPackage>) -> Result<Self> {
        // The host keeps the time of the next try, and it is not the one of
        // other files.
        let digest = package.digest()?;
        let digest = digest.get(..16).unwrap_or(&digest);
        let name = format!("powerhouse/packages/{}/{digest}", package.name);
        Ok(Self {
            name: name.into(),
            packages,
            package,
        })
    }
}
#[async_trait]
impl Task for Late {
    fn name(&self) -> &str {
        &self.name
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        run(self, &Changes::default(), &stop).await
    }
    fn duties(&self) -> Vec<Arc<dyn Duty>> {
        vec![Arc::new(self.clone())]
    }
}
#[async_trait]
impl Duty for Late {
    fn name(&self) -> &str {
        &self.name
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        budget.item();
        let started = Box::pin(self.packages.start_late(&self.package)).await;
        let Err(error) = started else {
            return Ok(Next::Change(None));
        };
        let failed = anyhow!("the package {} did not start", self.package.name);
        self.packages.set_aside(&self.package.name, error);
        // The host tries again after a pause that grows with each failure.
        ensure!(budget.stop().is_cancelled(), failed);
        Ok(Next::after(PAUSE))
    }
}
