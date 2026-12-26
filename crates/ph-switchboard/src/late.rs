//! The start of a package after the server, on a host that cannot run code
//! before that.
use crate::packages::Packages;
use anyhow::Result;
use ph_extensions::Task;
use ph_packages::VerifiedPackage;
use ph_rt::{
    async_trait,
    duty::{Budget, CancellationToken, Changes, Duty, Next, run},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::Relaxed},
    },
    time::Duration,
};

/// The platform can be busy, so one failure says little. The next start of the
/// server tries it again.
const ATTEMPTS: u32 = 5;
/// The pause after the first failure. Each other one is twice as long.
const PAUSE: Duration = Duration::from_secs(5);

/// Each package has a duty of its own. If the start of one ends the program
/// again and again, the host sets only this one aside.
#[derive(Clone)]
pub(crate) struct Late {
    packages: Packages,
    package: Arc<VerifiedPackage>,
    name: Arc<str>,
    failures: Arc<AtomicU32>,
}
impl Late {
    pub fn new(packages: Packages, package: Arc<VerifiedPackage>) -> Self {
        Self {
            name: format!("powerhouse/packages/{}", package.name).into(),
            packages,
            package,
            failures: Default::default(),
        }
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
        let done = Next::Change(None);
        if self.failures.load(Relaxed) >= ATTEMPTS {
            return Ok(done);
        }
        let started = Box::pin(self.packages.start_late(&self.package)).await;
        let Err(error) = started else {
            self.failures.store(ATTEMPTS, Relaxed);
            return Ok(done);
        };
        if budget.stop().is_cancelled() {
            return Ok(done);
        }
        self.packages.set_aside(&self.package.name, error);
        let failed = self.failures.fetch_add(1, Relaxed);
        if failed + 1 == ATTEMPTS {
            return Ok(done);
        }
        Ok(Next::after(PAUSE * 2_u32.pow(failed)))
    }
}
