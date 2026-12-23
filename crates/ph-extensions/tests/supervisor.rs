//! What an operator reads about a background task that fails.
use anyhow::{Context, Result, bail};
use ph_extensions::{CancellationToken, Supervisor, Task, TaskStatus, async_trait};
use std::time::Duration;

struct Failing(&'static str);
#[async_trait]
impl Task for Failing {
    fn name(&self) -> &str {
        self.0
    }
    async fn run(&self, _: CancellationToken) -> Result<()> {
        if self.0 == "panics" {
            panic!("no slot for {}", "http://ann:hunter2@office.example/r")
        }
        let cause = "connection refused by http://ann:hunter2@office.example/r?token=hunter2";
        Err(anyhow::anyhow!(cause)).context("send the page")
    }
}
async fn failed(tasks: &Supervisor, name: &str) -> Result<TaskStatus> {
    for _ in 0..200 {
        let status = tasks.status().remove(name).context("no task")?;
        if status.failures > 0 {
            return Ok(status);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    bail!("{name} did not fail")
}

#[tokio::test]
async fn the_status_of_a_failed_task_has_the_cause_without_credentials() -> Result<()> {
    let mut tasks = Supervisor::default();
    tasks.start(Failing("fails"))?;
    tasks.start(Failing("panics"))?;
    for (name, reason) in [
        (
            "fails",
            "send the page: connection refused by http://office.example/r",
        ),
        ("panics", "panicked: no slot for http://office.example/r"),
    ] {
        let status = failed(&tasks, name).await?;
        assert_eq!(status.last_failure.as_deref(), Some(reason));
        assert!(status.last_failure_at.is_some());
    }
    tasks.stop(Duration::from_secs(5)).await
}
