//! The tools for a client that starts this program and writes to its standard
//! input. Each line is one message.
use crate::{
    Tools,
    messages::{Message, envelope},
};
use anyhow::{Context, Result};
use ph_api::Value;
use std::{io::Write, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    sync::Semaphore,
    task::JoinSet,
};

/// More requests wait on standard input.
const PARALLEL: usize = 16;

/// One line for each message, and nothing else on standard output.
fn print(message: &Value) -> Result<()> {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{message}")?;
    Ok(out.flush()?)
}

impl Tools {
    /// Answer the client until it closes standard input. The tools need a
    /// caller of their own, as those of [`Tools::local`] have.
    pub async fn stdio(self) -> Result<()> {
        let caller = self.local.clone().context("no local caller")?;
        let slots = Arc::new(Semaphore::new(PARALLEL));
        let mut requests = JoinSet::new();
        let mut input = BufReader::new(tokio::io::stdin());
        let mut line = Vec::new();
        // Bytes, because a line that is no text gets an error and no end.
        while input.read_until(b'\n', &mut line).await? > 0 {
            let read = Message::read(&line);
            let empty = line.trim_ascii().is_empty();
            line.clear();
            if empty {
                continue;
            }
            let message = match read {
                Ok(message) if message.id.is_none() => continue,
                Ok(message) => Arc::new(message),
                Err(error) => {
                    print(&serde_json::to_value(error)?)?;
                    continue;
                }
            };
            let slot = slots.clone().acquire_owned().await?;
            let (tools, caller) = (self.clone(), caller.clone());
            requests.spawn(async move {
                let _slot = slot;
                let result = tools.answer(caller, &message, ()).await;
                print(&envelope(message.id.clone(), result))
            });
            while let Some(done) = requests.try_join_next() {
                done??;
            }
        }
        while let Some(done) = requests.join_next().await {
            done??;
        }
        Ok(())
    }
}
