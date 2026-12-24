//! All subscriptions of a package run in its one process, and none of them can
//! harm another.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{collections::BTreeSet, time::Duration};
#[path = "support/probe.rs"]
mod probe;
#[path = "support/socket.rs"]
mod socket;
use probe::{Probe, Server, until};
use socket::Socket;

fn probe() -> Result<Probe> {
    let mut probe = Probe::new()?;
    probe.package("@team/probe", &[("subgraph", "Probe")])?;
    Ok(probe)
}
fn query(action: &str, input: &str) -> String {
    format!(r#"subscription{{teamprobe(action:"{action}",input:"{input}")}}"#)
}
/// The event in a frame, as the package made it.
fn event(frame: &Value) -> Result<Value> {
    let text = frame["payload"]["data"]["teamprobe"]
        .as_str()
        .with_context(|| frame.to_string())?;
    Ok(serde_json::from_str(text)?)
}
/// Wait until the package has cleaned up this subscription.
async fn ended(server: &Server, input: &str, seconds: u64) -> Result<()> {
    let wait = async {
        loop {
            let ended = server.ask("probe", "ended", "").await?;
            if ended.as_array().is_some_and(|v| v.contains(&json!(input))) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(seconds), wait)
        .await
        .with_context(|| format!("{input} is still open"))?
}

#[tokio::test]
async fn a_hundred_subscriptions_share_one_process() -> Result<()> {
    let probe = probe()?;
    let server = probe.start()?;
    let mut socket = Socket::open(server.url(), &[]).await?;
    for n in 0..100 {
        let id = n.to_string();
        socket.start(&id, &query("slowTicks", &id)).await?;
    }
    let mut processes = BTreeSet::new();
    for n in 0..100 {
        let event = event(&socket.next(&n.to_string()).await?)?;
        ensure!(event["tick"] == 0, "{event}");
        processes.insert(event["process"].as_u64().context("process")?);
    }
    let own = server.ask("probe", "process", "").await?.as_u64();
    assert_eq!(processes, own.into_iter().collect());

    // The end of one leaves the others open.
    socket.complete("7").await?;
    ended(&server, "7", 10).await?;
    for id in ["6", "8", "99"] {
        let first = event(&socket.next(id).await?)?["tick"].as_u64();
        let second = event(&socket.next(id).await?)?["tick"].as_u64();
        ensure!(second > first, "{first:?} {second:?}");
    }
    let ended = server.ask("probe", "ended", "").await?;
    ensure!(ended == json!(["7"]), "{ended}");
    server.stop()
}

#[tokio::test]
async fn a_subscription_over_a_limit_gets_an_error() -> Result<()> {
    let mut probe = probe()?;
    probe.settings["server"]["limits"] =
        json!({"maxPackageSubscriptions": 3, "maxSubscriptions": 2});
    probe.settings["server"]["trustForwardedHeaders"] = json!(true);
    let server = probe.start()?;
    let mut first = Socket::open(server.url(), &[]).await?;
    let from = |address| [("x-forwarded-for", address)];
    let mut second = Socket::open(server.url(), &from("192.0.2.2")).await?;
    for id in ["a", "b"] {
        first.start(id, &query("ticks", id)).await?;
        event(&first.next(id).await?)?;
    }
    // One connection has its own limit.
    first.start("c", &query("ticks", "c")).await?;
    let refused = first.next("c").await?.to_string();
    ensure!(refused.contains("TOO_MANY_SUBSCRIPTIONS"), "{refused}");

    // One caller has it too, over all its connections.
    let mut more = Socket::open(server.url(), &[]).await?;
    more.start("c", &query("ticks", "c")).await?;
    let refused = more.next("c").await?;
    let error = &refused["payload"]["errors"][0];
    let message = "This caller already runs 2 subscriptions of packages.";
    ensure!(error["message"] == message, "{refused}");
    ensure!(error["extensions"]["code"] == "TOO_MANY_SUBSCRIPTIONS");
    let streamed = socket::events(server.url(), &[], &query("ticks", "c")).await?;
    ensure!(
        json!(streamed).to_string().contains(message),
        "{streamed:?}"
    );

    second.start("d", &query("ticks", "d")).await?;
    event(&second.next("d").await?)?;
    second.start("e", &query("ticks", "e")).await?;
    let refused = second.next("e").await?.to_string();
    for part in [
        "TOO_MANY_SUBSCRIPTIONS",
        "This server already runs 3 subscriptions of packages.",
    ] {
        ensure!(refused.contains(part), "{refused}");
    }
    // The open ones continue, and a closed one makes room.
    event(&first.next("a").await?)?;
    event(&second.next("d").await?)?;
    first.complete("b").await?;
    ended(&server, "b", 10).await?;
    let mut n = 0;
    loop {
        let id = format!("f{n}");
        second.start(&id, &query("ticks", &id)).await?;
        if event(&second.next(&id).await?).is_ok() {
            break;
        }
        n += 1;
        ensure!(n < 50, "the place of a closed subscription is still taken");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    server.stop()?;

    probe.settings["server"]["limits"] = json!({"maxPackageSubscriptions": 0});
    let message = probe.refused()?;
    ensure!(message.contains("server.limits"), "{message}");
    Ok(())
}

#[tokio::test]
async fn a_failed_or_silent_subscription_ends_alone() -> Result<()> {
    let mut probe = probe()?;
    probe.settings["server"]["requestSeconds"] = json!(5);
    let server = probe.start()?;
    let process = server.ask("probe", "process", "").await?;
    let mut socket = Socket::open(server.url(), &[]).await?;
    socket.start("ticks", &query("ticks", "ticks")).await?;
    event(&socket.next("ticks").await?)?;

    socket.start("fail", &query("fail", "too tired")).await?;
    ensure!(event(&socket.next("fail").await?)? == "first");
    let failed = socket.next("fail").await?.to_string();
    ensure!(failed.contains("too tired"), "{failed}");
    socket
        .start("refuse", &query("refuse", "not today"))
        .await?;
    let failed = socket.next("refuse").await?.to_string();
    ensure!(failed.contains("not today"), "{failed}");

    // Its generator waits forever. That must not cost the others anything.
    socket.start("silent", &query("silent", "")).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    socket.complete("silent").await?;
    tokio::time::sleep(Duration::from_millis(3000)).await;
    for _ in 0..150 {
        event(&socket.next("ticks").await?)?;
    }
    ensure!(server.ask("probe", "process", "").await? == process);

    socket.start("again", &query("silent", "")).await?;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let stopping = std::time::Instant::now();
    server.stop()?;
    ensure!(stopping.elapsed() < Duration::from_secs(8));
    Ok(())
}

#[tokio::test]
async fn a_client_that_leaves_during_a_call_to_the_server_harms_nobody() -> Result<()> {
    let probe = probe()?;
    let server = probe.start()?;
    let process = server.ask("probe", "process", "").await?;
    let mut socket = Socket::open(server.url(), &[]).await?;
    socket.start("ticks", &query("ticks", "ticks")).await?;
    event(&socket.next("ticks").await?)?;
    let busy = ["b0", "b1", "b2", "b3", "b4", "b5"];
    for id in busy {
        socket.start(id, &query("busy", "")).await?;
        ensure!(event(&socket.next(id).await?)? == "ready");
    }
    socket.start("slow", &query("slowStart", "slow")).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    for id in busy.into_iter().chain(["slow"]) {
        socket.complete(id).await?;
    }
    ended(&server, "slow", 2).await?;
    // The server ends a process that does not answer for three seconds.
    tokio::time::sleep(Duration::from_millis(3500)).await;
    for _ in 0..150 {
        event(&socket.next("ticks").await?)?;
    }
    ensure!(server.ask("probe", "process", "").await? == process);
    server.stop()
}

#[tokio::test]
async fn a_listener_need_not_wait_for_the_reads_that_it_starts() -> Result<()> {
    let probe = probe()?;
    let server = probe.start()?;
    let mut socket = Socket::open(server.url(), &[]).await?;
    socket.start("changes", &query("changes", "")).await?;
    ensure!(event(&socket.next("changes").await?)? == "ready");
    for name in ["One", "Two"] {
        let create = format!(r#"mutation{{Sprint{{createDocument(name:"{name}"){{id}}}}}}"#);
        let answer = server.post(&create, &[]).await?;
        ensure!(answer["errors"].is_null(), "{answer}");
        while event(&socket.next("changes").await?)? != name {}
    }
    server.stop()
}

#[tokio::test]
async fn a_page_keeps_the_caller_that_asked_for_it() -> Result<()> {
    let probe = probe()?;
    let server = probe.start()?;
    for name in ["One", "Two"] {
        let create = format!(r#"mutation{{Sprint{{createDocument(name:"{name}"){{id}}}}}}"#);
        server.post(&create, &[]).await?;
    }
    ensure!(server.ask("probe", "keep", "").await? == 2);
    let answer = server
        .post(r#"{teamprobe(action:"kept",input:"")}"#, &[])
        .await?;
    let message = answer["errors"][0]["message"].as_str().unwrap_or_default();
    ensure!(message.contains("No active request"), "{answer}");
    server.stop()
}

#[tokio::test]
async fn a_lost_process_ends_its_subscriptions_with_the_reason() -> Result<()> {
    let probe = probe()?;
    let server = probe.start()?;
    let process = server.ask("probe", "process", "").await?;
    let mut socket = Socket::open(server.url(), &[]).await?;
    for id in ["ticks", "silent"] {
        socket.start(id, &query(id, id)).await?;
    }
    event(&socket.next("ticks").await?)?;
    let crash = r#"{teamprobe(action:"crash",input:"lost my mind")}"#;
    server.post(crash, &[]).await?;
    for id in ["ticks", "silent"] {
        let last = loop {
            let frame = socket.next(id).await?;
            if event(&frame).is_err() {
                break frame.to_string();
            }
        };
        ensure!(
            last.contains("the process of the package ended"),
            "{id}: {last}"
        );
    }
    // The next subscription starts the package again.
    socket.start("new", &query("ticks", "new")).await?;
    let new = event(&socket.next("new").await?)?;
    ensure!(new["process"] != process, "{new}");
    server.stop()
}

#[tokio::test]
async fn a_client_that_reads_nothing_harms_nobody() -> Result<()> {
    let probe = probe()?;
    let server = probe.start()?;
    // The client stays connected, but it neither reads nor answers.
    let mut stuck = Socket::open(server.url(), &[]).await?;
    stuck.start("large", &query("large", "stuck")).await?;
    let mut quiet = Socket::open(server.url(), &[]).await?;
    quiet.start("ticks", &query("ticks", "quiet")).await?;
    let request = json!({"query": query("large", "left")});
    let mut left = reqwest::Client::new()
        .post(format!("{}/graphql/stream", server.url()))
        .header("accept", "text/event-stream")
        .json(&request)
        .send()
        .await?;
    left.chunk().await?.context("the first event")?;

    let mut socket = Socket::open(server.url(), &[]).await?;
    socket.start("ticks", &query("ticks", "ticks")).await?;
    for _ in 0..50 {
        event(&socket.next("ticks").await?)?;
    }
    drop(left);
    ended(&server, "left", 10).await?;
    // The server closes a client that no longer answers.
    let closed = async {
        ended(&server, "stuck", 40).await?;
        ended(&server, "quiet", 40).await
    };
    let reads = async {
        while event(&socket.next("ticks").await?).is_ok() {}
        anyhow::bail!("the healthy subscription ended")
    };
    tokio::select! {
        result = closed => result?,
        result = reads => result?,
    }
    drop((stuck, quiet));
    server.stop()
}

#[tokio::test]
async fn many_service_calls_at_once_end_no_process() -> Result<()> {
    let probe = probe()?;
    let server = probe.start()?;
    let process = server.ask("probe", "process", "").await?;
    let query = r#"{teamprobe(action:"documents",input:"2000")}"#;
    let answer = server.post(query, &[]).await?;
    ensure!(answer["data"]["teamprobe"] == "2000", "{answer}");
    ensure!(server.ask("probe", "process", "").await? == process);
    server.stop()
}

#[tokio::test]
async fn a_job_can_be_an_object_and_its_failure_has_a_reason() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package("@team/probe", &[("job", "jobObject")])?;
    let server = probe.start()?;
    until("the reason of the failed job", || {
        let log = server.log();
        let mut lines = log.lines();
        lines.any(|line| line.contains("restarting worker") && line.contains("The job refused"))
    })
    .await?;
    server.stop()
}
