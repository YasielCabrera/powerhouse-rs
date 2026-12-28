//! `ph-rs cloud rollback`. The version before the present one runs again. If it
//! could not read the store, the store first goes back to the moment before the
//! change, with the point-in-time recovery of the platform.
use super::{
    deploy::{Plan, client, reason, wait},
    history::{Back, FILE, History},
    *,
};
use std::time::{Duration, Instant};
use url::Url;

/// The object reads this before it starts anything. Then it takes its store
/// back to this moment, in milliseconds since 1970, and serves nobody.
const RETURN: &str = "PH_RETURN_TO";

const CLOSED: &str = "the earlier version is not deployed, and the server is closed for everybody. Run the command again. A new `ph-rs cloud deploy` also opens the server, but the store can lose the newer edits then too";

#[derive(clap::Args)]
pub struct Rollback {
    /// The folder of the deployment.
    #[arg(default_value = ".")]
    folder: PathBuf,
    /// The version of the Worker, from deployments.json or the dashboard of the
    /// platform. The default is the one before the present one.
    #[arg(long, value_name = "VERSION ID")]
    to: Option<String>,
    /// Only tell what would happen. This changes nothing.
    #[arg(long)]
    dry_run: bool,
    /// Deploy the earlier version without a question. It never agrees to lose
    /// edits.
    #[arg(long, short)]
    yes: bool,
    /// Agree that everything which people changed since the named moment is
    /// lost, if the earlier version cannot read the store otherwise. The tables
    /// of packages stay as they are, see "Tables of packages" in docs/worker.md.
    #[arg(long)]
    lose_newer_edits: bool,
    /// How long the server may need until it is ready. With 0 the command does
    /// not wait, which is possible only if the store stays as it is.
    #[arg(long, value_name = "SECONDS", default_value_t = 300)]
    wait: u64,
}
impl Rollback {
    pub async fn run(&self) -> Result<Value> {
        let project = Project::open(&self.folder)?;
        let mut history = History::read(&project.folder)?;
        let plan = Plan::read(&project)?;
        let url = &plan.url;
        let limit = Duration::from_secs(self.wait);
        let asked = match self.dry_run {
            true => None,
            false => {
                let wrangler = project.wrangler().await?;
                let running = wrangler.running().await?;
                history.settle(running.as_ref())?;
                Some((wrangler, running))
            }
        };
        let back = history.back(self.to.as_deref())?;
        fits(&back, project.worker.objects())?;
        let mut report = json!({
            "worker": project.worker.name,
            "url": url.as_str().trim_end_matches('/'),
            "version": back.version_id,
            "server": back.server,
            "storeGoesBackTo": back.moment,
        });
        if let Some((_, running)) = &asked
            && history.is_there(&back, running.as_ref())
        {
            eprintln!("The version {} runs already", back.version_id);
            history.went(&back)?;
            report["ready"] = json!(ready(url, limit).await?);
            return Ok(report);
        }
        eprintln!("This rollback");
        if let Some(moment) = back.moment {
            eprintln!(
                "- takes the whole store back to {moment}, because the server {} cannot read the present one. EVERYTHING THAT PEOPLE CHANGED SINCE THEN IS LOST",
                back.server
            );
            eprintln!("- closes the server for everybody until the earlier version is ready");
            eprintln!(
                "- does not take back the tables of packages in PostgreSQL. They are then ahead of the store, so clear and replay each processor with tables. \"Tables of packages\" in docs/worker.md has the steps"
            );
        }
        eprintln!(
            "- deploys the version {} again, with the server {} and the settings that it had",
            back.version_id, back.server
        );
        let Some((wrangler, _)) = asked else {
            return Ok(report);
        };
        ensure!(
            self.wait > 0 || back.moment.is_none(),
            "the store has to go back first, so `--wait` must be more than 0"
        );
        self.agree(&back)?;
        go(&wrangler, &plan.upload(), url, &mut history, &back, limit).await?;
        report["ready"] = json!(ready(url, limit).await?);
        Ok(report)
    }
    fn agree(&self, back: &Back) -> Result<()> {
        let (agreed, question, option) = match back.moment {
            Some(_) => (
                self.lose_newer_edits,
                "Lose these edits, and go on? [y/N]",
                "--lose-newer-edits",
            ),
            None => (self.yes, "Go on? [y/N]", "--yes"),
        };
        if agreed {
            return Ok(());
        }
        match confirm(question)? {
            Some(true) => Ok(()),
            Some(false) => bail!("nothing changed"),
            None => bail!("nothing changed. Without a terminal, add {option} to agree"),
        }
    }
}

/// The server of the earlier version has to find all drives. `now` is the number
/// of objects in the settings of the project.
fn fits(back: &Back, now: u32) -> Result<()> {
    let Back {
        version_id: version,
        server,
        most,
        ..
    } = back;
    match back.objects {
        Some(objects) => ensure!(
            objects >= *most,
            "nothing changed. The version {version} has PH_SWITCHBOARD_OBJECTS {objects}, and the server has drives in {most} objects, so it would not start. To run the earlier server, install its version {server} in the project, leave the number at {most}, and run `ph-rs cloud deploy`"
        ),
        None if now.max(*most) > 1 => eprintln!(
            "warning: {FILE} does not say how many objects the version {version} has. With fewer than now, the server does not start until you run `ph-rs cloud deploy` again"
        ),
        None => {}
    }
    ensure!(
        back.moment.is_none() || *most == 1,
        "nothing changed. The server {server} cannot read the present store, and the stores of {most} objects cannot go back together"
    );
    Ok(())
}

async fn ready(url: &Url, limit: Duration) -> Result<Option<bool>> {
    if limit.is_zero() {
        return Ok(None);
    }
    wait(&url.join("ready")?, limit, "npx wrangler tail").await?;
    Ok(Some(true))
}

/// First the store and then the program: the earlier program could not start
/// before, and the present one would change the store again. The history has
/// each step at once. A second run must not take the store back again, because
/// people can work with it already.
async fn go(
    wrangler: &Wrangler,
    upload: &[&str],
    url: &Url,
    history: &mut History,
    back: &Back,
    limit: Duration,
) -> Result<()> {
    if let Some(moment) = back.moment {
        let moment = moment.timestamp_millis();
        let variable = format!("{RETURN}:{moment}");
        let mut args = upload.to_vec();
        args.extend(["--var", &variable]);
        wrangler.upload(&args).await?;
        returned(&url.join("ready")?, moment, limit)
            .await
            .context(CLOSED)?;
        history.returns(back).context(CLOSED)?;
    }
    let id = back.version_id.as_str();
    let deployed = wrangler
        .run(&["rollback", id, "--message", "ph-rs cloud rollback", "--yes"])
        .await;
    match back.moment {
        Some(_) => deployed.context(CLOSED)?,
        None => deployed?,
    };
    history.went(back).with_context(|| {
        format!("the earlier version runs, but {FILE} does not have it. Run the command again")
    })
}

/// Ask until the object has told the platform about the moment. It answers that
/// to every request, and each start of it says the same again.
async fn returned(url: &Url, moment: i64, limit: Duration) -> Result<()> {
    eprintln!("Waiting until the store can go back");
    let client = client()?;
    let end = Instant::now() + limit;
    loop {
        let last = match client.get(url.clone()).send().await {
            Ok(answer) => {
                let status = answer.status();
                let text = answer.text().await.unwrap_or_default();
                let body: Value = serde_json::from_str(&text).unwrap_or_default();
                let own = &body["errors"][0]["extensions"];
                match own["code"].as_str() {
                    Some("SERVER_RETURNS") if own["to"] == moment => return Ok(()),
                    Some("SERVER_CANNOT_RETURN") => bail!(
                        "the platform cannot take the store back: {}",
                        reason(body["errors"][0]["message"].as_str().unwrap_or_default())
                    ),
                    _ => format!("it answers with HTTP {status}"),
                }
            }
            Err(error) => format!("{:#}", anyhow::Error::from(error.without_url())),
        };
        ensure!(
            Instant::now() < end,
            "the store does not go back, because the new deployment does not answer: {last}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, http::StatusCode, routing::get};
    use std::sync::{Arc, Mutex};

    /// The order is what keeps the edits: no earlier program before the store
    /// is ready for it.
    #[tokio::test]
    async fn the_store_goes_back_before_the_program() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let bin = folder.path();
        fs::write(
            bin.join("wrangler.mjs"),
            include_str!("../../tests/fixtures/wrangler.mjs"),
        )?;
        let program = if cfg!(windows) {
            fs::write(bin.join("w.cmd"), "@node \"%~dp0wrangler.mjs\" %*\r\n")?;
            bin.join("w.cmd")
        } else {
            fs::write(
                bin.join("w"),
                "#!/bin/sh\nexec node \"$(dirname \"$0\")/wrangler.mjs\" \"$@\"\n",
            )?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(bin.join("w"), fs::Permissions::from_mode(0o755))?;
            }
            bin.join("w")
        };
        let wrangler = Wrangler {
            program: program.into(),
            folder: bin.into(),
            server: Server::read(&json!({}))?,
        };
        let deployment = |id, form| {
            json!({
                "versionId": id,
                "server": "0.1.0",
                "layout": form,
                "reads": form,
                "before": "1970-01-01T00:00:00.007Z",
            })
        };
        let file = bin.join(FILE);
        let all = json!({"deployments": [deployment("old", 1), deployment("new", 2)]});
        fs::write(&file, all.to_string())?;
        let mut history = History::read(bin)?;
        let calls = bin.join("calls.jsonl");
        // What the object answers, and how many calls of wrangler were before.
        let asked = Arc::new(Mutex::new(vec![]));
        let object = {
            let (calls, asked) = (calls.clone(), asked.clone());
            move || {
                let text = fs::read_to_string(&calls).unwrap_or_default();
                let calls = text.lines().count();
                let mut asked = asked.lock().unwrap();
                asked.push(calls);
                let first = asked.iter().filter(|&&n| n == calls).count() == 1;
                let code = |code: &str| {
                    let error = json!({"message": "no", "extensions": {"code": code, "to": 7}});
                    let body = Json(json!({"errors": [error]}));
                    (StatusCode::SERVICE_UNAVAILABLE, body)
                };
                std::future::ready(match (calls, first) {
                    // The deployment needs a moment to reach the object.
                    (1, true) => (StatusCode::OK, Json(json!({}))),
                    (1, false) => code("SERVER_RETURNS"),
                    _ => code("SERVER_CANNOT_RETURN"),
                })
            }
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = Url::parse(&format!("http://{}", listener.local_addr()?))?;
        let router = axum::Router::new().route("/ready", get(object));
        tokio::spawn(async move { axum::serve(listener, router).await });

        let mut back = history.back(None)?;
        assert_eq!(back.moment, chrono::DateTime::from_timestamp_millis(7));
        let limit = Duration::from_secs(60);
        go(&wrangler, &["deploy"], &url, &mut history, &back, limit).await?;
        // The history has it before anybody waits for the server.
        let left: Value = serde_json::from_slice(&fs::read(&file)?)?;
        assert_eq!(left, json!({"deployments": [deployment("old", 1)]}));
        let made = || -> Result<Vec<String>> {
            let text = fs::read_to_string(&calls)?;
            text.lines().map(|l| Ok(serde_json::from_str(l)?)).collect()
        };
        let last = "rollback old --message ph-rs cloud rollback --yes";
        assert_eq!(made()?, ["deploy --var PH_RETURN_TO:7", last]);
        assert_eq!(*asked.lock().unwrap(), [1, 1]);

        // The platform has no such moment any more, so the program stays.
        let error = go(&wrangler, &["deploy"], &url, &mut history, &back, limit)
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("cannot take the store back"));
        assert_eq!(made()?.len(), 3);

        // A server that can read the store needs none of it.
        fs::write(&calls, "\"\"\n")?;
        back.moment = None;
        go(&wrangler, &["deploy"], &url, &mut history, &back, limit).await?;
        assert_eq!(made()?, ["", last]);
        Ok(())
    }
}
