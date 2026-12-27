//! `ph-rs backup --url` and `ph-rs restore --url`: the archive of a server that
//! runs. The files of the attachments move apart from it.
use crate::{
    backup::{self, HEADERS, Source},
    online::Server,
};
use anyhow::{Context, Result, bail, ensure};
use ph_identity::private;
use ph_store::{
    Export,
    archive::{Cutter, End, Header, Reader},
    transfer::Line,
};
use ph_switchboard::moving::{HEADS, Heads};
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode, header};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs::File,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    time::Duration,
};

/// The packages that a Worker has in its bucket.
const PACKAGES: &str = "runtime.package-uploads";
const ROUTE: &str = "/operator/archive";
/// The lines of one part before their compression.
const PART: usize = 16_000_000;
/// The most that anything here can take. What stops earlier has other limits.
const LONG: Duration = Duration::from_secs(24 * 60 * 60);
/// A server that starts again after each request does not get further.
const TRIES: u32 = 8;

pub struct Remote {
    client: Client,
    pub server: Server,
    /// Never print it. An open server on this computer needs none.
    authorization: Option<header::HeaderValue>,
}

/// What an archive has, after a check of all its lines.
pub struct Checked {
    pub header: Header,
    pub end: End,
    pub attachments: usize,
    /// Those that somebody uploaded to a Worker.
    pub packages: usize,
    /// To compare it with a store.
    pub heads: Heads,
}
pub async fn check(path: &Path) -> Result<Checked> {
    let mut archive = Reader::new(File::open(path)?)?;
    // A later line can replace an earlier one.
    let (mut files, mut packages) = (BTreeSet::new(), BTreeSet::new());
    let mut heads = Heads::default();
    loop {
        let page = archive.next().await?;
        for line in &page.lines {
            if let Line::Record(record) = line {
                if let Some(head) = record.value.as_ref().filter(|_| record.namespace == HEADS) {
                    heads.add(&record.key, &serde_json::from_str(head.get())?)?;
                }
                let (kind, there) = match &*record.namespace {
                    HEADERS => (&mut files, backup::attachment(record)?.is_some()),
                    PACKAGES => (&mut packages, record.value.is_some()),
                    _ => continue,
                };
                match there {
                    true => kind.insert(record.key.clone()),
                    false => kind.remove(&record.key),
                };
            }
        }
        if page.head.is_some() {
            return Ok(Checked {
                header: archive.header().clone(),
                end: archive.end().clone(),
                attachments: files.len(),
                packages: packages.len(),
                heads,
            });
        }
    }
}

fn tell_packages(checked: &Checked) {
    if checked.packages > 0 {
        eprintln!(
            "The files of {} packages are not in the archive. Copy them in the bucket from `packages/<id>/` of the old Worker to `packages/<id>/` of the new one, or install the packages again",
            checked.packages
        );
    }
}

/// Write the store of the server into a new file.
pub async fn save(server: Server, path: &Path) -> Result<Value> {
    ensure!(!path.try_exists()?, "backup destination already exists");
    let (checked, files) = Remote::new(server)?.save(path).await?;
    eprintln!("{}", backup::PRIVATE);
    if checked.attachments > 0 {
        let place = files.as_deref().map_or_else(
            || "the folder or the bucket for the attachments of the server".to_owned(),
            |files| format!("`{files}` in the bucket of the server"),
        );
        eprintln!(
            "The files of {} attachments are not in the archive. Copy everything from {place} into a folder `attachments` beside {}",
            checked.attachments,
            path.display()
        );
    }
    tell_packages(&checked);
    let End {
        head,
        events,
        sha256,
        ..
    } = checked.end;
    Ok(json!({
        "backup": path,
        "head": head,
        "operations": events,
        "sha256": sha256,
        "key": checked.header.identity,
        "attachments": 0,
        "missingAttachments": checked.attachments,
        "includesApplicationKey": false,
        "includesSecretsKey": false,
    }))
}

/// Fill the store of a new server.
pub async fn restore(server: Server, path: &Path) -> Result<Value> {
    let remote = Remote::new(server)?;
    let source = Source::find(path)?;
    let scratch;
    let archive = match &source {
        Source::Archive(path) => path.clone(),
        // It has private data. The folder of the input is on a disk with room.
        _ => {
            scratch = private::temporary_in(backup::parent(path))?;
            convert(&source, scratch.as_file()).await?;
            PathBuf::from(scratch.path())
        }
    };
    // The server must never get a part of an archive that is damaged.
    let checked = check(&archive).await?;
    let files = remote.fill(None, &archive, checked.end.head).await?;
    if checked.attachments > 0 {
        let place = files.as_deref().unwrap_or("the place for its files");
        eprintln!(
            "The files of {} attachments are not in the server yet. Copy the contents of the folder `attachments`, such as `content/ab/abcdef...`, to `{place}` in its bucket",
            checked.attachments
        );
    }
    tell_packages(&checked);
    remote.wait().await?;
    Ok(json!({
        "restored": path,
        "head": checked.end.head,
        "operations": checked.end.events,
        "sha256": checked.end.sha256,
        "originalKey": checked.header.identity,
        "missingAttachments": checked.attachments,
    }))
}
async fn convert(source: &Source, out: &File) -> Result<()> {
    let out = source.write_to(BufWriter::new(out)).await?;
    let out = out.into_inner().map_err(|error| error.into_error())?;
    out.sync_all()?;
    Ok(())
}

pub struct Refused {
    pub status: StatusCode,
    pub code: String,
    pub text: String,
    head: Option<u64>,
}
/// Where the server is in the archive.
pub struct At {
    position: u64,
    digest: String,
    pub head: Option<u64>,
    pub files: Option<String>,
}
impl Remote {
    pub fn new(server: Server) -> Result<Self> {
        let mut authorization = server
            .authorization()
            .map(header::HeaderValue::from_str)
            .transpose()?;
        if let Some(token) = &mut authorization {
            token.set_sensitive(true);
        }
        let client = server.http()?;
        Ok(Self {
            client: client.read_timeout(Duration::from_secs(300)).build()?,
            server,
            authorization,
        })
    }
    /// Write its store into a new file. Returns also where its attachments are.
    pub async fn save(&self, path: &Path) -> Result<(Checked, Option<String>)> {
        let request = self.client.get(self.server.endpoint(ROUTE));
        let mut answer = self.send(request).await?;
        if !answer.status().is_success() {
            bail!(self.refusal(answer).await.text);
        }
        let files = answer.headers().get("ph-attachments");
        let files = files.and_then(|place| Some(place.to_str().ok()?.to_owned()));
        let temp = private::temporary_in(backup::parent(path))?;
        let mut out = BufWriter::new(temp.as_file());
        // An archive without its end says so itself.
        while let Ok(Some(block)) = answer.chunk().await {
            out.write_all(&block)?;
        }
        out.flush()?;
        drop(out);
        let checked = check(temp.path()).await.context(
            "the server ended the archive early. The connection broke, or somebody erased a document meanwhile. Run the command again. The log of the server has more",
        )?;
        temp.as_file().sync_all()?;
        temp.persist_noclobber(path)?;
        Ok((checked, files))
    }
    /// Ask a route of the operator that answers with JSON.
    pub async fn call(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, &str)],
        body: Option<Value>,
    ) -> Result<Result<Value, Refused>> {
        let request = self.client.request(method, self.server.endpoint(path));
        let mut request = request.query(query);
        if let Some(body) = body {
            request = request.body(body.to_string());
        }
        let answer = self.send(request).await?;
        if !answer.status().is_success() {
            return Ok(Err(self.refusal(answer).await));
        }
        Ok(Ok(answer
            .json()
            .await
            .map_err(reqwest::Error::without_url)?))
    }
    async fn send(&self, request: RequestBuilder) -> Result<Response> {
        let request = match &self.authorization {
            Some(token) => request.header(header::AUTHORIZATION, token.clone()),
            None => request,
        };
        let answer = request.timeout(LONG).send().await;
        let answer = answer.map_err(reqwest::Error::without_url);
        answer.with_context(|| format!("no answer from {}", self.server.endpoint("")))
    }
    async fn refusal(&self, answer: Response) -> Refused {
        let status = answer.status();
        let body: Value = answer.json().await.unwrap_or_default();
        let error = &body["errors"][0];
        let reason = error["message"].as_str().unwrap_or_default();
        let text = match status {
            StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED => {
                "this server has no archive over the network, or it cannot move. Check the address and the version of the server"
            }
            StatusCode::UNAUTHORIZED => {
                "the server refused the token. It can have ended. With a new one, this command goes on where it was"
            }
            StatusCode::FORBIDDEN if self.authorization.is_none() => {
                "name the variable with the token of an administrator with `--token-env`. `ph-rs access-token` prints a token"
            }
            StatusCode::FORBIDDEN => {
                "the account of the token must be one of the administrators of the server"
            }
            _ if status.is_redirection() => self.server.advice(status.as_u16()).unwrap_or_default(),
            _ => reason,
        };
        Refused {
            status,
            code: error["extensions"]["code"]
                .as_str()
                .unwrap_or_default()
                .into(),
            head: error["extensions"]["head"].as_u64(),
            text: match text {
                "" => format!("the server answered with HTTP {status}"),
                text => text.to_owned(),
            },
        }
    }
    /// Send a part, or only ask with an empty one.
    async fn put(
        &self,
        of: Option<&str>,
        lines: u64,
        digest: &str,
        data: Vec<u8>,
    ) -> Result<Result<At, Refused>> {
        let request = self.client.put(self.server.endpoint(ROUTE));
        let request = request.query(&of.map(|id| [("move", id)]));
        let position = lines.to_string();
        let request = request.query(&[("position", &*position), ("digest", digest)]);
        self.at(self.send(request.body(data)).await?).await
    }
    async fn at(&self, answer: Response) -> Result<Result<At, Refused>> {
        if !answer.status().is_success() {
            return Ok(Err(self.refusal(answer).await));
        }
        let answer: Value = answer.json().await.map_err(reqwest::Error::without_url)?;
        let position = answer["position"].as_u64();
        Ok(Ok(At {
            position: position.context("the server gave no position")?,
            digest: answer["digest"].as_str().unwrap_or_default().into(),
            head: answer["head"].as_u64(),
            files: answer["attachments"].as_str().map(str::to_owned),
        }))
    }
    /// Make a new server wait for the archive of this move, and ask where the
    /// files of its attachments go. From then on it does nothing else.
    pub async fn reserve(&self, id: &str) -> Result<At> {
        let answer = self.settle(Method::POST, id).await?;
        self.at(answer).await?.map_err(|r| anyhow::anyhow!(r.text))
    }
    /// Make sure that nobody can fill the new server for this move any more.
    /// This fails if it has the store already.
    pub async fn cancel(&self, id: &str) -> Result<()> {
        let answer = self.settle(Method::DELETE, id).await?;
        match answer.status().is_success() {
            true => Ok(()),
            false => bail!(self.refusal(answer).await.text),
        }
    }
    /// The server can end in between, and a part can be on its way.
    async fn settle(&self, method: Method, id: &str) -> Result<Response> {
        for tries in 0.. {
            let request = self
                .client
                .request(method.clone(), self.server.endpoint(ROUTE));
            let answer = self.send(request.query(&[("move", id)])).await?;
            if tries == TRIES || !answer.status().is_server_error() {
                // `refusal` needs the body, so only the code decides here.
                let busy = answer.status() == StatusCode::CONFLICT
                    && answer.headers().contains_key(header::RETRY_AFTER);
                if tries == TRIES || !busy {
                    return Ok(answer);
                }
            }
            tokio::time::sleep(Duration::from_millis(250 << tries.min(5))).await;
        }
        unreachable!("each try ends")
    }
    /// Send the parts that the server does not have. It can end at any time, and
    /// an answer can get lost, so after each failure this asks for the position.
    pub async fn fill(
        &self,
        of: Option<&str>,
        archive: &Path,
        head: u64,
    ) -> Result<Option<String>> {
        let (mut tries, mut last, mut ended, mut reached) = (0, None, false, false);
        loop {
            let failure = match self.put(of, 0, "", vec![]).await {
                Ok(Ok(at)) if at.head == Some(head) => return Ok(at.files),
                Ok(Ok(at)) => {
                    // Something arrived since the last failure.
                    if last.as_ref().is_some_and(|last| *last != at.digest) {
                        tries = 0;
                    }
                    last = Some(at.digest.clone());
                    match self.parts(of, archive, at, &mut ended).await {
                        Ok(Ok(at)) => return Ok(at.files),
                        Ok(Err(refused)) => Ok(refused),
                        Err(error) => Err(error),
                    }
                }
                // The answer to the last part got lost, and the server runs.
                Ok(Err(refused)) if ended && refused.head.is_some_and(|now| now >= head) => {
                    return Ok(None);
                }
                Ok(Err(refused)) => Ok(refused),
                Err(error) => Err(error),
            };
            tries += 1;
            // A wrong address does not get better.
            reached |= last.is_some() || failure.is_ok();
            let again = reached && tries < TRIES;
            match failure {
                Ok(refused)
                    if again
                        && (refused.status.is_server_error()
                            || refused.code == "ARCHIVE_POSITION") => {}
                Ok(refused) => bail!(refused.text),
                Err(_) if again => {}
                Err(error) => return Err(error),
            }
            tokio::time::sleep(Duration::from_millis(250 << tries.min(5))).await;
        }
    }
    async fn parts(
        &self,
        of: Option<&str>,
        archive: &Path,
        at: At,
        ended: &mut bool,
    ) -> Result<Result<At, Refused>> {
        let mut cutter = Cutter::new(File::open(archive)?);
        if at.position > 0 {
            match cutter.skip_to(at.position, &at.digest)? {
                true => eprintln!("The server has {} lines already.", at.position),
                false => {
                    eprintln!("The server has a part of another archive, so this begins again.");
                    cutter = Cutter::new(File::open(archive)?);
                }
            }
        }
        while let Some(part) = cutter.next(PART)? {
            *ended = cutter.is_ended()?;
            match self.put(of, part.lines, &part.digest, part.data).await? {
                Ok(at) if at.head.is_some() => return Ok(Ok(at)),
                Ok(at) => eprintln!("The server has {} lines.", at.position),
                Err(refused) => {
                    // Only a lost answer can hide that this part arrived.
                    *ended &= refused.status.is_server_error();
                    return Ok(Err(refused));
                }
            }
        }
        bail!("the server did not open the store after the last line")
    }
    /// The store is complete, and now the server starts on it.
    pub async fn wait(&self) -> Result<()> {
        let url = self.server.endpoint("/ready");
        let mut last = String::new();
        for _ in 0..TRIES {
            match self.client.get(url.clone()).send().await {
                Ok(answer) if answer.status().is_success() => return Ok(()),
                Ok(answer) => {
                    let text = answer.text().await.unwrap_or_default();
                    last = text.chars().filter(|c| !c.is_control()).take(500).collect();
                }
                Err(error) => last = error.without_url().to_string(),
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        bail!(
            "the server has the whole store, but it is not ready: {last}. Correct its settings, and look into its log. Do not send the archive again"
        )
    }
}
