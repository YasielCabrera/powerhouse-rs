//! Pull one bounded frame at a time in each direction. The response stream
//! owns the request future, so dropping an HTTP response aborts the JS scope.
use super::*;
use crate::{ByteStream, HttpReply};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures::StreamExt;
use tokio::sync::mpsc;

/// The task ends with this.
struct Pump(ph_rt::JoinHandle<Option<Result<()>>>, CancellationToken);
impl Pump {
    fn new(work: impl Future<Output = Result<()>> + Send + 'static) -> Self {
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let work = async move { stopped.run_until_cancelled(work).await };
        let task = ph_rt::spawn(ph_store::Share::now().hold(work));
        Self(task, stop)
    }
    async fn finish(&mut self) -> Result<()> {
        (&mut self.0).await?.context("the request stopped")?
    }
}
impl Drop for Pump {
    fn drop(&mut self) {
        self.1.cancel();
    }
}
enum Part {
    Headers(Value),
    Data(Bytes),
}
pub(crate) struct Upload {
    input: Option<ByteStream>,
    pending: Bytes,
    chunk: usize,
}
impl Upload {
    pub(super) async fn next(&mut self) -> Result<Value> {
        while self.pending.is_empty() {
            let Some(input) = self.input.as_mut() else {
                return Ok(Value::Null);
            };
            let Some(bytes) = input.next().await else {
                self.input = None;
                return Ok(Value::Null);
            };
            self.pending = bytes?;
        }
        let len = self.pending.len().min(self.chunk);
        Ok(Value::String(STANDARD.encode(self.pending.split_to(len))))
    }
}
pub(crate) struct Transfer {
    pub(super) upload: Option<Upload>,
    out: mpsc::Sender<Part>,
    started: bool,
    chunk: usize,
}
impl Transfer {
    pub(super) async fn handle(&mut self, method: &str, args: Value) -> Result<Value> {
        let part = match method {
            "http.start" => {
                ensure!(!self.started, "multiple HTTP response heads");
                self.started = true;
                Part::Headers(args)
            }
            "http.write" => {
                ensure!(self.started, "missing HTTP response headers");
                let bytes = STANDARD.decode(args.as_str().context("invalid HTTP chunk")?)?;
                ensure!(bytes.len() <= self.chunk, "oversized HTTP chunk");
                Part::Data(Bytes::from(bytes))
            }
            _ => bail!("unknown HTTP request"),
        };
        self.out.send(part).await.context("client disconnected")?;
        Ok(Value::Null)
    }
}

pub(crate) async fn send(
    export: &impl Export,
    mut request: Value,
    ctx: RequestContext,
    write: bool,
    body: Option<ByteStream>,
) -> Result<HttpReply> {
    let node = export.clone();
    let (tx, mut rx) = mpsc::channel(2);
    let limit = export.options().timeout;
    let chunk = (export.options().max_frame_bytes / 2).min(64 * 1024);
    request["transfer"] = json!({"chunk":chunk,"upload":body.is_some()});
    let delivery = ctx.clone();
    let mut running = Pump::new(async move {
        let worker = node.connection(false).await?;
        let mut transfer = Transfer {
            upload: Some(Upload {
                input: body,
                pending: Bytes::new(),
                chunk,
            }),
            out: tx,
            started: false,
            chunk,
        };
        tokio::select! {
            result=worker.exchange(request,Some(&ctx),write,Some(&mut transfer))=>{
                result?;
                ensure!(transfer.started,"HTTP extension did not respond");
                Ok::<(),anyhow::Error>(())
            }
            _=node.closing().cancelled()=>bail!("extension has retired"),
        }
    });
    let head = match ph_rt::time::timeout(limit, rx.recv())
        .await
        .map_err(|_| export.overdue("answer"))?
    {
        Some(Part::Headers(v)) => v,
        None => {
            running.finish().await?;
            bail!("HTTP extension did not send headers")
        }
        _ => bail!("HTTP extension wrote data before headers"),
    };
    let idle = limit.max(Duration::from_secs(60));
    let response = async_stream::try_stream! {
        loop{
            let part=ph_rt::time::timeout(idle,rx.recv()).await.context("HTTP response went idle")?;
            match part{
                Some(Part::Data(chunk))=>{delivery.valid()?;yield chunk;}
                Some(Part::Headers(_))=>Err(anyhow::anyhow!("unexpected HTTP headers"))?,
                None=>{running.finish().await?;break}
            }
        }
    };
    Ok(HttpReply {
        head,
        body: Box::pin(response),
    })
}
