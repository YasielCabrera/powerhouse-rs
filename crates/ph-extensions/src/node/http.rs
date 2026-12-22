//! Pull one bounded frame at a time in each direction. The response stream
//! owns the request future, so dropping an HTTP response aborts the JS scope.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures::{Stream, StreamExt};
use std::pin::Pin;
use tokio::sync::mpsc;

pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>;
pub struct HttpReply {
    pub head: Value,
    pub body: ByteStream,
}
struct Pump(tokio::task::JoinHandle<Result<()>>);
impl Pump {
    async fn finish(&mut self) -> Result<()> {
        (&mut self.0).await?
    }
}
impl Drop for Pump {
    fn drop(&mut self) {
        self.0.abort()
    }
}
enum Part {
    Headers(Value),
    Data(Bytes),
}
pub(super) struct Upload {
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
pub(super) struct Transfer {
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

impl Node {
    pub async fn stream_http(
        &self,
        ctx: RequestContext,
        mut request: Value,
        write: bool,
        body: Option<ByteStream>,
    ) -> Result<HttpReply> {
        let node = self.clone();
        let (tx, mut rx) = mpsc::channel(2);
        let chunk = (self.0.options.max_frame_bytes / 2).min(64 * 1024);
        request["method"] = json!("http");
        request["transfer"] = json!({"chunk":chunk,"upload":body.is_some()});
        let delivery = ctx.clone();
        let mut running = Pump(tokio::spawn(async move {
            let worker = node.connection().await?;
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
                _=node.0.closing.cancelled()=>bail!("extension has retired"),
            }
        }));
        let head = match tokio::time::timeout(self.0.options.timeout, rx.recv())
            .await
            .context("HTTP response deadline exceeded")?
        {
            Some(Part::Headers(v)) => v,
            None => {
                running.finish().await?;
                bail!("HTTP extension did not send headers")
            }
            _ => bail!("HTTP extension wrote data before headers"),
        };
        let idle = self.0.options.timeout.max(Duration::from_secs(60));
        let response = async_stream::try_stream! {
            loop{
                let part=tokio::time::timeout(idle,rx.recv()).await.context("HTTP response went idle")?;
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
}
