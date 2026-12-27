use crate::{
    NodeOptions,
    host::{Engine, Fault, decode_reply},
};
use ph_model::{ModelError, Result, Value, limit};
use std::{
    io::{BufRead, BufReader, Read, Write},
    process::{Child, ExitStatus, Stdio},
    sync::mpsc::{self, Sender},
    time::Duration,
};

const SCRIPT: &str = concat!(
    include_str!("../runtime.mjs"),
    "\n",
    include_str!("../loader.mjs"),
    "\n",
    include_str!("../lines.mjs"),
    "\n",
    include_str!("../host.mjs"),
    "\n",
    include_str!("../serve.mjs")
);
type Packet = (Vec<u8>, Sender<std::result::Result<Vec<u8>, Fault>>);

fn text(error: impl std::fmt::Display) -> String {
    format!("Node RPC: {error}")
}
fn failure(error: impl std::fmt::Display) -> ModelError {
    ModelError::Host(text(error))
}
fn exited(error: impl std::fmt::Display) -> Fault {
    Fault::Exited(text(error))
}
fn broken(error: impl std::fmt::Display) -> Fault {
    Fault::Broken(text(error))
}

/// One synchronous request at a time. The writer also lives on the I/O thread
/// so a stalled child cannot block the host on a full stdin pipe.
pub(crate) struct Worker {
    child: Child,
    sender: Sender<Packet>,
    next_id: u64,
    max_frame: usize,
    heap_mb: u32,
    startup_timeout: Duration,
    timeout: Duration,
}

/// Node aborts when its heap is full. Windows has no signals, so there it ends
/// with the exit code of an abort.
fn ran_out_of_memory(status: ExitStatus) -> bool {
    #[cfg(unix)]
    if std::os::unix::process::ExitStatusExt::signal(&status) == Some(6) {
        return true;
    }
    status.code() == Some(134)
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Worker {
    pub fn start(options: &NodeOptions, module: Option<&str>) -> Result<Self> {
        let max_frame = options.max_frame_bytes;
        if !(1024..=512 * 1024 * 1024).contains(&max_frame)
            || options.timeout.is_zero()
            || options.startup_timeout.is_zero()
            || options.heap_mb < 16
        {
            return Err(ModelError::Invalid("invalid Node resource limits".into()));
        }
        let mut child = crate::node_command(options.node.as_ref())
            .arg(format!("--max-old-space-size={}", options.heap_mb))
            .args([
                "--experimental-import-meta-resolve",
                "--input-type=module",
                "--eval",
                crate::NODE_BOOTSTRAP,
            ])
            .arg(SCRIPT.len().to_string())
            .current_dir(dunce::simplified(&options.project_root))
            .env_clear()
            .envs(crate::inherited_environment())
            .envs(&options.environment)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(options.stderr())
            .spawn()
            .map_err(failure)?;
        if let Some(mut stderr) = child.stderr.take() {
            let package = options.package.as_deref().or(module).unwrap_or_default();
            let mut log = options.forwarder(package, "models");
            std::thread::Builder::new()
                .name("ph-model-log".into())
                .spawn(move || {
                    let mut bytes = [0; 16 * 1024];
                    while let Ok(length @ 1..) = stderr.read(&mut bytes) {
                        log.push(&bytes[..length]);
                    }
                    log.finish();
                })
                .map_err(failure)?;
        }
        let (sender, receiver) = mpsc::channel::<Packet>();
        let mut session = Self {
            child,
            sender,
            next_id: 1,
            max_frame,
            heap_mb: options.heap_mb,
            startup_timeout: options.startup_timeout,
            timeout: options.timeout,
        };
        let mut input = session
            .child
            .stdin
            .take()
            .ok_or_else(|| failure("missing stdin"))?;
        let output = session
            .child
            .stdout
            .take()
            .ok_or_else(|| failure("missing stdout"))?;
        std::thread::Builder::new()
            .name("ph-model-node".into())
            .spawn(move || {
                let mut output = BufReader::new(output);
                let mut source = Some(SCRIPT.as_bytes());
                // The pipe breaks when the process ended before it read the
                // whole request.
                let closed = |error| exited(format!("worker exited before reading: {error}"));
                for (request, reply) in receiver {
                    let answer = (|| {
                        if let Some(module) = source.take() {
                            input.write_all(module).map_err(closed)?;
                        }
                        input.write_all(&request).map_err(closed)?;
                        input.flush().map_err(closed)?;
                        let mut response = Vec::new();
                        let n = output
                            .by_ref()
                            .take(max_frame as u64 + 1)
                            .read_until(b'\n', &mut response)
                            .map_err(exited)?;
                        if n == 0 {
                            return Err(exited("worker exited before responding"));
                        }
                        if n > max_frame {
                            let what = "the answer of the model is too large";
                            let cause = limit(what, "maxMessageBytes", max_frame);
                            return Err(Fault::Overflow(text(cause)));
                        }
                        if response.last() != Some(&b'\n') {
                            return Err(exited("worker exited before the end of its answer"));
                        }
                        Ok(response)
                    })();
                    let stop = answer.is_err();
                    if reply.send(answer).is_err() || stop {
                        break;
                    }
                }
            })
            .map_err(failure)?;
        Ok(session)
    }

    /// Import a module. Only the first request of a worker does this.
    pub fn open(&mut self, mut request: Value) -> Result<Value> {
        let late = "the import of the model timed out";
        self.request(&mut request, self.startup_timeout, late.into())
            .map_err(|fault| ModelError::Host(fault.cause().to_owned()))
            .and_then(decode_reply)
    }

    fn request(
        &mut self,
        request: &mut Value,
        timeout: Duration,
        late: String,
    ) -> std::result::Result<Value, Fault> {
        let id = self.next_id;
        request["id"] = Value::from(id);
        let mut bytes = request.to_string().into_bytes();
        bytes.push(b'\n');
        if bytes.len() > self.max_frame {
            let what = format!("a call of {} bytes is too large", bytes.len());
            let cause = limit(what, "maxMessageBytes", self.max_frame);
            return Err(Fault::Refused(text(cause)));
        }
        self.next_id += 1;
        let (reply, result) = mpsc::channel();
        self.sender.send((bytes, reply)).map_err(exited)?;
        let frame = result
            .recv_timeout(timeout)
            .unwrap_or_else(|error| {
                Err(match error {
                    mpsc::RecvTimeoutError::Timeout => Fault::TimedOut(text(late)),
                    mpsc::RecvTimeoutError::Disconnected => exited("worker disconnected"),
                })
            })
            .map_err(|fault| self.explain(fault))?;
        let response: Value = serde_json::from_slice(&frame).map_err(broken)?;
        if response["id"] != id {
            return Err(broken("response id mismatch"));
        }
        Ok(response)
    }

    /// Say that a worker ended because it needed too much memory.
    fn explain(&mut self, fault: Fault) -> Fault {
        let Fault::Exited(cause) = &fault else {
            return fault;
        };
        // The pipe closes just before the process ends.
        let status = (0..25).find_map(|_| {
            let status = self.child.try_wait().ok()?;
            if status.is_none() {
                std::thread::sleep(Duration::from_millis(10));
            }
            status
        });
        if !status.is_some_and(ran_out_of_memory) {
            return fault;
        }
        let megabytes = format!("{} MB", self.heap_mb);
        Fault::OutOfMemory(limit(
            format!("{cause}, because it needed more memory"),
            "workerMemoryMb",
            megabytes,
        ))
    }
}

impl Engine for Worker {
    fn exchange(&mut self, request: &mut Value) -> std::result::Result<Value, Fault> {
        let seconds = format!("{} seconds", self.timeout.as_secs_f64());
        let late = limit("worker timed out", "callSeconds", seconds);
        self.request(request, self.timeout, late)
    }
}
