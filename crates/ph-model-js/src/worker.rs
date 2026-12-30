use crate::{
    NodeOptions,
    batch::Chain,
    host::{Engine, Fault, decode_reply},
};
use ph_model::{Allowance, ModelError, Result, Value, json, limit};
use std::{
    io::{BufRead, BufReader, Read, Write},
    process::{Child, ExitStatus, Stdio},
    sync::mpsc::{self, Sender},
    time::{Duration, Instant},
};

/// Runs the models of one package, and reduces [chains](Chain).
pub(crate) const SCRIPT: &str = concat!(
    include_str!("../runtime.mjs"),
    "\n",
    include_str!("../loader.mjs"),
    "\n",
    include_str!("../lines.mjs"),
    "\n",
    include_str!("../chain.mjs"),
    "\n",
    include_str!("../host.mjs"),
    "\n",
    include_str!("../serve.mjs")
);
type Lines = Sender<std::result::Result<Vec<u8>, Fault>>;
struct Packet {
    request: Vec<u8>,
    /// Whether the answer has several lines. `END` ends the last one.
    chain: bool,
    reply: Lines,
}
/// No other line of `chain.mjs` ends with it, because each of them has an
/// object, a list or a text at its end.
const END: &[u8] = b"\"end\":true}\n";
/// A chain ends after this many bytes of answers, which stay in memory.
const CHAIN_ANSWERS: usize = 4 * 1024 * 1024;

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

type Answer = mpsc::Receiver<std::result::Result<Vec<u8>, Fault>>;

fn too_large(max_frame: usize) -> String {
    let what = "the answer of the model is too large";
    text(limit(what, "maxMessageBytes", max_frame))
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
    batch: Duration,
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
            batch: options.batch,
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
                for packet in receiver {
                    let mut request = Some(packet.request);
                    let mut line = || {
                        if let Some(module) = source.take() {
                            input.write_all(module).map_err(closed)?;
                        }
                        if let Some(request) = request.take() {
                            input.write_all(&request).map_err(closed)?;
                            input.flush().map_err(closed)?;
                        }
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
                            return Err(Fault::Overflow(too_large(max_frame)));
                        }
                        if response.last() != Some(&b'\n') {
                            return Err(exited("worker exited before the end of its answer"));
                        }
                        Ok(response)
                    };
                    loop {
                        let answer = line();
                        let stop = answer.is_err();
                        let last = answer.as_ref().is_ok_and(|line| line.ends_with(END));
                        if packet.reply.send(answer).is_err() || stop {
                            return;
                        }
                        if last || !packet.chain {
                            break;
                        }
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
        let answer = self.send(request.to_string(), false)?;
        self.receive(&answer, id, timeout, late)
    }

    fn send(&mut self, request: String, chain: bool) -> std::result::Result<Answer, Fault> {
        let mut request = request.into_bytes();
        request.push(b'\n');
        if request.len() > self.max_frame {
            let what = format!("a call of {} bytes is too large", request.len());
            let cause = limit(what, "maxMessageBytes", self.max_frame);
            return Err(Fault::Refused(text(cause)));
        }
        self.next_id += 1;
        let (reply, answer) = mpsc::channel();
        let packet = Packet {
            request,
            chain,
            reply,
        };
        self.sender.send(packet).map_err(exited)?;
        Ok(answer)
    }

    /// The next line of the answer.
    fn receive(
        &mut self,
        answer: &Answer,
        id: u64,
        timeout: Duration,
        late: String,
    ) -> std::result::Result<Value, Fault> {
        let frame = answer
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

impl Worker {
    fn late(&self) -> String {
        let seconds = format!("{} seconds", self.timeout.as_secs_f64());
        limit("worker timed out", "callSeconds", seconds)
    }
}

impl Engine for Worker {
    const CHAINS: bool = true;

    fn exchange(
        &mut self,
        request: &mut Value,
        allowance: &Allowance,
    ) -> std::result::Result<Value, Fault> {
        let left = self.timeout.mul_f64(allowance.left());
        let started = Instant::now();
        let answer = self.request(request, left, self.late());
        let left = left.saturating_sub(started.elapsed());
        allowance.keep(left.as_secs_f64() / self.timeout.as_secs_f64());
        answer
    }

    fn chain(&mut self, chain: &Chain, answers: &mut Vec<Value>) -> std::result::Result<(), Fault> {
        let id = self.next_id;
        let time = self.batch.min(self.timeout);
        // A state is not larger than the first states and all answers together.
        let room = self.max_frame.saturating_sub(chain.text.len());
        let options = json!({
            "id": id, "milliseconds": time.as_millis() as u64, "total": room.min(CHAIN_ANSWERS),
            "limit": self.max_frame, "large": too_large(self.max_frame)
        });
        let options = options.to_string();
        let request = format!("{},{}", &options[..options.len() - 1], &chain.text[1..]);
        let answer = self.send(request, true)?;
        // Some systems pass the lines on only after the last step.
        let timeout = self.timeout + time;
        loop {
            let line = self.receive(&answer, id, timeout, self.late())?;
            if line["end"] == true {
                return Ok(());
            }
            if line["n"] != answers.len() || answers.len() == chain.steps {
                return Err(broken("an answer belongs to another step"));
            }
            answers.push(line);
        }
    }
}
