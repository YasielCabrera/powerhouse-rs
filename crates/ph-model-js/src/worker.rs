use crate::{
    NodeOptions,
    host::{Engine, Fault, decode_reply},
};
use ph_model::{ModelError, Result, Value};
use std::{
    io::{BufRead, BufReader, Read, Write},
    process::{Child, Command, Stdio},
    sync::mpsc::{self, Sender},
    time::Duration,
};

const SCRIPT: &str = concat!(
    include_str!("../runtime.mjs"),
    "\n",
    include_str!("../loader.mjs"),
    "\n",
    include_str!("../host.mjs")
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
    timeout: Duration,
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Worker {
    pub fn start(options: &NodeOptions) -> Result<Self> {
        let max_frame = options.max_frame_bytes;
        if !(1024..=512 * 1024 * 1024).contains(&max_frame)
            || options.timeout.is_zero()
            || options.heap_mb < 16
        {
            return Err(ModelError::Invalid("invalid Node resource limits".into()));
        }
        let child = Command::new(&options.node)
            .arg(format!("--max-old-space-size={}", options.heap_mb))
            .args([
                "--experimental-import-meta-resolve",
                "--input-type=module",
                "--eval",
                crate::NODE_BOOTSTRAP,
            ])
            .arg(SCRIPT.len().to_string())
            .current_dir(&options.project_root)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .envs(&options.environment)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(if options.inherit_stderr {
                Stdio::inherit()
            } else {
                Stdio::null()
            })
            .spawn()
            .map_err(failure)?;
        let (sender, receiver) = mpsc::channel::<Packet>();
        let mut session = Self {
            child,
            sender,
            next_id: 1,
            max_frame,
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
                        if n > max_frame || response.last() != Some(&b'\n') {
                            return Err(broken("truncated or oversized response"));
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

    pub fn call(&mut self, mut request: Value) -> Result<Value> {
        self.exchange(&mut request)
            .map_err(|fault| ModelError::Host(fault.cause().to_owned()))
            .and_then(decode_reply)
    }
}

impl Engine for Worker {
    fn exchange(&mut self, request: &mut Value) -> std::result::Result<Value, Fault> {
        let id = self.next_id;
        request["id"] = Value::from(id);
        let mut bytes = request.to_string().into_bytes();
        bytes.push(b'\n');
        if bytes.len() > self.max_frame {
            return Err(Fault::Refused(text("request exceeds frame limit")));
        }
        self.next_id += 1;
        let (reply, result) = mpsc::channel();
        self.sender.send((bytes, reply)).map_err(exited)?;
        let frame = result.recv_timeout(self.timeout).map_err(|e| match e {
            mpsc::RecvTimeoutError::Timeout => broken("worker timed out"),
            mpsc::RecvTimeoutError::Disconnected => exited("worker disconnected"),
        })??;
        let response: Value = serde_json::from_slice(&frame).map_err(broken)?;
        if response["id"] != id {
            return Err(broken("response id mismatch"));
        }
        Ok(response)
    }
}
