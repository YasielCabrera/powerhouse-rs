use crate::NodeOptions;
use ph_model::{DomainError, ModelError, Result, Value};
use serde::Deserialize;
use std::{
    io::{BufRead, BufReader, Read, Write},
    process::{Child, Command, Stdio},
    sync::{
        Mutex,
        mpsc::{self, Sender},
    },
    time::Duration,
};

const SCRIPT: &str = concat!(
    include_str!("../runtime.mjs"),
    "\n",
    include_str!("../loader.mjs"),
    "\n",
    include_str!("../host.mjs")
);
type Packet = (Vec<u8>, Sender<Result<Vec<u8>>>);

fn failure(error: impl std::fmt::Display) -> ModelError {
    ModelError::Host(format!("Node RPC: {error}"))
}

/// One synchronous request at a time. The writer also lives on the I/O thread
/// so a stalled child cannot block the host on a full stdin pipe.
struct Session {
    child: Child,
    sender: Sender<Packet>,
    next_id: u64,
}

impl Drop for Session {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub(crate) struct Worker {
    session: Mutex<Option<Session>>,
    max_frame: usize,
    timeout: Duration,
}

#[derive(Deserialize)]
struct WireError {
    kind: String,
    message: String,
    #[serde(default)]
    code: String,
}

#[derive(Deserialize)]
struct Response {
    id: u64,
    value: Option<Value>,
    error: Option<WireError>,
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
        let mut session = Session {
            child,
            sender,
            next_id: 1,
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
                for (request, reply) in receiver {
                    let answer = (|| {
                        if let Some(module) = source.take() {
                            input.write_all(module).map_err(failure)?;
                        }
                        input.write_all(&request).map_err(failure)?;
                        input.flush().map_err(failure)?;
                        let mut response = Vec::new();
                        let n = output
                            .by_ref()
                            .take(max_frame as u64 + 1)
                            .read_until(b'\n', &mut response)
                            .map_err(failure)?;
                        if n == 0 {
                            return Err(failure("worker exited before responding"));
                        }
                        if n > max_frame || response.last() != Some(&b'\n') {
                            return Err(failure("truncated or oversized response"));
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
        Ok(Self {
            session: Mutex::new(Some(session)),
            max_frame,
            timeout: options.timeout,
        })
    }

    pub fn call(&self, mut request: Value) -> Result<Value> {
        let mut session = self
            .session
            .lock()
            .map_err(|_| failure("worker lock poisoned"))?;
        let worker = session
            .as_mut()
            .ok_or_else(|| failure("worker no longer available"))?;
        let id = worker.next_id;
        request["id"] = Value::from(id);
        let mut bytes = serde_json::to_vec(&request).map_err(failure)?;
        bytes.push(b'\n');
        if bytes.len() > self.max_frame {
            return Err(failure("request exceeds frame limit"));
        }
        worker.next_id += 1;
        let (reply, result) = mpsc::channel();
        let answer = (|| {
            worker.sender.send((bytes, reply)).map_err(failure)?;
            let frame = result.recv_timeout(self.timeout).map_err(|e| match e {
                mpsc::RecvTimeoutError::Timeout => failure("worker timed out"),
                mpsc::RecvTimeoutError::Disconnected => failure("worker disconnected"),
            })??;
            let response: Response = serde_json::from_slice(&frame).map_err(failure)?;
            if response.id != id {
                return Err(failure("response id mismatch"));
            }
            match (response.value, response.error) {
                (Some(value), None) => Ok(value),
                (None, Some(error)) => Err(match error.kind.as_str() {
                    "domain" => DomainError::new(error.code, error.message).into(),
                    "invalid" => ModelError::Invalid(error.message),
                    _ => failure(error.message),
                }),
                _ => Err(failure("invalid worker response")),
            }
        })();
        // Never reuse a session after a failed transport or a host fault.
        if matches!(answer, Err(ModelError::Host(_))) {
            *session = None;
        }
        answer
    }
}
