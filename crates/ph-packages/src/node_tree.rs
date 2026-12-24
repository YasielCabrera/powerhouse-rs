//! Digest a relocatable npm production installation without loading package code.
//! Hash canonical slash-separated names and type/size boundaries, including
//! empty directories. A new file can change Node resolution as much as an edit.
use ph_model::{ModelError, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    env::consts::{ARCH, OS},
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::mpsc::{SyncSender, sync_channel},
    thread::available_parallelism,
};

const MAX_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const MAX_ENTRIES: u64 = 500_000;
const MAX_DEPTH: usize = 96;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeTree {
    pub sha256: String,
    pub entries: u64,
    pub bytes: u64,
    pub os: String,
    pub arch: String,
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

/// One step of the digest. The steps are in the order of the names.
enum Step {
    Name(String),
    Open,
    Close,
    /// A place in the list of files.
    File(usize),
}
#[derive(Default)]
struct Scan {
    steps: Vec<Step>,
    files: Vec<(PathBuf, u64)>,
    entries: u64,
    bytes: u64,
}
impl Scan {
    fn directory(&mut self, path: &Path, depth: usize) -> io::Result<()> {
        if depth > MAX_DEPTH || !fs::symlink_metadata(path)?.is_dir() {
            return Err(invalid(
                "unexpected directory or symlink in Node dependencies",
            ));
        }
        let mut list = Vec::new();
        for item in fs::read_dir(path)? {
            let item = item?;
            self.entries += 1;
            if self.entries > MAX_ENTRIES {
                return Err(invalid("too many Node dependency entries"));
            }
            let name = item
                .file_name()
                .into_string()
                .map_err(|_| invalid("expected UTF-8 npm filenames"))?;
            if name.contains(['/', '\\', ':']) {
                return Err(invalid("invalid npm filename"));
            }
            list.push(name);
        }
        list.sort_unstable();
        for name in list {
            let child = path.join(&name);
            let info = fs::symlink_metadata(&child)?;
            self.steps.push(Step::Name(name));
            if info.is_dir() {
                self.steps.push(Step::Open);
                self.directory(&child, depth + 1)?;
                self.steps.push(Step::Close);
            } else if info.is_file() {
                let length = info.len();
                if length > MAX_BYTES - self.bytes {
                    return Err(invalid("Node dependency tree too large"));
                }
                self.bytes += length;
                self.steps.push(Step::File(self.files.len()));
                self.files.push((child, length));
            } else {
                return Err(invalid(
                    "links and special files are not portable Node dependencies",
                ));
            }
        }
        Ok(())
    }
    /// Windows checks each new file when a program first opens it, and that
    /// takes most of the time. So several threads read, and one hashes.
    fn digest(&self) -> io::Result<String> {
        let threads = available_parallelism().map_or(1, |n| n.get());
        let threads = threads.clamp(2, 16).min(self.files.len().max(1));
        std::thread::scope(|scope| {
            let readers = (0..threads).map(|first| {
                let (send, receive) = sync_channel(WAITING);
                let files = self.files.iter().skip(first).step_by(threads);
                scope.spawn(move || {
                    for (path, length) in files {
                        if !read(path, *length, &send) {
                            return;
                        }
                    }
                });
                receive
            });
            let readers: Vec<_> = readers.collect();
            let mut sum = Sha256::new();
            sum.update(b"powerhouse-node-tree/1\0");
            for step in &self.steps {
                match step {
                    Step::Name(name) => {
                        sum.update((name.len() as u64).to_be_bytes());
                        sum.update(name.as_bytes());
                    }
                    Step::Open => sum.update(b"D"),
                    Step::Close => sum.update(b"E"),
                    Step::File(index) => {
                        let length = self.files[*index].1;
                        sum.update(b"F");
                        sum.update(length.to_be_bytes());
                        let mut actual = 0;
                        loop {
                            let part = readers[index % threads].recv();
                            let part = part.map_err(|_| invalid("a reader ended early"))??;
                            sum.update(&part.bytes);
                            actual += part.bytes.len() as u64;
                            if part.last {
                                break;
                            }
                        }
                        if actual != length {
                            return Err(invalid("dependency changed while reading"));
                        }
                    }
                }
            }
            Ok(format!("{:x}", sum.finalize()))
        })
    }
}

struct Part {
    bytes: Vec<u8>,
    last: bool,
}
/// The most bytes of a part, and the most parts that wait for each reader.
const PART: u64 = 256 * 1024;
const WAITING: usize = 8;
/// Send a file in parts. False if nobody needs the rest.
fn read(path: &Path, length: u64, send: &SyncSender<io::Result<Part>>) -> bool {
    // One more byte shows that the file grew.
    let mut left = length + 1;
    let mut file = match fs::File::open(path) {
        Ok(file) => file,
        Err(error) => return send.send(Err(error)).is_ok(),
    };
    loop {
        let size = left.min(PART);
        let mut bytes = Vec::with_capacity(size as usize);
        if let Err(error) = (&mut file).take(size).read_to_end(&mut bytes) {
            return send.send(Err(error)).is_ok();
        }
        left -= bytes.len() as u64;
        let last = left == 0 || (bytes.len() as u64) < size;
        if send.send(Ok(Part { bytes, last })).is_err() {
            return false;
        }
        if last {
            return true;
        }
    }
}

impl NodeTree {
    /// Read a complete install that npm prepared with `--no-bin-links`.
    pub fn capture(package: &Path) -> Result<Self> {
        let mut scan = Scan::default();
        let sha256 = scan
            .directory(&package.join("node_modules"), 0)
            .and_then(|()| scan.digest())
            .map_err(|e| ModelError::Invalid(format!("invalid Node dependency tree: {e}")))?;
        Ok(Self {
            sha256,
            entries: scan.entries,
            bytes: scan.bytes,
            os: OS.to_owned(),
            arch: ARCH.to_owned(),
        })
    }
    pub fn verify(&self, package: &Path) -> Result<()> {
        if (self.os.as_str(), self.arch.as_str()) != (OS, ARCH) {
            return Err(ModelError::Unavailable(format!(
                "build the standalone dependencies for {OS}/{ARCH}"
            )));
        }
        if self != &Self::capture(package)? {
            return Err(ModelError::Invalid(
                "Node dependency digest mismatch".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The digest is in released packages, so its input must not change.
    #[test]
    fn the_digest_has_each_name_kind_size_and_content_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let modules = dir.path().join("node_modules");
        let large: Vec<u8> = (0..PART * 3 + 7).map(|n| n as u8).collect();
        fs::create_dir_all(modules.join("a/empty")).unwrap();
        fs::write(modules.join("a/large"), &large).unwrap();
        fs::write(modules.join("none"), b"").unwrap();
        let exact = &large[..PART as usize];
        fs::write(modules.join("part"), exact).unwrap();
        let mut files = vec![];
        for n in 100..200 {
            let name = format!("z{n}");
            fs::write(modules.join(&name), &name).unwrap();
            files.push((name.clone(), name.into_bytes()));
        }
        let mut sum = b"powerhouse-node-tree/1\0".to_vec();
        let name = |sum: &mut Vec<u8>, name: &str| {
            sum.extend((name.len() as u64).to_be_bytes());
            sum.extend(name.as_bytes());
        };
        let file = |sum: &mut Vec<u8>, title: &str, bytes: &[u8]| {
            name(sum, title);
            sum.push(b'F');
            sum.extend((bytes.len() as u64).to_be_bytes());
            sum.extend(bytes);
        };
        name(&mut sum, "a");
        sum.push(b'D');
        name(&mut sum, "empty");
        sum.extend(b"DE");
        file(&mut sum, "large", &large);
        sum.push(b'E');
        file(&mut sum, "none", b"");
        file(&mut sum, "part", exact);
        for (title, bytes) in &files {
            file(&mut sum, title, bytes);
        }
        let tree = NodeTree::capture(dir.path()).unwrap();
        assert_eq!(tree.sha256, crate::sha256(&sum));
        assert_eq!(tree.entries, 105);
        let bytes = large.len() + exact.len() + 400;
        assert_eq!(tree.bytes, bytes as u64);
    }

    #[test]
    fn relocation_is_allowed_but_extra_files_links_and_mutations_are_not() {
        let dir = tempfile::tempdir().unwrap();
        let make = |base: &str| {
            let root = dir.path().join(base);
            let package = root.join("node_modules/@org/a");
            fs::create_dir_all(&package).unwrap();
            fs::write(package.join("index.js"), b"ok").unwrap();
            (root, package)
        };
        let (a, _) = make("one");
        let (b, package) = make("two");
        let pin = NodeTree::capture(&a).unwrap();
        pin.verify(&b).unwrap();
        let main = package.join("index.js");
        fs::write(&main, b"no").unwrap();
        assert!(pin.verify(&b).is_err());
        fs::write(&main, b"ok").unwrap();
        fs::create_dir(package.join("extra")).unwrap();
        assert!(pin.verify(&b).is_err());
        fs::remove_dir(package.join("extra")).unwrap();
        let extra = package.join("package.json");
        fs::write(&extra, b"{}").unwrap();
        assert!(pin.verify(&b).is_err());
        fs::remove_file(&extra).unwrap();
        pin.verify(&b).unwrap();
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&main, &extra).unwrap();
            assert!(NodeTree::capture(&b).is_err());
        }
    }
}
