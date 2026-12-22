use std::{
    fs,
    io::{Read, Seek},
    process::Command,
};
use tempfile::TempDir;

const PORT: &str = "55433";
pub struct Cluster {
    pub(super) directory: TempDir,
}

pub(super) fn command(tool: &str) -> Command {
    let mut c = Command::new(tool);
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("PG") {
            c.env_remove(name);
        }
    }
    c
}

pub(super) fn run(command: &mut Command) {
    // The server that pg_ctl starts keeps the output handles on Windows. A pipe
    // would stay open until that server stops.
    let mut output = tempfile::tempfile().unwrap();
    let status = command
        .stdout(output.try_clone().unwrap())
        .stderr(output.try_clone().unwrap())
        .status()
        .expect("install PostgreSQL tools initdb and pg_ctl");
    if !status.success()
        && let Some(log) = command.get_args().skip_while(|arg| *arg != "-l").nth(1)
        && let Ok(body) = fs::read_to_string(log)
    {
        let lines: Vec<_> = body.lines().collect();
        eprintln!("{}", lines[lines.len().saturating_sub(12)..].join("\n"));
    }
    let mut text = Vec::new();
    output.rewind().unwrap();
    output.read_to_end(&mut text).unwrap();
    assert!(
        status.success(),
        "command {command:?}: {}",
        String::from_utf8_lossy(&text)
    );
}

/// A password for a server that other local accounts can reach.
fn secret() -> String {
    use std::hash::{BuildHasher, RandomState};
    (0..4u8)
        .map(|n| format!("{:016x}", RandomState::new().hash_one(n)))
        .collect()
}

impl Cluster {
    pub(super) fn private_dir() -> std::io::Result<TempDir> {
        // PostgreSQL appends /.s.PGSQL.<port>. Even a clean checkout in
        // macOS's default temporary directory can exceed sun_path.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tempfile::Builder::new()
                .prefix("ph-pg-")
                .permissions(fs::Permissions::from_mode(0o700))
                .tempdir_in("/tmp")
        }
        #[cfg(not(unix))]
        tempfile::tempdir()
    }
    pub fn start() -> Self {
        let directory = Self::private_dir().unwrap();
        let db = directory.path().join("db");
        let password = directory.path().join("password");
        let mut init = command("initdb");
        init.args([
            "--locale=C",
            "--encoding=UTF8",
            "--username=ph_store_test",
            "--auth-local=trust",
        ]);
        if cfg!(windows) {
            fs::write(&password, secret()).unwrap();
            init.arg("--auth-host=scram-sha-256")
                .arg("--pwfile")
                .arg(&password);
        } else {
            init.arg("--auth-host=reject");
        }
        run(init.arg("--pgdata").arg(&db));
        let socket = directory.path();
        let path = socket.to_string_lossy().replace('\'', "''");
        let settings = if cfg!(windows) {
            // Clients on Windows cannot open a Unix socket by its path.
            let port = std::net::TcpListener::bind("127.0.0.1:0")
                .and_then(|listener| listener.local_addr())
                .unwrap()
                .port();
            format!(
                "listen_addresses = '127.0.0.1'\n\
                 unix_socket_directories = ''\n\
                 port = {port}\n"
            )
        } else {
            format!(
                "listen_addresses = ''\n\
                 unix_socket_directories = '{path}'\n\
                 unix_socket_permissions = 0700\n\
                 port = {PORT}\n"
            )
        };
        fs::write(db.join("postgresql.auto.conf"), settings).unwrap();
        run(command("pg_ctl")
            .arg("-D")
            .arg(&db)
            .arg("-l")
            .arg(socket.join("postgres.log"))
            .args(["-w", "start"]));
        Self { directory }
    }

    pub fn crash_and_restart(&self) {
        // Immediate shutdown leaves in-flight transactions to WAL recovery.
        // This targets only the temporary cluster created above.
        run(command("pg_ctl")
            .arg("-D")
            .arg(self.directory.path().join("db"))
            .arg("-l")
            .arg(self.directory.path().join("postgres.log"))
            .args(["-w", "-m", "immediate", "restart"]));
    }

    pub fn url(&self) -> String {
        if cfg!(windows) {
            let read = |name| fs::read_to_string(self.directory.path().join(name)).unwrap();
            let state = read("db/postmaster.pid");
            let port = state.lines().nth(3).unwrap();
            let password = read("password");
            return format!(
                "postgres://ph_store_test:{password}@127.0.0.1:{port}/postgres?sslmode=disable"
            );
        }
        let socket = self
            .directory
            .path()
            .to_string_lossy()
            .bytes()
            .map(|b| format!("%{b:02X}"))
            .collect::<String>();
        format!("postgres://ph_store_test@{socket}:{PORT}/postgres?sslmode=disable")
    }
}
impl Drop for Cluster {
    fn drop(&mut self) {
        if !self.directory.path().join("db/postmaster.pid").exists() {
            return;
        }
        let status = command("pg_ctl")
            .arg("-D")
            .arg(self.directory.path().join("db"))
            .args(["-m", "fast", "-w", "stop"])
            .status();
        if !matches!(status, Ok(s) if s.success()) {
            eprintln!("could not stop isolated test cluster: {status:?}");
        }
    }
}
