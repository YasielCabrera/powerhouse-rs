use std::{
    fs,
    io::{Read, Seek},
    path::Path,
    process::Command,
};
use tempfile::TempDir;

pub(super) const PORT: &str = "55433";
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

#[allow(dead_code, reason = "each test file uses its own part")]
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
        let settings = Self::address(directory.path());
        fs::write(db.join("postgresql.auto.conf"), settings).unwrap();
        let cluster = Self { directory };
        cluster.resume();
        cluster
    }
    /// The settings that give a server in this folder an address of its own.
    pub fn address(folder: &Path) -> String {
        if cfg!(windows) {
            // Clients on Windows cannot open a Unix socket by its path.
            let port = std::net::TcpListener::bind("127.0.0.1:0")
                .and_then(|listener| listener.local_addr())
                .unwrap()
                .port();
            return format!(
                "listen_addresses = '127.0.0.1'\n\
                 unix_socket_directories = ''\n\
                 port = {port}\n"
            );
        }
        let path = folder.to_string_lossy().replace('\'', "''");
        format!(
            "listen_addresses = ''\n\
             unix_socket_directories = '{path}'\n\
             unix_socket_permissions = 0700\n\
             port = {PORT}\n"
        )
    }
    /// The port of the running server.
    pub fn port(&self) -> String {
        let state = self.directory.path().join("db/postmaster.pid");
        let state = fs::read_to_string(state).unwrap();
        state.lines().nth(3).unwrap().to_owned()
    }
    /// Only a cluster on Windows has one.
    pub fn password(&self) -> String {
        fs::read_to_string(self.directory.path().join("password")).unwrap()
    }
    /// This targets only the temporary cluster created above.
    fn control(&self, args: &[&str]) {
        run(command("pg_ctl")
            .arg("-D")
            .arg(self.directory.path().join("db"))
            .arg("-l")
            .arg(self.directory.path().join("postgres.log"))
            .arg("-w")
            .args(args));
    }
    pub fn stop(&self) {
        self.control(&["-m", "fast", "stop"]);
    }
    /// Start again with the same data and the same address.
    pub fn resume(&self) {
        self.control(&["start"]);
    }
    pub fn crash_and_restart(&self) {
        // Immediate shutdown leaves in-flight transactions to WAL recovery.
        self.control(&["-m", "immediate", "restart"]);
    }
    /// Run statements in a database, or fail with the message of psql.
    pub fn sql(&self, database: &str, sql: &str) -> String {
        let out = command("psql")
            .args(["--no-psqlrc", "-qAt", "-v", "ON_ERROR_STOP=1", "-c", sql])
            .arg(self.database(database))
            .output()
            .expect("install psql");
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "psql: {error}");
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    }
    /// The URL of another database in this cluster.
    pub fn database(&self, name: &str) -> String {
        self.url().replace("/postgres?", &format!("/{name}?"))
    }

    pub fn url(&self) -> String {
        if cfg!(windows) {
            let (port, password) = (self.port(), self.password());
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
