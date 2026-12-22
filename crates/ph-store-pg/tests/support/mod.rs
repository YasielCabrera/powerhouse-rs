use std::{fs, process::Command};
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
    let output = command
        .output()
        .expect("install PostgreSQL tools initdb and pg_ctl");
    if !output.status.success()
        && let Some(log) = command.get_args().skip_while(|arg| *arg != "-l").nth(1)
        && let Ok(body) = fs::read_to_string(log)
    {
        let lines: Vec<_> = body.lines().collect();
        eprintln!("{}", lines[lines.len().saturating_sub(12)..].join("\n"));
    }
    assert!(
        output.status.success(),
        "command {command:?}: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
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
        run(command("initdb")
            .args([
                "--locale=C",
                "--encoding=UTF8",
                "--auth-local=trust",
                "--auth-host=reject",
                "--username=ph_store_test",
            ])
            .arg("--pgdata")
            .arg(&db));
        let socket = directory.path();
        let path = socket.to_string_lossy().replace('\'', "''");
        fs::write(
            db.join("postgresql.auto.conf"),
            format!(
                "listen_addresses = ''\n\
                 unix_socket_directories = '{path}'\n\
                 unix_socket_permissions = 0700\n\
                 port = {PORT}\n"
            ),
        )
        .unwrap();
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
