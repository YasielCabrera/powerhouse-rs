//! Open a database that an operator named by its URL. Every error tells what
//! failed and where, and leaves out the user and the password.
use crate::{PgStore, PoolLimits};
use percent_encoding::percent_decode_str;
use ph_store::sql::{self, Schema};
use sqlx::{Connection, PgConnection, Row, postgres::PgConnectOptions};
use std::{fmt, io::ErrorKind, str::FromStr, time::Duration};
use tokio::time::{Instant, sleep, timeout_at};

/// Why a database could not be opened. It is safe to log.
#[derive(Debug)]
pub struct OpenError(String);
impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for OpenError {}

pub struct Source {
    options: PgConnectOptions,
    /// The URL says that a transaction pooler answers there.
    pooled: bool,
    place: String,
    secrets: Secrets,
}

/// What the driver reads from the query of a URL, beside `options[...]`.
const SETTINGS: [&str; 18] = [
    "sslmode",
    "ssl-mode",
    "sslrootcert",
    "ssl-root-cert",
    "ssl-ca",
    "sslcert",
    "ssl-cert",
    "sslkey",
    "ssl-key",
    "statement-cache-capacity",
    "host",
    "hostaddr",
    "port",
    "dbname",
    "user",
    "password",
    "application_name",
    "options",
];

/// The user and the password, as written and decoded.
struct Secrets(Vec<String>);
impl Secrets {
    fn new(authority: &str, query: &str) -> Self {
        let mut found = vec![];
        if let Some((login, _)) = authority.rsplit_once('@') {
            let (user, password) = login.split_once(':').unwrap_or((login, ""));
            found.extend([user, password]);
        }
        let pairs = query.split('&').filter_map(|pair| pair.split_once('='));
        found.extend(
            pairs
                .filter(|(key, _)| matches!(*key, "user" | "password"))
                .map(|(_, value)| value),
        );
        let decoded = found
            .iter()
            .map(|text| percent_decode_str(text).decode_utf8_lossy().into_owned());
        let mut all: Vec<_> = decoded.collect();
        all.extend(found.into_iter().map(str::to_owned));
        all.retain(|text| !text.is_empty());
        Self(all)
    }
    /// A message of the driver or the server. Neither promises to leave the
    /// URL out, so a message that could have a part of it is not shown.
    fn clean(&self, text: &str) -> String {
        let hidden = text.contains("://") || self.0.iter().any(|secret| text.contains(secret));
        if hidden {
            "the message is left out, because it names the user or the address".into()
        } else {
            text.to_owned()
        }
    }
}

impl Source {
    pub fn is_url(text: &str) -> bool {
        text.starts_with("postgres://") || text.starts_with("postgresql://")
    }
    pub fn parse(url: &str) -> Result<Self, OpenError> {
        let encode = "Percent-encode the special characters of the user and the password";
        let rest = url
            .split_once("://")
            .filter(|_| Self::is_url(url))
            .ok_or_else(|| OpenError("not a postgres:// or postgresql:// URL".into()))?
            .1;
        let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, tail) = rest.split_at(end);
        let (path, query) = tail.split_once('?').unwrap_or((tail, ""));
        // A password with / or # ends the host too early. The host and the
        // name of the database would then be parts of the password.
        if path.contains('@') || query.contains('@') {
            return Err(OpenError(format!(
                "the PostgreSQL URL has an @ after the host. {encode}"
            )));
        }
        let mut secrets = Secrets::new(authority, query);
        // The driver logs a setting that it does not know with its value.
        let known = |pair: &&str| {
            let key = pair.split('=').next().unwrap_or_default();
            let known = key.is_empty() || SETTINGS.contains(&key) || key.starts_with("options[");
            if !known {
                tracing::warn!("ignoring the unknown setting {key:?} in the PostgreSQL URL");
            }
            known
        };
        let kept: Vec<_> = query.split('&').filter(known).collect();
        let scheme = &url[..url.len() - rest.len()];
        let pooled = kept.contains(&"statement-cache-capacity=0");
        let url = format!("{scheme}{authority}{path}?{}", kept.join("&"));
        let mut options = PgConnectOptions::from_str(&url).map_err(|error| {
            let reason = secrets.clean(&error.to_string());
            OpenError(format!(
                "the PostgreSQL URL is not valid: {reason}. {encode}"
            ))
        })?;
        if pooled {
            // PgBouncer refuses a setting of the session that it does not know.
            options = options.extra_float_digits(None);
        }
        secrets.0.push(options.get_username().to_owned());
        let database = match options.get_database() {
            Some(name) => format!("the database {name}"),
            None => "the default database".into(),
        };
        let place = match options.get_socket() {
            Some(socket) => format!(
                "{database} on the socket {} (port {})",
                socket.display(),
                options.get_port()
            ),
            None => format!(
                "{database} on {}:{}",
                options.get_host(),
                options.get_port()
            ),
        };
        Ok(Self {
            options,
            pooled,
            place,
            secrets,
        })
    }
    /// The database, the host and the port.
    pub fn place(&self) -> &str {
        &self.place
    }
    fn describe(&self, error: &sqlx::Error) -> String {
        match error {
            sqlx::Error::Database(e) => {
                let code = e.code().unwrap_or_default();
                let state = format!("(SQLSTATE {code})");
                match &*code {
                    // These messages name the user.
                    "28P01" | "28000" => format!(
                        "the server refused the login {state}. Check the user, the password and pg_hba.conf"
                    ),
                    "53300" => format!("the server has too many connections {state}"),
                    "3D000" => format!("the database does not exist {state}"),
                    _ => format!(
                        "the server answered with an error {state}: {}",
                        self.secrets.clean(e.message())
                    ),
                }
            }
            sqlx::Error::Io(e) if e.kind() == ErrorKind::ConnectionRefused => {
                "the connection was refused. Check that PostgreSQL runs and listens there".into()
            }
            sqlx::Error::Io(e) => {
                let reason = self.secrets.clean(&e.to_string());
                format!("the connection failed: {reason}")
            }
            sqlx::Error::Tls(e) => {
                let reason = self.secrets.clean(&e.to_string());
                format!("the TLS connection failed: {reason}")
            }
            sqlx::Error::PoolTimedOut => "the server did not answer in time".into(),
            other => self.secrets.clean(&other.to_string()),
        }
    }
    fn failed(&self, reason: &str) -> OpenError {
        OpenError(format!("could not open {}: {reason}", self.place))
    }

    /// Connect once. Wait for a server that is still starting.
    async fn connect(&self, limit: Duration) -> Result<PgConnection, OpenError> {
        let deadline = Instant::now() + limit;
        let mut pause = Duration::from_millis(50);
        let mut last = None;
        loop {
            let attempt = PgConnection::connect_with(&self.options);
            let error = match timeout_at(deadline, attempt).await {
                Ok(Ok(connection)) => return Ok(connection),
                Ok(Err(error)) => error,
                Err(_) => sqlx::Error::PoolTimedOut,
            };
            let starting = match &error {
                sqlx::Error::Io(e) => e.kind() == ErrorKind::ConnectionRefused,
                sqlx::Error::Database(e) => matches!(e.code().as_deref(), Some("53300" | "57P03")),
                _ => false,
            };
            let reason = match last.take() {
                // The last answer says more than the time limit.
                Some(earlier) if matches!(error, sqlx::Error::PoolTimedOut) => earlier,
                _ => self.describe(&error),
            };
            if !starting || Instant::now() + pause >= deadline {
                return Err(self.failed(&reason));
            }
            if pause == Duration::from_millis(50) {
                let seconds = limit.as_secs();
                tracing::warn!(
                    "waiting up to {seconds} seconds for {}: {reason}",
                    self.place
                );
            }
            last = Some(reason);
            sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(2));
        }
    }

    /// True for a database with the tables of a TypeScript reactor and none
    /// of this port. It changes nothing.
    pub async fn is_typescript(&self, limits: PoolLimits) -> Result<bool, OpenError> {
        let mut db = self.connect(limits.acquire_timeout).await?;
        // The catalog also answers a user without rights on the schema.
        let found = sqlx::raw_sql(
            r#"SELECT to_regclass('ph_store_clock') IS NULL AND EXISTS (
                SELECT 1 FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'reactor' AND c.relname = 'Operation')"#,
        )
        .fetch_one(&mut db)
        .await
        .and_then(|row| row.try_get(0))
        .map_err(|e| self.failed(&self.describe(&e)))?;
        let _ = db.close().await;
        Ok(found)
    }

    /// The schema of the store in this database. This changes nothing.
    pub async fn schema(&self, limits: PoolLimits) -> Result<Schema, OpenError> {
        let mut db = self.connect(limits.acquire_timeout).await?;
        let schema = sql::schema::<PgStore, _>(&mut db).await;
        let _ = db.close().await;
        schema.map_err(|e| self.failed(&self.secrets.clean(&e.to_string())))
    }

    pub async fn open(&self, limits: PoolLimits) -> Result<PgStore, OpenError> {
        // The pool only tells that the time is over, and not why.
        let _ = self.connect(limits.acquire_timeout).await?.close().await;
        let pool = limits
            .pool()
            .connect_with(self.options.clone())
            .await
            .map_err(|e| self.failed(&self.describe(&e)))?;
        PgStore::open(pool, self.pooled).await.map_err(|e| {
            let reason = self.secrets.clean(&e.to_string());
            self.failed(&format!("the migration of its tables failed: {reason}"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(url: &str) -> String {
        Source::parse(url).err().expect("refusal").to_string()
    }

    #[test]
    fn a_place_has_no_credentials() {
        for (url, place) in [
            (
                "postgres://bob:hunter2@db.example:6543/app?sslmode=disable",
                "the database app on db.example:6543",
            ),
            (
                "postgresql://bob:hun%2Fter2@db.example/app",
                "the database app on db.example:5432",
            ),
            (
                "postgres://bob@db.example:5432?password=hunter2",
                "the default database on db.example:5432",
            ),
            (
                "postgres://bob@%2Frun%2Fpg/app",
                "the database app on the socket /run/pg (port 5432)",
            ),
            (
                "postgres://bob:hunter2@db.example/app?passwd=hunter2&port=6000",
                "the database app on db.example:6000",
            ),
        ] {
            assert_eq!(Source::parse(url).unwrap().place(), place, "{url}");
        }
    }

    #[test]
    fn a_wrong_url_is_refused_without_its_text() {
        for url in [
            "/srv/hunter2/pglite",
            "mysql://bob:hunter2@db/app",
            "postgres://bob:12/hunter2@db.example/app",
            "postgres://bob:12#hunter2@db.example/app",
            "postgres://bob:12?hunter2@db.example/app",
            "postgres://bob:p@ss?hunter2@db.example/app",
            "postgres://bob:hunter2/app",
            "postgres://bob:hunter2@db.example:port/app",
            "postgres://bob:hunter2@db.example/app?sslmode=hunter2",
        ] {
            let error = refused(url);
            assert!(
                !error.contains("bob") && !error.contains("hunter2"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_message_with_the_url_is_not_shown() {
        let source = Source::parse("postgres://bob:hun%2Fter2@db.example/app").unwrap();
        let text = |reason: &str| {
            let error = sqlx::Error::Io(std::io::Error::other(reason.to_owned()));
            source.describe(&error)
        };
        assert!(text("no route to host").ends_with("no route to host"));
        for reason in [
            "cannot reach postgres://db.example/app",
            "bad password hun/ter2",
            "bad password hun%2Fter2",
            "role bob is unknown",
        ] {
            let shown = text(reason);
            assert!(shown.contains("left out"), "{shown}");
        }
    }
}
