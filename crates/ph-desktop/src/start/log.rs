//! The log file of a desktop program.
//!
//! A person can send this file to the publisher of the app, so it has no
//! tokens, keys or document content. Output of package code never reaches it.
//! An error of a part that can quote a document loses its details.
use chrono::{SecondsFormat, Utc};
use std::{
    fmt::{self, Write as _},
    fs::{self, File},
    io::Write as _,
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError},
};
use tracing::{
    Event, Level, Metadata,
    field::{Field, Visit},
    level_filters::LevelFilter,
    span,
};

/// A full file becomes `desktop.1.log`, and the oldest one goes away.
const LIMIT: u64 = 1024 * 1024;
const EARLIER: usize = 3;
/// The longest line, and the most lines to keep before the profile is known.
const LINE: usize = 4096;
const WAITING: usize = 200;

struct Output {
    folder: PathBuf,
    file: File,
    size: u64,
}
fn name(number: usize) -> String {
    match number {
        0 => "desktop.log".into(),
        n => format!("desktop.{n}.log"),
    }
}
impl Output {
    fn open(profile: &Path) -> std::io::Result<Self> {
        let folder = profile.join("logs");
        fs::create_dir_all(&folder)?;
        let mut options = File::options();
        options.append(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(folder.join(name(0)))?;
        let size = file.metadata()?.len();
        Ok(Self { folder, file, size })
    }
    /// Only the program that owns the profile may do this.
    fn rotate(&mut self) -> std::io::Result<()> {
        for number in (0..EARLIER).rev() {
            let from = self.folder.join(name(number));
            if from.exists() {
                fs::rename(from, self.folder.join(name(number + 1)))?;
            }
        }
        let profile = self.folder.parent().unwrap_or(Path::new("."));
        *self = Self::open(profile)?;
        Ok(())
    }
    fn write(&mut self, line: &str) {
        // One write keeps the lines of two programs apart. A full disk must
        // not stop the app.
        if self.file.write_all(line.as_bytes()).is_ok() {
            self.size += line.len() as u64;
        }
    }
}

#[derive(Default)]
struct Log {
    waiting: Vec<String>,
    output: Option<Output>,
}
impl Log {
    fn line(&mut self, level: Level, target: &str, text: &str) {
        let time = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let mut line: String = format!("{time} {level:>5} {target}: {}", redact(text))
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .take(LINE)
            .collect();
        line.push('\n');
        match &mut self.output {
            Some(output) => {
                if output.size > 0 && output.size + line.len() as u64 > LIMIT {
                    let _ = output.rotate();
                }
                output.write(&line)
            }
            None if self.waiting.len() < WAITING => self.waiting.push(line),
            None => {}
        }
    }
    fn open(&mut self, profile: &Path) -> std::io::Result<()> {
        let mut output = Output::open(profile)?;
        for line in self.waiting.drain(..) {
            output.write(&line);
        }
        self.output = Some(output);
        Ok(())
    }
}
static LOG: Mutex<Log> = Mutex::new(Log {
    waiting: vec![],
    output: None,
});
fn with<T>(act: impl FnOnce(&mut Log) -> T) -> T {
    act(&mut LOG.lock().unwrap_or_else(PoisonError::into_inner))
}

/// Write to the profile from now on. The caller owns the profile.
pub(super) fn open(profile: &Path) {
    if let Err(error) = with(|log| log.open(profile)) {
        eprintln!("No log file: {error}");
    }
}
/// Add an error, and return the file if it is open.
pub(super) fn error(text: &str) -> Option<PathBuf> {
    with(|log| {
        log.line(Level::ERROR, "start", text);
        let output = log.output.as_ref()?;
        Some(output.folder.join(name(0)))
    })
}
/// Add what waits to the file of a profile that another program can own.
pub(super) fn append(profile: &Path) -> Option<PathBuf> {
    with(|log| {
        log.open(profile).ok()?;
        let output = log.output.take()?;
        Some(output.folder.join(name(0)))
    })
}

/// Collect the events of this process, and the place of each panic.
pub(super) fn install() {
    // An application can have its own subscriber.
    if tracing::subscriber::set_global_default(Collector).is_err() {
        return;
    }
    let print = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic| {
        let place = panic.location().map(ToString::to_string);
        // A formatted message can quote a document. Constant text cannot.
        let text = panic.payload().downcast_ref::<&str>().unwrap_or(&"");
        // This thread could hold the log, so do not wait for it.
        if let Ok(mut log) = LOG.try_lock() {
            let place = place.unwrap_or_default();
            log.line(Level::ERROR, "panic", &format!("{place} {text}"));
        }
        print(panic);
    }));
}

/// The parts whose errors name a cause in this program or its system, and not
/// the content of a document.
const EXPLAINED: [&str; 8] = [
    "ph_desktop",
    "ph_window",
    "ph_tracker",
    "ph_runtime",
    "ph_store",
    "ph_api::http",
    "ph_api::access",
    "ph_switchboard",
];
/// Parts of the server that report an error of package code.
const QUOTING: [&str; 2] = ["ph_switchboard::package_http", "ph_switchboard::failures"];
fn explained(target: &str) -> bool {
    let within = |part: &str| {
        target
            .strip_prefix(part)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with([':', '_']))
    };
    EXPLAINED.into_iter().any(within) && !QUOTING.into_iter().any(within)
}

struct Collector;
impl tracing::Subscriber for Collector {
    fn enabled(&self, about: &Metadata<'_>) -> bool {
        let level = if about.target().starts_with("ph_") {
            Level::INFO
        } else {
            Level::WARN
        };
        // Package code writes what it wants to its console.
        about.is_event() && *about.level() <= level && about.target() != "package"
    }
    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::INFO)
    }
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn event(&self, event: &Event<'_>) {
        let target = event.metadata().target();
        let mut text = Text::default();
        event.record(&mut text);
        let text = text.finish(explained(target));
        with(|log| log.line(*event.metadata().level(), target, &text));
    }
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}
#[derive(Default)]
struct Text {
    message: String,
    fields: String,
}
impl Text {
    fn finish(self, explained: bool) -> String {
        if explained {
            return self.message + &self.fields;
        }
        // Each message of this repository has its cause after a colon.
        let (what, cause) = self.message.split_once(": ").unwrap_or((&self.message, ""));
        let hidden = !cause.is_empty() || !self.fields.is_empty();
        format!("{what}{}", if hidden { " (details left out)" } else { "" })
    }
}
impl Visit for Text {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let _ = if field.name() == "message" {
            write!(self.message, "{value:?}")
        } else {
            write!(self.fields, " {}={value:?}", field.name())
        };
    }
}

/// Hide what looks like a token or a key, and the private parts of a URL. This
/// is a second barrier, because no part of the program logs a secret.
fn redact(text: &str) -> String {
    let secret = |c: char| c.is_ascii_alphanumeric() || "_-+=".contains(c);
    let mut result = String::with_capacity(text.len());
    for word in text.split_inclusive(char::is_whitespace) {
        let word = address(word);
        if is_base64(word.trim_matches(|c| !secret(c))) {
            result.push_str("[hidden] ");
            continue;
        }
        let mut rest = word.as_str();
        while let Some(start) = rest.find(secret) {
            let end = rest[start..]
                .find(|c| !secret(c))
                .map_or(rest.len(), |n| start + n);
            let part = &rest[start..end];
            result.push_str(&rest[..start]);
            result.push_str(if is_key(part) { "[hidden]" } else { part });
            rest = &rest[end..];
        }
        result.push_str(rest);
    }
    result
}
/// The standard alphabet has `/`, so a path must not look like a key. A path
/// has a dot or a colon, starts with `/`, or has small letters alone.
fn is_base64(word: &str) -> bool {
    let has = |kind: fn(&char) -> bool| word.chars().any(|c| kind(&c));
    word.len() >= 40
        && word.contains('/')
        && word
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"+/=".contains(&b))
        && has(char::is_ascii_digit)
        && has(char::is_ascii_lowercase)
        && has(char::is_ascii_uppercase)
}
/// Document IDs are UUIDs, and names have no digits between their letters.
fn is_key(part: &str) -> bool {
    part.len() >= 32
        && part.contains(|c: char| c.is_ascii_digit())
        && part.contains(|c: char| c.is_ascii_alphabetic())
        && uuid::Uuid::try_parse(part).is_err()
}
/// The address without its user, password, query and fragment.
fn address(word: &str) -> String {
    let Some((scheme, rest)) = word.split_once("://") else {
        return word.into();
    };
    let end = rest.find(['?', '#']).unwrap_or(rest.len());
    let (kept, dropped) = rest.split_at(end);
    let (host, path) = kept.split_at(kept.find('/').unwrap_or(kept.len()));
    let host = host.rsplit_once('@').map_or(host, |(_, host)| host);
    let space = dropped.ends_with(char::is_whitespace);
    let hidden = if dropped.is_empty() { "" } else { "?[hidden]" };
    let space = if space { " " } else { "" };
    format!("{scheme}://{host}{path}{hidden}{space}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_log_starts_a_new_file_and_keeps_three() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = Log::default();
        log.line(Level::INFO, "ph_window", "before the profile");
        log.open(dir.path()).unwrap();
        let long = "word ".repeat(700);
        for number in 0..(5 * LIMIT / 3500) {
            log.line(Level::INFO, "ph_window", &format!("{number} {long}"));
        }
        let folder = dir.path().join("logs");
        let mut files = fs::read_dir(&folder)
            .unwrap()
            .map(|entry| entry.unwrap())
            .map(|entry| {
                assert!(entry.metadata().unwrap().len() <= LIMIT);
                entry.file_name().into_string().unwrap()
            })
            .collect::<Vec<_>>();
        files.sort();
        let names = [
            "desktop.1.log",
            "desktop.2.log",
            "desktop.3.log",
            "desktop.log",
        ];
        assert_eq!(files, names);
        // The next start continues the last file.
        drop(log);
        let mut next = Log::default();
        next.line(Level::INFO, "ph_window", "second start");
        next.open(dir.path()).unwrap();
        let text = fs::read_to_string(folder.join("desktop.log")).unwrap();
        assert!(text.lines().count() > 1);
        assert!(text.trim_end().ends_with("ph_window: second start"));
    }

    #[test]
    fn a_line_has_no_token_key_or_private_part_of_an_address() {
        let key = "MC4CAQAwBQYDK2VwBCIEIJ8h1kfZQ3v0pX2sR7";
        let token = format!("eyJhbGciOiJFUzI1NiJ9{key}.{key}{key}.{key}");
        let hex = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
        for text in [
            format!("Authorization: Bearer {token}"),
            format!("key={key}, next"),
            format!("0x{hex}\nand more"),
            format!("get https://person:hunter2@example.org/a?code={key}#x failed"),
        ] {
            let shown = redact(&text);
            assert!(shown.contains("[hidden]"), "{shown}");
            for secret in [key, hex, "hunter2", "person"] {
                assert!(!shown.contains(secret), "{shown}");
            }
        }
        assert!(
            redact("get https://u:p@example.org/a?b c")
                .contains("https://example.org/a?[hidden] c")
        );
        let slashes = "q83vEjRWeJCrze8SNFZ4/KvN7xI0VniQ/q83vEjRWeI=";
        for text in [
            format!("the key {slashes} is wrong"),
            format!("\"{slashes}\","),
        ] {
            assert!(!redact(&text).contains("KvN7"), "{}", redact(&text));
        }
        for plain in [
            "open Connect on 127.0.0.1:4212: Address already in use (os error 48)",
            "document 7f7bdc1c-6a3c-4b8e-9c56-2f5d0b0b7f11 at /Users/name/Library/org.example.notes",
        ] {
            assert_eq!(redact(plain), plain);
        }
    }

    #[test]
    fn a_part_that_can_quote_a_document_loses_the_details() {
        let collect = |target: &str, message: &str, fields: &str| {
            let (message, fields) = (message.to_owned(), fields.to_owned());
            Text { message, fields }.finish(explained(target))
        };
        let quoted = "a request failed: Dear Riley";
        assert_eq!(
            collect("ph_api::engine", quoted, ""),
            "a request failed (details left out)"
        );
        assert_eq!(
            collect(
                "ph_processors::processor",
                "a processor failed",
                " error=Riley"
            ),
            "a processor failed (details left out)"
        );
        for target in [
            "ph_switchboard::package_http::hooks",
            "ph_switchboard::failures",
        ] {
            let shown = collect(target, quoted, "");
            assert_eq!(shown, "a request failed (details left out)");
        }
        let lease = "the store cannot be used: disk full";
        for target in ["ph_runtime::owner", "ph_store_sqlite", "ph_window"] {
            assert_eq!(collect(target, lease, " n=1"), format!("{lease} n=1"));
        }
        assert_eq!(
            collect("ph_windows", lease, ""),
            "the store cannot be used (details left out)"
        );
    }
}
