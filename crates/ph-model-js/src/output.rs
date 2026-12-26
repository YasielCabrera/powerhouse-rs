//! The console of package code, on its way to the log of the server. A line
//! is untrusted: it has a limit, it cannot move the cursor of a terminal, and
//! it cannot look like another line of the log.
use crate::{NodeOptions, Secrets};
use std::{
    collections::VecDeque,
    process::Stdio,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

/// The name of package output for a log filter, as in `RUST_LOG=package=debug`.
pub const LOG_TARGET: &str = "package";
/// How long the last output of a process may take to arrive after its end.
pub const LAST_OUTPUT: Duration = Duration::from_millis(250);
/// The longest line in the log, in bytes.
const LINE: usize = 8 * 1024;
/// The last lines of a process that explain its end, and their length.
const LAST_LINES: usize = 12;
const LAST_LINE: usize = 400;
/// How many lines a process can write at once, and then in each second.
const BURST: f64 = 500.0;
const RATE: f64 = 100.0;
/// `loader.mjs` starts each line with this byte and a letter for its level.
const MARK: char = '\u{1}';

/// Where the console of package code goes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Output {
    #[default]
    Log,
    /// The error stream of this process, without limits. For tests and tools.
    Print,
    /// For code that has the credentials of somebody else.
    Discard,
}

#[derive(Clone, Copy)]
enum Level {
    Debug,
    Info,
    Warn,
    Error,
}

/// The last errors that a process wrote, for the reason of its end.
#[derive(Clone, Default)]
pub struct LastErrors(Arc<Mutex<VecDeque<String>>>);

impl LastErrors {
    fn push(&self, text: &str) {
        let mut text = text.to_owned();
        shorten(&mut text, LAST_LINE);
        let mut lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if lines.len() == LAST_LINES {
            lines.pop_front();
        }
        lines.push_back(text);
    }
    /// Empty if the process wrote none, or if nobody may read its output.
    pub fn text(&self) -> String {
        let lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        lines.iter().cloned().collect::<Vec<_>>().join("\n")
    }
}

/// Takes the error stream of one process, which `loader.mjs` fills.
pub struct Forwarder {
    output: Output,
    package: String,
    extension: String,
    secrets: Secrets,
    line: Vec<u8>,
    cut: bool,
    allowance: f64,
    refilled: Instant,
    lossy: bool,
    last: LastErrors,
}

impl NodeOptions {
    pub fn stderr(&self) -> Stdio {
        match self.output {
            Output::Discard => Stdio::null(),
            Output::Log | Output::Print => Stdio::piped(),
        }
    }
    /// The names show who wrote a line.
    pub fn forwarder(&self, package: &str, extension: &str) -> Forwarder {
        Forwarder {
            output: self.output,
            package: package.to_owned(),
            extension: extension.to_owned(),
            secrets: Secrets::new(&self.environment),
            line: vec![],
            cut: false,
            allowance: BURST,
            refilled: Instant::now(),
            lossy: false,
            last: LastErrors::default(),
        }
    }
}

impl Forwarder {
    pub fn last_errors(&self) -> LastErrors {
        self.last.clone()
    }
    pub fn push(&mut self, mut bytes: &[u8]) {
        while let Some(end) = bytes.iter().position(|b| *b == b'\n') {
            self.extend(&bytes[..end]);
            self.end_line(Instant::now());
            bytes = &bytes[end + 1..];
        }
        self.extend(bytes);
    }
    /// The stream ended, maybe without a last line break.
    pub fn finish(mut self) {
        self.end_line(Instant::now());
    }
    /// Keep enough of a long line to find a value that starts in its limit.
    fn extend(&mut self, bytes: &[u8]) {
        let room = (LINE + self.secrets.longest()).saturating_sub(self.line.len());
        self.cut |= bytes.len() > room;
        self.line.extend_from_slice(&bytes[..bytes.len().min(room)]);
    }
    fn end_line(&mut self, now: Instant) {
        let line = std::mem::take(&mut self.line);
        let cut = std::mem::take(&mut self.cut);
        let line = String::from_utf8_lossy(&line);
        let (mark, text) = match line.strip_prefix(MARK) {
            Some(rest) => {
                let mut rest = rest.chars();
                (rest.next(), rest.as_str())
            }
            None => (None, &*line),
        };
        if mark == Some('x') {
            return self.lose();
        }
        let level = match mark {
            Some('d') => Level::Debug,
            Some('i') => Level::Info,
            Some('w') => Level::Warn,
            // Node itself writes without a mark: its warnings and its end.
            None if text.starts_with("(node:") => Level::Warn,
            _ => Level::Error,
        };
        let mut text = self.secrets.redact(&clean(text));
        if cut {
            // The end may have the start of a value.
            let known = text.len().saturating_sub(self.secrets.longest());
            shorten(&mut text, known);
        }
        if cut || text.len() > LINE {
            shorten(&mut text, LINE);
            text.push_str(" [cut]");
        }
        if text.trim().is_empty() {
            return;
        }
        if matches!(level, Level::Error) {
            self.last.push(&text);
        }
        if self.output == Output::Print {
            eprintln!("{} {}: {text}", self.package, self.extension);
            return;
        }
        let elapsed = now.saturating_duration_since(self.refilled);
        self.refilled = now;
        self.allowance = (self.allowance + elapsed.as_secs_f64() * RATE).min(BURST);
        // One report for each period of too much output.
        self.lossy &= self.allowance < BURST / 2.0;
        if self.allowance < 1.0 {
            return self.lose();
        }
        self.allowance -= 1.0;
        self.write(level, &text);
    }
    fn lose(&mut self) {
        if !std::mem::replace(&mut self.lossy, true) {
            let text = "the package writes too much output, and a part of it is not in the log";
            self.write(Level::Warn, text);
        }
    }
    fn write(&self, level: Level, text: &str) {
        let (package, extension) = (&*self.package, &*self.extension);
        match level {
            Level::Debug => tracing::debug!(target: LOG_TARGET, package, extension, "{text}"),
            Level::Info => tracing::info!(target: LOG_TARGET, package, extension, "{text}"),
            Level::Warn => tracing::warn!(target: LOG_TARGET, package, extension, "{text}"),
            Level::Error => tracing::error!(target: LOG_TARGET, package, extension, "{text}"),
        }
    }
}

fn shorten(text: &mut String, length: usize) {
    text.truncate(text.floor_char_boundary(length));
}

/// Remove colors, control characters and characters that change the order or
/// the end of a line.
fn clean(text: &str) -> String {
    let mut clean = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(char) = chars.next() {
        match char {
            '\u{1b}' => match chars.next() {
                Some('[') => {
                    chars.find(|c| ('@'..='~').contains(c));
                }
                Some(']') => {
                    chars.find(|c| matches!(c, '\u{7}' | '\\'));
                }
                _ => {}
            },
            '\t' => clean.push(char),
            '\u{61c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' => {}
            '\u{2066}'..='\u{2069}' => {}
            _ if char.is_control() => {}
            _ => clean.push(char),
        }
    }
    clean
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    /// The lines of the log after these writes of a package.
    fn logged(writes: &[&[u8]]) -> Vec<String> {
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .without_time()
            .with_writer(move || writer.clone())
            .finish();
        let options = NodeOptions {
            environment: [("KEY".into(), "secret-value".into())].into(),
            ..Default::default()
        };
        tracing::subscriber::with_default(subscriber, || {
            let mut forwarder = options.forwarder("@team/probe", "Probe");
            for bytes in writes {
                forwarder.push(bytes);
            }
            forwarder.finish();
        });
        let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        text.lines()
            .map(|line| line.trim_start().to_owned())
            .collect()
    }

    #[test]
    fn a_line_keeps_its_level_and_loses_what_can_change_the_log() {
        let lines = logged(&[
            b"\x01iplain ",
            b"text\n\n\x01w\x1b[31mred\x1b[0m\r\x07 \xe2\x80\xaeturned\n",
            b"\x01dkey secret-",
            b"value\nFATAL\n(node:1) Warning: old\n\x01elast",
        ]);
        let expected = [
            ("INFO", "plain text"),
            ("WARN", "red turned"),
            ("DEBUG", "key [KEY]"),
            ("ERROR", "FATAL"),
            ("WARN", "(node:1) Warning: old"),
            ("ERROR", "last"),
        ];
        assert_eq!(lines.len(), expected.len(), "{lines:?}");
        for (line, (level, text)) in lines.iter().zip(expected) {
            let named = r#"package="@team/probe" extension="Probe""#;
            assert!(
                line.starts_with(&format!("{level} package: {text}")),
                "{line}"
            );
            assert!(line.ends_with(named), "{line}");
        }
    }

    #[test]
    fn a_long_line_is_cut_without_a_part_of_a_value() {
        for before in LINE - 30..LINE + 5 {
            let line = format!("\x01i{}secret-value and more", "x".repeat(before));
            let lines = logged(&[line.as_bytes(), &[b'y'; 100_000], b"\n\x01inext\n"]);
            assert_eq!(lines.len(), 2);
            assert!(lines[0].len() < LINE + 200 && lines[0].contains("[cut]"));
            assert!(!lines[0].contains("secr"), "{before}");
            assert!(lines[1].contains("next"));
        }
    }

    #[test]
    fn too_many_lines_give_one_report() {
        let lines = logged(&[&b"\x01iagain\n".repeat(20_000)]);
        assert!((BURST as usize..BURST as usize + 200).contains(&lines.len()));
        let reports = lines
            .iter()
            .filter(|l| l.contains("writes too much"))
            .count();
        assert_eq!(reports, 1);
    }
}
