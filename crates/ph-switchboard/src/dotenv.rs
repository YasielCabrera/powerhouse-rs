//! The `.env` file of a project, read as the TypeScript server reads it.
use anyhow::{Context, Result, bail};
use regex::{Captures, Regex};
use std::{collections::BTreeMap, io::ErrorKind, path::Path};

/// Load `folder/.env` into this process, so that every later reader sees one
/// environment. A variable that the shell set keeps its value, and
/// `PH_NO_DOTENV=1` turns the file off. Returns the names that the file set.
///
/// # Safety
///
/// Changing the environment is a data race when another thread reads it. Call
/// this from `main` before the async runtime or any other thread starts.
pub unsafe fn load(folder: &Path) -> Result<Vec<String>> {
    let path = folder.join(".env");
    let mut names = vec![];
    for (name, value) in read(folder)? {
        if std::env::var_os(&name).is_some() {
            continue;
        }
        if value.contains('\0') {
            bail!("{} has a NUL byte in {name}", path.display());
        }
        // SAFETY: the caller promises that no other thread runs yet. The
        // parser accepts only names of letters, digits, `_`, `.` and `-`.
        unsafe { std::env::set_var(&name, value) };
        names.push(name);
    }
    Ok(names)
}

/// What `folder/.env` sets, without a change to this process.
pub fn read(folder: &Path) -> Result<BTreeMap<String, String>> {
    let off = std::env::var("PH_NO_DOTENV")
        .is_ok_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true"));
    if off {
        return Ok(BTreeMap::new());
    }
    let path = folder.join(".env");
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        // A link without a target is a mistake, such as a missing mount.
        Err(e) if e.kind() == ErrorKind::NotFound && !path.is_symlink() => {
            return Ok(BTreeMap::new());
        }
        // A Python virtual environment often has this name.
        Err(_) if path.is_dir() => return Ok(BTreeMap::new()),
        // The file can hold the access policy. Never start without it.
        Err(e) => return Err(e).with_context(|| format!("could not read {}", path.display())),
    };
    Ok(parse(&String::from_utf8_lossy(&bytes)))
}

/// Read one variable. An empty value counts as not set.
pub fn variable(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// The rules of the `dotenv` 16 package, which the TypeScript server uses.
/// Its expressions are kept as they are, so that both servers read the same
/// value from quotes, comments, `export` and multi-line text.
pub fn parse(text: &str) -> BTreeMap<String, String> {
    let line = Regex::new(
        r#"(?m)^\s*(?:export\s+)?([0-9A-Za-z_.-]+)(?:\s*=\s*?|:\s+?)(\s*'(?:\\'|[^'])*'|\s*"(?:\\"|[^"])*"|\s*`(?:\\`|[^`])*`|[^#\r\n]+)?\s*(?:#.*)?$"#,
    )
    .expect("fixed expression");
    let text = text.trim_start_matches('\u{feff}').replace("\r\n", "\n");
    line.captures_iter(&text.replace('\r', "\n"))
        .map(|found| (found[1].to_owned(), value(&found)))
        .collect()
}

fn value(found: &Captures<'_>) -> String {
    let raw = found.get(2).map_or("", |m| m.as_str()).trim();
    let quote = raw.chars().next().filter(|c| "'\"`".contains(*c));
    let inner = quote.and_then(|q| raw.strip_prefix(q)?.strip_suffix(q));
    let text = inner.unwrap_or(raw);
    if quote == Some('"') {
        text.replace("\\n", "\n").replace("\\r", "\r")
    } else {
        text.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The expected values come from `dotenv` 16.
    #[test]
    fn values_match_the_typescript_reader() {
        let text = concat!(
            "\u{feff}AUTH_ENABLED=true # keep this on\r\n",
            "export ADMINS = 0xaa,0xbb  \n",
            "YAML: value\n",
            "EMPTY=\n",
            "SINGLE='a # b $HOME \\n'\n",
            "DOUBLE=\"line\\nnext\" # comment\n",
            "TICKS=`it's \"both\"`\n",
            "MULTI=\"first\nsecond\"\n",
            "JSON={\"default\":{\"interval\":25}}\n",
            "HASH=abc#def\n",
            "OPEN='unclosed\n",
            "# COMMENTED=yes\n",
            "not a setting\n",
            "EMPTY=last\n",
        );
        let expected = [
            ("ADMINS", "0xaa,0xbb"),
            ("AUTH_ENABLED", "true"),
            ("DOUBLE", "line\nnext"),
            ("EMPTY", "last"),
            ("HASH", "abc"),
            ("JSON", "{\"default\":{\"interval\":25}}"),
            ("MULTI", "first\nsecond"),
            ("OPEN", "'unclosed"),
            ("SINGLE", "a # b $HOME \\n"),
            ("TICKS", "it's \"both\""),
            ("YAML", "value"),
        ];
        let found = parse(text);
        let found: Vec<_> = found
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        assert_eq!(found, expected);
    }
}
