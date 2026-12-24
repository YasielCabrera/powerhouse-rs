//! The token that the usual npm configuration has for a registry.
use anyhow::{Context, Result};
use std::{
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
};
use url::Url;
use zeroize::Zeroizing;

/// The npm configuration of this folder, and the one of the user.
pub fn files(folder: &Path) -> Vec<PathBuf> {
    [Some(folder.join(".npmrc")), user()]
        .into_iter()
        .flatten()
        .filter(|path| path.is_file())
        .collect()
}

/// The npm configuration of the user, which can be absent.
pub fn user() -> Option<PathBuf> {
    ["NPM_CONFIG_USERCONFIG", "npm_config_userconfig"]
        .iter()
        .find_map(std::env::var_os)
        .map(PathBuf::from)
        .or_else(|| Some(std::env::home_dir()?.join(".npmrc")))
}

/// Set the token of a registry and keep all other lines. Only the user can
/// read the file after it, as npm does it.
pub fn save(file: &Path, registry: &Url, token: &str) -> Result<()> {
    // The file can be a link to another place.
    let file = &match dunce::canonicalize(file) {
        Ok(real) => real,
        Err(error) if error.kind() == ErrorKind::NotFound => std::path::absolute(file)?,
        Err(error) => return Err(error).with_context(|| format!("read {}", file.display())),
    };
    let text = match std::fs::read_to_string(file) {
        Ok(text) => Zeroizing::new(text),
        Err(error) if error.kind() == ErrorKind::NotFound => Zeroizing::default(),
        Err(error) => return Err(error).with_context(|| format!("read {}", file.display())),
    };
    let key = format!("{}:_authToken", scope(registry));
    let others = text.lines().filter(|line| {
        let name = entry(line).map(|(name, _)| name);
        name != Some(key.as_str())
    });
    let mut next = Zeroizing::new(String::with_capacity(
        text.len() + key.len() + token.len() + 3,
    ));
    for line in others {
        next.push_str(line);
        next.push('\n');
    }
    next.push_str(&format!("{key}="));
    next.push_str(token);
    next.push('\n');
    let folder = file.parent().context("missing folder")?;
    std::fs::create_dir_all(folder)?;
    // A temporary file has the right permissions from the start.
    let mut temporary = ph_identity::private::temporary_in(folder)?;
    temporary.write_all(next.as_bytes())?;
    temporary.as_file().sync_all()?;
    temporary.persist(file)?;
    Ok(())
}

/// npm names a registry without its scheme, and a token of a folder also
/// applies to the folders below it.
pub fn token(files: &[PathBuf], registry: &Url) -> Result<Option<Zeroizing<String>>> {
    let texts = files
        .iter()
        .map(|file| {
            let text = std::fs::read_to_string(file)
                .with_context(|| format!("read {}", file.display()))?;
            Ok(Zeroizing::new(text))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut place = scope(registry);
    loop {
        let key = format!("{place}:_authToken");
        let found = texts.iter().find_map(|text| value(text, &key));
        if let Some(found) = found {
            return expand(&found, |name| std::env::var(name).ok()).map(Some);
        }
        // The next folder above, and at last the host alone.
        let folder = place.trim_end_matches('/');
        match folder.rfind('/') {
            Some(end) if end > 1 => place = folder[..=end].to_owned(),
            _ => return Ok(None),
        }
    }
}

/// All settings of a file with their values as npm reads them. A value with
/// a variable that is not set stays as it is.
pub fn entries(file: &Path) -> Result<Vec<(String, Zeroizing<String>)>> {
    let text = match std::fs::read_to_string(file) {
        Ok(text) => Zeroizing::new(text),
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(vec![]),
        Err(error) => return Err(error).with_context(|| format!("read {}", file.display())),
    };
    let entries = text.lines().filter_map(|line| {
        let (key, value) = entry(line)?;
        let value = expand(value, |name| std::env::var(name).ok())
            .unwrap_or_else(|_| Zeroizing::new(value.to_owned()));
        Some((key.to_owned(), value))
    });
    Ok(entries.collect())
}
fn entry(line: &str) -> Option<(&str, &str)> {
    let line = line.trim();
    let (key, value) = line.split_once('=')?;
    let comment = line.starts_with([';', '#']);
    (!comment).then(|| (key.trim(), value.trim().trim_matches(['"', '\''])))
}

/// `//host:port/path/`, as the keys of npm start.
pub fn scope(registry: &Url) -> String {
    let url = registry.as_str();
    let start = url.find("//").unwrap_or_default();
    format!("{}/", url[start..].trim_end_matches('/'))
}

fn value(text: &str, key: &str) -> Option<Zeroizing<String>> {
    // The last one wins, as in npm.
    let mut entries = text.lines().filter_map(entry);
    let found = entries.rfind(|(name, _)| *name == key);
    found.map(|(_, value)| Zeroizing::new(value.to_owned()))
}

/// npm replaces `${NAME}` by the variable. `${NAME?}` can be absent.
fn expand(text: &str, read: impl Fn(&str) -> Option<String>) -> Result<Zeroizing<String>> {
    let mut out = Zeroizing::new(String::with_capacity(text.len()));
    let mut rest = text;
    while let Some((before, after)) = rest.split_once("${") {
        let (name, after) = after
            .split_once('}')
            .context("the registry token in the npm configuration has an open ${")?;
        let value = match name.strip_suffix('?') {
            Some(name) => read(name).unwrap_or_default(),
            None => read(name).with_context(|| {
                format!(
                    "the npm configuration takes the registry token from {name}, but {name} is not set"
                )
            })?,
        };
        let value = Zeroizing::new(value);
        out.push_str(before);
        out.push_str(&value);
        rest = after;
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_nearest_token_of_the_registry_applies() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let [project, user] = ["project", "user"].map(|name| folder.path().join(name));
        std::fs::write(&project, "//npm.test/:_authToken = \"host\"\n")?;
        std::fs::write(
            &user,
            "; //npm.test/team/:_authToken=comment\n//npm.test/team/:_authToken=old\n//npm.test/team/:_authToken=team\n//npm.test:8443/:_authToken=port\n",
        )?;
        let files = [project, user];
        for (url, expected) in [
            ("https://npm.test/", Some("host")),
            ("https://npm.test/other/", Some("host")),
            ("https://npm.test/team/", Some("team")),
            ("https://npm.test/team/deep/", Some("team")),
            ("https://npm.test:8443/team/", Some("port")),
            ("https://test/", None),
        ] {
            let token = token(&files, &Url::parse(url)?)?;
            assert_eq!(token.as_ref().map(|t| t.as_str()), expected, "{url}");
        }
        Ok(())
    }

    #[test]
    fn a_variable_with_a_question_mark_can_be_absent() -> Result<()> {
        let read = |name: &str| (name == "SET").then(|| "token".to_owned());
        assert_eq!(&**expand("${SET?}", read)?, "token");
        assert_eq!(&**expand("a${UNSET?}b", read)?, "ab");
        assert!(expand("${UNSET}", read).is_err());
        Ok(())
    }

    #[test]
    fn a_saved_token_replaces_the_one_of_its_registry() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let file = folder.path().join("npmrc");
        let registry = Url::parse("https://npm.test/team")?;
        save(&file, &registry, "first")?;
        let before = "registry=https://other.test/\n; a note\n//npm.test/team/:_authToken = old\n//npm.test/:_authToken=host\n";
        std::fs::write(&file, before)?;
        save(&file, &registry, "second")?;
        assert_eq!(
            std::fs::read_to_string(&file)?,
            "registry=https://other.test/\n; a note\n//npm.test/:_authToken=host\n//npm.test/team/:_authToken=second\n"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&file)?.permissions().mode() & 0o077, 0);
        }
        assert_eq!(ph_identity::private::exposed(&file, "the token"), None);
        Ok(())
    }

    #[test]
    fn a_token_can_come_from_a_variable() -> Result<()> {
        let read = |name: &str| (name == "TEAM").then(|| "secret".to_owned());
        assert_eq!(expand("a-${TEAM}-b", read)?.as_str(), "a-secret-b");
        let missing = expand("${OTHER}", read).unwrap_err().to_string();
        assert!(missing.contains("OTHER is not set"), "{missing}");
        Ok(())
    }
}
