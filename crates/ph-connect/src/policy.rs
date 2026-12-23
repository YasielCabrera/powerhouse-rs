//! The Content-Security-Policy of the pages of a site.
use anyhow::{Context, Result, bail, ensure};
use axum::http::HeaderValue;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// The rules of the TypeScript build, WebAssembly and framing. Images, frames
/// and connections have no limit, because a user can add any remote drive.
const DEFAULT: &[(&str, &[&str])] = &[
    (
        "script-src",
        &["'self'", "'unsafe-eval'", "'wasm-unsafe-eval'"],
    ),
    ("worker-src", &["'self'", "blob:"]),
    ("object-src", &["'none'"]),
    ("base-uri", &["'self'"]),
    (FRAMING, &["'self'"]),
];
/// A browser accepts this rule only from a header.
const FRAMING: &str = "frame-ancestors";
const TAG: &str = "<meta data-ph-policy ";

/// The header for one page. An object adds sources to the default, a text
/// replaces it and `false` turns it off.
pub(crate) fn header(html: &str, change: &Value) -> Result<Option<HeaderValue>> {
    let text = match change {
        Value::Bool(false) => return Ok(None),
        Value::String(text) => {
            ensure!(
                !text.trim().is_empty(),
                "the policy is empty. Use false to send none"
            );
            text.trim().into()
        }
        _ => join(&rules(html, change)?),
    };
    let value = HeaderValue::from_str(&text)
        .context("the policy has a line break or another control character")?;
    Ok(Some(value))
}

/// A page for a server that cannot send the header.
pub fn protect(html: &str) -> Result<String> {
    let mut html = strip(html);
    let mut rules = rules(&html, &Value::Null)?;
    rules.retain(|(name, _)| name != FRAMING);
    let tag = format!(
        "{TAG}http-equiv=\"Content-Security-Policy\" content=\"{}\">",
        join(&rules)
    );
    // It applies only to what follows. The character set stays first.
    let at = ["<meta charset", "<head"]
        .iter()
        .find_map(|start| after(&html, start))
        .context("the page has no head")?;
    html.insert_str(at, &tag);
    Ok(html)
}

/// A page without the tag. The header takes its place, and both would apply.
pub(crate) fn strip(html: &str) -> String {
    let mut html = html.to_owned();
    if let (Some(start), Some(end)) = (html.find(TAG), after(&html, TAG)) {
        html.replace_range(start..end, "");
    }
    html
}

pub(crate) fn after(html: &str, tag: &str) -> Option<usize> {
    let start = html.to_ascii_lowercase().find(tag)?;
    Some(start + html[start..].find('>')? + 1)
}

type Rules = Vec<(String, Vec<String>)>;

fn rules(html: &str, change: &Value) -> Result<Rules> {
    let mut rules: Rules = DEFAULT
        .iter()
        .map(|(name, sources)| {
            (
                name.to_string(),
                sources.iter().map(|s| s.to_string()).collect(),
            )
        })
        .collect();
    let scripts = &mut rules[0].1;
    scripts.extend(inline(html));
    let change = match change {
        Value::Null => return Ok(rules),
        Value::Object(change) => change,
        _ => bail!("use an object with the sources to add, a text with a whole policy, or false"),
    };
    for (name, added) in change {
        ensure!(
            !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'-'),
            "{name} is not the name of a rule"
        );
        let added: Vec<&str> = match added {
            Value::String(text) => text.split_whitespace().collect(),
            Value::Array(list) => list
                .iter()
                .map(|v| {
                    v.as_str()
                        .with_context(|| format!("{name} must list texts"))
                })
                .collect::<Result<_>>()?,
            _ => bail!("{name} must be a list of sources"),
        };
        for source in &added {
            ensure!(
                !source.is_empty()
                    && source
                        .bytes()
                        .all(|b| b.is_ascii_graphic() && !b";,".contains(&b)),
                "{name} has an invalid source {source:?}"
            );
            ensure!(
                *source != "'none'",
                "{name} cannot add 'none'. Replace the policy with a text instead"
            );
        }
        let at = rules.iter().position(|(known, _)| known == name);
        let at = at.unwrap_or_else(|| {
            rules.push((name.clone(), vec![]));
            rules.len() - 1
        });
        let sources = &mut rules[at].1;
        // A browser ignores 'unsafe-inline' next to a digest, and 'none' next
        // to another source.
        let any = added.contains(&"'unsafe-inline'");
        sources
            .retain(|s| !(any && s.starts_with("'sha256-") || !added.is_empty() && s == "'none'"));
        for source in added {
            if !sources.iter().any(|s| s == source) {
                sources.push(source.into());
            }
        }
    }
    Ok(rules)
}

fn join(rules: &Rules) -> String {
    let rule = |(name, sources): &(String, Vec<String>)| {
        let mut words = vec![&**name];
        words.extend(sources.iter().map(|s| &**s));
        words.join(" ")
    };
    rules.iter().map(rule).collect::<Vec<_>>().join("; ")
}

/// The digests that permit the scripts inside this page and no other ones.
fn inline(html: &str) -> Vec<String> {
    // The parser of a browser reads CRLF as LF.
    let html = html.replace("\r\n", "\n");
    let lower = html.to_ascii_lowercase();
    let mut found = vec![];
    let mut at = 0;
    while let Some(start) = lower[at..].find("<script").map(|n| at + n) {
        let Some(open) = lower[start..].find('>').map(|n| start + n + 1) else {
            break;
        };
        let end = lower[open..]
            .find("</script")
            .map_or(html.len(), |n| open + n);
        if open < end {
            let digest = STANDARD.encode(Sha256::digest(&html[open..end]));
            found.push(format!("'sha256-{digest}'"));
        }
        at = end;
    }
    found
}
