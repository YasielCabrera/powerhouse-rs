//! Error texts for a log or a status, which more people read than the data.

const LONGEST: usize = 500;
const LONGEST_ENTRY: usize = 8_000;
/// Serde quotes the value that it refused after these words.
const VALUES: &[&str] = &[
    "string",
    "integer",
    "boolean",
    "character",
    "floating point",
    "unknown variant",
    "unknown field",
];
const SECRETS: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "key",
    "signature",
    "authorization",
];

/// The causes of an error, without credentials, query strings and values of
/// documents.
pub fn reason(error: &anyhow::Error) -> String {
    redact(&format!("{error:#}"))
}

/// Remove what an operator does not need for the diagnosis: users, queries and
/// fragments of URLs, tokens, refused JSON values and the text of a reducer.
pub fn redact(text: &str) -> String {
    clean(text, LONGEST, false)
}
/// The same for an entry of a log. It can be longer and have several lines.
pub fn redact_entry(text: &str) -> String {
    clean(text, LONGEST_ENTRY, true)
}
fn clean(text: &str, longest: usize, lines: bool) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(next) = rest.chars().next() {
        if out.len() >= longest {
            out.push('…');
            break;
        }
        if let Some((safe, after)) = secret(&out, rest) {
            out.push_str(&safe);
            rest = after;
            continue;
        }
        let kept = !next.is_control() || lines && next == '\n';
        out.push(if kept { next } else { ' ' });
        rest = &rest[next.len_utf8()..];
    }
    out
}

/// What replaces the start of the text, and the text after it.
fn secret<'a>(before: &str, text: &'a str) -> Option<(String, &'a str)> {
    let hidden = |kept: &str, after| Some((format!("{kept}…"), after));
    let word = &text[..end(text, |c| c.is_alphanumeric() || "_-+.".contains(c))];
    let after = &text[word.len()..];

    if word.is_empty() {
        if text.starts_with("{\"") || text.starts_with("[{") || text.starts_with("[\"") {
            let last = text.rfind(['}', ']']).map_or(text.len(), |at| at + 1);
            return hidden("", &text[last..]);
        }
        if let Some(query) = text.strip_prefix('?') {
            let length = end(query, in_url);
            if query[..length].contains('=') {
                return hidden("?", &query[length..]);
            }
        }
        let quote = text.chars().next().filter(|c| "\"`".contains(*c))?;
        let value = before.strip_suffix(' ')?;
        if VALUES.iter().any(|kind| value.ends_with(kind)) {
            return hidden("", &text[1 + quoted(&text[1..], quote)..]);
        }
        return None;
    }
    if let Some(address) = after.strip_prefix("://") {
        let length = end(address, in_url);
        return Some((
            format!("{word}://{}", public(&address[..length])),
            &address[length..],
        ));
    }
    if word == "ReducerError" && after.starts_with(": ") {
        return hidden("ReducerError: ", "");
    }
    if word.starts_with("eyJ") && word.len() >= 20 {
        return hidden("", after);
    }
    let name = word.to_ascii_lowercase();
    if ["bearer", "basic"].contains(&name.as_str()) {
        let token = after.trim_start();
        let length = end(token, |c| !c.is_whitespace() && !"\"'`,;".contains(c));
        let value = &token[..length];
        if value.len() >= 20 || value.contains(|c: char| !c.is_alphabetic()) {
            return hidden(&format!("{word} "), &token[length..]);
        }
    }
    let named = SECRETS.iter().any(|secret| name.ends_with(secret));
    let value = after.strip_prefix('=').or_else(|| {
        let header = name == "authorization" || name == "cookie";
        // After a colon a plain word is a part of the sentence.
        let value = after.strip_prefix(':')?;
        let word = &value.trim_start()[..end(value.trim_start(), char::is_alphabetic)];
        let next = value.trim_start()[word.len()..].chars().next();
        (header || next.is_some_and(|c| c.is_ascii_digit() || "\"'".contains(c))).then_some(value)
    });
    if let Some(value) = value.filter(|_| named || name == "cookie") {
        let value = value.trim_start();
        let length = match value.chars().next() {
            Some(quote @ ('"' | '\'')) => 1 + quoted(&value[1..], quote),
            // A header has a scheme before its value.
            _ if after.starts_with(':') && ["authorization", "cookie"].contains(&name.as_str()) => {
                end(value, |c| !c.is_control())
            }
            _ => end(value, |c| !c.is_whitespace() && !",;&)".contains(c)),
        };
        return hidden(&format!("{word}{}", &after[..1]), &value[length..]);
    }
    // The rest of the word cannot start another one.
    Some((word.to_owned(), after))
}

fn end(text: &str, part: impl Fn(char) -> bool) -> usize {
    text.find(|c| !part(c)).unwrap_or(text.len())
}
fn in_url(c: char) -> bool {
    !c.is_whitespace() && !"\"'`<>()".contains(c)
}
/// The length up to and with the closing quote.
fn quoted(text: &str, quote: char) -> usize {
    let mut escaped = false;
    for (at, c) in text.char_indices() {
        if c == quote && !escaped {
            return at + 1;
        }
        escaped = c == '\\' && !escaped;
    }
    text.len()
}
/// The host and the path. Without a clear host nothing is left, because a
/// password can contain the marks that end a host.
fn public(address: &str) -> String {
    let host = &address[..end(address, |c| !"/?#".contains(c))];
    let path = &address[host.len()..];
    let place = host.rsplit_once('@').map_or(host, |(_, place)| place);
    let port = place.rsplit(']').next().unwrap_or(place);
    let port = port.split_once(':').map_or("", |(_, port)| port);
    let port = port.trim_end_matches([':', ',', '.', ';']);
    if port.contains(|c: char| !c.is_ascii_digit()) {
        return "…".into();
    }
    format!("{place}{}", &path[..end(path, |c| !"?#".contains(c))])
}

#[cfg(test)]
mod tests {
    use super::{redact, redact_entry};

    #[test]
    fn a_reason_keeps_the_cause_and_loses_the_secrets() {
        for (text, expected) in [
            (
                "exchange: GraphQL HTTP 503 Service Unavailable",
                "exchange: GraphQL HTTP 503 Service Unavailable",
            ),
            (
                "error sending request for url (https://ann:pw@office.example:4001/graphql/r?token=abc#x): connection refused",
                "error sending request for url (https://office.example:4001/graphql/r): connection refused",
            ),
            ("postgres://ann:p/w@db/main failed", "postgres://… failed"),
            ("postgres://ann:p?w@db/main failed", "postgres://… failed"),
            (
                "http://[::1]:4001/r: refused",
                "http://[::1]:4001/r: refused",
            ),
            ("GET /files/a?sig=abc failed", "GET /files/a?… failed"),
            ("sent Bearer abc.def-1, refused", "sent Bearer …, refused"),
            ("the bearer token expired", "the bearer token expired"),
            (
                "jwt eyJhbGciOiJFUzI1NiJ9.eyJpc3MiOiJhIn0.c2ln: expired",
                "jwt …: expired",
            ),
            ("Authorization: Digest abc", "Authorization:…"),
            ("password='a b' host=db", "password=… host=db"),
            ("PH_API_TOKEN=abc is old", "PH_API_TOKEN=… is old"),
            ("invalid token: expired", "invalid token: expired"),
            ("x-api-key: ab12cd refused", "x-api-key:… refused"),
            (
                r#"invalid type: string "my \"private\" note", expected u64"#,
                "invalid type: string …, expected u64",
            ),
            (
                "unknown variant `private`, expected `a` or `b`",
                "unknown variant …, expected `a` or `b`",
            ),
            ("missing field `id`", "missing field `id`"),
            (r#"refused {"title":"private"} now"#, "refused … now"),
            (
                "job: ReducerError: \"private\" is taken",
                "job: ReducerError: …",
            ),
            ("two\nlines", "two lines"),
        ] {
            assert_eq!(redact(text), expected);
        }
        let long = redact(&"é ".repeat(1000));
        assert!(long.len() < 520 && long.ends_with('…'));
        let entry = redact_entry(&format!(
            "two\nlines\t{}Bearer abc.def-1",
            "é ".repeat(1000)
        ));
        assert!(entry.starts_with("two\nlines é") && entry.ends_with("é Bearer …"));
    }
}
