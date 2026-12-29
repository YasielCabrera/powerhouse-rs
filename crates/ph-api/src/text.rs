//! The only place that calls the parser of async-graphql. It descends once for
//! each nested bracket and has no limit that holds on every host, so measure a
//! text before it is parsed. `clippy.toml` refuses other callers. The parser of
//! `apollo-compiler` has its own limit and sees a query only after this one.
#![allow(clippy::disallowed_methods)]
use crate::weight::{PARSE_FAILED, aside, coded, refusal};
use async_graphql::{Request, ServerResult};
use async_graphql_parser::types::{ExecutableDocument, OperationType, ServiceDocument};

/// Nested `{`, `[` and `(` in one text. A debug build parses twice as many with
/// a stack of 1 MiB. The clients of TypeScript use at most 9, and the
/// introspection query of GraphiQL 10.
pub const MAX_LEVELS: usize = 64;
/// Names, numbers and signs in the text of a query. Its syntax tree takes far
/// more memory than the text.
const MAX_TOKENS: usize = 1_000_000;
/// The memory of the syntax tree for each of them, as an estimate.
const TOKEN: usize = 320;
/// So many of them do not count.
const FREE_TOKENS: usize = 5_000;

/// Parse a query once for all its readers.
pub(crate) fn parse(request: &mut Request) -> ServerResult<&ExecutableDocument> {
    if has_only_hash(request) {
        // Apollo clients know these words, and send the text from then on.
        let code = "PERSISTED_QUERY_NOT_SUPPORTED";
        return Err(refusal("PersistedQueryNotSupported", code, None));
    }
    admit(&request.query)?;
    aside(|| request.parsed_query()).map_err(|error| coded(error, PARSE_FAILED))
}
/// Whether the operation that runs is a mutation.
pub(crate) fn changes(request: &mut Request) -> bool {
    let chosen = request.operation_name.clone();
    parse(request).is_ok_and(|text| {
        let mut runs = text.operations.iter().filter(|(name, _)| {
            let named = |chosen: &String| name.is_some_and(|name| name.as_str() == chosen);
            chosen.as_ref().is_none_or(named)
        });
        runs.any(|(_, one)| one.node.ty == OperationType::Mutation)
    })
}
/// Whether the client sent the hash of a persisted query without its text. The
/// server keeps no queries.
pub(crate) fn has_only_hash(request: &Request) -> bool {
    request.query.is_empty() && request.extensions.contains_key("persistedQuery")
}
/// The memory that the syntax tree of a long query needs, before it is parsed.
pub(crate) fn weight(query: &str) -> usize {
    if query.len() <= FREE_TOKENS {
        return 0;
    }
    measure(query).tokens.saturating_sub(FREE_TOKENS) * TOKEN
}
/// Parse a query that is not a request of a client yet.
pub fn parse_query(query: &str) -> ServerResult<ExecutableDocument> {
    admit(query)?;
    aside(|| async_graphql_parser::parse_query(query))
        .map_err(|error| coded(error.into(), PARSE_FAILED))
}
/// Parse the schema of a model.
pub fn parse_schema(sdl: &str) -> anyhow::Result<ServiceDocument> {
    let size = measure(sdl);
    anyhow::ensure!(
        size.levels <= MAX_LEVELS,
        "the schema has more than {MAX_LEVELS} nested levels"
    );
    anyhow::ensure!(!size.unterminated, UNTERMINATED);
    Ok(async_graphql_parser::parse_schema(sdl)?)
}

fn admit(query: &str) -> ServerResult<()> {
    let size = measure(query);
    if size.unterminated {
        return Err(refusal(UNTERMINATED, PARSE_FAILED, None));
    }
    let problem = if size.levels > MAX_LEVELS {
        format!("Its text has more than {MAX_LEVELS} nested levels")
    } else if size.tokens > MAX_TOKENS {
        format!("Its text has more than {MAX_TOKENS} tokens")
    } else {
        return Ok(());
    };
    Err(refusal(
        format!("Query is too complex. {problem}. Send large values as variables."),
        "QUERY_TOO_COMPLEX",
        None,
    ))
}

#[derive(Default)]
struct Size {
    levels: usize,
    tokens: usize,
    unterminated: bool,
}
const UNTERMINATED: &str = "Syntax Error: Unterminated string.";
/// Measure a text up to its first problem. Strings and comments
/// must end here exactly where they end for the parser. Otherwise a string
/// could hide brackets that the parser follows.
///
/// The parser reads a `"""` without an end as an empty string, after a search
/// to the end of the text. The specification and graphql-js refuse it.
fn measure(text: &str) -> Size {
    let bytes = text.as_bytes();
    let word = |byte: u8| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-' | b'+');
    let (mut at, mut open, mut size) = (0, 0_usize, Size::default());
    while at < bytes.len() && size.levels <= MAX_LEVELS && size.tokens <= MAX_TOKENS {
        let rest = &bytes[at..];
        at += match rest[0] {
            b' ' | b'\t' | b'\r' | b'\n' | b',' => {
                at += 1;
                continue;
            }
            b'#' => rest
                .iter()
                .take_while(|b| !matches!(b, b'\r' | b'\n'))
                .count(),
            b'"' if rest.starts_with(BLOCK) => match block(rest) {
                Some(length) => length,
                None => {
                    size.unterminated = true;
                    break;
                }
            },
            b'"' => string(rest),
            b'{' | b'[' | b'(' => {
                open += 1;
                size.levels = size.levels.max(open);
                1
            }
            b'}' | b']' | b')' => {
                open = open.saturating_sub(1);
                1
            }
            byte if word(byte) => rest.iter().take_while(|b| word(**b)).count(),
            _ => 1,
        };
        size.tokens += 1;
    }
    size
}
const BLOCK: &[u8] = b"\"\"\"";
/// The length of a block string with its quotes. Its only escape is `\"""`.
fn block(text: &[u8]) -> Option<usize> {
    let mut at = BLOCK.len();
    while at < text.len() {
        let rest = &text[at..];
        if rest.starts_with(BLOCK) {
            return Some(at + BLOCK.len());
        }
        let escaped = rest[0] == b'\\' && rest[1..].starts_with(BLOCK);
        at += if escaped { 1 + BLOCK.len() } else { 1 };
    }
    None
}
/// The length of a string with its quotes. The parser goes no further than a
/// string without its end.
fn string(text: &[u8]) -> usize {
    let mut at = 1;
    while at < text.len() {
        match text[at] {
            b'\\' => at += 2,
            b'"' => return at + 1,
            _ => at += 1,
        }
    }
    text.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nested(open: &str, close: &str, levels: usize) -> String {
        format!("{{a(b:{}1{})}}", open.repeat(levels), close.repeat(levels))
    }
    fn refused(query: &str) -> bool {
        parse_query(query).is_err_and(|error| error.message.contains("nested levels"))
    }

    #[test]
    fn a_text_is_refused_by_its_levels_and_not_by_its_brackets() {
        for (open, close) in [("[", "]"), ("{a:", "}")] {
            // The field and its arguments are two levels.
            assert!(parse_query(&nested(open, close, MAX_LEVELS - 2)).is_ok());
            for levels in [MAX_LEVELS - 1, 200, 2_000, 1_000_000] {
                assert!(refused(&nested(open, close, levels)), "{open} {levels}");
                assert!(refused(&format!("{{a(b:{}", open.repeat(levels))));
            }
        }
        for open in ["{a", "{a(", "query($a:[", "{a @b(c:[", "("] {
            assert!(refused(&open.repeat(2_000)), "{open}");
        }
        assert!(parse_query(&format!("{{a(b:[{}])}}", "[1]".repeat(5_000))).is_ok());
    }

    #[test]
    fn brackets_in_strings_and_comments_do_not_count() {
        let many = "[{(".repeat(1_000);
        for value in [
            format!(r#""{many}""#),
            format!(r#""\"{many}\\""#),
            format!(r#""""{many}""""#),
            format!(r#""""a\"""{many}""""#),
            format!(r#""""{many}\\""""#),
            format!("#{many}\n1"),
            format!("#\"{many}\r1"),
        ] {
            let query = format!("{{a(b:{value})}}");
            // The parser reads `\\"""` as an escape, so this one has no end.
            let ended = !value.ends_with(r#"\\""""#);
            assert_eq!(parse_query(&query).is_ok(), ended, "{}", &query[..12]);
        }
    }

    #[test]
    fn a_string_hides_no_bracket_that_the_parser_follows() {
        let many = "[".repeat(2_000);
        for start in [
            r#""""#,
            r#""\\""#,
            r#""""""""#,
            r#""""\"""""""#,
            "#\"\n",
            "#\"\"\"\r",
        ] {
            let followed = parse_query(&format!("{{a(b:[{start} [1]])}}"));
            assert!(followed.is_ok(), "{start}");
            assert!(refused(&format!("{{a(b:[{start} {many}")), "{start}");
        }
    }

    #[test]
    fn a_block_string_needs_its_end() {
        let many = "[".repeat(2_000);
        for value in [
            r#"""" a""#.to_owned(),
            r#""""\\""""""#.to_owned(),
            r#""""\" "\"""#.to_owned(),
            format!(r#"""" a" {many}"#),
            // Each of these would be a search through the whole text.
            r#""\"""" " "#.repeat(100_000),
        ] {
            let error = parse_query(&format!("{{a(b:[{value}])}}")).unwrap_err();
            assert_eq!(error.message, UNTERMINATED);
        }
        assert!(parse_schema("\"\"\" a\" type Query { a: Int }").is_err());
    }

    #[test]
    fn a_schema_has_the_same_limit() {
        let schema = |levels: usize| {
            format!(
                "type Query {{ a: {}Int{} }}",
                "[".repeat(levels),
                "]".repeat(levels)
            )
        };
        assert!(parse_schema(&schema(MAX_LEVELS - 1)).is_ok());
        assert!(parse_schema(&schema(2_000)).is_err());
    }
}
