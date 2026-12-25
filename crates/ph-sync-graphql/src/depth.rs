//! Read a page of a peer that has more levels than the parser accepts.
use serde_json::{Result, Value};

/// The parser refuses a text with more lists and objects in each other.
const PARSED: usize = 127;

/// Parse a page. Only the input of an action can have any number of levels, and
/// nine others are around it. What is too deep for the parser becomes `null`.
/// The input still has 118 levels then, and no store takes so many. The
/// operation is therefore never applied, and only its document waits for it.
pub(crate) fn parse_page(bytes: &[u8]) -> Result<Value> {
    serde_json::from_slice(bytes).or_else(|error| match cut(bytes) {
        Some(bytes) => serde_json::from_slice(&bytes),
        None => Err(error),
    })
}
/// Replace each list and object below the last level that can be parsed. There
/// is no result if the text has none.
fn cut(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut kept = Vec::with_capacity(bytes.len());
    let (mut level, mut text, mut escaped, mut found) = (0_usize, false, false, false);
    for &byte in bytes {
        let inside = level > PARSED;
        if text {
            (text, escaped) = (escaped || byte != b'"', !escaped && byte == b'\\');
        } else {
            match byte {
                b'"' => text = true,
                b'[' | b'{' => {
                    level += 1;
                    if level == PARSED + 1 {
                        kept.extend_from_slice(b"null");
                        found = true;
                    }
                }
                b']' | b'}' => level = level.saturating_sub(1),
                _ => {}
            }
        }
        if !inside && level <= PARSED {
            kept.push(byte);
        }
    }
    found.then_some(kept)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn page(levels: usize) -> String {
        let deep = format!(
            "{}{}",
            r#"{"a\"]":["#.repeat(levels / 2),
            "]}".repeat(levels / 2)
        );
        format!(r#"[{deep},"[{{\\\"",{{"next":[1]}}]"#)
    }
    #[test]
    fn only_what_is_too_deep_is_cut() -> Result<()> {
        let deepest = page(PARSED - 1);
        assert!(cut(deepest.as_bytes()).is_none());
        assert_eq!(
            parse_page(deepest.as_bytes())?,
            serde_json::from_str::<Value>(&deepest)?
        );
        for levels in [PARSED + 1, 100_000] {
            let page = parse_page(page(levels).as_bytes())?;
            assert_eq!(page[1], "[{\\\"");
            assert_eq!(page[2], json!({"next":[1]}));
            let (mut inner, mut levels) = (&page[0], 1);
            while let Some(next) = inner.get(0).or_else(|| inner.get("a\"]")) {
                (inner, levels) = (next, levels + 1);
            }
            assert_eq!((inner, levels), (&Value::Null, PARSED));
        }
        assert!(parse_page(b"[1").is_err());
        Ok(())
    }
}
