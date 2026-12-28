//! `@equals(value: v)` of a field. TypeScript checks the text of the field with
//! the regular expression `/^v$/`. A Rust model can only declare a pattern that
//! one text matches, so it needs no regular expressions. The package of a
//! TypeScript model checks any other pattern itself.
use crate::Value;

/// The pattern that a field declares.
pub(crate) fn pattern(field: &Value) -> Option<&str> {
    let mut directives = field["directives"].as_array()?.iter();
    let equals = directives.find(|directive| directive["name"] == "equals")?;
    let mut arguments = equals["arguments"].as_array()?.iter();
    arguments.find(|argument| argument["name"] == "value")?["value"].as_str()
}

/// The only text that matches the pattern, or `None` if there can be others.
pub(crate) fn only_text(pattern: &str) -> Option<String> {
    // TypeScript replaces these before it reads the pattern.
    if ["$$", "$&", "$`", "$'"].iter().any(|t| pattern.contains(t)) {
        return None;
    }
    let mut text = String::new();
    let mut chars = pattern.chars();
    while let Some(char) = chars.next() {
        text.push(match char {
            '\\' => chars.next().filter(char::is_ascii_punctuation)?,
            '^' | '$' | '.' | '*' | '+' | '?' | '(' | ')' | '[' | ']' | '{' | '}' | '|' | '/'
            | '\n' | '\r' | '\u{2028}' | '\u{2029}' => return None,
            char => char,
        });
    }
    Some(text)
}

/// The pattern of the field, if this value has another text.
pub(crate) fn refused<'a>(field: &'a Value, value: &Value) -> Option<&'a str> {
    let pattern = pattern(field)?;
    let text = only_text(pattern)?;
    let given = match value {
        Value::String(given) => given.clone(),
        // The default of an `ID`, which GraphQL turns into a text.
        Value::Number(given) => given.to_string(),
        _ => return None,
    };
    // Zod trims a URL before it looks at the pattern.
    let given = match field["type"]["name"] == "URL" {
        true => given.trim_matches(is_js_space),
        false => &given,
    };
    (given != text).then_some(pattern)
}
fn is_js_space(char: char) -> bool {
    char == '\u{feff}' || (char.is_whitespace() && char != '\u{85}')
}

#[cfg(test)]
mod tests {
    use super::only_text;

    #[test]
    fn a_pattern_has_one_text_or_several() {
        for (pattern, text) in [
            ("", ""),
            ("draft", "draft"),
            (r"1\.0 \(beta\)", "1.0 (beta)"),
            (r"a\/b\\", r"a/b\"),
            (r"\$5", "$5"),
            ("Ж𝒳 ", "Ж𝒳 "),
        ] {
            assert_eq!(only_text(pattern).as_deref(), Some(text), "{pattern}");
        }
        for pattern in [
            "1.0", "a|b", r"\d", r"\", "a/b", "$5", r"\$$", r"\$&", "a\nb", "a]",
        ] {
            assert_eq!(only_text(pattern), None, "{pattern}");
        }
    }
}
