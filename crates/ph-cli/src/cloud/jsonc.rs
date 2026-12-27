//! JSON with comments, as the configuration of `wrangler` has it.

/// The same text as plain JSON. Spaces replace the comments and the commas at
/// an end, so a line and a column still point to the same place.
pub fn plain(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    // The place of a comma that has had nothing after it yet.
    let mut comma = None;
    // Some editors begin a file with this mark.
    let mut rest = text.strip_prefix('\u{feff}').unwrap_or(text);
    while let Some(c) = rest.chars().next() {
        let length = match c {
            '"' => string(rest),
            '/' if rest.starts_with("//") => rest.find('\n').unwrap_or(rest.len()),
            '/' if rest.starts_with("/*") => rest.find("*/").map_or(rest.len(), |at| at + 2),
            _ => c.len_utf8(),
        };
        let (part, after) = rest.split_at(length);
        rest = after;
        if part.starts_with("//") || part.starts_with("/*") {
            out.extend(part.chars().map(|c| if c == '\n' { c } else { ' ' }));
            continue;
        }
        if matches!(c, '}' | ']')
            && let Some(at) = comma
        {
            out.replace_range(at..at + 1, " ");
        }
        if !c.is_whitespace() {
            comma = (c == ',').then_some(out.len());
        }
        out.push_str(part);
    }
    out
}
/// The bytes of the string at the start of the text.
fn string(text: &str) -> usize {
    let mut escaped = false;
    let end = text.char_indices().skip(1).find(|&(_, c)| {
        let ends = c == '"' && !escaped;
        escaped = c == '\\' && !escaped;
        ends
    });
    end.map_or(text.len(), |(at, _)| at + 1)
}

#[test]
fn comments_and_last_commas_go_away_but_strings_stay() {
    let text = r#"{ // "a": 1,
  /* two
  lines */ "url": "https://a.example/*b*/", "q": "\"//,}\\", "list": [1, 2, /* end */ ],
}"#;
    let value: serde_json::Value = serde_json::from_str(&plain(text)).unwrap();
    let expected =
        serde_json::json!({"url": "https://a.example/*b*/", "q": "\"//,}\\", "list": [1, 2]});
    assert_eq!(value, expected);
    let error = serde_json::from_str::<serde_json::Value>(&plain("{\n  // no\n  \"a\": x }"));
    assert_eq!(error.unwrap_err().line(), 3);
}
