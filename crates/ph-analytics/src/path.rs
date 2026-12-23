//! Dimension and currency filters preserve escaped separators.
fn split(s: &str, separator: char) -> Vec<&str> {
    let mut parts = vec![];
    let mut start = 0;
    let mut escaped = false;
    for (i, c) in s.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if c == '\\' {
            escaped = true
        } else if c == separator {
            parts.push(&s[start..i]);
            start = i + c.len_utf8()
        }
    }
    parts.push(&s[start..]);
    parts
}
pub(crate) fn selected(path: &str, select: &str) -> bool {
    let values = split(path.trim_end_matches('/'), '/');
    split(select.trim_end_matches('/'), '/')
        .iter()
        .enumerate()
        .all(|(i, selector)| {
            let Some(v) = values.get(i) else { return false };
            let filters = split(selector, ':');
            let parts = split(v, ':');
            (filters[0] == "*" || split(filters[0], ',').contains(&parts[0]))
                && filters.get(1).is_none_or(|groups| {
                    *groups == "*" || parts.get(1).is_some_and(|p| split(groups, ',').contains(p))
                })
        })
}
/// What every path that this selects begins with.
pub(crate) fn fixed(select: &str) -> &str {
    let select = select.trim_end_matches('/');
    match select.find(['*', ',']) {
        // Another name of the list can be in this place.
        Some(open) => &select[..select[..open].rfind(['/', ':']).map_or(0, |i| i + 1)],
        None => select,
    }
}
pub(crate) fn reduce(path: &str, lod: usize) -> String {
    let parts = split(path.trim_end_matches('/'), '/');
    parts
        .into_iter()
        .chain(std::iter::repeat("*"))
        .take(lod)
        .collect::<Vec<_>>()
        .join("/")
}
#[test]
fn escaped_paths() {
    assert!(selected(r"a\/b/n\,1/main", r"a\/b/n\,1,n2"));
    assert_eq!(reduce(r"a\/b/n", 3), r"a\/b/n/*");
    assert!(!selected("ops/data", "op"));
    assert!(selected("ops/team:blue", "ops/*:blue"));
    for (select, start) in [
        ("ops/team/", "ops/team"),
        ("ops/a,b/c", "ops/"),
        ("a,b", ""),
        ("ops/a:*", "ops/a:"),
        (r"a\/b/n\,1", r"a\/b/"),
    ] {
        assert_eq!(fixed(select), start);
    }
}
