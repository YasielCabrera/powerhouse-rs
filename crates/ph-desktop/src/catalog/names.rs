//! The order of names. Connect uses `localeCompare` of the browser, which puts
//! signs before digits and digits before letters, and looks at accents and
//! capital letters only when the rest is the same.
use std::cmp::Ordering;
use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};

/// Signs in the order of the Unicode collation.
const SIGNS: &str = "_-,;:!?.'\"()[]{}@*/\\&#%`^+<=>|~$";

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct NameKey {
    letters: Vec<(u8, u32)>,
    accents: Vec<char>,
    /// True for a capital letter, which comes after the small one.
    capitals: Vec<bool>,
}
pub(crate) fn key(name: &str) -> NameKey {
    let (accents, letters): (Vec<char>, Vec<char>) =
        name.nfd().partition(|c| is_combining_mark(*c));
    let place = |c: char| match SIGNS.chars().position(|sign| sign == c) {
        _ if c.is_whitespace() => (0, 0),
        Some(place) => (1, place as u32),
        None if c.is_numeric() => (3, c as u32),
        None if c.is_alphabetic() => (4, c as u32),
        None => (2, c as u32),
    };
    NameKey {
        capitals: letters.iter().map(|c| c.is_uppercase()).collect(),
        letters: letters
            .into_iter()
            .flat_map(char::to_lowercase)
            .map(place)
            .collect(),
        accents,
    }
}
pub(crate) fn compare(a: &str, b: &str) -> Ordering {
    key(a).cmp(&key(b))
}

/// The name of a copy next to the others, as Connect chooses it.
pub(crate) fn copy<'a>(name: &str, others: impl IntoIterator<Item = &'a str>) -> String {
    let mut taken = false;
    let mut last = 0;
    for other in others {
        taken |= other == name;
        let end = other.strip_prefix(name);
        let Some(end) = end.and_then(|end| end.strip_prefix(" (copy)")) else {
            continue;
        };
        let number = match end.strip_prefix(' ') {
            None if end.is_empty() => Some(1),
            Some(digits) if digits.bytes().all(|b| b.is_ascii_digit()) => digits.parse().ok(),
            _ => None,
        };
        last = last.max(number.unwrap_or(0u64));
    }
    match taken {
        true => format!("{name} (copy) {}", last.saturating_add(1)),
        false => name.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_have_the_order_of_connect() {
        // The result of `localeCompare` in Chromium.
        let sorted = [
            "", " a", "_x", "-x", "(1)", "1", "10", "2", "a", "A", "á", "ab", "b", "Éclair",
            "file", "File", "file 2", "Zoo", "ж",
        ];
        let mut names = sorted.to_vec();
        names.reverse();
        names.sort_by(|a, b| compare(a, b));
        assert_eq!(names, sorted);
    }

    #[test]
    fn a_copy_gets_the_next_number() {
        assert_eq!(copy("a", ["b"]), "a");
        assert_eq!(copy("a", ["a"]), "a (copy) 1");
        assert_eq!(copy("a", ["a", "a (copy)", "a (copy) x"]), "a (copy) 2");
        assert_eq!(copy("a", ["a", "a (copy) 4", "ab (copy) 9"]), "a (copy) 5");
    }
}
