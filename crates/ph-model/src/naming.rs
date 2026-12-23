//! The code-first compiler uses change-case for model and action names. Its
//! word boundaries distinguish acronyms and retain digit-leading separators.

fn words(value: &str) -> Vec<&str> {
    let mut result = Vec::new();
    for word in value
        .split(|c: char| !c.is_alphabetic() && !c.is_ascii_digit())
        .filter(|v| !v.is_empty())
    {
        let mut start = 0;
        let mut chars = word.char_indices().peekable();
        let mut prev = None::<char>;
        while let Some((i, c)) = chars.next() {
            if c.is_uppercase()
                && prev.is_some_and(|p| {
                    p.is_lowercase()
                        || p.is_ascii_digit()
                        || (p.is_uppercase()
                            && chars
                                .peek()
                                .is_some_and(|(_, following)| following.is_lowercase()))
                })
            {
                result.push(&word[start..i]);
                start = i;
            }
            prev = Some(c);
        }
        result.push(&word[start..]);
    }
    result
}

pub(crate) fn constant(value: &str) -> String {
    words(value).join("_").to_uppercase()
}

fn joined(value: &str, camel: bool) -> String {
    let mut result = String::new();
    for (i, word) in words(value).into_iter().enumerate() {
        if i == 0 && camel {
            result.push_str(&word.to_lowercase());
        } else if let Some(first) = word.chars().next() {
            if i > 0 && first.is_ascii_digit() {
                result.push('_');
            }
            result.extend(first.to_uppercase());
            result.push_str(&word[first.len_utf8()..].to_lowercase());
        }
    }
    result
}

/// `pascalCase` of change-case. TypeScript names models and analytics metrics
/// with it.
pub fn pascal(value: &str) -> String {
    joined(value, false)
}
pub(crate) fn camel(value: &str) -> String {
    joined(value, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn acronyms_and_digits() {
        assert_eq!(constant("setURL2Value"), "SET_URL2_VALUE");
        assert_eq!(camel("SET_URL2_VALUE"), "setUrl2Value");
        assert_eq!(pascal("PH Data 2 API"), "PhData_2Api");
        assert_eq!(camel("ADD_2_TASKS"), "add_2Tasks");
    }
}
