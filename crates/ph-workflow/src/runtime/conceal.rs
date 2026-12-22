//! Whoever has the token of a webhook or of a waiting run can use it. Run data
//! can contain such an address, which must not reach the readers of the run.
use crate::Value;

const PLACES: &[&str] = &["waitpoints", "hooks", "webhook"];
const SEPARATORS: &[&str] = &["/", "\\/", "%2F", "%2f", "%252F", "%252f"];
const SHORTEST: usize = 32;

fn without_tokens(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let prefix = |at: usize, list: &[&str]| {
        let rest = &bytes[at..];
        list.iter()
            .find(|part| rest.starts_with(part.as_bytes()))
            .map(|part| part.len())
    };
    let (mut out, mut copied, mut at) = (String::new(), 0, 0);
    while at < bytes.len() {
        let Some(place) = prefix(at, PLACES) else {
            at += 1;
            continue;
        };
        at += place;
        let Some(separator) = prefix(at, SEPARATORS) else {
            continue;
        };
        at += separator;
        let length = bytes[at..]
            .iter()
            .take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            .count();
        if length >= SHORTEST {
            out.push_str(&text[copied..at]);
            out.push_str("[REDACTED]");
            at += length;
            copied = at;
        }
    }
    (copied > 0).then(|| out + &text[copied..])
}
pub(super) fn conceal(value: &mut Value) {
    match value {
        Value::String(text) => {
            if let Some(safe) = without_tokens(text) {
                *text = safe;
            }
        }
        Value::Array(items) => items.iter_mut().for_each(conceal),
        Value::Object(map) => {
            map.values_mut().for_each(conceal);
            let named: Vec<_> = map
                .keys()
                .filter_map(|key| Some((key.clone(), without_tokens(key)?)))
                .collect();
            for (key, safe) in named {
                if let Some(value) = map.remove(&key) {
                    map.insert(safe, value);
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json;

    #[test]
    fn addresses_lose_their_token_in_every_spelling() {
        let token = "aB3-_".repeat(8);
        for address in [
            "https://host/workflows/waitpoints/{}/confirm?x=1",
            "http://reactor.invalid/v1/waitpoints/{}",
            "see https://host/workflows/hooks/{} or call",
            "/workflows/orders/webhook/{}",
            "/workflows/webhook/webhook/{}",
            r"https:\/\/host\/workflows\/waitpoints\/{}",
            "https%3A%2F%2Fhost%2Fworkflows%2Fwaitpoints%2F{}",
            "https%253A%252F%252Fhost%252Fhooks%252F{}",
            "é waitpoints/{} waitpoints/{} é",
        ] {
            let mut value =
                json!({"a":[{ address.replace("{}", &token): address.replace("{}", &token) }]});
            conceal(&mut value);
            let clean = address.replace("{}", "[REDACTED]");
            assert_eq!(value, json!({"a":[{ clean.clone(): clean }]}));
        }
    }
    #[test]
    fn other_text_stays() {
        let long = "x".repeat(50);
        let value = json!([
            "/workflows/orders/webhook",
            "/v1/webhooks/orders",
            "waitpoints/short",
            format!("documents/{long}"),
            format!("waitpoints {long}"),
            7
        ]);
        let mut same = value.clone();
        conceal(&mut same);
        assert_eq!(same, value);
    }
}
