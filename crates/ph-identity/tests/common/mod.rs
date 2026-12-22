use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::Value;

pub fn fixture() -> Value {
    serde_json::from_str(include_str!("../fixtures/renown.json")).unwrap()
}

pub fn payload(token: &str) -> Value {
    let bytes = URL_SAFE_NO_PAD
        .decode(token.split('.').nth(1).unwrap())
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

pub fn statement(action: &Value) -> &str {
    action["context"]["signer"]["signatures"][0][3]
        .as_str()
        .unwrap()
}
