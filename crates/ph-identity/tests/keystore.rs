//! Wallet files of other programs.
#![cfg(all(feature = "wallet", not(target_arch = "wasm32")))]
use ph_identity::{IdentityError, LockedFile, Wallet};
use serde_json::{Value, json};
use std::path::Path;

/// The test vector of the Web3 Secret Storage definition for PBKDF2.
fn standard() -> Value {
    json!({
        "crypto": {
            "cipher": "aes-128-ctr",
            "cipherparams": {"iv": "6087dab2f9fdbbfaddc31a909735c1e6"},
            "ciphertext": "5318b4d5bcd28de64ee5559e671353e16f075ecae9f99c7a79a38af5f869aa46",
            "kdf": "pbkdf2",
            "kdfparams": {
                "c": 262144,
                "dklen": 32,
                "prf": "hmac-sha256",
                "salt": "ae3cd4e7013836a3df6bd7241b12db061dbe2c6785853cce422d148a624ce0bd"
            },
            "mac": "517ead924a9d0dc3124507e3393d175ce3ff7c1e96529c6c555ce9e51205e9b2"
        },
        "id": "3198bc9c-6672-5ab3-d995-4942343ae5b6",
        "version": 3
    })
}
const ADDRESS: &str = "008aeeda4d805471df9b2a5b0f38a0c3bcba786b";

/// The key of the vector above, encrypted with OpenSSL. It has a short salt and
/// so few iterations that a test can open it several times.
fn quick() -> Value {
    let mut file = standard();
    let crypto = &mut file["crypto"];
    crypto["kdfparams"]["c"] = json!(1000);
    crypto["kdfparams"]["salt"] = json!("00112233445566778899aabbccddeeff");
    crypto["ciphertext"] =
        json!("e43585dbc1f7fe10716c8edee62c695418355c2455fde9b13b8ae9c8494e7759");
    crypto["mac"] = json!("b292f37159fd67e98e8e2a10dcb8641d56d54bee9d61a00b71ff5f3aa03eb8bb");
    file
}

fn open(folder: &Path, file: &Value, password: &str) -> Result<String, IdentityError> {
    let path = folder.join("wallet.json");
    LockedFile::acquire(&path)?.write(file.to_string().as_bytes())?;
    Wallet::open(&path, password).map(|wallet| wallet.address())
}

#[test]
fn a_keystore_with_pbkdf2_opens_with_its_password_only() {
    let folder = tempfile::tempdir().unwrap();
    let opened = open(folder.path(), &standard(), "testpassword").unwrap();
    assert_eq!(opened, format!("0x{ADDRESS}"));
    let mut file = quick();
    let wrong = open(folder.path(), &file, "another password");
    assert!(matches!(wrong, Err(IdentityError::Unlock)));

    for address in [ADDRESS.to_uppercase(), format!("0x{ADDRESS}")] {
        file["address"] = json!(address);
        assert!(open(folder.path(), &file, "testpassword").is_ok());
    }
    for address in [json!("1".repeat(40)), json!(1)] {
        file["address"] = address;
        let other = open(folder.path(), &file, "testpassword");
        assert!(matches!(other, Err(IdentityError::Unlock)));
    }
}

#[test]
fn a_short_salt_and_a_capital_letter_are_part_of_the_format() {
    let folder = tempfile::tempdir().unwrap();
    let mut file = quick();
    let crypto = file.as_object_mut().unwrap().remove("crypto").unwrap();
    for name in ["crypto", "Crypto"] {
        let mut file = file.clone();
        file[name] = crypto.clone();
        let opened = open(folder.path(), &file, "testpassword").unwrap();
        assert_eq!(opened, format!("0x{ADDRESS}"), "{name}");
    }
}

#[test]
fn another_format_is_refused_before_any_work_and_names_the_ones_that_work() {
    let folder = tempfile::tempdir().unwrap();
    let scrypt = |n: u64, r: u64, p: u64| json!({"n":n,"r":r,"p":p,"dklen":32,"salt":"00"});
    for (pointer, value) in [
        ("/crypto/kdfparams/c", json!(10_000_001)),
        ("/crypto/kdfparams/c", json!(u64::MAX)),
        ("/crypto/kdfparams/c", json!(0)),
        ("/crypto/kdfparams/prf", json!("hmac-sha512")),
        ("/crypto/kdfparams/dklen", json!(64)),
        ("/crypto/kdf", json!("argon2id")),
        ("/crypto/cipher", json!("aes-256-gcm")),
        ("/version", json!(1)),
    ] {
        let mut file = standard();
        *file.pointer_mut(pointer).unwrap() = value;
        let error = open(folder.path(), &file, "testpassword").unwrap_err();
        assert!(matches!(error, IdentityError::Keystore), "{pointer}");
        let text = error.to_string();
        assert!(text.contains("scrypt") && text.contains("pbkdf2"), "{text}");
    }
    for params in [scrypt(1 << 19, 8, 1), scrypt(4096, 8, 6), scrypt(3, 8, 1)] {
        let mut file = standard();
        file["crypto"]["kdf"] = json!("scrypt");
        file["crypto"]["kdfparams"] = params;
        let error = open(folder.path(), &file, "testpassword").unwrap_err();
        assert!(matches!(error, IdentityError::Keystore));
    }
}
