//! `src/blocks.rs` also counts the bytes that these functions of C read or
//! write. They have no blocks of their own to count.
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    if std::env::var("CARGO_CFG_TARGET_ARCH").as_deref() == Ok("wasm32") {
        for name in ["memchr", "memcmp", "memcpy", "memmove", "memset"] {
            println!("cargo:rustc-link-arg=--wrap={name}");
        }
    }
}
