//! The linker of macOS keeps the names of all public functions in a program,
//! as if another program could call them. They take more than 4 MB.
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rustc-link-arg-bins=-Wl,-no_exported_symbols");
    }
}
