//! The largest memory of the program in WebAssembly.

/// The platform ends an isolate with 128 MB without a word, and JavaScript needs
/// a part of it. Below this limit a full memory is an error of the program, so
/// the next start knows the work that needed it.
const MEMORY: usize = 104 * 1024 * 1024;

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    if std::env::var("CARGO_CFG_TARGET_ARCH").is_ok_and(|arch| arch == "wasm32") {
        println!("cargo::rustc-link-arg-cdylib=--max-memory={MEMORY}");
    }
}
