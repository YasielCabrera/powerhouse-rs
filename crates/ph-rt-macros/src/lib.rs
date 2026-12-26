//! The attribute of `ph-rt`. Use it from there.
use proc_macro::TokenStream;

/// `async_trait` for a trait that works on both hosts, and for its
/// implementations. The futures are `Send` on the native host. On WebAssembly
/// there is one thread, and a value of JavaScript is not `Send`, so there they
/// need not be.
///
/// The crate that uses it needs `ph-rt` as a direct dependency.
#[proc_macro_attribute]
pub fn async_trait(_: TokenStream, item: TokenStream) -> TokenStream {
    let mut marked: TokenStream = r#"
        #[cfg_attr(target_arch = "wasm32", ::ph_rt::__private::async_trait(?Send))]
        #[cfg_attr(not(target_arch = "wasm32"), ::ph_rt::__private::async_trait)]
    "#
    .parse()
    .expect("two attributes");
    marked.extend(item);
    marked
}
