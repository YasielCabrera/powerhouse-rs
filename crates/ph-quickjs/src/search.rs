//! What `methods.js` needs to stay within the limit of a call.
use crate::Watch;
use memchr::memmem;
use rquickjs::{Ctx, Error, Exception, Function, Result, String, Value, qjs};

/// A text with each of its units of UTF-16 in UTF-8 by itself. No unit begins
/// inside of another one, so a match of bytes is a match of units, also with
/// one half of a pair.
struct Units<'js> {
    ctx: Ctx<'js>,
    bytes: *const std::ffi::c_char,
    size: usize,
}
impl<'js> Units<'js> {
    fn new(text: &String<'js>) -> Result<Self> {
        let ctx = text.ctx().clone();
        let mut size = 0;
        // SAFETY: the context is the one of the value.
        let bytes =
            unsafe { qjs::JS_ToCStringLen2(ctx.as_raw().as_ptr(), &mut size, text.as_raw(), true) };
        if bytes.is_null() {
            return Err(Error::Exception);
        }
        #[allow(clippy::useless_conversion)]
        let size = usize::try_from(size).unwrap_or_default();
        Ok(Self { ctx, bytes, size })
    }
    fn bytes(&self) -> &[u8] {
        // SAFETY: the engine keeps so many bytes until `drop`.
        unsafe { std::slice::from_raw_parts(self.bytes.cast(), self.size) }
    }
}
impl Drop for Units<'_> {
    fn drop(&mut self) {
        // SAFETY: the bytes come from this context, and nobody has them now.
        unsafe { qjs::JS_FreeCString(self.ctx.as_raw().as_ptr(), self.bytes) }
    }
}

/// The first or the last place of the part, or -1. The time grows with the
/// length of both, and not with the product.
fn search<'js>(text: String<'js>, part: String<'js>, last: bool) -> Result<i32> {
    let (text, part) = (Units::new(&text)?, Units::new(&part)?);
    let found = match last {
        false => memmem::find(text.bytes(), part.bytes()),
        true => memmem::rfind(text.bytes(), part.bytes()),
    };
    let Some(at) = found else { return Ok(-1) };
    let begins = |byte: &&u8| **byte & 0xc0 != 0x80;
    let units = text.bytes()[..at].iter().filter(begins).count();
    Ok(i32::try_from(units).unwrap_or(-1))
}

/// Stops a function whose call has no time left. JavaScript can catch this, but
/// the call has no answer then.
fn spend(ctx: &Ctx, watch: &Watch) -> Result<()> {
    match watch.stops() {
        true => Err(Exception::throw_internal(ctx, "interrupted")),
        false => Ok(()),
    }
}
fn searches(watch: Watch) -> impl for<'js> Fn(String<'js>, String<'js>, bool) -> Result<i32> {
    move |text, part, last| {
        spend(text.ctx(), &watch)?;
        search(text, part, last)
    }
}

/// The length of a list. Another object, or a proxy of a list, can run code that
/// tells its length, and has -1 here.
fn size(list: Value) -> f64 {
    let mut length = -1;
    // SAFETY: the context is the one of the value. The length of a list is its
    // own, and reading it runs no code.
    unsafe {
        if !list.is_proxy() && qjs::JS_IsArray(list.as_raw()) {
            qjs::JS_GetLength(list.ctx().as_raw().as_ptr(), list.as_raw(), &mut length);
        }
    }
    length as f64
}

/// `heap` is the most memory of the engine, in bytes.
pub fn define(ctx: &Ctx, watch: &Watch, heap: usize) -> Result<()> {
    let globals = ctx.globals();
    let spends = watch.clone();
    let spends = move |ctx: Ctx| spend(&ctx, &spends);
    globals.set("spend", Function::new(ctx.clone(), spends)?)?;
    globals.set("size", Function::new(ctx.clone(), size)?)?;
    // No list has more places with a value.
    globals.set("places", (heap / size_of::<qjs::JSValue>()) as f64)?;
    let searches = searches(watch.clone());
    globals.set("search", Function::new(ctx.clone(), searches)?)
}
