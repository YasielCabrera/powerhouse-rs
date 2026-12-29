//! What `methods.js` needs to stay within the limit of a call.
use crate::Watch;
use memchr::memmem;
use rquickjs::{Array, Atom, Ctx, Error, Exception, Function, Object, Result, String, Value, qjs};
use std::cell::Cell;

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

/// Whether the object or one of its prototypes is a proxy. A look for a property
/// can run code of the package then.
fn proxied(value: Value) -> bool {
    let mut next = value.into_object();
    while let Some(object) = next {
        if object.is_proxy() {
            return true;
        }
        next = object.get_prototype();
    }
    false
}

/// The number of the class that the engine gave to an object. JavaScript cannot
/// change it.
fn kind(value: Value) -> u32 {
    // SAFETY: this only reads the value.
    unsafe { qjs::JS_GetClassID(value.as_raw()) }
}

/// The next place, from `at` on, of a name that the object has. A proxy can run
/// code of the package to tell this, so it has each name here.
fn next_name<'js>(
    watch: &Watch,
    object: Object<'js>,
    names: Array<'js>,
    at: usize,
) -> Result<usize> {
    spend(object.ctx(), watch)?;
    if proxied(object.clone().into_value()) {
        return Ok(at);
    }
    for at in at..names.len() {
        if object.contains_key(Atom::from_value(names.ctx().clone(), &names.get(at)?)?)? {
            return Ok(at);
        }
    }
    Ok(names.len())
}
fn next_names(watch: Watch) -> impl for<'js> Fn(Object<'js>, Array<'js>, usize) -> Result<usize> {
    move |object, names, at| next_name(&watch, object, names, at)
}

/// Where a text of JSON is after one of its parts.
#[derive(Clone, Copy, Default)]
struct Place {
    depth: u32,
    quoted: bool,
    escaped: bool,
}
impl Place {
    /// Whether the part has more lists and objects in each other than this.
    fn passes(&mut self, part: &[u8], levels: u32) -> bool {
        for byte in part {
            if self.escaped {
                self.escaped = false;
            } else if self.quoted {
                self.escaped = *byte == b'\\';
                self.quoted = *byte != b'"';
            } else {
                match byte {
                    b'"' => self.quoted = true,
                    b'[' | b'{' => self.depth += 1,
                    b']' | b'}' => self.depth = self.depth.saturating_sub(1),
                    _ => {}
                }
                if self.depth > levels {
                    return true;
                }
            }
        }
        false
    }
}
fn depths(watch: Watch) -> impl for<'js> Fn(String<'js>, bool, u32) -> Result<bool> {
    let place = Cell::new(Place::default());
    move |part, first, levels| {
        spend(part.ctx(), &watch)?;
        let mut now = if first { Place::default() } else { place.get() };
        let passes = now.passes(Units::new(&part)?.bytes(), levels);
        place.set(now);
        Ok(passes)
    }
}

/// Where a text of JSON without spaces gets its indent.
#[derive(Clone, Copy, Default)]
struct Indent {
    depth: usize,
    quoted: bool,
    escaped: bool,
    /// The last byte opened a list or an object, which can be empty.
    opened: bool,
}
fn line<'a>(depth: usize, gap: &'a [u8], write: &mut impl FnMut(&'a [u8])) {
    write(b"\n");
    (0..depth).for_each(|_| write(gap));
}
impl Indent {
    /// Gives `write` the part as `JSON.stringify` writes it with this indent.
    fn read<'a>(&mut self, part: &'a [u8], gap: &'a [u8], mut write: impl FnMut(&'a [u8])) {
        for byte in part.chunks(1) {
            if self.quoted {
                self.quoted = self.escaped || byte != b"\"";
                self.escaped = !self.escaped && byte == b"\\";
                write(byte);
                continue;
            }
            let closes = matches!(byte, b"]" | b"}");
            self.depth -= usize::from(closes);
            if closes != self.opened {
                line(self.depth, gap, &mut write);
            }
            self.opened = matches!(byte, b"[" | b"{");
            self.depth += usize::from(self.opened);
            self.quoted = byte == b"\"";
            write(byte);
            match byte {
                b"," => line(self.depth, gap, &mut write),
                b":" => write(b" "),
                _ => {}
            }
        }
    }
}
fn indents(
    watch: Watch,
    heap: usize,
) -> impl for<'js> Fn(String<'js>, bool, String<'js>) -> Result<Value<'js>> {
    let place = Cell::new(Indent::default());
    move |part, first, gap| {
        let ctx = part.ctx().clone();
        spend(&ctx, &watch)?;
        let (part, gap) = (Units::new(&part)?, Units::new(&gap)?);
        let mut now = if first {
            Indent::default()
        } else {
            place.get()
        };
        let (mut size, mut probe) = (0, now);
        probe.read(part.bytes(), gap.bytes(), |piece| size += piece.len());
        if size > heap {
            // SAFETY: the context lives. The heap refuses this block, so the call
            // ends like each other one that needs too much memory.
            unsafe { qjs::js_malloc(ctx.as_raw().as_ptr(), size as _) };
            return Err(Error::Exception);
        }
        let mut text = Vec::with_capacity(size);
        now.read(part.bytes(), gap.bytes(), |piece| {
            text.extend_from_slice(piece)
        });
        place.set(now);
        // SAFETY: the context lives, and the engine copies the bytes.
        let value = unsafe {
            let text = qjs::JS_NewStringLen(ctx.as_raw().as_ptr(), text.as_ptr().cast(), size as _);
            Value::from_raw(ctx.clone(), text)
        };
        match value.is_exception() {
            true => Err(Error::Exception),
            false => Ok(value),
        }
    }
}

/// `heap` is the most memory of the engine, in bytes.
pub fn define(ctx: &Ctx, watch: &Watch, heap: usize) -> Result<()> {
    let globals = ctx.globals();
    let spends = watch.clone();
    let spends = move |ctx: Ctx| spend(&ctx, &spends);
    globals.set("spend", Function::new(ctx.clone(), spends)?)?;
    globals.set("size", Function::new(ctx.clone(), size)?)?;
    globals.set("proxied", Function::new(ctx.clone(), proxied)?)?;
    globals.set("kind", Function::new(ctx.clone(), kind)?)?;
    globals.set("timed", !watch.counts())?;
    // No list has more places with a value.
    globals.set("places", (heap / size_of::<qjs::JSValue>()) as f64)?;
    let names = next_names(watch.clone());
    globals.set("nextName", Function::new(ctx.clone(), names)?)?;
    let depths = depths(watch.clone());
    globals.set("isDeep", Function::new(ctx.clone(), depths)?)?;
    let indents = indents(watch.clone(), heap);
    globals.set("indent", Function::new(ctx.clone(), indents)?)?;
    let searches = searches(watch.clone());
    globals.set("search", Function::new(ctx.clone(), searches)?)
}
