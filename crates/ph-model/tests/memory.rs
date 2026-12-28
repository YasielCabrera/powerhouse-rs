//! An edit needs little memory beside the new state. This program has only this
//! test, because it counts everything.
use ph_model::{ModelBuilder, ModelType, Value, json};
use serde::{Deserialize, Serialize};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

/// Every byte that somebody asked for.
static TOTAL: AtomicUsize = AtomicUsize::new(0);
struct Counting;
// SAFETY: all work is that of the system allocator.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        TOTAL.fetch_add(layout.size(), Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        unsafe { System.dealloc(at, layout) }
    }
}
#[global_allocator]
static MEMORY: Counting = Counting;

#[derive(Default, Deserialize, Serialize, ModelType)]
struct Book {
    count: i32,
    share: f64,
    pages: Vec<Page>,
}
#[derive(Deserialize, Serialize, ModelType)]
struct Page {
    #[ph(scalar = "OID")]
    id: String,
    text: String,
}
#[derive(Deserialize, Serialize, ModelType)]
struct Add {
    by: i32,
}

#[test]
fn an_edit_copies_the_state_only_twice() {
    const SIZE: usize = 1024 * 1024;
    let model = ModelBuilder::new("rs/book", "Book", 1, Book::default())
        .global::<Add>("book", "add", |book, input, _| {
            book.count += input.by;
            Ok(())
        })
        .build()
        .unwrap();
    let pages = (0..256).map(|n| json!({"id": n.to_string(), "text": "x".repeat(SIZE / 256)}));
    let pages: Vec<_> = pages.collect();
    let action = json!({"scope":"global","type":"ADD","input":{"by":1}});
    let mut counts = vec![];
    // A TypeScript peer writes a whole number without a fraction.
    for share in [json!(0.5), json!(3)] {
        let state = json!({"count": 1, "share": share, "pages": pages});
        let before = TOTAL.load(Relaxed);
        let next = model.reduce(&state, &action, &Value::Null).unwrap().state;
        counts.push(TOTAL.load(Relaxed) - before);
        assert_eq!(next["count"], 2);
        assert_eq!(next["share"], share);
        assert_eq!(next["pages"], state["pages"]);
    }
    println!("{counts:?}");
    assert!(
        counts.iter().all(|count| *count < SIZE * 5 / 2),
        "{counts:?}"
    );
}
