//! Numbers for equal names in one folder. The first node keeps its name, and
//! each later one gets the lowest number that is free at that moment.
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// A folder and a name in it.
type Label = (Option<Arc<str>>, Arc<str>);

#[derive(Default)]
pub(crate) struct Names {
    taken: BTreeSet<Label>,
    /// Only for a name that two nodes wanted.
    numbers: BTreeMap<Label, Numbers>,
}

/// The numbers of one requested name in one folder. A peer chooses the rows,
/// and every listing applies them, so a search must not start at 1 each time.
struct Numbers {
    /// Numbers from here on were never tried.
    next: u64,
    /// Smaller numbers that a node gave back.
    freed: BTreeSet<u64>,
}

/// The name without its last number, and that number.
fn numbered(name: &str) -> Option<(&str, u64)> {
    let (base, number) = name.strip_suffix(')')?.rsplit_once(" (")?;
    Some((base, number.parse().ok()?))
}
/// The name without any number. Names with different bases never meet.
pub fn base(mut name: &str) -> &str {
    while let Some((shorter, _)) = numbered(name) {
        name = shorter;
    }
    name
}

impl Names {
    /// The name that a node gets in this folder now.
    pub fn take(&mut self, parent: &Option<Arc<str>>, requested: &Arc<str>) -> Arc<str> {
        let label = (parent.clone(), requested.clone());
        let mut slot = label.clone();
        if self.taken.contains(&slot) || self.numbers.contains_key(&label) {
            let numbers = self.numbers.entry(label).or_insert_with(|| Numbers {
                next: 2,
                freed: BTreeSet::new(),
            });
            loop {
                // Another node can have asked for a name that ends in a number.
                let number = numbers.freed.pop_first().unwrap_or_else(|| {
                    numbers.next += 1;
                    numbers.next - 1
                });
                slot.1 = match number {
                    1 => requested.clone(),
                    n => format!("{requested} ({n})").into(),
                };
                if !self.taken.contains(&slot) {
                    break;
                }
            }
        }
        self.taken.insert(slot.clone());
        slot.1
    }
    /// A node gives its name back.
    pub fn free(&mut self, parent: &Option<Arc<str>>, name: &Arc<str>) {
        self.taken.remove(&(parent.clone(), name.clone()));
        if self.numbers.is_empty() {
            return;
        }
        for (base, number) in numbered(name).into_iter().chain([(&**name, 1)]) {
            if let Some(numbers) = self.numbers.get_mut(&(parent.clone(), base.into()))
                && number < numbers.next
            {
                numbers.freed.insert(number);
            }
        }
    }
}
