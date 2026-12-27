//! Where the operations of a push are in the JSON of its request. The text
//! passes through once, and only positions stay. Nothing here says that the
//! text is valid: each part of it is parsed later, together with all that is
//! around it.
use ph_wire::Weight;
use serde_json::Value;
use std::ops::Range;

/// Deeper values fail in the parser too.
const MAX_DEPTH: usize = 160;
/// Longer names are none of the ones that count here.
const MAX_NAME: usize = 256;

/// A list that is the value of a variable.
#[derive(Default)]
pub(super) struct List {
    pub name: String,
    /// The text between its brackets.
    pub inner: Range<usize>,
    pub items: Vec<Item>,
    /// The elements of all lists in `operations`.
    pub rows: Vec<Row>,
    /// All of them, also those that are not in `items` and `rows`, because
    /// there are too many.
    pub counts: (usize, usize),
}
/// An operation: where it is, and its weight.
pub(super) struct Row {
    pub start: u32,
    pub end: u32,
    pub weight: u32,
}
/// An element of the list.
#[derive(Clone, Default)]
pub(super) struct Item {
    pub text: Range<usize>,
    /// The text between the brackets of its `operations`, if it has a list.
    pub inner: Option<Range<usize>>,
    /// The part of `List::rows` that belongs to it.
    pub rows: Range<usize>,
    /// What it weighs without them.
    pub weight: usize,
}
impl Item {
    /// Its bytes without its operations.
    pub fn shell(&self) -> usize {
        let inner = self.inner.as_ref().filter(|_| !self.rows.is_empty());
        self.text.len() - inner.map_or(0, Range::len)
    }
}

pub(super) struct Outline {
    /// How many items and rows of a list are remembered.
    most: usize,
    /// How many bytes came.
    pub length: usize,
    weight: Weight,
    /// The open brackets.
    open: Vec<u8>,
    string: bool,
    escaped: bool,
    /// The last name in an object, with its quotes. Only while a name can come.
    name: Vec<u8>,
    names: bool,
    /// The names of the values around this position: `variables`, the variable
    /// and `operations`.
    variables: bool,
    operations: bool,
    /// The begin of the open element of the list, and of `operations`, and
    /// what the text before it weighs.
    item: Option<(usize, usize)>,
    row: Option<(usize, usize)>,
    /// The end of the last sign that is not a space.
    last: usize,
    comma: bool,
    broken: bool,
    /// The only list of a variable. No push has two, so then the text counts
    /// as one part.
    pub list: Option<List>,
    several: bool,
}
impl Outline {
    pub fn new(most: usize) -> Self {
        Self {
            most,
            length: 0,
            weight: Weight::default(),
            open: vec![],
            string: false,
            escaped: false,
            name: vec![],
            names: false,
            variables: false,
            operations: false,
            item: None,
            row: None,
            last: 0,
            comma: false,
            broken: false,
            list: None,
            several: false,
        }
    }
    /// Whether the brackets fit together.
    pub fn is_whole(&self) -> bool {
        !self.broken && self.open.is_empty() && !self.string
    }
    pub fn read(&mut self, text: &[u8]) {
        for &byte in text {
            if !self.broken {
                self.byte(byte);
                self.weight.add(&[byte]);
            }
            self.length += 1;
        }
    }
    fn byte(&mut self, byte: u8) {
        if self.string {
            if self.names && self.name.len() <= MAX_NAME {
                self.name.push(byte);
            }
            match byte {
                _ if self.escaped => self.escaped = false,
                b'\\' => self.escaped = true,
                b'"' => {
                    self.string = false;
                    self.last = self.length + 1;
                }
                _ => {}
            }
            return;
        }
        match byte {
            b' ' | b'\t' | b'\r' | b'\n' => return,
            b',' => self.element_ends(true),
            b']' | b'}' => {
                self.element_ends(false);
                self.close(byte);
            }
            b':' if self.open.last() == Some(&b'{') => self.named(),
            b':' => self.broken = true,
            _ => {
                self.element_begins(matches!(byte, b'[' | b'{' | b'"'));
                match byte {
                    b'[' | b'{' => self.push(byte),
                    b'"' => {
                        self.string = true;
                        if self.names {
                            self.name.clear();
                            self.name.push(byte);
                        }
                    }
                    _ => {}
                }
            }
        }
        self.last = self.length + 1;
    }
    /// Whether the open brackets are the ones of a list of a variable, and of
    /// an element in it.
    fn in_list(&self) -> bool {
        self.variables && !self.several && self.open.starts_with(b"{{[")
    }
    /// `value` says that this sign cannot be in the middle of an element.
    fn element_begins(&mut self, value: bool) {
        self.comma = false;
        let begin = match self.open.len() {
            3 if self.in_list() => &mut self.item,
            5 if self.in_rows() => &mut self.row,
            _ => return,
        };
        // Two elements without a comma are a mistake, and could be large.
        self.broken |= value && begin.is_some();
        begin.get_or_insert((self.length, self.weight.total()));
    }
    fn in_rows(&self) -> bool {
        self.operations && self.in_list() && self.open.ends_with(b"{[")
    }
    /// A comma or the end of the list.
    fn element_ends(&mut self, comma: bool) {
        let most = self.most;
        let end = self.last;
        let weight = self.weight.total();
        // `[1,,2]` and `[1,]` are mistakes in every list and object. The parser
        // finds them where nothing is cut.
        let cut = self.open.len() == 3 && self.in_list() || self.open.len() == 5 && self.in_rows();
        if cut && (comma || self.comma) && self.item.is_none() {
            self.broken = true;
        }
        match self.open.len() {
            3 if self.in_list() => {
                if let (Some((start, before)), Some(list)) = (self.item.take(), self.list.as_mut())
                {
                    list.counts.0 += 1;
                    let weight = weight - before;
                    if let Some(item) = list.items.last_mut().filter(|item| item.text.end == 0) {
                        item.text = start..end;
                        let rows = list.rows[item.rows.clone()].iter();
                        let rows = rows.map(|row| row.weight as usize).sum();
                        item.weight = weight.saturating_sub(rows);
                    } else if list.items.len() <= most {
                        let rows = list.rows.len()..list.rows.len();
                        list.items.push(Item {
                            text: start..end,
                            inner: None,
                            rows,
                            weight,
                        });
                    }
                }
            }
            5 if self.in_rows() => match (self.row.take(), self.list.as_mut()) {
                (Some((start, before)), Some(list)) => {
                    list.counts.1 += 1;
                    if list.rows.len() <= most
                        && let (Ok(start), Ok(end)) = (start.try_into(), end.try_into())
                    {
                        let weight = u32::try_from(weight - before).unwrap_or(u32::MAX);
                        list.rows.push(Row { start, end, weight });
                    }
                }
                _ if comma || self.comma => self.broken = true,
                _ => {}
            },
            _ => {}
        }
        self.comma = comma;
        if comma {
            self.names = self.tracked();
        }
    }
    /// Whether the names in the innermost object count.
    fn tracked(&self) -> bool {
        match self.open.len() {
            1 => self.open[0] == b'{',
            2 => self.variables && self.open == b"{{",
            4 => self.in_list() && self.open[3] == b'{',
            _ => false,
        }
    }
    /// A name ended, and its value comes next.
    fn named(&mut self) {
        if !std::mem::take(&mut self.names) {
            return;
        }
        let name = serde_json::from_slice(&self.name);
        let name = match name {
            Ok(Value::String(name)) => name,
            _ => String::new(),
        };
        match self.open.len() {
            1 => self.variables = name == "variables",
            2 => self.name = name.into_bytes(),
            _ => {
                self.operations = name == "operations";
                // The last value of a name counts.
                if self.operations
                    && let Some(list) = self.list.as_mut()
                    && let Some(item) = list.items.last_mut().filter(|item| item.text.end == 0)
                {
                    item.inner = None;
                    list.counts.1 -= item.rows.len();
                    list.rows.truncate(item.rows.start);
                    item.rows.end = item.rows.start;
                }
            }
        }
    }
    fn push(&mut self, byte: u8) {
        if self.open.len() == MAX_DEPTH {
            self.broken = true;
            return;
        }
        let (name, most) = (&self.name, self.most);
        self.open.push(byte);
        let begin = self.length + 1;
        match self.open.len() {
            3 if self.in_list() && self.list.is_some() => {
                self.several = true;
                self.list = None;
            }
            3 if self.in_list() => {
                self.item = None;
                self.list = Some(List {
                    name: String::from_utf8_lossy(name).into_owned(),
                    inner: begin..begin,
                    ..List::default()
                });
            }
            4 if self.in_list() => {
                self.operations = false;
                if let Some(list) = self.list.as_mut()
                    && list.items.len() <= most
                {
                    let rows = list.rows.len()..list.rows.len();
                    list.items.push(Item {
                        rows,
                        ..Item::default()
                    });
                }
            }
            5 if self.in_rows() => {
                self.row = None;
                if let Some(item) = self.open_item() {
                    item.inner = Some(begin..begin);
                }
            }
            _ => {}
        }
        self.names = self.tracked();
    }
    fn open_item(&mut self) -> Option<&mut Item> {
        let list = self.list.as_mut()?;
        list.items.last_mut().filter(|item| item.text.end == 0)
    }
    fn close(&mut self, byte: u8) {
        let end = self.length;
        match self.open.len() {
            3 if self.in_list() => {
                if let Some(list) = &mut self.list {
                    list.inner.end = end;
                }
            }
            5 if self.in_rows() => {
                let rows = self.list.as_ref().map_or(0, |list| list.rows.len());
                if let Some(item) = self.open_item() {
                    if let Some(inner) = &mut item.inner {
                        inner.end = end;
                    }
                    item.rows.end = rows;
                }
            }
            _ => {}
        }
        let fits = matches!(
            (self.open.pop(), byte),
            (Some(b'['), b']') | (Some(b'{'), b'}')
        );
        self.broken |= !fits;
        self.names = false;
        self.comma = false;
    }
}
