//! A whole store as a file: lines of JSON, compressed with gzip.
//!
//! - The first line has the version of the format and of the data, and the key
//!   of the server.
//! - Each other line is a [`Line`]: an operation, a record, or what replaces
//!   an earlier line.
//! - The last line has the head, the number of the other lines and a digest.
//!
//! The digest is a chain, in hexadecimal: it starts with 32 zero bytes, and
//! each line gives `sha256(digest + line + "\n")`. The head follows as a line
//! with only its digits. So a program that stops in the middle needs only these
//! 32 bytes to go on.
use crate::{
    Export, LAYOUT, Result, StoreError,
    transfer::{Line, PAGE, Page, Room},
};
use async_trait::async_trait;
use flate2::{Compression, read::MultiGzDecoder, write::GzEncoder};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};

/// Version 1 is one [`crate::Snapshot`] in a folder.
pub const VERSION: u32 = 2;
const FORMAT: &str = "powerhouse-store";
/// No store can have a line of this length.
const LONGEST: u64 = 1 << 30;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Header {
    format: String,
    version: u32,
    /// See [`LAYOUT`].
    layout: u32,
    /// The DID of the key that signs for the server.
    pub identity: Option<String>,
}
impl Header {
    pub fn new(identity: Option<String>) -> Self {
        Self {
            format: FORMAT.into(),
            version: VERSION,
            layout: LAYOUT,
            identity,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct End {
    pub head: u64,
    pub events: u64,
    pub records: u64,
    pub forgotten: u64,
    pub purged: u64,
    pub sha256: String,
}
impl End {
    fn count(&mut self, line: &Line) {
        *match line {
            Line::Event(_) => &mut self.events,
            Line::Record(_) => &mut self.records,
            Line::Forgotten { .. } => &mut self.forgotten,
            Line::Purged(_) => &mut self.purged,
        } += 1;
    }
}
#[derive(Serialize, Deserialize)]
struct Last<T> {
    end: T,
}
/// Every last line begins with this, and no other line does.
const LAST: &str = "{\"end\":";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
struct Chain([u8; 32]);
impl TryFrom<String> for Chain {
    type Error = &'static str;
    fn try_from(text: String) -> std::result::Result<Self, Self::Error> {
        let mut digest = [0; 32];
        let digits = |n: usize| text.get(2 * n..2 * n + 2).filter(|_| text.len() == 64);
        for (n, byte) in digest.iter_mut().enumerate() {
            let digits = digits(n).and_then(|text| u8::from_str_radix(text, 16).ok());
            *byte = digits.ok_or("a digest has 64 hexadecimal digits")?;
        }
        Ok(Self(digest))
    }
}
impl From<Chain> for String {
    fn from(chain: Chain) -> Self {
        chain.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}
impl Chain {
    fn add(&mut self, line: &[u8]) {
        let digest = Sha256::new().chain_update(self.0).chain_update(line);
        self.0 = digest.finalize().into();
    }
    fn end(mut self, head: u64) -> String {
        self.add(format!("{head}\n").as_bytes());
        self.into()
    }
}

fn failed(error: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(format!("could not write the archive: {error}"))
}
fn damaged(what: impl std::fmt::Display) -> StoreError {
    StoreError::Invalid(format!("the archive is damaged: {what}"))
}

pub struct Writer<W: Write> {
    out: GzEncoder<W>,
    chain: Chain,
    end: End,
    line: Vec<u8>,
}
impl<W: Write> Writer<W> {
    pub fn new(out: W, header: &Header) -> Result<Self> {
        let mut writer = Self {
            // The higher levels need several times the work.
            out: GzEncoder::new(out, Compression::fast()),
            chain: Chain::default(),
            end: End::default(),
            line: Vec::new(),
        };
        writer.write(header)?;
        writer.chain.add(&writer.line);
        Ok(writer)
    }
    fn write(&mut self, line: &impl Serialize) -> Result<()> {
        self.line.clear();
        serde_json::to_writer(&mut self.line, line).map_err(failed)?;
        // A value has the text of its store, and JSON permits these only
        // between its parts.
        for byte in &mut self.line {
            if matches!(byte, b'\n' | b'\r') {
                *byte = b' ';
            }
        }
        self.line.push(b'\n');
        self.out.write_all(&self.line).map_err(failed)
    }
    pub fn add(&mut self, lines: &[Line]) -> Result<()> {
        for line in lines {
            self.write(line)?;
            self.chain.add(&self.line);
            self.end.count(line);
        }
        Ok(())
    }
    /// Where the archive goes. Nothing else may write to it.
    pub fn get_mut(&mut self) -> &mut W {
        self.out.get_mut()
    }
    /// An archive without this end is refused.
    pub fn finish(mut self, head: u64) -> Result<(W, End)> {
        let end = End {
            head,
            sha256: std::mem::take(&mut self.chain).end(head),
            ..std::mem::take(&mut self.end)
        };
        self.write(&Last { end: &end })?;
        Ok((self.out.finish().map_err(failed)?, end))
    }
}

/// How far a program came in an archive. Another one can go on there.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Place {
    header: Header,
    /// The first line counts too.
    lines: u64,
    chain: Chain,
    counted: End,
}
impl Place {
    /// The number of the lines before this place, with the first one.
    pub fn lines(&self) -> u64 {
        self.lines
    }
    /// The digest of these lines.
    pub fn digest(&self) -> String {
        self.chain.clone().into()
    }
    pub fn header(&self) -> &Header {
        &self.header
    }
}

/// Reads an archive in pages. The last page comes only if the whole archive is
/// complete and has its digest, so import the pages into a store that opens
/// after the last one.
pub struct Reader<R: Read> {
    input: BufReader<MultiGzDecoder<R>>,
    header: Header,
    lines: u64,
    chain: Chain,
    end: End,
    line: Vec<u8>,
    /// The line in `line` did not fit into the last page.
    next: Option<Line>,
    part: bool,
    ended: bool,
}
impl<R: Read> Reader<R> {
    pub fn new(input: R) -> Result<Self> {
        Self::begin(input, false)
    }
    /// Read a part of an archive, which begins at this place, or with the first
    /// line. The last page has a head only if the archive ends there.
    pub fn part(input: R, place: Option<Place>) -> Result<Self> {
        let Some(place) = place else {
            return Self::begin(input, true);
        };
        let mut reader = Self::over(input, true);
        reader.header = place.header;
        reader.lines = place.lines;
        reader.chain = place.chain;
        reader.end = place.counted;
        Ok(reader)
    }
    fn over(input: R, part: bool) -> Self {
        Self {
            input: BufReader::new(MultiGzDecoder::new(input)),
            header: Header::new(None),
            lines: 0,
            chain: Chain::default(),
            end: End::default(),
            line: Vec::new(),
            next: None,
            part,
            ended: false,
        }
    }
    fn begin(input: R, part: bool) -> Result<Self> {
        let mut reader = Self::over(input, part);
        reader.read()?;
        let header: Header = serde_json::from_slice(&reader.line)
            .map_err(|_| StoreError::Invalid("this is no archive of a store".into()))?;
        if header.format != FORMAT || header.version != VERSION {
            return Err(StoreError::Invalid(format!(
                "this archive has version {}, and this program reads version {VERSION}",
                header.version
            )));
        }
        if header.layout > LAYOUT {
            return Err(StoreError::Schema(header.layout.into()));
        }
        reader.header = header;
        reader.chain.add(&reader.line);
        reader.lines = 1;
        Ok(reader)
    }
    /// The place after the last page.
    pub fn place(&self) -> Place {
        Place {
            header: self.header.clone(),
            lines: self.lines,
            chain: self.chain.clone(),
            counted: self.end.clone(),
        }
    }
    /// Whether the last page of this input came.
    pub fn is_ended(&self) -> bool {
        self.ended
    }
    pub fn header(&self) -> &Header {
        &self.header
    }
    /// What the last line says. It is empty before the last page.
    pub fn end(&self) -> &End {
        &self.end
    }
    fn read(&mut self) -> Result<()> {
        self.line.clear();
        let mut input = (&mut self.input).take(LONGEST);
        match input.read_until(b'\n', &mut self.line) {
            Ok(_) if self.line.ends_with(b"\n") => Ok(()),
            Ok(_) if self.line.len() as u64 == LONGEST => Err(damaged("a line is too long")),
            Err(error) if error.kind() != ErrorKind::UnexpectedEof => Err(damaged(error)),
            _ => Err(StoreError::Invalid(
                "the archive ends before its last line. Copy it again, or create a new one".into(),
            )),
        }
    }
    fn page(&mut self) -> Result<Page> {
        let mut room = Room::new(PAGE);
        let mut lines = Vec::new();
        loop {
            let line = match self.next.take() {
                Some(line) => line,
                None => {
                    if self.part && self.input.fill_buf().map_err(damaged)?.is_empty() {
                        self.ended = true;
                        return Ok(Page { lines, head: None });
                    }
                    self.read()?;
                    if self.line.starts_with(LAST.as_bytes()) {
                        let head = Some(self.finish()?);
                        self.ended = true;
                        return Ok(Page { lines, head });
                    }
                    serde_json::from_slice(&self.line).map_err(damaged)?
                }
            };
            if !room.take(line.size()) {
                self.next = Some(line);
                return Ok(Page { lines, head: None });
            }
            self.chain.add(&self.line);
            self.end.count(&line);
            self.lines += 1;
            lines.push(line);
        }
    }
    fn finish(&mut self) -> Result<u64> {
        let Last { end }: Last<End> = serde_json::from_slice(&self.line).map_err(damaged)?;
        let counted = End {
            head: end.head,
            sha256: self.chain.clone().end(end.head),
            ..std::mem::take(&mut self.end)
        };
        if end != counted {
            return Err(damaged("its lines do not have the digest of the last one"));
        }
        self.end = end;
        match self.input.fill_buf() {
            Ok([]) => Ok(self.end.head),
            Ok(_) => Err(damaged("something follows its last line")),
            Err(error) => Err(damaged(error)),
        }
    }
}
#[async_trait]
impl<R: Read + Send> Export for Reader<R> {
    async fn next(&mut self) -> Result<Page> {
        self.page()
    }
}

/// Some lines of an archive, compressed again, for [`Reader::part`].
pub struct Part {
    /// The number of the lines before it.
    pub lines: u64,
    /// The digest of the lines before it.
    pub digest: String,
    pub data: Vec<u8>,
}
/// Cuts an archive into parts, for a server that takes only so much at once. It
/// does not check the archive.
pub struct Cutter<R: Read> {
    reader: Reader<R>,
}
impl<R: Read> Cutter<R> {
    pub fn new(input: R) -> Self {
        Self {
            reader: Reader::over(input, true),
        }
    }
    /// Go on after so many lines. False if they do not have this digest, and
    /// then the cutter is of no use any more.
    pub fn skip_to(&mut self, lines: u64, digest: &str) -> Result<bool> {
        while self.reader.lines < lines && self.line()? {
            self.take();
        }
        Ok(self.reader.lines == lines && String::from(self.reader.chain.clone()) == digest)
    }
    /// Whether the last part had the end of the archive.
    pub fn is_ended(&mut self) -> Result<bool> {
        Ok(self.reader.line.is_empty() && !self.line()?)
    }
    fn line(&mut self) -> Result<bool> {
        let reader = &mut self.reader;
        if reader.input.fill_buf().map_err(damaged)?.is_empty() {
            return Ok(false);
        }
        reader.read()?;
        Ok(true)
    }
    fn take(&mut self) {
        self.reader.chain.add(&self.reader.line);
        self.reader.lines += 1;
        self.reader.line.clear();
    }
    /// The next lines, with up to this number of bytes before the compression,
    /// or one line if that is longer.
    pub fn next(&mut self, most: usize) -> Result<Option<Part>> {
        let (lines, digest) = (self.reader.lines, self.reader.chain.clone().into());
        let mut data = GzEncoder::new(Vec::new(), Compression::fast());
        let mut size = 0;
        // A line that did not fit into the last part is still there.
        while !self.reader.line.is_empty() || self.line()? {
            let line = &self.reader.line;
            if size > 0 && size + line.len() > most {
                break;
            }
            size += line.len();
            data.write_all(line).map_err(failed)?;
            self.take();
        }
        if size == 0 {
            return Ok(None);
        }
        let data = data.finish().map_err(failed)?;
        Ok(Some(Part {
            lines,
            digest,
            data,
        }))
    }
}

/// Write a whole store. Returns what the last line says.
pub async fn write<W: Write + Send>(
    export: &mut dyn Export,
    mut archive: Writer<W>,
) -> Result<(W, End)> {
    loop {
        let page = export.next().await?;
        archive.add(&page.lines)?;
        if let Some(head) = page.head {
            return archive.finish(head);
        }
    }
}
