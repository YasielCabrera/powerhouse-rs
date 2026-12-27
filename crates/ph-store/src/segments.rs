//! Old operations outside of the database of a store.
//!
//! The database of a small host has a limit, and almost nobody reads old
//! operations. So a store can move them into files, for example into a bucket.
//! Each file is a segment: up to 1,000 operations of one document and branch,
//! compressed, with its digest in its name. Because a segment has only one
//! document, a purge deletes whole files and never writes one again.
//!
//! A file has blocks of 32 operations. Somebody who reads the whole log needs a
//! few operations of each document at a time, and gets only their blocks.
//!
//! The store keeps one row for each segment, with the ordinals, the blocks and
//! a filter for the IDs of the operations. So it knows which part of a file a
//! read needs, and almost always that an operation is new without a look into
//! any file.
//!
//! The last operation of each stream stays in the database. A commit therefore
//! finds the next index there and never waits for a file.
use crate::Result;
use async_trait::async_trait;
use std::ops::Range;

/// Where a store keeps its segments. Nobody else may read or change them. An
/// error can go away, so the store tries again later.
#[async_trait]
pub trait Files: Send + Sync {
    /// The file is complete and safe when this returns.
    async fn write(&self, name: &str, bytes: Vec<u8>) -> Result<()>;
    /// These bytes of the file, or `None` if there is no such file.
    async fn read(&self, name: &str, part: Range<u64>) -> Result<Option<Vec<u8>>>;
    /// It is no error if there is no such file.
    async fn remove(&self, name: &str) -> Result<()>;
    /// Some of the names with this beginning, and none only if there are none.
    async fn list(&self, prefix: &str) -> Result<Vec<String>>;
}

/// A document and branch with operations in the database.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    pub document_id: String,
    pub branch: String,
    /// Whether enough of them are old.
    pub enough: bool,
}

/// Moves old operations of a store into segments. Every read of the store finds
/// them there. A program can end at any place in these calls: each operation is
/// then still in the database or in a segment.
#[async_trait]
pub trait Segments: Send + Sync {
    /// The first document and branch after this one, and whether at least this
    /// number of its operations is in the database up to this ordinal.
    async fn next_document(
        &self,
        after: Option<(&str, &str)>,
        through: u64,
        least: u32,
    ) -> Result<Option<Found>>;
    /// Move the oldest operations of a document up to this ordinal into one
    /// segment. Returns their number, or 0 if there are fewer than `least`.
    async fn move_out(&self, id: &str, branch: &str, through: u64, least: u32) -> Result<u32>;
    /// Delete the files of moves that did not end. Returns when to call this
    /// again, in milliseconds since 1970, or `None` if nothing is left.
    async fn clean(&self) -> Result<Option<u64>>;
}

#[cfg(feature = "embedded")]
pub(crate) use format::*;
#[cfg(feature = "embedded")]
mod format {
    use crate::{Event, Result, StoreError, transfer::Text};
    use base64::{Engine, engine::general_purpose::STANDARD};
    use flate2::{Compression, read::MultiGzDecoder, write::GzEncoder};
    use serde::{Deserialize, Serialize};
    use sha2::{Digest, Sha256};
    use std::{
        collections::BTreeMap,
        io::{Read, Write},
        ops::Range,
    };

    /// The operations of one segment, and about how many bytes their JSON has.
    /// A larger operation gets a segment of its own.
    pub(crate) const MOST: usize = 1000;
    pub(crate) const BYTES: usize = 1_000_000;
    /// The operations of one block, and about how many bytes their JSON has.
    const BLOCK: usize = 32;
    const BLOCK_BYTES: usize = 64_000;

    const FORMAT: &str = "powerhouse-segment";
    const VERSION: u32 = 1;
    #[derive(Serialize, Deserialize)]
    struct Header {
        format: String,
        version: u32,
    }

    fn broken(what: impl std::fmt::Display) -> StoreError {
        StoreError::Backend(format!("a file with old operations is damaged: {what}"))
    }
    pub(crate) fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    /// All files of a document begin with this, also those that no row knows. It
    /// does not tell the name of the document.
    pub(crate) fn folder(document: &str) -> String {
        format!("{}/", &hex(&Sha256::digest(document))[..32])
    }
    /// No two uploads have the same name. So a late deletion of one can never
    /// hit another.
    pub(crate) fn name(document: &str, first: u64, now: u64, bytes: &[u8]) -> String {
        let digest = hex(&Sha256::digest(bytes));
        format!("{}{first}-{now}-{digest}", folder(document))
    }

    /// The digest of a block. The row of the segment has it, so half is enough.
    fn digest(bytes: &[u8]) -> [u8; 16] {
        let mut half = [0; 16];
        half.copy_from_slice(&Sha256::digest(bytes)[..16]);
        half
    }
    /// A file, and what the store has to know about it. The operations are in
    /// the order of their ordinals.
    ///
    /// Each block is a member of a gzip file, so every tool for gzip reads the
    /// whole file. It has a line for each operation after a line that names the
    /// format.
    pub(crate) fn encode(events: &[Event<Text>]) -> Result<(Vec<u8>, Contents)> {
        let failed = |e: &dyn std::fmt::Display| StoreError::Backend(e.to_string());
        // The higher levels need several times the work.
        let pack = |lines: &[u8]| {
            let mut out = GzEncoder::new(Vec::new(), Compression::fast());
            out.write_all(lines).map_err(|e| failed(&e))?;
            out.finish().map_err(|e| failed(&e))
        };
        let header = Header {
            format: FORMAT.into(),
            version: VERSION,
        };
        let mut lines = serde_json::to_vec(&header).map_err(|e| failed(&e))?;
        lines.push(b'\n');
        let mut file = pack(&lines)?;
        let mut blocks = Vec::new();
        let mut events_left = events.iter().peekable();
        while let Some(first) = events_left.peek().map(|event| event.ordinal) {
            lines.clear();
            for event in events_left.by_ref().take(BLOCK) {
                serde_json::to_writer(&mut lines, event).map_err(|e| failed(&e))?;
                lines.push(b'\n');
                if lines.len() > BLOCK_BYTES {
                    break;
                }
            }
            let block = pack(&lines)?;
            blocks.push(Block {
                first,
                begin: file.len() as u64,
                digest: digest(&block),
            });
            file.extend(block);
        }
        let contents = Contents::of(events, blocks, file.len() as u64)?;
        Ok((file, contents))
    }
    /// The operations of a block. The bytes had a [`Contents::check`].
    pub(crate) fn decode(bytes: &[u8]) -> Result<Vec<Event<Text>>> {
        let mut text = Vec::new();
        let read = MultiGzDecoder::new(bytes).read_to_end(&mut text);
        read.map_err(broken)?;
        let events = serde_json::Deserializer::from_slice(&text).into_iter();
        events
            .collect::<std::result::Result<_, _>>()
            .map_err(broken)
    }

    /// Bits of the filter for each operation, and how many of them an ID sets.
    /// About one of 15,000 new IDs then looks like one of the segment.
    const BITS: usize = 20;
    const HASHES: u64 = 14;
    /// An operation ID for the filters.
    pub(crate) struct Hashed(u64, u64);
    impl Hashed {
        pub fn new(id: &str) -> Self {
            let digest = Sha256::digest(id);
            let half = |from| {
                let bytes = digest[from..from + 8].iter();
                bytes.fold(0, |sum, byte| sum << 8 | u64::from(*byte))
            };
            Self(half(0), half(8) | 1)
        }
        fn bits(&self, filter: &[u8]) -> impl Iterator<Item = (usize, u8)> + use<> {
            let (at, step, size) = (self.0, self.1, filter.len() as u64 * 8);
            (0..HASHES).map(move |n| {
                let bit = at.wrapping_add(n.wrapping_mul(step)) % size;
                ((bit / 8) as usize, 1 << (bit % 8))
            })
        }
    }

    /// The operations of one scope. Their indexes have no gap.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Run {
        scope: String,
        from: u64,
        /// The ordinals as differences, 7 bits in each byte.
        ordinals: Vec<u8>,
    }
    impl Run {
        fn ordinals(&self) -> impl Iterator<Item = u64> + '_ {
            let (mut bytes, mut last) = (self.ordinals.iter(), 0);
            std::iter::from_fn(move || {
                let (mut n, mut shift) = (0, 0);
                loop {
                    let byte = bytes.next()?;
                    n |= u64::from(byte & 127).checked_shl(shift)?;
                    if byte & 128 == 0 {
                        break;
                    }
                    shift += 7;
                }
                last += n;
                Some(last)
            })
        }
    }

    /// What the store knows about a segment without its file: about 7 bytes for
    /// each operation.
    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(try_from = "Stored", into = "Stored")]
    pub(crate) struct Contents {
        runs: Vec<Run>,
        filter: Vec<u8>,
        /// In the order of the file, which is the order of the ordinals.
        blocks: Vec<Block>,
        /// The bytes of the file.
        size: u64,
    }
    /// A part of a file that can be read alone.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Block {
        /// The ordinal of its first operation.
        first: u64,
        begin: u64,
        digest: [u8; 16],
    }
    #[derive(Serialize, Deserialize)]
    struct Stored {
        scopes: Vec<(String, u64, String)>,
        ids: String,
        blocks: Vec<(u64, u64, String)>,
        size: u64,
    }
    impl From<Contents> for Stored {
        fn from(contents: Contents) -> Self {
            let runs = contents.runs.into_iter();
            let runs = runs.map(|run| (run.scope, run.from, STANDARD.encode(run.ordinals)));
            Self {
                scopes: runs.collect(),
                ids: STANDARD.encode(contents.filter),
                blocks: contents
                    .blocks
                    .into_iter()
                    .map(|block| (block.first, block.begin, STANDARD.encode(block.digest)))
                    .collect(),
                size: contents.size,
            }
        }
    }
    impl TryFrom<Stored> for Contents {
        type Error = String;
        fn try_from(stored: Stored) -> std::result::Result<Self, String> {
            let bytes = |text: &str| STANDARD.decode(text).map_err(|e| e.to_string());
            let runs = stored.scopes.into_iter().map(|(scope, from, ordinals)| {
                let ordinals = bytes(&ordinals)?;
                Ok::<_, String>(Run {
                    scope,
                    from,
                    ordinals,
                })
            });
            let filter = bytes(&stored.ids)?;
            if filter.is_empty() {
                return Err("a segment has no filter".into());
            }
            let blocks = stored.blocks.iter().map(|(first, begin, digest)| {
                let digest = bytes(digest)?.try_into();
                Ok::<_, String>(Block {
                    first: *first,
                    begin: *begin,
                    digest: digest.map_err(|_| "a block of a segment has no digest")?,
                })
            });
            Ok(Self {
                runs: runs.collect::<std::result::Result<_, _>>()?,
                filter,
                blocks: blocks.collect::<std::result::Result<_, _>>()?,
                size: stored.size,
            })
        }
    }
    impl Contents {
        fn of(events: &[Event<Text>], blocks: Vec<Block>, size: u64) -> Result<Self> {
            let mut runs = BTreeMap::<&str, (u64, u64, u64, Vec<u8>)>::new();
            let mut filter = vec![0; (events.len() * BITS).div_ceil(8).max(1)];
            for event in events {
                let run = runs.entry(&event.stream.scope);
                let (_, next, last, bytes) =
                    run.or_insert((event.index, event.index, 0, Vec::new()));
                if event.index != *next || event.ordinal <= *last {
                    let text = "the operations of a stream are not in their order";
                    return Err(StoreError::Backend(text.into()));
                }
                let mut n = event.ordinal - *last;
                while n > 127 {
                    bytes.push(n as u8 | 128);
                    n >>= 7;
                }
                bytes.push(n as u8);
                (*next, *last) = (event.index + 1, event.ordinal);
                for (byte, bit) in Hashed::new(&event.operation_id).bits(&filter) {
                    filter[byte] |= bit;
                }
            }
            let runs = runs.into_iter().map(|(scope, (from, _, _, ordinals))| Run {
                scope: scope.into(),
                from,
                ordinals,
            });
            Ok(Self {
                runs: runs.collect(),
                filter,
                blocks,
                size,
            })
        }
        /// The number of the block that has this ordinal, if the segment has it.
        pub fn block(&self, ordinal: u64) -> usize {
            let after = self.blocks.partition_point(|block| block.first <= ordinal);
            after.saturating_sub(1)
        }
        /// The ordinals of a block are from here to before [`Self::block_end`].
        pub fn block_first(&self, number: usize) -> u64 {
            self.blocks.get(number).map_or(0, |block| block.first)
        }
        pub fn block_end(&self, number: usize) -> u64 {
            let next = self.blocks.get(number + 1);
            next.map_or(u64::MAX, |block| block.first)
        }
        pub fn blocks(&self) -> usize {
            self.blocks.len()
        }
        /// Where these blocks are in the file.
        pub fn part(&self, blocks: &Range<usize>) -> Range<u64> {
            let begin = |n: usize| self.blocks.get(n).map_or(self.size, |block| block.begin);
            begin(blocks.start)..begin(blocks.end)
        }
        /// Whether a block has these bytes.
        pub fn check(&self, name: &str, number: usize, bytes: &[u8]) -> Result<()> {
            let block = self.blocks.get(number);
            if block.is_none_or(|block| block.digest != digest(bytes)) {
                return Err(broken(format!("{name} does not have its digest")));
            }
            Ok(())
        }
        /// In no order.
        pub fn ordinals(&self) -> impl Iterator<Item = u64> + '_ {
            self.runs.iter().flat_map(Run::ordinals)
        }
        /// The indexes and ordinals of one scope.
        pub fn scope(&self, scope: &str) -> impl Iterator<Item = (u64, u64)> + '_ {
            // A segment has one run for each scope.
            let run = self.runs.iter().find(|run| run.scope == scope);
            run.into_iter()
                .flat_map(|run| (run.from..).zip(run.ordinals()))
        }
        /// False only if the segment certainly has no such operation.
        pub fn may_have(&self, id: &Hashed) -> bool {
            id.bits(&self.filter)
                .all(|(byte, bit)| self.filter[byte] & bit != 0)
        }
        /// About how much memory it needs.
        pub fn size(&self) -> usize {
            let runs = self.runs.iter();
            let runs = runs.map(|run| run.scope.len() + run.ordinals.len() + 80);
            self.filter.len() + runs.sum::<usize>() + self.blocks.len() * 32 + 100
        }
    }

    /// The things that were used last, up to a number of bytes.
    pub(crate) struct Recent<K, V> {
        entries: Vec<(K, V, usize)>,
        most: usize,
    }
    impl<K: PartialEq, V: Clone> Recent<K, V> {
        pub fn new(most: usize) -> Self {
            Self {
                entries: Vec::new(),
                most,
            }
        }
        pub fn get(&mut self, key: &K) -> Option<V> {
            let at = self.entries.iter().position(|(k, ..)| k == key)?;
            let entry = self.entries.remove(at);
            let value = entry.1.clone();
            self.entries.push(entry);
            Some(value)
        }
        pub fn put(&mut self, key: K, value: V, size: usize) {
            self.entries.retain(|(k, ..)| *k != key);
            if size > self.most {
                return;
            }
            self.entries.push((key, value, size));
            let mut all: usize = self.entries.iter().map(|(.., size)| size).sum();
            while all > self.most {
                all -= self.entries.remove(0).2;
            }
        }
        pub fn clear(&mut self) {
            self.entries.clear();
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::Stream;
        use serde_json::value::RawValue;

        fn event(ordinal: u64, scope: &str, index: u64) -> Event<Text> {
            Event {
                ordinal,
                stream: Stream::new("doc", "main", scope),
                index,
                operation_id: format!("{scope}-{index}"),
                payload: RawValue::from_string(format!("{{\"n\":{index}}}")).unwrap(),
                source_peer: None,
            }
        }
        fn events() -> Vec<Event<Text>> {
            let mut events = vec![event(3, "auth", 7)];
            events.extend((0..999).map(|n| event(1_000_000 + n * n, "global", 40 + n)));
            events
        }

        #[test]
        fn the_contents_tell_every_place_and_every_id() {
            let events = events();
            let (_, contents) = encode(&events).unwrap();
            let text = serde_json::to_string(&contents).unwrap();
            assert!(text.len() < 10 * events.len(), "{} bytes", text.len());
            let contents: Contents = serde_json::from_str(&text).unwrap();
            let mut ordinals: Vec<_> = contents.ordinals().collect();
            ordinals.sort_unstable();
            assert!(ordinals.iter().eq(events.iter().map(|e| &e.ordinal)));
            assert_eq!(contents.scope("auth").collect::<Vec<_>>(), [(7, 3)]);
            let last = contents.scope("global").last();
            assert_eq!(last, Some((1038, 1_000_000 + 998 * 998)));
            assert_eq!(contents.scope("local").count(), 0);
            let has = |id: &str| contents.may_have(&Hashed::new(id));
            assert!(events.iter().all(|event| has(&event.operation_id)));
            let wrong = (0..20_000).filter(|n| has(&format!("other-{n}"))).count();
            assert!(wrong < 20, "{wrong} of 20000");

            let gap = [event(1, "global", 0), event(2, "global", 2)];
            assert!(encode(&gap).is_err());
        }

        #[test]
        fn each_block_can_be_read_alone() {
            let events = events();
            let (file, contents) = encode(&events).unwrap();
            let name = name("doc", 3, 5, &file);
            assert!(name.starts_with(&folder("doc")) && !name.contains("doc"));
            assert_eq!(contents.blocks(), events.len().div_ceil(BLOCK));
            let mut found = Vec::new();
            for number in 0..contents.blocks() {
                let part = contents.part(&(number..number + 1));
                let block = &file[part.start as usize..part.end as usize];
                contents.check(&name, number, block).unwrap();
                let own = decode(block).unwrap();
                assert!(
                    own.iter()
                        .all(|event| contents.block(event.ordinal) == number)
                );
                found.extend(own);
                for damaged in [&block[..block.len() - 1], &[]] {
                    let error = contents.check(&name, number, damaged).unwrap_err();
                    assert!(error.is_temporary(), "{error}");
                }
            }
            let text = |events: &[Event<Text>]| serde_json::to_string(events).unwrap();
            assert_eq!(text(&found), text(&events));

            // The file is also one gzip file with a line for each operation.
            let mut lines = String::new();
            MultiGzDecoder::new(&file[..])
                .read_to_string(&mut lines)
                .unwrap();
            assert_eq!(lines.lines().count(), 1 + events.len());
            assert!(lines.starts_with(&format!("{{\"format\":\"{FORMAT}\"")));
        }

        #[test]
        fn large_operations_make_small_blocks() {
            let mut events = events();
            let large = format!("\"{}\"", "x".repeat(BLOCK_BYTES));
            events[1].payload = RawValue::from_string(large).unwrap();
            let (_, contents) = encode(&events[..4]).unwrap();
            assert_eq!(contents.blocks(), 2);
            assert_eq!(contents.block(events[1].ordinal), 0);
            assert_eq!(contents.block(events[2].ordinal), 1);
        }

        #[test]
        fn the_oldest_use_goes_first() {
            let mut recent = Recent::new(10);
            for n in 0..3 {
                recent.put(n, n, 4);
            }
            assert_eq!((recent.get(&0), recent.get(&1)), (None, Some(1)));
            recent.put(3, 3, 4);
            assert_eq!((recent.get(&2), recent.get(&1)), (None, Some(1)));
            recent.put(1, 9, 11);
            assert_eq!(recent.get(&1), None);
        }
    }
}
