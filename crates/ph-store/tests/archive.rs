//! The file of a backup.
use crate::common;
use ph_store::{
    Commit, Export, LAYOUT, MemoryStore, Result, Store, StoreError,
    archive::{Cutter, Header, Place, Reader, Writer, write},
    transfer::copy,
};
use serde_json::json;

async fn store() -> Result<MemoryStore> {
    let store = MemoryStore::default();
    let mut batch = Commit::default();
    for n in 0..200 {
        batch
            .append(common::append("doc", "main", "global", n))
            .put("records", n.to_string(), json!(format!("a line\n{n}")));
    }
    batch.append(common::append("erased", "main", "global", 0));
    batch.put("records", "long", json!("x".repeat(3_000_000)));
    store.commit(batch).await?;
    let mut batch = Commit::default();
    batch.purge("erased").delete("records", "7");
    store.commit(batch).await?;
    Ok(store)
}
async fn archive(store: &MemoryStore) -> Result<Vec<u8>> {
    let header = Header::new(Some("did:key:server".into()));
    let mut export = store.begin_export().await?;
    let (bytes, end) = write(export.as_mut(), Writer::new(Vec::new(), &header)?).await?;
    assert_eq!((end.head, end.events), (201, 200));
    assert_eq!((end.records, end.purged), (201, 1));
    Ok(bytes)
}
/// Read an archive into a new store, as a restore does.
async fn read(bytes: &[u8]) -> (MemoryStore, Result<u64>) {
    let store = MemoryStore::default();
    let result = match Reader::new(bytes) {
        Ok(mut reader) => copy(&mut reader, &store).await,
        Err(error) => Err(error),
    };
    (store, result)
}
fn unpack(bytes: &[u8]) -> String {
    let mut text = String::new();
    let mut reader = flate2::read::MultiGzDecoder::new(bytes);
    std::io::Read::read_to_string(&mut reader, &mut text).unwrap();
    text
}
fn pack(text: &str) -> Vec<u8> {
    let mut out = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    std::io::Write::write_all(&mut out, text.as_bytes()).unwrap();
    out.finish().unwrap()
}

#[tokio::test]
async fn an_archive_has_the_whole_store() -> Result<()> {
    let source = store().await?;
    let bytes = archive(&source).await?;
    let (copy, head) = read(&bytes).await;
    assert_eq!(head?, 201);
    assert_eq!(copy.export().await?, source.export().await?);
    let mut reader = Reader::new(bytes.as_slice())?;
    assert_eq!(reader.header().identity.as_deref(), Some("did:key:server"));
    while reader.next().await?.head.is_none() {}
    assert_eq!(reader.end().sha256.len(), 64);

    // A program can also compress each part alone.
    let text = unpack(&bytes);
    let half = text.floor_char_boundary(text.len() / 2);
    let parts = [pack(&text[..half]), pack(&text[half..])].concat();
    assert_eq!(read(&parts).await.1?, 201);
    Ok(())
}

#[tokio::test]
async fn an_archive_that_is_cut_or_changed_fills_nothing() -> Result<()> {
    let bytes = archive(&store().await?).await?;
    let text = unpack(&bytes);
    let lines: Vec<_> = text.lines().map(|line| format!("{line}\n")).collect();
    let mut wrong = vec![
        ("nothing", Vec::new()),
        ("text", b"no archive".to_vec()),
        (
            "another line after the last one",
            pack(&(text.clone() + "{}\n")),
        ),
        ("text after the archive", [&bytes[..], b"more"].concat()),
        ("a changed letter", pack(&text.replacen("速度", "速渡", 1))),
        (
            "a changed count",
            pack(&text.replacen("\"events\":200", "\"events\":199", 1)),
        ),
        (
            "a changed head",
            pack(&text.replacen("\"head\":201", "\"head\":202", 1)),
        ),
    ];
    for part in [1, 2, 3, 7, 50, 99] {
        let end = bytes.len() * part / 100;
        wrong.push(("a cut file", bytes[..end].to_vec()));
    }
    wrong.push(("the last bytes are gone", bytes[..bytes.len() - 9].to_vec()));
    for (name, gone) in [
        ("the first line", 0),
        ("a line", 100),
        ("the last line", lines.len() - 1),
    ] {
        let mut lines = lines.clone();
        lines.remove(gone);
        wrong.push((name, pack(&lines.concat())));
    }
    let mut swapped = lines.clone();
    let record = lines
        .iter()
        .position(|line| line.starts_with("{\"record\""))
        .unwrap();
    swapped.swap(record, record + 1);
    wrong.push(("two lines in another order", pack(&swapped.concat())));
    for (name, bytes) in wrong {
        let (store, result) = read(&bytes).await;
        assert!(
            matches!(result, Err(StoreError::Invalid(_))),
            "{name}: {result:?}"
        );
        assert_eq!(store.export().await?.records, [], "{name}");
    }

    let layout = |n: u32| format!("\"layout\":{n}");
    let later = text.replacen(&layout(LAYOUT), &layout(LAYOUT + 1), 1);
    let refused = read(&pack(&later)).await.1;
    assert!(matches!(refused, Err(StoreError::Schema(n)) if n == i64::from(LAYOUT) + 1));
    let later = pack(&text.replacen("\"version\":2", "\"version\":3", 1));
    let error = read(&later).await.1.unwrap_err().to_string();
    assert!(error.contains("version 3"), "{error}");
    Ok(())
}

/// The parts of an archive, and how a program goes on after a stop.
#[tokio::test]
async fn an_archive_comes_in_parts() -> Result<()> {
    let store = store().await?;
    let mut large = Commit::default();
    large.put("records", "large", json!("x".repeat(300_000)));
    store.commit(large).await?;
    let (whole, end) = write(
        store.begin_export().await?.as_mut(),
        Writer::new(Vec::new(), &Header::new(None))?,
    )
    .await?;
    let mut cutter = Cutter::new(&whole[..]);
    let (mut parts, mut place, mut lines) = (0, None::<Place>, Vec::new());
    let mut head = None;
    while let Some(part) = cutter.next(20_000)? {
        assert_eq!(head, None);
        let before = place.as_ref().map_or(0, Place::lines);
        assert_eq!(part.lines, before);
        if let Some(place) = &place {
            assert_eq!(part.digest, place.digest());
        }
        // Another program can cut at this place.
        let mut again = Cutter::new(&whole[..]);
        assert!(again.skip_to(part.lines, &part.digest)?);
        assert_eq!(again.next(20_000)?.unwrap().data, part.data);
        let mut again = Cutter::new(&whole[..]);
        assert!(!again.skip_to(part.lines + 1, &part.digest)?);

        let mut reader = Reader::part(&part.data[..], place)?;
        while !reader.is_ended() {
            let page = reader.next().await?;
            lines.extend(page.lines);
            head = page.head;
        }
        let text = serde_json::to_string(&reader.place()).unwrap();
        place = Some(serde_json::from_str(&text).unwrap());
        parts += 1;
    }
    assert!(parts > 3, "{parts} parts");
    assert_eq!(
        (head, lines.len() as u64),
        (Some(end.head), end.events + end.records + end.purged)
    );

    let copied = MemoryStore::default();
    let mut import = copied.begin_import().await?;
    import.add(lines).await?;
    import.finish(end.head).await?;
    assert_eq!(copied.export().await?, store.export().await?);
    let mut beyond = Cutter::new(&whole[..]);
    assert!(!beyond.skip_to(100_000, "")?);

    // A part that is not the next one does not have the digest of the end.
    let mut cutter = Cutter::new(&whole[..]);
    let first = cutter.next(20_000)?.unwrap();
    let mut reader = Reader::part(&first.data[..], None)?;
    while !reader.is_ended() {
        reader.next().await?;
    }
    let mut last = first.data.clone();
    while let Some(part) = cutter.next(20_000)? {
        last = part.data;
    }
    let mut reader = Reader::part(&last[..], Some(reader.place()))?;
    let result = reader.next().await;
    assert!(matches!(result, Err(StoreError::Invalid(_))), "{result:?}");
    Ok(())
}
