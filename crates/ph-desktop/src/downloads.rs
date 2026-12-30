//! The files that the menus of a drive write: a document as `.phd`, and a
//! folder as a zip file with its tree, as Connect writes both.
use crate::{
    save::{Access, Replacement},
    work::SaveDialog,
    workspace::{file_name, save_bytes},
};
use anyhow::{Context, Result};
use ph_drive::{Kind, Listing};
use ph_sdk::{Archive, Client, DocumentKey, Drive};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
};
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

/// The extension that each model gives to its files.
pub(crate) type Extensions = BTreeMap<String, String>;

fn name(archive: &Archive, title: &str, extensions: &Extensions) -> String {
    let model = archive.header["documentType"].as_str().unwrap_or_default();
    let own = archive.state.as_ref();
    let own = own.and_then(|state| state["global"]["extension"].as_str());
    let extension = match model {
        "powerhouse/document-model" => own,
        model => extensions.get(model).map(String::as_str),
    };
    file_name(title, extension)
}
async fn encode(archive: Archive) -> Result<Vec<u8>> {
    tokio::task::spawn_blocking(move || archive.encode()).await?
}
pub(crate) async fn document(
    client: Client,
    ask: SaveDialog,
    key: DocumentKey,
    extensions: Extensions,
) -> Result<()> {
    let archive = client.export(&key).await?;
    let title = archive.header["name"].as_str().unwrap_or_default();
    let Some(path) = ask(name(&archive, title, &extensions)).await else {
        return Ok(());
    };
    save_bytes(&path, &encode(archive).await?).await
}
/// Only one document at a time is in memory. The answer is the message for the
/// person, or nothing if there is no file.
pub(crate) async fn folder(
    client: Client,
    drive: Drive,
    ask: SaveDialog,
    id: String,
    extensions: Extensions,
) -> Result<Option<String>> {
    // All of them, or an error if one below the folder is damaged.
    let view = client.read();
    let nodes = drive.pages(&view).await?.descendants(&id).await?;
    let nodes: Listing = nodes.into_iter().collect();
    let nodes = nodes.descendants(&id);
    let root = nodes.first().context("The folder was deleted")?;
    // Connect writes the name without the characters of a path.
    let part = |name: &str| match name {
        "." | ".." => "-".to_owned(),
        name => name.replace(['/', '\\'], "-"),
    };
    let suggested = file_name(&root.name, None);
    let stem = suggested.trim_end_matches(".phd");
    let Some(path) = ask(format!("{stem}.zip")).await else {
        return Ok(None);
    };
    let new = Replacement::new(&path, Access::Private)?;
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
    let mut zip = ZipWriter::new(new.file()?);
    // The nodes come from the top to the bottom.
    let mut places = BTreeMap::<&str, String>::new();
    let mut taken = BTreeSet::new();
    // Two items with one name stay two items.
    let mut free = |place: String| {
        let mut name = place.clone();
        let mut number = 1;
        while !taken.insert(name.clone()) {
            name = format!("{place} (copy) {number}");
            number += 1;
        }
        name
    };
    let (mut done, mut failed) = (0, 0);
    for node in &nodes {
        let above = node.parent_folder.as_deref();
        let above = above.and_then(|above| places.get(above));
        let above = above.map_or("", String::as_str);
        let place = free(format!("{above}{}", part(&node.name)));
        if node.kind == Kind::Folder {
            let place = format!("{place}/");
            zip.add_directory(place.as_str(), options)?;
            places.insert(&node.id, place);
            continue;
        }
        let written = async {
            let archive = client.export(&DocumentKey::main(&node.id)).await?;
            let file = name(&archive, "x", &extensions);
            anyhow::Ok((format!("{place}{}", &file[1..]), encode(archive).await?))
        };
        match written.await {
            Ok((name, bytes)) => {
                let write = move || {
                    zip.start_file(name, options.large_file(false))?;
                    zip.write_all(&bytes)?;
                    anyhow::Ok(zip)
                };
                zip = tokio::task::spawn_blocking(write).await??;
                done += 1;
            }
            Err(error) => {
                tracing::warn!("cannot export {}: {error:#}", node.id);
                failed += 1;
            }
        }
    }
    tokio::task::spawn_blocking(move || {
        zip.finish()?.sync_all()?;
        new.finish()
    })
    .await??;
    Ok(Some(match failed {
        0 => format!("Downloaded {done} files"),
        _ => format!("Downloaded {done} files ({failed} failed)"),
    }))
}
