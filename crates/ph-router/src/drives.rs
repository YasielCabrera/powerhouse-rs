use crate::{
    DocumentKey, Result, Router, Value,
    dispatch::{Aim, Call, Kind},
};
use anyhow::Context;
use ph_remote::{Document, DriveNode, DriveNodes, Parent, drive::Node};

/// The files and folders of one drive, on the backend that holds it.
#[derive(Clone)]
pub struct Drive<'a> {
    router: &'a Router,
    key: DocumentKey,
}
impl Router {
    /// The files and folders of a drive.
    pub fn drive(&self, id: &str) -> Drive<'_> {
        Drive {
            router: self,
            key: DocumentKey::main(id),
        }
    }
}
impl Drive<'_> {
    async fn ask<T, Fut>(&self, run: impl Fn(ph_remote::Client) -> Fut) -> Result<T>
    where
        Fut: Future<Output = Result<T>>,
    {
        let run = &run;
        let ask = |call: Call| run(call.client());
        let aim = Aim::drive(&self.key);
        self.router.attempt(aim, Kind::Read, ask).await
    }
    async fn edit<T, Fut>(&self, run: impl Fn(ph_remote::Drive) -> Fut) -> Result<T>
    where
        Fut: Future<Output = Result<T>>,
    {
        let run = &run;
        let id = &self.key.document_id;
        let edit = |call: Call| {
            let drive = call.writer().drive(id);
            run(drive)
        };
        let aim = Aim::drive(&self.key);
        self.router.attempt(aim, Kind::Write, edit).await
    }

    /// Find a file or a folder by its ID.
    pub async fn node(&self, id: &str) -> Result<Option<DriveNode>> {
        let drive = &self.key.document_id;
        self.ask(|client| async move { client.drive_node(drive, id).await })
            .await
    }
    /// List files and folders, page by page.
    pub async fn nodes(
        &self,
        parent: Parent<'_>,
        kind: Option<ph_remote::Kind>,
        cursor: &str,
        limit: u32,
    ) -> Result<DriveNodes> {
        let drive = &self.key.document_id;
        self.ask(
            |client| async move { client.drive_nodes(drive, parent, kind, cursor, limit).await },
        )
        .await
    }
    /// A folder and all that is in it.
    pub async fn descendants(&self, root: &str) -> Result<Vec<DriveNode>> {
        let drive = &self.key.document_id;
        self.ask(|client| async move { client.descendants(drive, root).await })
            .await
    }

    /// Add a folder.
    pub async fn add_folder(&self, name: &str, parent: Option<&str>) -> Result<Node> {
        self.edit(|drive| async move { drive.mkdir(name, parent).await })
            .await
    }
    /// Store a new file. If another backend has its ID, nothing is written.
    pub async fn add_file(&self, draft: &Value, parent: Option<&str>) -> Result<Document> {
        let header = &draft["header"];
        let file = header["id"].as_str().context("missing document id")?;
        let file = &DocumentKey::main(file);
        let kind = header["documentType"].as_str();
        let types = &[kind.context("missing document type")?.to_owned()];
        let id = &self.key.document_id;
        let add = |call: Call| async move {
            self.router.check_models(&call.backend, types).await?;
            self.router.check_beside(&call.backend, file).await?;
            let writer = call.writer();
            let stored = if writer.is_signed() {
                writer.drive(id).add_draft(draft, parent).await?
            } else {
                let stored = writer.create(draft, Some(id)).await?;
                if parent.is_some() {
                    let placed = writer.drive(id).move_node(&stored.id, parent).await;
                    placed.with_context(|| {
                        format!("document {} exists, but not in its folder", stored.id)
                    })?;
                }
                stored
            };
            self.router.remember(file, &call.backend, None);
            Ok(stored)
        };
        let aim = Aim::drive(&self.key);
        self.router.attempt(aim, Kind::Write, add).await
    }
    /// Let the server create an empty file.
    pub async fn create_file(
        &self,
        model: &str,
        name: &str,
        parent: Option<&str>,
    ) -> Result<Document> {
        let types = &[model.to_owned()];
        let id = &self.key.document_id;
        let create = |call: Call| async move {
            self.router.check_models(&call.backend, types).await?;
            let file = call.writer().drive(id).create(model, name, parent).await?;
            let key = DocumentKey::main(&file.id);
            self.router.remember(&key, &call.backend, None);
            Ok(file)
        };
        let aim = Aim::drive(&self.key);
        self.router.attempt(aim, Kind::Write, create).await
    }
    /// Rename a file or a folder.
    pub async fn rename_node(&self, id: &str, name: &str) -> Result<Node> {
        self.edit(|drive| async move { drive.rename(id, name).await })
            .await
    }
    /// Move a file or a folder. No parent is the top of the drive.
    pub async fn move_node(&self, id: &str, parent: Option<&str>) -> Result<Node> {
        self.edit(|drive| async move { drive.move_node(id, parent).await })
            .await
    }
    /// Take a file, or a folder with its contents, out of the drive. The
    /// documents stay. Returns how many files and folders left.
    pub async fn remove_node(&self, id: &str) -> Result<usize> {
        self.edit(|drive| async move { drive.detach(id).await })
            .await
    }
}
