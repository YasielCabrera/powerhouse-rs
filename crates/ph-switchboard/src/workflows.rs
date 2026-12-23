use anyhow::{Result, ensure};
use ph_attachments::{Options, Service, parse_ref};
use ph_extensions::async_trait;
use ph_sdk::Subject;
use ph_workflow::{File, Files, RuntimeGraph};
use serde_json::Value;

/// The workflow tools of MCP answer like the graph of the workflows.
pub(crate) struct Tools(pub RuntimeGraph);
#[async_trait]
impl ph_mcp::Workflows for Tools {
    async fn call(
        &self,
        ctx: &ph_api::RequestContext,
        tool: &str,
        arguments: &Value,
    ) -> Result<Value> {
        self.0.tool(ctx, tool, arguments).await
    }
}

/// Files that workflow steps write are ordinary attachments, uploaded by the
/// server's own account. The engine decides which run may read one back.
pub(crate) struct RunFiles {
    pub attachments: Service,
    pub account: Subject,
    pub max_bytes: u64,
}
#[async_trait]
impl Files for RunFiles {
    async fn write(&self, file: File) -> Result<String> {
        // Names come from the provider a piece talked to.
        let name: String = file
            .name
            .chars()
            .filter(|c| !c.is_control())
            .take(255)
            .collect();
        let name = Some(name.trim())
            .filter(|name| !name.is_empty())
            .unwrap_or("file");
        let options = Options::new(name, &file.mime_type);
        let reservation = self.attachments.reserve(&self.account, options).await?;
        let upload = self
            .attachments
            .put(&self.account, &reservation.reservation_id, file.data.into())
            .await?;
        Ok(upload.reference)
    }
    async fn read(&self, reference: &str) -> Result<File> {
        let (header, object) = self.attachments.get(&parse_ref(reference)?).await?;
        ensure!(
            header.size_bytes <= self.max_bytes,
            "file is larger than {} bytes",
            self.max_bytes
        );
        Ok(File {
            name: header.file_name,
            mime_type: header.mime_type,
            data: object.bytes().await?.to_vec(),
        })
    }
}
