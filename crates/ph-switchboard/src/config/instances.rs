//! What several servers with one database cannot have.
use super::Config;
use anyhow::{Result, ensure};
use ph_runtime::Instances;

impl Config {
    pub(crate) fn is_one_of_many(&self) -> bool {
        self.node.instances == Instances::Many
    }
    pub(super) fn check_instances(&self) -> Result<()> {
        if !self.is_one_of_many() {
            ensure!(
                self.server.run_due_token_env.is_none(),
                "server.runDueTokenEnv is for servers with node.role \"requests\". Set node.instances to \"many\", or remove it"
            );
            return Ok(());
        }
        let attachments = &self.attachments;
        ensure!(
            !attachments.enabled || attachments.bucket.is_some(),
            "node.instances \"many\" needs S3 for attachments, because the disk of one server is not there for the others. Set attachments.bucket, or PH_ATTACHMENT_STORAGE=s3 with its variables, or turn attachments off with attachments.enabled"
        );
        ensure!(
            self.privacy.is_none(),
            "privacy erases what one server has, and not what the others keep. Remove `privacy`, or set node.instances to \"one\""
        );
        ensure!(
            !self.authorization.owner_claim,
            "authorization.ownerClaim keeps the owner on the disk of one server. Set the administrators, or set node.instances to \"one\""
        );
        ensure!(
            !self.authorization.offline_credentials,
            "authorization.offlineCredentials lets one server remember a credential while Renown is away, and it cannot know what another one learned about it. Turn it off, or set node.instances to \"one\""
        );
        Ok(())
    }
}
