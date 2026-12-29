//! What package code may ask about the caller of the current request. Every
//! answer comes from the live permissions. An answer that the host cannot
//! give during an outage is an error, never a refusal or an empty list.
use super::*;
use ph_rt::time::{Duration, Instant};
use serde_json::Value;

/// A right on one document, as the TypeScript authorization service names it.
#[derive(Clone, Copy, Debug)]
pub enum Right<'a> {
    Read,
    Write,
    Manage,
    /// Execute one type of operation.
    Execute(&'a str),
}
impl Right<'_> {
    fn check(
        self,
        auth: &Authorization,
        id: &str,
        user: Option<&str>,
        links: Option<&Links>,
    ) -> bool {
        match self {
            Self::Read => auth.access_via(id, user, PermissionLevel::Read, links),
            Self::Write => auth.access_via(id, user, PermissionLevel::Write, links),
            Self::Manage => auth.can_manage(id, user),
            Self::Execute(operation) => auth.can_mutate_via(id, operation, user, links),
        }
    }
}

pub(super) fn unavailable<T>(_: std::sync::PoisonError<T>) -> anyhow::Error {
    anyhow::anyhow!("authorization unavailable")
}

/// Another try can succeed, as after a conflict in the store.
pub(super) fn changing() -> anyhow::Error {
    let busy = StoreError::Conflict("the parents of a document".into());
    anyhow::Error::new(busy)
        .context("authorization unavailable, the parents of a document are changing")
}

impl Permissions {
    /// `None` while a commit changes the parents of the document.
    pub(super) fn answer(
        &self,
        id: &str,
        user: Option<&str>,
        right: Right<'_>,
    ) -> Result<Option<bool>> {
        if self.1.read().map_err(unavailable)?.contains(id) {
            // Its creation has not finished, so nobody can use it yet.
            return Ok(Some(false));
        }
        if !self.knows(id) && !matches!(right, Right::Execute("CREATE_DOCUMENT")) {
            return Ok(Some(false));
        }
        self.judge(id, user, |auth, links| right.check(auth, id, user, links))
    }
}

impl RequestContext {
    /// The settings of the host that decide access.
    pub fn access_settings(&self) -> Result<Value> {
        let auth = self.host.permissions.0.read().map_err(unavailable)?;
        Ok(
            json!({"policy":auth.policy(),"admins":auth.admins(),"defaultProtection":auth.default_protection()}),
        )
    }
    /// What the caller may do on the whole server.
    pub fn caller_access(&self) -> Result<Value> {
        self.valid()?;
        let auth = self.host.permissions.0.read().map_err(unavailable)?;
        let user = self.subject.address.as_deref();
        Ok(json!({"supremeAdmin":auth.is_supreme_admin(user),"canCreate":auth.can_create(user)}))
    }
    /// Whether the caller can create a document or change at least one. Every
    /// policy that lets an account change a document also lets it create one,
    /// so this does not read the grants.
    pub fn can_contribute(&self) -> Result<bool> {
        Ok(self.caller_access()?["canCreate"] == true)
    }
    /// Whether only an account may store something here that is no document,
    /// such as a file. On an `OPEN` server everybody may, because everybody can
    /// create and edit documents there.
    pub fn needs_account(&self) -> Result<bool> {
        let auth = self.host.permissions.0.read().map_err(unavailable)?;
        Ok(self.host.requires_identity() || auth.policy() != AuthorizationPolicy::Open)
    }
    /// Whether the caller has the right on a document, by its canonical id. Until
    /// the repair, nobody has one below a damaged document.
    pub async fn authorize(&self, id: &str, right: Right<'_>) -> Result<bool> {
        let ids = vec![id.to_owned()];
        Ok(!self.permitted(ids, right).await?.is_empty())
    }
    /// Whether the signed-in caller has the right on something that has an ID
    /// but is no document, such as a workflow of the settings. Administrators
    /// have every right. Everyone else needs a grant for this ID.
    pub fn granted(&self, id: &str, right: Right<'_>) -> bool {
        let user = self.subject.address.as_deref();
        let granted = |auth: &Authorization| {
            auth.policy() != AuthorizationPolicy::Open
                && match right {
                    Right::Read => auth.granted(id, user, PermissionLevel::Read),
                    Right::Write => auth.granted(id, user, PermissionLevel::Write),
                    Right::Manage => auth.granted(id, user, PermissionLevel::Admin),
                    Right::Execute(operation) => auth.granted_operation(id, operation, user),
                }
        };
        self.valid().is_ok()
            && self.user().is_some()
            && self.host.permissions.of(id, granted).unwrap_or(false)
    }
    /// Whether [`Self::granted`] can be true for any ID.
    pub fn granted_anything(&self) -> bool {
        let permissions = &self.host.permissions;
        let user = self.subject.address.as_deref();
        let granted = || {
            let auth = permissions.0.read().map_err(unavailable)?;
            if auth.policy() == AuthorizationPolicy::Open {
                return Ok(false);
            }
            let mut found = auth.granted_anything(user);
            if let Some(rows) = permissions.4.as_ref().filter(|_| !found) {
                let mut one = auth.rules();
                rows.visit(|id, row| {
                    one.set_permissions(id, Some(row));
                    found = one.granted_anything(user);
                    one.set_permissions(id, None);
                    !found
                })?;
            }
            anyhow::Ok(found)
        };
        self.valid().is_ok() && self.user().is_some() && granted().unwrap_or(false)
    }
    /// Whether this ID belongs to a document of this server, also to one that
    /// was deleted or that the caller cannot read.
    pub async fn is_document(&self, id: &str) -> Result<bool> {
        Ok(
            ph_wire::validate_name(id).is_ok()
                && self.host.reactor.is_document_id_taken(id).await?,
        )
    }
    /// Whether the caller can read the document with this canonical ID: by the
    /// permissions of this server, and by the signed policy of the document.
    pub async fn can_open(&self, id: &str) -> Result<bool> {
        Ok(ph_wire::validate_name(id).is_ok()
            && self.authorize(id, Right::Read).await?
            && self.is_served(&DocumentKey::main(id), None).await?)
    }
    /// The documents that the permissions of the host let the caller read.
    /// Only the `DOCUMENT_PERMISSIONS` policy decides per document. Those below
    /// a damaged one are not in the list.
    pub async fn readable_documents(&self) -> Result<Vec<String>> {
        let index = self.host.permissions.2.as_ref();
        let ids = index
            .context("the access policy does not decide per document")?
            .documents()
            .await?;
        self.permitted(ids, Right::Read).await
    }
    async fn permitted(&self, mut ids: Vec<String>, right: Right<'_>) -> Result<Vec<String>> {
        let user = self.subject.address.as_deref();
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut permitted = vec![];
        loop {
            self.valid()?;
            let mut waiting = vec![];
            for (n, id) in ids.into_iter().enumerate() {
                if n % 1024 == 1023 {
                    ph_rt::yield_now().await;
                }
                match self.host.permissions.answer(&id, user, right) {
                    Ok(Some(true)) => permitted.push(id),
                    Ok(Some(false)) => {}
                    Ok(None) => waiting.push(id),
                    Err(error) if ph_sdk::reactor::damage(&error).is_some() => {}
                    Err(error) => return Err(error),
                }
            }
            if waiting.is_empty() {
                self.valid()?;
                return Ok(permitted);
            }
            if Instant::now() >= deadline {
                return Err(changing());
            }
            ph_rt::time::sleep(Duration::from_millis(5)).await;
            ids = waiting;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_host_that_cannot_answer_gives_an_error() -> Result<()> {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let policy = AuthorizationPolicy::DocumentPermissions;
        let host = Host::new(
            reactor,
            Authorization::new(policy, [], false),
            Credentials::default(),
        );
        let ctx = host.request(Identity::default());
        assert!(ctx.authorize("open", Right::Read).await?);
        assert!(ctx.readable_documents().await?.is_empty());

        // A writer that panics leaves permissions that nobody can trust.
        let permissions = host.permissions.0.clone();
        let writer = std::thread::spawn(move || {
            let _guard = permissions.write();
            panic!("a failed change");
        });
        assert!(writer.join().is_err());
        assert!(ctx.authorize("open", Right::Read).await.is_err());
        assert!(ctx.caller_access().is_err());
        assert!(ctx.access_settings().is_err());
        Ok(())
    }
}
