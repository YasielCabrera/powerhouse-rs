//! Several objects of a platform that are one server, see
//! [`ph_api::Peers`]. The first one is the home. It has the packages, the
//! connections to other servers and the workflows of the settings, and the
//! others take the packages from it.
use crate::{Config, moves::Step, packages::Packages, services::Embedded};
use anyhow::{Context, Result, ensure};
use ph_api::{HOME, Host, Peers};
use ph_rt::duty::{Budget, Duty, Next, Place};
use ph_store::Store;
use serde::{Deserialize, Serialize};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// The place of one object among all that are the same server.
#[derive(Clone)]
pub struct Objects {
    pub own: usize,
    pub count: usize,
    pub peers: Arc<dyn Peers>,
    /// The storage of the files of the object with this number, if this server
    /// has attachments.
    pub files: Option<Folders>,
}
pub type Folders = Arc<dyn Fn(usize) -> Arc<dyn ph_attachments::Blobs> + Send + Sync>;
/// What the objects ask each other about packages and moves. All other questions are
/// for [`Host::answer_object`].
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind", content = "of")]
enum Question {
    /// What the home has installed.
    Packages,
    /// Whether the object has this reservation of an upload.
    Upload(String),
    /// The home has other packages now. The answer comes when they are here.
    PackagesChanged,
    /// A drive moves from the one that asks to this object.
    Move(Step),
}
impl Question {
    fn text(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
}

impl Config {
    /// Prepare the settings for the object with this number.
    pub fn for_object(&mut self, own: usize, count: usize) -> Result<()> {
        if count == 1 {
            return Ok(());
        }
        const ONE: &str = "Remove it, or set PH_SWITCHBOARD_OBJECTS to 1";
        ensure!(
            self.privacy.is_none(),
            "privacy erases what one object has, and not what the others keep. {ONE}"
        );
        ensure!(
            !self.authorization.owner_claim,
            "authorization.ownerClaim keeps the owner in one object. {ONE}"
        );
        ensure!(
            !self.authorization.offline_credentials,
            "authorization.offlineCredentials lets one object remember a credential while Renown is away, and it cannot know what another one learned about it. {ONE}"
        );
        if own != HOME {
            self.node.drives.clear();
            self.peers.clear();
            self.workflows.clear();
            self.host_plugins = None;
        }
        Ok(())
    }
}
impl Objects {
    pub(crate) fn is_home(&self) -> bool {
        self.own == HOME
    }
    /// Give a new object the packages of the home before its first start.
    /// Without them it would refuse documents that the others take.
    pub async fn prepare(&self, store: &dyn Store) -> Result<()> {
        if self.is_home() || ph_runtime::knows_packages(store).await? {
            return Ok(());
        }
        let packages = self.peers.ask(HOME, Question::Packages.text()?);
        let packages = packages
            .await
            .context("a new object needs the packages of the first one, which gives no answer")?;
        ph_runtime::first_packages(store, serde_json::from_str(&packages)?).await
    }
}

/// Takes the packages of the home once after each start, and again after a
/// failure.
#[derive(Clone)]
pub(crate) struct Following(Arc<State>);
struct State {
    host: Host,
    packages: Packages,
    due: AtomicBool,
}
impl Following {
    pub fn new(host: Host, packages: Packages) -> Self {
        Self(Arc::new(State {
            host,
            packages,
            due: AtomicBool::new(true),
        }))
    }
    async fn follow(&self) -> Result<()> {
        // Another change can come while this one is on its way.
        self.0.due.store(false, Ordering::SeqCst);
        let followed = async {
            let records = self.0.host.ask_home(Question::Packages.text()?).await?;
            let records = serde_json::from_str(&records)?;
            self.0.packages.follow_home(records).await
        };
        let followed = Box::pin(followed).await;
        if followed.is_err() {
            self.0.due.store(true, Ordering::SeqCst);
        }
        followed
    }
}
#[ph_rt::async_trait]
impl Duty for Following {
    fn name(&self) -> &str {
        "powerhouse/packages/home"
    }
    fn place(&self) -> Place {
        Place::Process
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        if self.0.due.load(Ordering::SeqCst) {
            budget.item();
            self.follow().await?;
        }
        Ok(Next::Change(None))
    }
}

/// The question of an object about the move of a drive.
pub(crate) fn about_move(step: Step) -> Result<String> {
    Question::Move(step).text()
}
/// Tell the other objects that the home has other packages now.
pub(crate) async fn tell(host: &Host) -> Result<()> {
    host.tell_objects(&Question::PackagesChanged.text()?).await
}

impl Embedded {
    /// Answer a question of [`Peers::ask`]. The caller of this has to know that
    /// it comes from an object of this server.
    pub async fn answer_object(&self, question: &str) -> Result<String> {
        let Ok(own) = serde_json::from_str(question) else {
            return self.api.host.answer_object(question).await;
        };
        match own {
            Question::Packages => {
                let records = self.managed.manager().records();
                Ok(records.to_string())
            }
            Question::Upload(id) => {
                let has = match &self.attachments {
                    Some(service) => service.has_reservation(&id).await?,
                    None => false,
                };
                Ok(has.to_string())
            }
            Question::PackagesChanged => {
                let following = self.following.as_ref();
                following.context("this is the home")?.follow().await?;
                Ok("null".into())
            }
            Question::Move(step) => {
                let moves = self.moves.as_ref();
                moves.context("this is one object")?.answer(step).await
            }
        }
    }
}
