//! Pure, deterministic operations on v3 history. Stream indexes are local.
//! Network input provides actions, never the receiver's rewind or verdict.
mod apart;
mod checkpoint;
mod document;
mod draft;
mod late;
mod links;
mod members;
mod placement;
pub use apart::{Apart, Contents, runs_apart};
pub use checkpoint::{Checkpoint, Suffix};
pub use late::{Late, LateEdit, Prefix};
pub use links::{EdgeChange, Link};
pub use members::{GroupMark, MemberChange, Membership};
pub use placement::{DriveLayout, declared_node, detach_file, edges, record};
mod replay;
mod retraction;
pub use document::{Created, Creation, Document, Edge, Header, ModelUnavailable, model_at};
pub use replay::{DOCUMENT_DELETED, Evidence, Projection, Replay, ReplayOptions, SubjectBindings};
mod stream;
mod upgrades;
pub use upgrades::is_migration;

pub use retraction::{
    Retractions, Targets, grouped_targets, is_content, is_header, recent_targets, targets,
    undoable, unmet,
};
pub use stream::{Delta, History, genesis_rank, leave_too_long, merged_order, positional};
