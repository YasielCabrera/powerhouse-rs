//! Errors that a client or a peer decides with. The code is a value of its
//! own, so the text of an author or of a database cannot select another one.
use std::fmt;

/// A failure with a fixed name, and what a client may read about it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fault {
    name: &'static str,
    detail: Option<String>,
}

macro_rules! faults {
    ($($constant:ident = $name:literal,)*) => {
        impl Fault {
            $(pub const $constant: Self = Self { name: $name, detail: None };)*
            /// Every kind of fault.
            pub const ALL: &[Self] = &[$(Self::$constant,)*];
        }
    };
}
faults! {
    ACTION_DENIED = "ActionDeniedError",
    AMBIGUOUS_IDENTIFIER = "AmbiguousIdentifierError",
    AUTH_EVALUATION_UNSUPPORTED = "AUTH_EVALUATION_UNSUPPORTED",
    BAD_USER_INPUT = "BAD_USER_INPUT",
    CHANNEL_OWNER_MISMATCH = "ChannelOwnerMismatchError",
    CONSISTENCY_TIMEOUT = "ConsistencyTimeoutError",
    DOCUMENT_ALREADY_EXISTS = "DocumentAlreadyExistsError",
    DOCUMENT_DELETED = "DocumentDeletedError",
    DOCUMENT_NOT_DELETED = "DocumentNotDeletedError",
    DOCUMENT_NOT_FOUND = "DocumentNotFoundError",
    DOCUMENT_PURGED = "DocumentPurgedError",
    DOCUMENT_SLUG_ALREADY_EXISTS = "DocumentSlugAlreadyExistsError",
    DOWNGRADE_NOT_SUPPORTED = "DowngradeNotSupportedError",
    DRIVE_MOVING = "DRIVE_MOVING",
    EXECUTOR_CRASHED = "EXECUTOR_CRASHED",
    ERASURE_REQUEST_NOT_FOUND = "ErasureRequestNotFoundError",
    EXCESSIVE_RESHUFFLE = "ExcessiveReshuffleError",
    FORBIDDEN = "FORBIDDEN",
    GROUP_CLOSED = "GroupClosedError",
    GROUP_IN_USE = "GroupInUseError",
    HISTORY_TOO_LARGE = "HISTORY_TOO_LARGE",
    INTERNAL = "INTERNAL_SERVER_ERROR",
    INVALID_OPERATION_TIMESTAMP = "InvalidOperationTimestampError",
    INVALID_SIGNATURE = "InvalidSignatureError",
    JOB_TIMEOUT = "JobTimeoutError",
    MODEL_UNAVAILABLE = "ModelUnavailable",
    PEER_PROTOCOL_UNSUPPORTED = "PEER_PROTOCOL_UNSUPPORTED",
    PURGE_BUSY = "PurgeBusyError",
    // The store works, but it cannot read a record. Only an operator can help.
    RECORD_DAMAGED = "RECORD_DAMAGED",
    REACTOR_BUSY = "ReactorBusyError",
    REDUCER = "ReducerError",
    RELATIONSHIP_NOT_FOUND = "RelationshipNotFoundError",
    REMOTE_NOT_FOUND = "RemoteNotFoundError",
    RESERVED_ACTION = "ReservedActionError",
    SERVER_BUSY = "SERVER_BUSY",
    STORE_FULL = "StoreFullError",
    SIGNED_ACTION_REQUIRED = "SIGNED_ACTION_REQUIRED",
    SUBMITTED_UNDO_REFUSED = "SubmittedUndoRefusedError",
    SUBSCRIPTION_LAGGED = "SUBSCRIPTION_LAGGED",
    TRUST_UNAVAILABLE = "TRUST_UNAVAILABLE",
    UNAUTHENTICATED = "UNAUTHENTICATED",
    UNSUPPORTED_PROTOCOL_VERSION = "UnsupportedProtocolVersionError",
    UPGRADE_PRECONDITION_FAILED = "UpgradePreconditionFailedError",
    WORKFLOW_SYNCING = "WORKFLOW_SYNCING",
    WRITE_REFUSED = "WriteRefusedError",
}

impl Fault {
    /// Say more about it, for a client as well.
    pub fn because(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }
    /// Use the identifier from the request. The caller of a slug must not
    /// learn the ID of a hidden document.
    pub fn not_found(id: &str) -> Self {
        Self::DOCUMENT_NOT_FOUND.because(format!("Document not found: {id}"))
    }
    /// The changes came faster than the subscriber took them.
    pub fn lagged() -> Self {
        Self::SUBSCRIPTION_LAGGED
            .because("The subscriber missed changes. Subscribe again, then read the current state")
    }
    pub fn purged(id: &str) -> Self {
        Self::DOCUMENT_PURGED.because(format!("Document {id} was purged"))
    }
    /// The fault with this name, such as one from a stored job.
    pub fn named(name: &str) -> Option<Self> {
        Self::ALL.iter().find(|fault| fault.name == name).cloned()
    }
    /// The outermost fault of an error.
    pub fn of(error: &anyhow::Error) -> Option<&Self> {
        error.downcast_ref()
    }
    /// Whether an error is this kind of fault, with any detail.
    pub fn caused(&self, error: &anyhow::Error) -> bool {
        Self::of(error).is_some_and(|fault| fault.name == self.name)
    }
    pub fn name(&self) -> &'static str {
        self.name
    }
    pub fn detail(&self) -> Option<&str> {
        self.detail.as_deref()
    }
}
impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name)?;
        match &self.detail {
            Some(detail) => write!(f, ": {detail}"),
            None => Ok(()),
        }
    }
}
impl std::error::Error for Fault {}
