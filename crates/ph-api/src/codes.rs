//! Who can give which error code.
use crate::{OBJECT_UNAVAILABLE, STORE_MOVED, STORE_UNAVAILABLE, WRITE_UNCONFIRMED};

/// The codes that only the server itself gives. Clients and peers decide with
/// them, so package code cannot use them: a sync client continues after some,
/// and others say that a request never ran.
pub(crate) const SERVER_CODES: &[&str] = &[
    "ANSWER_TOO_LARGE",
    "AUTH_EVALUATION_UNSUPPORTED",
    "ActionDeniedError",
    "ChannelOwnerMismatchError",
    "DRIVES_APART",
    "DRIVE_MOVING",
    "DRIVE_NEEDED",
    "HOST_NOT_ALLOWED",
    "InvalidSignatureError",
    "MALFORMED_STORED_OPERATION",
    OBJECT_UNAVAILABLE,
    "PAYLOAD_TOO_LARGE",
    "PEER_PROTOCOL_UNSUPPORTED",
    "PERSISTED_QUERY_NOT_SUPPORTED",
    "QUERY_TOO_COMPLEX",
    "RATE_LIMITED",
    "RECORD_DAMAGED",
    "REFUSAL_NOT_RECORDED",
    "REQUEST_TIMEOUT",
    "SERVER_BUSY",
    "SERVER_SHUTDOWN",
    "SIGNED_ACTION_REQUIRED",
    STORE_MOVED,
    STORE_UNAVAILABLE,
    "SUBGRAPH_NOT_FOUND",
    "SUBGRAPH_RETIRED",
    "SUBSCRIPTION_LAGGED",
    "TIMEOUT",
    "TOO_MANY_NAMES",
    "TOO_MANY_STREAMS",
    "TOO_MANY_SUBSCRIPTIONS",
    "TRUST_UNAVAILABLE",
    "WORKFLOW_SYNCING",
    WRITE_UNCONFIRMED,
    "WRONG_OBJECT",
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Refusal;
    use ph_wire::Fault;
    use serde_json::json;
    use std::{collections::BTreeSet, fs, path::Path};

    /// Codes that package code can use too. They say something about one
    /// request or document, and nothing about the server. A client can repeat a
    /// request because of `TOO_MANY_REQUESTS`, and a package can want that.
    const OPEN: &[&str] = &[
        "AmbiguousIdentifierError",
        "BAD_REQUEST",
        "BAD_USER_INPUT",
        "ConsistencyTimeoutError",
        "DocumentAlreadyExistsError",
        "DocumentDeletedError",
        "DocumentNotDeletedError",
        "DocumentNotFoundError",
        "DocumentPurgedError",
        "DocumentSlugAlreadyExistsError",
        "DowngradeNotSupportedError",
        "EXECUTOR_CRASHED",
        "EXPECTED_EVENT_STREAM",
        "ErasureRequestNotFoundError",
        "ExcessiveReshuffleError",
        "FORBIDDEN",
        // The standard codes of GraphQL. The server knows its own ones, because
        // they have no path.
        "GRAPHQL_PARSE_FAILED",
        "GRAPHQL_VALIDATION_FAILED",
        "GroupClosedError",
        "GroupInUseError",
        "HISTORY_TOO_LARGE",
        "INTERNAL_SERVER_ERROR",
        "InvalidOperationTimestampError",
        "JOB_NOT_FOUND",
        "JobTimeoutError",
        "MUTATION_REQUIRES_POST",
        "ModelUnavailable",
        "NOT_FOUND",
        "OPERATION_REJECTED",
        "OPERATION_RESOLUTION_FAILURE",
        "PurgeBusyError",
        "ReactorBusyError",
        "ReducerError",
        "RelationshipNotFoundError",
        "RemoteNotFoundError",
        "ReservedActionError",
        "SERIALIZATION_FAILED",
        "StoreFullError",
        "SubmittedUndoRefusedError",
        "TOO_MANY_REQUESTS",
        "UNAUTHENTICATED",
        "UnsupportedProtocolVersionError",
        "UpgradePreconditionFailedError",
        "WriteRefusedError",
    ];
    /// How the types of actions and the variables of a build begin.
    const OTHERS: &[&str] = &[
        "ADD_",
        "CARGO_",
        "CREATE_",
        "INITIALIZE_",
        "PH_",
        "REMOVE_",
        "SET_",
        "UPDATE_",
        "UPGRADE_",
    ];

    /// The words in quotation marks that look like `ONE_CODE`. This reads only
    /// this crate, which writes the GraphQL errors. The HTTP routes of other
    /// crates have codes of their own, and no package code answers there.
    fn words(folder: &Path, found: &mut BTreeSet<String>) {
        for entry in fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                words(&path, found);
            } else if path.extension().is_some_and(|kind| kind == "rs") {
                let text = fs::read_to_string(path).unwrap();
                let word = |word: &&str| {
                    word.contains('_')
                        && word.starts_with(|c: char| c.is_ascii_uppercase())
                        && word.chars().all(|c| c.is_ascii_uppercase() || c == '_')
                };
                found.extend(text.split('"').filter(word).map(str::to_owned));
            }
        }
    }

    #[test]
    fn each_code_belongs_to_the_server_or_is_open_to_packages() {
        let mut codes = Fault::ALL.iter().map(|f| f.name().to_owned()).collect();
        words(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut codes,
        );
        codes.retain(|code| !OTHERS.iter().any(|start| code.starts_with(start)));
        assert!(codes.len() > 60, "{}", codes.len());
        let unknown: Vec<_> = codes
            .iter()
            .map(String::as_str)
            .filter(|code| SERVER_CODES.contains(code) == OPEN.contains(code))
            .collect();
        assert!(
            unknown.is_empty(),
            "can package code use these? Add each to one of the lists: {unknown:?}"
        );
        for code in codes {
            let extensions = [("code".to_owned(), json!(code))].into_iter().collect();
            let thrown = Refusal::thrown("a package failed".into(), extensions);
            let expected = match SERVER_CODES.contains(&code.as_str()) {
                true => "INTERNAL_SERVER_ERROR",
                false => code.as_str(),
            };
            assert_eq!(thrown.code(), expected);
        }
    }
}
