//! A group of accounts that a permission can name. Its rules and texts are the
//! ones of `packages/reactor-group` of TypeScript, whose results are in
//! `interop/group-cases.json`. The codes there, such as `InvalidGroupName`, are
//! the names of the errors here, because a code-first definition has another
//! form for a code.
use super::{Description, GROUP, GroupState, Member, Name, is_js_space};
use ph_model::{DomainError, Model, ModelBuilder, Result};

const MAX_MEMBERS: usize = 1000;
const MAX_NAME: usize = 200;
const MAX_DESCRIPTION: usize = 2000;

const INVALID_NAME: &str = "INVALID_GROUP_NAME";
const INVALID_DESCRIPTION: &str = "INVALID_GROUP_DESCRIPTION";
const INVALID_ADDRESS: &str = "INVALID_MEMBER_ADDRESS";
const DUPLICATE: &str = "DUPLICATE_MEMBER";
const TOO_MANY: &str = "GROUP_MEMBER_LIMIT_EXCEEDED";
const NOT_FOUND: &str = "MEMBER_NOT_FOUND";

pub fn group() -> Result<Model> {
    ModelBuilder::new(GROUP, "ReactorGroup", 1, GroupState::default())
        .description("Group membership for document authorization")
        .extension("phrg")
        .author("Powerhouse")
        .global::<Name>("group", "setGroupName", |state, input, _| {
            let name = trim(&input.name);
            if name.is_empty() || length(name) > MAX_NAME {
                return refuse(
                    INVALID_NAME,
                    format!("Group name must be non-empty and at most {MAX_NAME} characters"),
                );
            }
            state.name = name.into();
            Ok(())
        })
        .error("setGroupName", "InvalidGroupName", INVALID_NAME)
        .global::<Description>("group", "setGroupDescription", |state, input, _| {
            if length(&input.description) > MAX_DESCRIPTION {
                return refuse(
                    INVALID_DESCRIPTION,
                    format!("Group description must be at most {MAX_DESCRIPTION} characters"),
                );
            }
            state.description = input.description;
            Ok(())
        })
        .error(
            "setGroupDescription",
            "InvalidGroupDescription",
            INVALID_DESCRIPTION,
        )
        .global::<Member>("group", "addMember", |state, input, _| {
            let address = trim(&input.address);
            if address.is_empty() {
                return refuse(INVALID_ADDRESS, "Member address must be non-empty");
            }
            if place(state, address).is_some() {
                return refuse(DUPLICATE, format!("Address is already a member: {address}"));
            }
            if state.members.len() >= MAX_MEMBERS {
                return refuse(
                    TOO_MANY,
                    format!("A group holds at most {MAX_MEMBERS} members"),
                );
            }
            state.members.push(address.into());
            Ok(())
        })
        .error("addMember", "InvalidMemberAddress", INVALID_ADDRESS)
        .error("addMember", "DuplicateMember", DUPLICATE)
        .error("addMember", "GroupMemberLimitExceeded", TOO_MANY)
        .global::<Member>("group", "removeMember", |state, input, _| {
            let address = trim(&input.address);
            let Some(found) = place(state, address) else {
                return refuse(NOT_FOUND, format!("Address is not a member: {address}"));
            };
            state.members.remove(found);
            Ok(())
        })
        .error("removeMember", "MemberNotFound", NOT_FOUND)
        .build()
}
/// The model of the versions before the rules. It explains the hashes that they
/// stored, and nothing else uses it.
pub fn group_without_rules() -> Result<Model> {
    ModelBuilder::new(GROUP, "ReactorGroup", 1, GroupState::default())
        .global::<Name>("group", "setGroupName", |state, input, _| {
            state.name = input.name;
            Ok(())
        })
        .global::<Description>("group", "setGroupDescription", |state, input, _| {
            state.description = input.description;
            Ok(())
        })
        .global::<Member>("group", "addMember", |state, input, _| {
            if place(state, &input.address).is_none() {
                state.members.push(input.address);
            }
            Ok(())
        })
        .global::<Member>("group", "removeMember", |state, input, _| {
            let address = input.address.to_lowercase();
            state
                .members
                .retain(|member| member.to_lowercase() != address);
            Ok(())
        })
        .build()
}
fn refuse(code: &str, reason: impl Into<String>) -> std::result::Result<(), DomainError> {
    Err(DomainError::new(code, reason))
}
fn trim(text: &str) -> &str {
    text.trim_matches(is_js_space)
}
/// The `length` of JavaScript.
fn length(text: &str) -> usize {
    text.encode_utf16().count()
}
fn place(state: &GroupState, address: &str) -> Option<usize> {
    let address = address.to_lowercase();
    let mut members = state.members.iter();
    members.position(|member| member.to_lowercase() == address)
}
