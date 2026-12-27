//! What code outside of this program needs to know about the field that it
//! resolves.
use async_graphql::dynamic::ResolverContext;
use async_graphql_parser::types::OperationType;

/// What a client asked for. Only a mutation may write.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OperationKind {
    #[default]
    Query,
    Mutation,
    Subscription,
}
impl OperationKind {
    pub(crate) fn of(ctx: &ResolverContext<'_>) -> Self {
        match ctx.query_env.operation.node.ty {
            OperationType::Query => Self::Query,
            OperationType::Mutation => Self::Mutation,
            OperationType::Subscription => Self::Subscription,
        }
    }
}
