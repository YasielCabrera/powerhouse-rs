//! The `extend` parts of a schema that change a type of the same schema.
//! Several packages can extend an object type, so the engine keeps those apart.
use anyhow::{Result, ensure};
use async_graphql_parser::{
    Positioned,
    types::{TypeDefinition, TypeKind},
};

/// Put each part into the type that it extends. A part stays alone if another
/// schema has its type.
pub(crate) fn merge(definitions: Vec<TypeDefinition>) -> Result<Vec<TypeDefinition>> {
    let (parts, mut whole): (Vec<_>, Vec<_>) = definitions
        .into_iter()
        .partition(|def| def.extend && !matches!(def.kind, TypeKind::Object(_)));
    for part in parts {
        let name = part.name.node.clone();
        let same = |def: &&mut TypeDefinition| {
            !def.extend
                && def.name.node == name
                && std::mem::discriminant(&def.kind) == std::mem::discriminant(&part.kind)
        };
        let Some(def) = whole.iter_mut().find(same) else {
            whole.push(part);
            continue;
        };
        def.directives.extend(part.directives);
        match (&mut def.kind, part.kind) {
            (TypeKind::Enum(own), TypeKind::Enum(more)) => {
                add(&name, "value", &mut own.values, more.values, |v| {
                    &v.value.node
                })?;
            }
            (TypeKind::InputObject(own), TypeKind::InputObject(more)) => {
                add(&name, "field", &mut own.fields, more.fields, |f| {
                    &f.name.node
                })?;
            }
            (TypeKind::Union(own), TypeKind::Union(more)) => {
                add(&name, "type", &mut own.members, more.members, |name| name)?;
            }
            (TypeKind::Interface(own), TypeKind::Interface(more)) => {
                add(&name, "field", &mut own.fields, more.fields, |f| {
                    &f.name.node
                })?;
                own.implements.extend(more.implements);
            }
            _ => {}
        }
    }
    Ok(whole)
}

fn add<T>(
    ty: &str,
    kind: &str,
    own: &mut Vec<Positioned<T>>,
    more: Vec<Positioned<T>>,
    name: impl Fn(&T) -> &str,
) -> Result<()> {
    for item in more {
        let new = name(&item.node);
        ensure!(
            own.iter().all(|known| name(&known.node) != new),
            "an extension of {ty} repeats its {kind} {new}"
        );
        own.push(item);
    }
    Ok(())
}
