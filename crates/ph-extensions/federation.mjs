/**
 * Refuse a class that declares an entity with `schema.entity`. The server has
 * no `_entities` field, so a gateway could not resolve it. The class describes
 * itself, so nothing of the package is set up before the refusal.
 */
function refuseEntities(subgraph) {
  const protocol = subgraph?.[Symbol.for("powerhouse.subgraph.protocol")];
  const { name, definition } = protocol?.describe() ?? {};
  const entities = (definition?.types ?? [])
    .filter((type) => type.directives?.some((use) => use.name === "key"))
    .map((type) => type.name);
  if (entities.length)
    throw new Error(
      `The subgraph ${name} declares GraphQL federation entities with schema.entity(...): ${entities.join(", ")}.` +
        " This host does not support entities, because it does not answer _entities." +
        " Remove schema.entity(...). See GraphQL federation in docs/packages.md",
    );
}
