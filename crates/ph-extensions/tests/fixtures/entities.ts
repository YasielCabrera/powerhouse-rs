// A subgraph that a federation gateway could join by the key of a type.
import {
  BaseSubgraph,
  Subgraph,
  type SchemaBuilder,
} from "@powerhousedao/reactor-api";
import { ph } from "document-model";

// An open timer must not hold up the import. A Worker cannot have one here.
if (navigator.userAgent !== "Cloudflare-Workers") setInterval(() => {}, 60_000);

const Builder = ph.object("Builder", {
  fields: { id: ph.ID({ required: true }), name: ph.String() },
});
const query = (schema: SchemaBuilder<Subgraph>) =>
  schema.query("builders", {
    type: ph.list(ph.ref(Builder, { required: true }), { required: true }),
    resolve: () => [],
  });

export class Builders extends Subgraph {
  static override readonly subgraphName = "builders";
  static override getSchema(schema: SchemaBuilder<Subgraph>) {
    return [query(schema), schema.entity(Builder, { key: "id" })];
  }
  override onSetup(): Promise<void> {
    throw new Error("the setup ran");
  }
}
export class Plain extends Subgraph {
  static override readonly subgraphName = "plain";
  static override getSchema(schema: SchemaBuilder<Subgraph>) {
    return [query(schema)];
  }
}
export const open = (
  services: ConstructorParameters<typeof BaseSubgraph>[0],
): BaseSubgraph => new Builders(services);
