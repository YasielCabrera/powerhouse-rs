// A route that writes, writes again, and then reads.
import { BaseSubgraph } from "@powerhousedao/reactor-api";
import { parse } from "graphql";

export class Outages extends BaseSubgraph {
  name = "outages";
  typeDefs = parse("type Query { outages: Boolean }");
  resolvers = { Query: { outages: () => true } };
  override async onSetup() {
    this.http.post("replace", { auth: "public" }, async (request) => {
      const { read, write } = this.reactorClient as any;
      const strict = new URL(request.url).searchParams.has("strict");
      const { documentId } = await write.createEmpty("lab/sprint", {});
      const input = { goal: "Ship" };
      try {
        await write.execute(documentId, "main", [
          { type: "SET_GOAL", scope: "global", input },
        ]);
      } catch (error) {
        if (strict) throw error;
      }
      return Response.json((await read.get(documentId)).header.id);
    });
  }
}
