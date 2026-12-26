// A TypeScript client that opens a drive link and sends 20 MB in one request.
// Usage: node interop/large-push.mjs <address of the link> <drive> <document>
import assert from "node:assert/strict";
import { startConnect } from "./server.ts";
import { Sprint } from "./sprint.ts";
import { until } from "./mesh-peer.mjs";

const [origin, drive, id] = process.argv.slice(2);
const link = await fetch(`${origin}/d/${drive}`);
assert.equal(link.status, 200);
const { graphqlEndpoint, ownEndpoint } = await link.json();
assert.equal(ownEndpoint, `${origin}/graphql/r`);
assert.notEqual(graphqlEndpoint, ownEndpoint);

const peer = await startConnect(graphqlEndpoint, drive);
try {
  await until(() => peer.read.get(id), "the document", 120_000);
  const goal = (n) => String(n).padStart(200_000, "0");
  const edits = Array.from({ length: 105 }, (_, n) =>
    Sprint.actions.setGoal({ goal: goal(n) }),
  );
  await (
    await peer.write.execute(id, "main", edits)
  ).readable;
  const query = "query($id:String!){document(identifier:$id){document{state}}}";
  await until(
    async () => {
      const answer = await fetch(`${origin}/graphql`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ query, variables: { id } }),
      });
      const { data } = await answer.json();
      assert.ok(data.document.document.state.global.goal === goal(104));
    },
    "the edits on the server",
    600_000,
  );
} finally {
  await peer.close();
}
process.exit(0);
