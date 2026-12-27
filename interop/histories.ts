// What peers must agree on at the end of a script: which operations of a
// document count, with the same hashes and the same valid signatures. A peer is
// any object whose `operations(id)` gives all that it stores.
import assert from "node:assert/strict";
import { verifyActionSignature } from "@powerhousedao/reactor";
import { positionalOperations } from "@powerhousedao/shared/document-model";

/** GraphQL joins the parts of a signature. */
const parts = (signature) =>
  typeof signature === "string" ? signature.split(", ") : signature;

/** All rows of a TypeScript Reactor. */
export async function stored(reactor, id) {
  const rows = [];
  for (let page of Object.values(await reactor.getOperations(id)))
    for (; page; page = await page.next?.()) rows.push(...page.results);
  return rows;
}

/**
 * The operations that count, by scope and in their order. A peer keeps the rows
 * that a late edit replaced, and each peer can have other ones. The scope
 * `local` never leaves its peer.
 */
export async function history(peer, id) {
  const scopes = Object.groupBy(
    await peer.operations(id),
    ({ action }) => action.scope,
  );
  delete scopes.local;
  for (const [scope, rows] of Object.entries(scopes))
    scopes[scope] = positionalOperations(rows).map((row) => {
      const { id, type, input, timestampUtcMs, context } = row.action;
      const { app, user, signatures } = context?.signer ?? {};
      return {
        hash: row.hash,
        error: row.error ?? null,
        action: { id, type, scope, input, timestampUtcMs },
        signer: { app, user, signatures: signatures?.map(parts) },
      };
    });
  return scopes;
}

/** Fails unless all peers have the same history of this document. */
export async function agree(id, ...peers) {
  const [first, ...others] = await Promise.all(
    peers.map((peer) => history(peer, id)),
  );
  for (const other of others) assert.deepEqual(other, first);
  const rows = Object.values(first).flat();
  assert(rows.length, `no operations of ${id}`);
  const target = { documentId: id, branch: "main", policy: "v2-required" };
  for (const { action, signer } of rows) {
    const signed = { ...action, context: { signer } };
    const check = await verifyActionSignature(signed, target, "load", action);
    assert(check.ok, `the signature of ${action.type}: ${check.code}`);
  }
  return first;
}
