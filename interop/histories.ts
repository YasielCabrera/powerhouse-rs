// What peers must agree on at the end of a script: which operations of a
// document count, with the same hashes and the same valid signatures. A peer is
// any object whose `operations(id)` gives all that it stores.
import assert from "node:assert/strict";
import { verifyActionSignature, type IReactor } from "@powerhousedao/reactor";
import {
  positionalOperations,
  type Action,
  type Operation,
} from "@powerhousedao/shared/document-model";

export type Peer = { operations(id: string): Promise<Operation[]> };

/** GraphQL joins the parts of a signature. */
const parts = (signature: unknown) =>
  typeof signature === "string" ? signature.split(", ") : signature;

/** All rows of a TypeScript Reactor. */
export async function stored(reactor: IReactor, id: string) {
  const rows: Operation[] = [];
  for (const first of Object.values(await reactor.getOperations(id)))
    for (let page = first; ; page = await page.next()) {
      rows.push(...page.results);
      if (!page.next) break;
    }
  return rows;
}

/**
 * The operations that count, by scope and in their order. A peer keeps the rows
 * that a late edit replaced, and each peer can have other ones. The scope
 * `local` never leaves its peer.
 */
export async function history(peer: Peer, id: string) {
  const scopes = Object.groupBy(
    await peer.operations(id),
    ({ action }) => action.scope,
  );
  delete scopes.local;
  const pairs = Object.entries(scopes).map(([scope, rows]) => {
    const counted = positionalOperations(rows ?? []).map((row) => {
      const { id, type, input, timestampUtcMs, context } = row.action;
      const { app, user, signatures } = context?.signer ?? {};
      return {
        hash: row.hash,
        error: row.error ?? null,
        denied: row.deniedReason ?? null,
        action: { id, type, scope, input, timestampUtcMs },
        signer: { app, user, signatures: signatures?.map(parts) },
      };
    });
    return [scope, counted] as const;
  });
  return Object.fromEntries(pairs);
}

/** Fails unless all peers have the same history of this document. */
export async function agree(id: string, ...peers: Peer[]) {
  const [first, ...others] = await Promise.all(
    peers.map((peer) => history(peer, id)),
  );
  for (const other of others) assert.deepEqual(other, first);
  const rows = Object.values(first).flat();
  assert(rows.length, `no operations of ${id}`);
  const target = {
    documentId: id,
    branch: "main",
    policy: "v2-required" as const,
  };
  for (const { action, signer } of rows) {
    const signed = { ...action, context: { signer } } as Action;
    const check = await verifyActionSignature(signed, target, "load", action);
    assert(check.ok, `${action.type}: ${JSON.stringify(check)}`);
  }
  return first;
}
