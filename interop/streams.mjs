import assert from "node:assert/strict";
import { createClient } from "graphql-sse";
import { setTimeout as delay } from "node:timers/promises";
import { withSwitchboard } from "./managed.mjs";

async function deadline(promise) {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(Error("SSE deadline")), 6000);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}
await withSwitchboard(
  async ({ url, authorization, revoke }) => {
    const base = url + "/graphql";
    const headers = { authorization, "content-type": "application/json" };
    const post = (url, query, extra = {}) =>
      fetch(url, {
        method: "POST",
        headers: { ...headers, ...extra },
        body: JSON.stringify({ query }),
        signal: AbortSignal.timeout(7000),
      });
    const stream = (route) =>
      createClient({
        url: base + route + "/stream",
        headers: { authorization },
        retryAttempts: 0,
      });
    const query = "{documentModels{items{id}}}";
    const mutation =
      'mutation { Sprint { createDocument(name:"Subscriber") { id } } }';
    assert.equal((await post(base + "/stream", query)).status, 406);
    assert.equal(
      (
        await post(base + "/stream", query, {
          accept: "text/event-stream",
          authorization: "invalid",
        })
      ).status,
      401,
    );
    assert.equal(
      (
        await post(base + "/r/stream", query, {
          accept: "text/event-stream",
          "drive-id": "missing",
        })
      ).status,
      421,
    );
    assert.equal(
      (
        await fetch(base + "?query=" + encodeURIComponent(mutation), {
          headers,
        })
      ).status,
      405,
    );
    const expected = (
      await (
        await fetch(base + "/r?query=" + encodeURIComponent(query), { headers })
      ).json()
    ).data;
    assert.ok(expected.documentModels.items.length > 0);
    const s = stream("/r");
    try {
      const it = s.iterate({ query });
      const result = await deadline(it.next());
      assert.deepEqual(result.value.data, expected);
      assert.ok((await deadline(it.next())).done);
      const invalid = s.iterate({ query: "subscription{notInSchema}" });
      assert.ok((await deadline(invalid.next())).value.errors.length > 0);
      assert.ok((await deadline(invalid.next())).done);
    } finally {
      s.dispose();
    }
    console.log(
      "PASS  graphql-sse client, one-shot query, validation errors, authentication and drive guards",
    );
    const peers = ["", "/r"].map((route) => {
      const client = stream(route);
      const connected = Promise.withResolvers();
      const it = client.iterate(
        { query: "subscription { documentChanges {type documents{id name}} }" },
        { connected: () => connected.resolve() },
      );
      const next = it.next();
      return {
        client,
        it,
        next,
        ready: Promise.race([
          connected.promise,
          next.then(() => {
            throw Error("unexpected subscription result");
          }),
        ]),
      };
    });
    try {
      await deadline(Promise.all(peers.map((p) => p.ready)));
      await delay(40);
      const created = await (await post(base, mutation)).json();
      assert.equal(created.errors, undefined);
      const id = created.data.Sprint.createDocument.id;
      for (const peer of peers) {
        const { value } = await deadline(peer.next);
        assert.equal(value.errors, undefined);
        assert.equal(value.data.documentChanges.documents[0].id, id);
      }
      console.log(
        "PASS  One live mutation delivered through the gateway and direct Reactor SSE endpoints",
      );
      await revoke();
      for (const { it } of peers) {
        const denied = await deadline(it.next());
        assert.match(denied.value.errors[0].message, /UNAUTHENTICATED/);
        assert.equal((await deadline(it.next())).done, true);
      }
      console.log(
        "PASS  Both idle authenticated event streams terminate after credential revocation",
      );
    } finally {
      for (const { client } of peers) client.dispose();
    }
  },
  ["--sample-ops"],
);
