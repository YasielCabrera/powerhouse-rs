import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import {
  buildClientSchema,
  getIntrospectionQuery,
  validateSchema,
} from "graphql";
import { WebSocket } from "ws";
import { hashDocumentStateForScope } from "document-model";
import { agree } from "./histories.ts";
import { startConnect } from "./server.ts";
import { Sprint } from "./sprint.ts";
import { operations } from "./target.mjs";
import { worker } from "./worker-peer.mjs";

type Hub = { url: string; id: string; drive: string; close(): Promise<void> };

/** A server that has only the API, in a process of its own. */
async function native(): Promise<Hub> {
  const peer = spawn(
    process.env.PH_SERVE_PEER ?? "target/debug/examples/interop_server",
    [],
    { stdio: ["pipe", "pipe", "inherit"] },
  );
  const lines = createInterface({ input: peer.stdout });
  const exit = once(peer, "exit");
  const ready = await Promise.race([
    once(lines, "line"),
    exit.then(() => {
      throw new Error("Rust server exited before ready");
    }),
  ]);
  return {
    ...JSON.parse(ready[0]),
    async close() {
      peer.stdin.end("stop\n");
      await exit;
      lines.close();
    },
  };
}
/** The Worker, with the same documents. */
async function hosted(): Promise<Hub> {
  const { url, create, apply, close } = await worker();
  const drive = await create("lab/drive");
  const id = await create("lab/sprint", undefined, drive);
  await apply(id, "ADD_TASK", { id: "x", title: "From Rust" });
  return { url, id, drive, close };
}

async function serves(name: string, start: () => Promise<Hub>) {
  const { url, id, drive, close } = await start();
  const gateway = url.slice(0, -2);
  let socket: WebSocket | undefined;
  let connect: Awaited<ReturnType<typeof startConnect>> | undefined;
  async function query(
    query: string,
    variables: Record<string, unknown> = {},
    endpoint = url,
  ) {
    const result = await fetch(endpoint, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query, variables }),
      signal: AbortSignal.timeout(4000),
    });
    const body = await result.json();
    if (body.errors) throw new Error(JSON.stringify(body.errors));
    return body.data;
  }
  async function eventually(check: () => Promise<void>) {
    const end = Date.now() + 8500;
    for (;;) {
      try {
        await check();
        return;
      } catch (err) {
        if (Date.now() > end) throw err;
        await delay(40);
      }
    }
  }
  try {
    const schema = buildClientSchema(await query(getIntrospectionQuery()));
    assert.deepEqual(validateSchema(schema), []);
    assert.match(await (await fetch(gateway)).text(), /GraphiQL/);
    const current = () =>
      query(
        `query($id:String!) {
    document(idOrSlug:$id) {
      document { id documentType name state revisionsList {scope revision}
        operations(filter:{scopes:["global"]}) {items {id hash action {type}}}
      }
    }
  }`,
        { id },
      );
    const before = (await current()).document.document;
    assert.equal(before.operations.items[0].action.type, "ADD_TASK");
    assert.equal(before.state.global.tasks[0].title, "From Rust");
    connect = await startConnect(url, drive);
    const replica = connect;
    await eventually(async () => {
      const pulled = await replica.read.get(id);
      assert.deepEqual(
        Reflect.get(pulled.state, "global"),
        before.state.global,
      );
      assert.equal(
        hashDocumentStateForScope(pulled),
        before.operations.items[0].hash,
      );
    });
    await (
      await connect.write.execute(id, "main", [
        Sprint.actions.completeTask({ id: "x" }),
      ])
    ).readable;
    await eventually(async () => {
      const fromClient = (await current()).document.document;
      assert.equal(fromClient.state.global.tasks[0].done, true);
      assert.equal(fromClient.operations.items.length, 2);
    });
    const ws = new WebSocket(
      url.replace(/^http/, "ws") + "/subscriptions",
      "graphql-transport-ws",
    );
    socket = ws;
    const messages: Record<string, any>[] = [];
    ws.on("message", (raw) => messages.push(JSON.parse(String(raw))));
    await once(ws, "open");
    ws.send(JSON.stringify({ type: "connection_init", payload: {} }));
    await eventually(async () =>
      assert.equal(messages[0]?.type, "connection_ack"),
    );
    ws.send(
      JSON.stringify({
        id: "s",
        type: "subscribe",
        payload: {
          query: "subscription {documentChanges {type documents {id state}}}",
        },
      }),
    );
    await delay(100);
    const changed = await query(
      `mutation($id:String!) {
    Sprint {setGoal(documentIdOrSlug:$id,input:{goal:"Ready"}) { id state {global{goal tasks{id done}}}}}
  }`,
      { id },
      gateway,
    );
    assert.equal(changed.Sprint.setGoal.state.global.goal, "Ready");
    await eventually(async () => {
      const event = messages.find((m) => m.type === "next");
      assert.equal(
        event?.payload.data.documentChanges.documents[0].id,
        id,
        JSON.stringify(messages),
      );
      const remote = await replica.read.get(id);
      assert.equal(Reflect.get(remote.state, "global").goal, "Ready");
      const all = (await current()).document.document.operations.items;
      assert.equal(all.length, 3);
      assert.equal(hashDocumentStateForScope(remote), all.at(-1).hash);
    });
    ws.send(JSON.stringify({ id: "s", type: "complete" }));
    await agree(id, connect, {
      operations: (id: string) => operations(query, id),
    });
    console.log(
      "PASS  " +
        name +
        " ↔ TypeScript Connect • introspection, signed writes, typed mutation, real WebSocket events and state hashes",
    );
  } finally {
    socket?.close();
    await connect?.close();
    await close();
  }
}
const ends = await Promise.allSettled([
  serves("Rust Switchboard", native),
  serves("Worker", hosted),
]);
const failed = ends.filter((end) => end.status === "rejected");
if (failed.length) throw new AggregateError(failed.map((end) => end.reason));
