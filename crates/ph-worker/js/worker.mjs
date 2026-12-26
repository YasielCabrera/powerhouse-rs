// The Worker in front, which has no state, and the class of the object, which
// is one Switchboard. build.mjs puts both into one file.
import { DurableObject } from "cloudflare:workers";
import { instance } from "./instance.js";
import module from "./ph_worker.wasm";

/** What the Worker in front gets instead of the reason. */
const NOT_STARTED = "the server did not start";

/** One Switchboard. Its store is the SQLite database of the object. */
export class Switchboard extends DurableObject {
  /** The program and its raw functions, for a class that extends this one. */
  server;
  exports;

  constructor(ctx, env) {
    super(ctx, env);
    // Waiting requests then fail at once, and the next one starts a new object.
    const abort = (reason) => {
      console.error(`The server ended: ${reason}`);
      ctx.abort(reason);
    };
    ctx.blockConcurrencyWhile(async () => {
      try {
        // Objects of one class can share an isolate, and a task of one must
        // never use the storage of another. So each has its own instance.
        const { Server, exports } = instance(module, abort);
        this.exports = exports;
        const settings = JSON.stringify(env.PH_CONFIG ?? {});
        this.server = await Server.open(ctx.storage, settings, env, abort);
      } catch (error) {
        console.error(`The server did not start: ${error?.message ?? error}`);
        throw Error(NOT_STARTED);
      }
    });
  }

  async fetch(request) {
    const answer = await this.server.fetch(request);
    this.ctx.waitUntil(this.server.work());
    return answer;
  }
}

/** A caller can send these headers too, so nobody may believe them. */
const PROXY = /^(forwarded|x-forwarded-.*|x-real-ip)$/;

/** Gives the request to the object with this name. */
export async function forward(request, env, name) {
  const url = new URL(request.url);
  const headers = new Headers(request.headers);
  for (const name of [...headers.keys()])
    if (PROXY.test(name)) headers.delete(name);
  // The platform writes the address of the client, also over one of a caller.
  const address = headers.get("cf-connecting-ip");
  if (address) headers.set("x-forwarded-for", address);
  headers.set("x-forwarded-host", url.host);
  headers.set("x-forwarded-proto", url.protocol.slice(0, -1));
  const objects = env.SWITCHBOARD;
  try {
    const object = objects.get(objects.idFromName(name));
    // The bodies are streams in both directions.
    return await object.fetch(new Request(request, { headers }));
  } catch (error) {
    // The reason is for the operator, and the object wrote it into the log.
    console.error(`No answer from the object: ${error?.message ?? error}`);
    const [code, message, wait] =
      error?.message === NOT_STARTED
        ? [
            "SERVER_NOT_STARTED",
            "The server did not start. Its log has the reason.",
            "60",
          ]
        : [
            "SERVER_RESTARTED",
            "The server ended before it answered. Ask again, and read the document first if this was an edit.",
            "1",
          ];
    return Response.json(
      { errors: [{ message, extensions: { code } }] },
      { status: 503, headers: { "retry-after": wait } },
    );
  }
}

export default {
  /** The name comes from the deployment, and never from a caller. */
  fetch: (request, env) =>
    forward(request, env, env.PH_SWITCHBOARD_NAME || "switchboard"),
};
