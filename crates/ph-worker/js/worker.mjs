// The Worker in front, which has no state, and the class of the object, which
// is one Switchboard. build.mjs puts both into one file.
import { DurableObject } from "cloudflare:workers";
import { instance } from "./instance.js";
import module from "./ph_worker.wasm";

/** What the Worker in front gets instead of the reason. */
const NOT_STARTED = "the server did not start";

/**
 * Why the last program of an object ended itself, and the work that ran then. The next one starts in the
 * same isolate and then reads it. A kill, a move and a new version begin an
 * isolate without it, so they never count as a crash. The database could not
 * keep it, because the platform undoes the writes of a turn that ends so.
 */
const crashes = new Map();

/** One Switchboard. Its store is the SQLite database of the object. */
export class Switchboard extends DurableObject {
  /** The program and its raw functions, for a class that extends this one. */
  server;
  exports;
  /** After a start that failed, in milliseconds. */
  pause = 10 * 60_000;

  constructor(ctx, env) {
    super(ctx, env);
    const name = ctx.id.toString();
    let work;
    // Waiting requests then fail at once, and the next one starts a new object.
    const abort = (reason) => {
      console.error(`The server ended: ${reason}`);
      // The errors that follow the first one are only its result.
      if (!crashes.has(name))
        crashes.set(name, { crash: String(reason), work });
      ctx.abort(reason);
    };
    ctx.blockConcurrencyWhile(async () => {
      const alarm = await ctx.storage.getAlarm();
      try {
        // Objects of one class can share an isolate, and a task of one must
        // never use the storage of another. So each has its own instance.
        const { Server, exports } = instance(module, abort);
        this.exports = exports;
        const settings = JSON.stringify(env.PH_CONFIG ?? {});
        const host = {
          abort,
          runs: (now) => (work = now),
          alarm: alarm ?? undefined,
          ...crashes.get(name),
        };
        crashes.delete(name);
        const storage = this.storage(ctx.storage);
        this.server = await Server.open(storage, settings, env, host);
      } catch (error) {
        console.error(`The server did not start: ${error?.message ?? error}`);
        // The platform gives up an alarm after some errors. The work must go on
        // when somebody has corrected the settings.
        if (alarm !== null) {
          await ctx.storage.setAlarm(Date.now() + this.pause);
          await ctx.storage.sync();
        }
        throw Error(NOT_STARTED);
      }
    });
  }

  /** The storage for the program. A test puts its own functions around it. */
  storage(storage) {
    return storage;
  }

  /** The platform calls this, also when no request comes. */
  async alarm() {
    await this.server.alarm();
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
