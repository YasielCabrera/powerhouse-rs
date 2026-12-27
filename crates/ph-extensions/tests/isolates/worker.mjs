// Connects isolate-host.mjs and companion-host.mjs to the test program, which has the other side of
// each isolate in Rust.
import { DurableObject } from "cloudflare:workers";
import { Companion, dialer } from "./companion-host.mjs";
import { Isolates } from "./isolate-host.mjs";

export class Bridge extends DurableObject {
  fetch() {
    const { 0: client, 1: socket } = new WebSocketPair();
    socket.accept();
    // This platform does not stop code that computes for too long, so it only
    // checks that somebody asks for it.
    const loader = {
      get: (name, code) =>
        this.env.LOADER.get(name, async () => {
          const all = await code();
          const { cpuMs } = all.limits;
          if (!(cpuMs > 0 && cpuMs <= 10_000)) throw Error(`${cpuMs} ms`);
          return all;
        }),
    };
    const isolates = new Isolates(loader, () => this.env.FILES);
    const { COMPANION, TOKEN } = this.env;
    const companion = new Companion(dialer(COMPANION, TOKEN));
    const open = new Map();
    const reopening = new Map();
    const send = (message) => socket.send(JSON.stringify(message));
    const commands = {
      open({ isolate, code }) {
        const sink = {
          receive: (id, text) => send({ op: "receive", isolate, id, text }),
          call(id, text) {
            send({ op: "call", isolate, id, text });
            return JSON.parse(text).call;
          },
          message: (text) => send({ op: "message", isolate, text }),
          rest: () => send({ op: "rest", isolate }),
          leave: () => send({ op: "leave", isolate }),
          note: (text) => send({ op: "note", isolate, text }),
          log: (level, text) => send({ op: "log", isolate, level, text }),
          away: (text) => send({ op: "away", isolate, text }),
          lost: (text) => send({ op: "lost", isolate, text }),
          reopen() {
            const waiting = Promise.withResolvers();
            reopening.set(isolate, waiting);
            send({ op: "reopen", isolate });
            return waiting.promise;
          },
        };
        const { modules, files } = code;
        const bytes = (digest) => new TextEncoder().encode(files[digest]);
        const own = files
          ? companion.open({ ...code, file: bytes }, sink)
          : isolates.open({ ...code, modules: () => modules }, sink);
        open.set(isolate, own);
      },
      request: ({ isolate, id, text }) => open.get(isolate).request(id, text),
      answer: ({ isolate, id, text }) => open.get(isolate).answer(id, text),
      cancel: ({ isolate, id }) => open.get(isolate).cancel(id),
      close({ isolate }) {
        open.get(isolate).close();
        open.delete(isolate);
      },
      reopened({ isolate, error }) {
        const { resolve, reject } = reopening.get(isolate);
        if (error) reject(Error(error));
        else resolve();
      },
    };
    socket.addEventListener("message", ({ data }) => {
      const message = JSON.parse(data);
      void commands[message.op](message);
    });
    return new Response(null, { status: 101, webSocket: client });
  }
}
export default {
  fetch: (request, env) => env.BRIDGE.getByName("bridge").fetch(request),
};
