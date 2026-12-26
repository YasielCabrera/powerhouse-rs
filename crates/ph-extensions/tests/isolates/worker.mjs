// Connects isolate-host.mjs to the test program, which has the other side of
// each isolate in Rust.
import { DurableObject } from "cloudflare:workers";
import { Isolates } from "./isolate-host.mjs";

export class Bridge extends DurableObject {
  fetch() {
    const { 0: client, 1: socket } = new WebSocketPair();
    socket.accept();
    const isolates = new Isolates(this.env.LOADER, () => this.env.FILES);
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
          note: (text) => send({ op: "note", isolate, text }),
          log: (level, text) => send({ op: "log", isolate, level, text }),
          lost: (text) => send({ op: "lost", isolate, text }),
          reopen() {
            const waiting = Promise.withResolvers();
            reopening.set(isolate, waiting);
            send({ op: "reopen", isolate });
            return waiting.promise;
          },
        };
        const { modules } = code;
        const own = isolates.open({ ...code, modules: () => modules }, sink);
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
