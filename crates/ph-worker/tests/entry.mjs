// The Worker, with a class that also shows its inside and breaks on request.
// Only the tests have this entry.
import worker, { Switchboard as Base, forward } from "../js/worker.mjs";

// Equal for all objects of one isolate.
const isolate = Math.random();
/** The memory of each instance of the program. */
const memories = [];
let started = 0;

// An object with an open timer cannot sleep.
const timers = new Set();
const { setTimeout, clearTimeout } = globalThis;
globalThis.setTimeout = (run, ...rest) => {
  const id = setTimeout(
    (...values) => {
      timers.delete(id);
      run(...values);
    },
    ...rest,
  );
  timers.add(id);
  return id;
};
globalThis.clearTimeout = (id) => {
  timers.delete(id);
  clearTimeout(id);
};

export class Switchboard extends Base {
  number = ++started;
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/test/usage")
      return Response.json({
        ...JSON.parse(this.server.usage()),
        database: this.ctx.storage.sql.databaseSize,
        number: this.number,
        timers: timers.size,
        isolate,
        instance: this.instance(),
      });
    if (pathname === "/test/body") {
      const { value } = await request.body.getReader().read();
      return new Response(value);
    }
    if (pathname === "/test/request")
      return Response.json({
        object: this.ctx.id.toString(),
        headers: Object.fromEntries(request.headers),
      });
    if (pathname === "/test/panic") return this.server.panic();
    if (pathname === "/test/trap") return this.trap();
    return super.fetch(request);
  }
  instance() {
    const { memory } = this.exports;
    if (!memories.includes(memory)) memories.push(memory);
    return memories.indexOf(memory);
  }
  /** No memory has this alignment, so the module ends itself. */
  trap() {
    this.exports.__wbindgen_malloc(1, 3);
  }
}
export default {
  fetch(request, env) {
    const name = request.headers.get("x-test-object");
    if (name) return forward(request, env, name);
    return worker.fetch(request, env);
  },
};
