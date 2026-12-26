// A Worker with one class of Durable Objects. The path of a request names the
// check, and its last part the numbers for it.
import { DurableObject } from "cloudflare:workers";
import { Checks, initSync } from "./store_checks.js";
import module from "./store_checks.wasm";

initSync({ module });

export class Store extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.checks = new Checks(ctx.storage);
  }
  async fetch(request) {
    const [, name, ...numbers] = new URL(request.url).pathname.split("/");
    try {
      const value = await this.checks[name](...numbers.map(Number));
      return Response.json(value ?? null);
    } catch (error) {
      return new Response(String(error), { status: 500 });
    }
  }
}
export default {
  fetch: (request, env) =>
    env.STORE.get(env.STORE.idFromName("store")).fetch(request),
};
