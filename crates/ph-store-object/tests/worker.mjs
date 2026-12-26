// A Worker with one class of Durable Objects. The path of a request names the
// check, and its other parts the numbers and texts for it.
import { DurableObject } from "cloudflare:workers";
import { Checks, initSync } from "./store_checks.js";
import module from "./store_checks.wasm";

initSync({ module });
const value = (part) => {
  const text = decodeURIComponent(part);
  return Number.isNaN(Number(text)) ? text : Number(text);
};

export class Store extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.checks = new Checks(ctx.storage);
  }
  async fetch(request) {
    const [, name, ...values] = new URL(request.url).pathname.split("/");
    try {
      const result = await this.checks[name](...values.map(value));
      return Response.json(result ?? null);
    } catch (error) {
      return new Response(String(error), { status: 500 });
    }
  }
}
export default {
  fetch: (request, env) =>
    env.STORE.get(env.STORE.idFromName("store")).fetch(request),
};
