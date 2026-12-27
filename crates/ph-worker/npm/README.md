# A Switchboard for Cloudflare Workers

This package has a [Powerhouse Switchboard in Rust](https://github.com/YasielCabrera/powerhouse-rs), built for WebAssembly, and the JavaScript around it. One Durable Object is one server. You need no Rust toolchain.

`ph-rs cloud init` makes a project that uses it. The [guide](https://github.com/YasielCabrera/powerhouse-rs/blob/main/docs/worker.md) has the bindings, the settings and the limits. `assets.mjs` puts the static files of the server, of a Connect site and of the project into one folder for `wrangler`. The entry of such a project is one line:

```js
export { default, Gateway, Switchboard, Tables } from "@powerhousedao/ph-worker";
```
