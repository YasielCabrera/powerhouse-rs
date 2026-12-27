# switchboard

A [Powerhouse Switchboard](https://github.com/YasielCabrera/powerhouse-rs) in one Cloudflare Durable Object. It needs the plan **Workers Paid**, which costs money each month.

| File | Purpose |
| --- | --- |
| `wrangler.jsonc` | The address, the administrators, the settings and the bindings |
| `src/worker.js` | The entry of the Worker. The npm package has the server |
| `public/` | Files that Cloudflare serves without the server |
| `.dev.vars` | The secrets for your own computer. Never commit it |

## Run it on your computer

```sh
npm ci
npm run dev
```

It answers at <http://127.0.0.1:4001/explorer>, and its data is in `.wrangler/`. The key is in `.dev.vars`. If you do not have this file, open the address: the page makes a key in your browser.

## Deploy it

1. Write the address and the first administrator into `wrangler.jsonc`.
2. Deploy with one of these commands:
   - `ph-rs cloud deploy` checks the settings, shows what it will do, and asks before it creates something.
   - `npx wrangler login`, and then `npm run deploy`.
3. With the second way, open the address. The page names what is missing, for example the signing key. Keep a copy of the key: Cloudflare does not show it again.

## Serve Connect

Put the ZIP of a Connect site into this folder, and write `"server": { "connect": { "bundle": "site.zip" } }` into `PH_CONFIG`. `ph-rs cloud dev` and `ph-rs cloud deploy` check it and prepare its files. With `npm run`, run `ph-rs cloud site` first, after each change.

Never remove the class `Switchboard` from `wrangler.jsonc`, because its database has all documents.
