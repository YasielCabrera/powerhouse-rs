// The page of a deployment that is not complete, for the person who deployed it.
// A server never makes a key on its own, because nobody would have a copy.

const STYLE = `body{font:16px/1.5 system-ui,sans-serif;max-width:42rem;margin:3rem auto;padding:0 1rem;color-scheme:light dark}
code,textarea{font:14px/1.4 ui-monospace,monospace;overflow-wrap:anywhere}textarea{box-sizing:border-box;width:100%;height:9rem}`;

/** Runs in the browser. The key leaves it only in the hands of the person. */
export const SCRIPT = `document.querySelector("button").onclick=async()=>{
const pair=await crypto.subtle.generateKey({name:"ECDSA",namedCurve:"P-256"},true,["sign","verify"]);
const jwk=(key)=>crypto.subtle.exportKey("jwk",key);
const field=document.querySelector("textarea");
field.value=JSON.stringify({privateKey:await jwk(pair.privateKey),publicKey:await jwk(pair.publicKey)});
field.hidden=false;field.select()}`;

const ITEMS = {
  PH_RENOWN_PRIVATE_KEY:
    () => `<p>The signing key is missing, or it is not a key. The server signs its documents with it.</p>
<p><button>Make a key in this browser</button></p>
<textarea hidden readonly aria-label="The new key"></textarea>
<p>Keep a copy at a safe place. Then store it as a <b>secret</b> of the Worker with this name, in the dashboard under <b>Settings, Variables and Secrets</b>. Nobody else can see the key of this page, and a new visit makes another one.</p>`,
  PH_SWITCHBOARD_PUBLIC_URL: (
    origin,
  ) => `<p>The address for the clients is missing. This Worker answers at:</p>
<p><code>${origin}</code></p>
<p>Write the address into <code>wrangler.jsonc</code> and deploy again.</p>`,
  ADMINS:
    () => `<p>The first administrator is missing. It is the address of an account, such as <code>0x</code> with 40 digits.</p>
<p>Write it into <code>wrangler.jsonc</code> and deploy again. Without it, nobody could administer this server.</p>`,
  COMPANION:
    () => `<p>The settings have <code>extensions.companion</code>, but there is no container for code of packages that needs Node.</p>
<p>Add the class <code>Companion</code> to <code>durable_objects</code>, <code>migrations</code> and <code>containers</code> of <code>wrangler.jsonc</code> and deploy again.</p>`,
};

/** `origin` comes from the URL of the request, which cannot have a `<`. */
export function missingPage(missing, origin) {
  const nonce = crypto.randomUUID();
  const parts = missing.map(
    (name) => `<h2><code>${name}</code></h2>\n${ITEMS[name](origin)}`,
  );
  const key = missing.includes("PH_RENOWN_PRIVATE_KEY");
  return new Response(
    `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Finish the deployment</title><style nonce="${nonce}">${STYLE}</style>
<h1>Finish the deployment</h1>
<p>The server has not started, because the deployment does not give it everything. It needs:</p>
${parts.join("\n")}
${key ? `<script nonce="${nonce}">${SCRIPT}</script>` : ""}</html>`,
    {
      status: 503,
      headers: {
        "content-type": "text/html; charset=utf-8",
        "cache-control": "no-store",
        "content-security-policy": `default-src 'none'; style-src 'nonce-${nonce}'; script-src 'nonce-${nonce}'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'`,
        "referrer-policy": "no-referrer",
        "x-content-type-options": "nosniff",
      },
    },
  );
}
