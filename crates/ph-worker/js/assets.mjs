// Puts the static files of a deployment into one folder, from which `wrangler`
// takes them: the ones of the server, of the Connect site that `ph-rs cloud`
// prepared, and of the folder `public`. wrangler.jsonc names this script, and it
// runs before each start and each deployment.
//   node node_modules/@powerhousedao/ph-worker/assets.mjs
import { createHash } from "node:crypto";
import {
  cpSync,
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  realpathSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

/** The explorer has a version in its paths. */
const EXPLORER = "/explorer/assets/v1/";
const SITE = {
  "cache-control": "no-cache",
  "x-content-type-options": "nosniff",
  "referrer-policy": "same-origin",
};
/** The headers of a static file, as a native server sends them. */
export const headers = (path) =>
  path.startsWith(EXPLORER)
    ? {
        "cache-control": "public,max-age=86400",
        "x-content-type-options": "nosniff",
      }
    : SITE;

const LASTING = "public, max-age=31536000, immutable";
/** The rules for the files that the build of the site named after their content.
 * A browser keeps them for good. The platform knows only the start of a name, so
 * a kind gets no rule when another file starts in the same way. */
function lasting(out, base) {
  const folder = join(out, base);
  const list = join(folder, "powerhouse.hashed.json");
  if (!existsSync(list)) return [];
  const hashed = JSON.parse(readFileSync(list, "utf8"));
  const names = readdirSync(folder, { recursive: true }).map((name) =>
    name.replaceAll("\\", "/"),
  );
  return ["chunk-", "asset-", "__reactor_worker__/asset-"]
    .filter((kind) => {
      const same = names.filter((name) => name.startsWith(kind));
      return same.length && same.every((name) => hashed.includes(name));
    })
    .flatMap((kind) => [
      `${base}${kind}*`,
      "  ! cache-control",
      `  cache-control: ${LASTING}`,
    ]);
}

/** The same rules for the platform. Two rules for one file would both count, so
 * the second one first removes what the first one set. */
function rules(out, base) {
  const lines = (fields) =>
    Object.entries(fields).map(([name, value]) => `  ${name}: ${value}`);
  return [
    "/*",
    ...lines(SITE),
    `${EXPLORER}*`,
    ...Object.keys(SITE).map((name) => `  ! ${name}`),
    ...lines(headers(EXPLORER)),
    ...lasting(out, base),
    "",
  ].join("\n");
}

const isFile = (path) =>
  statSync(path, { throwIfNoEntry: false })?.isFile() ?? false;

/** Throws if the ZIP is another one than the site was made from. */
function check(source) {
  if (!existsSync(source)) return;
  const { bundle, sha256 } = JSON.parse(readFileSync(source, "utf8"));
  const now =
    existsSync(bundle) &&
    createHash("sha256").update(readFileSync(bundle)).digest("hex");
  if (now !== sha256)
    throw Error(`${bundle} changed. Run \`ph-rs cloud site\` again`);
}

/** Makes the folder `out` again. `own` has the files of the server. */
export function collect({ own, site, open, out }) {
  rmSync(out, { recursive: true, force: true, maxRetries: 10 });
  mkdirSync(out, { recursive: true });
  cpSync(own, out, { recursive: true });
  if (site && existsSync(site)) {
    // Not with `errorOnExist` of cpSync: some versions of Node also refuse a
    // folder that exists.
    for (const name of readdirSync(site, { recursive: true }))
      if (isFile(join(site, name)) && existsSync(join(out, name)))
        throw Error(`The server has the file ${name} of the site itself`);
    cpSync(site, out, { recursive: true });
  }
  const more = join(out, "_headers");
  if (open && existsSync(open)) {
    for (const name of readdirSync(open, { recursive: true }))
      if (site && isFile(join(site, name)))
        console.warn(`warning: ${open}/${name} hides the one of the site`);
    cpSync(open, out, { recursive: true });
  }
  const given = existsSync(more) ? readFileSync(more, "utf8") : "";
  const about = site && join(site, "__ph/site.json");
  const { base = "/" } =
    about && existsSync(about) ? JSON.parse(readFileSync(about, "utf8")) : {};
  writeFileSync(more, rules(out, base) + given);
}

// Some package managers install a link to the package.
const program = process.argv[1] && realpathSync(process.argv[1]);
if (program && import.meta.url === pathToFileURL(program).href) {
  // `ph-rs cloud` writes both.
  check(".wrangler/site.json");
  collect({
    own: fileURLToPath(new URL("assets/", import.meta.url)),
    site: ".wrangler/site",
    open: "public",
    out: ".wrangler/assets",
  });
}
