import {
  copyFileSync,
  existsSync,
  readFileSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { resolve, join } from "node:path";
import { compose, observe } from "./packages.mjs";
import { web } from "./web.mjs";
import { buildClient, HASHED } from "./client.mjs";
import { packWorker } from "../../ph-connect-worker/js/package.mjs";
import { offline } from "./offline.mjs";
import { siteMode } from "./mode.mjs";
import { brand } from "./brand.mjs";
import { save } from "../../ph-connect-worker/js/licenses.mjs";
import { MISSING_SERVICE } from "../../ph-connect-worker/js/renown.mjs";
import {
  buildRuntimeConfig,
  connectRuntimeConfigSchema,
  normalizeBasePath,
} from "@powerhousedao/shared/connect";

const quote = JSON.stringify;
const isOrigin = (text) =>
  text === "*" ||
  (/^https?:\/\/[^\s/?#@*]+\/?$/.test(text) && URL.canParse(text));
const [project, directory, settings, approved, binary] = process.argv.slice(2);
const root = process.env.PH_TS_SOURCE;
const shell = process.env.PH_CONNECT_SHELL_DIRECTORY;
if ((!root && !shell) || !project || !directory || !settings)
  throw Error(
    "Expected Connect shell or source, project, output and public settings",
  );
const out = resolve(directory);
const file = (name) => join(out, name);
// A full Powerhouse project config may contain private backend settings.
// Only publish the official Connect projection and validate its runtime fields.
const rawConfig = JSON.parse(readFileSync(settings, "utf8"));
// The schema of TypeScript does not know this setting, and refuses it.
const { allowedOrigins, ...rawDrives } = rawConfig.connect?.drives ?? {};
const config = buildRuntimeConfig(
  {
    ...rawConfig,
    connect: connectRuntimeConfigSchema.parse(
      allowedOrigins === undefined
        ? rawConfig.connect
        : { ...rawConfig.connect, drives: rawDrives },
    ),
  },
  rawConfig.localPackage,
);
if (allowedOrigins !== undefined) {
  if (!Array.isArray(allowedOrigins) || !allowedOrigins.every(isOrigin))
    throw Error(
      'connect.drives.allowedOrigins: expected a list of origins such as https://hub.example, or ["*"] for all servers',
    );
  config.connect.drives = { ...config.connect.drives, allowedOrigins };
}
const namespace = config.connect?.instance?.namespace;
if (!/^[A-Za-z0-9._-]{1,128}$/.test(namespace ?? ""))
  throw Error("Set connect.instance.namespace in the public configuration");
const instance = config.connect.instance;
const base = normalizeBasePath(config.connect.app?.basePath ?? "/");
const storeless = instance.reactorClient === "remote";
// Without flags the worker enforces permissions. In an object with flags, as in
// TypeScript, a missing one is off.
const flags = config.connect.reactor?.featureFlags;
const enforces = !storeless && (flags ? flags.authEnforcement === true : true);
const renown = config.connect.renown;
if (
  enforces &&
  !rawConfig.rustDesktop &&
  renown?.url === "" &&
  !renown.switchboardUrl
)
  throw Error(MISSING_SERVICE);
// Only explicitly selected public fields go into a wallet-enabled owner.
const identity = rawConfig.rustRenown;
const desktop = rawConfig.rustDesktop;
if (
  desktop &&
  (identity ||
    !Number.isInteger(desktop.connectPort) ||
    desktop.connectPort < 1 ||
    desktop.connectPort > 65535 ||
    typeof desktop.signIn !== "boolean")
)
  throw Error(
    "Set the desktop port and sign-in policy separately from rustRenown",
  );
let wallet;
if (identity) {
  const authority = config.connect.renown?.switchboardUrl;
  const offlineSeconds = identity.offlineSeconds ?? 0;
  const peers = identity.peers ?? [{ url: "${origin}/graphql/r" }];
  if (
    storeless ||
    !authority ||
    !Number.isSafeInteger(offlineSeconds) ||
    offlineSeconds < 0 ||
    offlineSeconds > 604800 ||
    !Array.isArray(peers)
  )
    throw Error("Set the worker Renown endpoint, peers and offline window");
  const valid = (value) => {
    if (typeof value !== "string") throw Error("Expected Renown endpoint");
    const address = new URL(
      value.replace(/^\$\{origin\}(?=\/)/, "https://localhost"),
    );
    if (
      address.hash ||
      address.search ||
      address.username ||
      address.password ||
      address.protocol !== "https:"
    )
      throw Error("Use a secure Renown endpoint");
    return value;
  };
  wallet = {
    authority: valid(authority),
    peers: peers.map(({ url, audience }) => {
      if (audience !== undefined && (typeof audience !== "string" || !audience))
        throw Error("Expected a peer audience");
      return { url: valid(url), audience };
    }),
    offlineSeconds,
  };
}
if (
  (!storeless && instance.reactorWorker === false) ||
  !["worker", "router", "remote", undefined].includes(instance.reactorClient)
)
  throw Error(
    "connect.instance.reactorClient: select worker, router or remote, and set connect.instance.reactorWorker to false only for remote",
  );
instance.reactorWorker = !storeless;
// As in TypeScript, the older setting chooses the same mode.
instance.reactorClient ??= instance.multiReactor ? "router" : "worker";
const drives = config.connect.drives?.defaultDrives ?? [];
// Local configured IDs name the seed. The Rust worker creates a signed
// document and stores the one-time receipt. Only remote links go to the UI.
const localDrives = drives
  .filter((d) => d.local === true)
  .map((d) => ({
    slug: d.id,
    id: d.id,
    name: d.name ?? d.id,
    icon: d.icon,
    preferredEditor: d.app,
    ...rawConfig.rustLocalDrives?.[d.id],
  }));
if (storeless && (localDrives.length || !instance.remoteBackends?.length))
  throw Error("A remote Connect site needs a Switchboard and no local drives");
if (new Set(localDrives.map((d) => d.slug)).size !== localDrives.length)
  throw Error("Duplicate browser drive");
if (localDrives.length)
  config.connect.drives.defaultDrives = drives.filter((d) => !d.local);
// `ph-rs` has already applied `workflows.enabled` and the composition to it.
// The client has the screens in it. Its public settings do not turn them on,
// because a browser can still have the client of an earlier site.
const workflows = config.connect.app?.workflowsEnabled === true;
if (workflows) {
  delete config.connect.app.workflowsEnabled;
  // For the server, which accepts a setting that repeats this choice.
  config.connect.app.workflowScreens = true;
}
const localAttachments = instance.reactorClient === "worker";
const typescriptStore = !storeless && instance.storage !== "memory";
const input = (name) => join(project, name);
const models = input("models.mjs"),
  app = input("app.tsx"),
  worker = input("worker.mjs");
const temp = mkdtempSync(resolve("target/browser/build-"));
const local = (name) => join(temp, name + ".mjs");
const example = (name) =>
  resolve(
    "target/wasm32-unknown-unknown/release/examples",
    name + "_model.wasm",
  );
const wasm = resolve("crates/ph-model-wasm/js/model.mjs");
try {
  const packages = compose({ approved, local, models, wasm });
  if (storeless && packages.some((p) => p.processors?.length))
    throw Error("A remote-only site cannot run local processors");
  const names = new Set(packages.map((p) => p.name));
  const absent = config.packages.filter((p) => !names.has(p.packageName));
  if (absent.length)
    throw Error(
      "packages names " +
        absent.map((p) => p.packageName).join(", ") +
        ". The packages of a site are fixed when it is built, and this build does not include them. Add each one with ph-rs --package FILE connect build, or remove it from packages",
    );
  config.packages = packages.map((p) => ({
    packageName: p.name,
    provider: "local",
    ...(p.version ? { version: p.version } : {}),
  }));
  // Connect must not offer an install that this site refuses.
  delete config.packageRegistryUrl;
  config.connect.packages = {
    ...config.connect.packages,
    externalEnabled: false,
  };
  // Share exactly one approved model list across the editor and owner.
  writeFileSync(
    local("models"),
    `
    import {documentModels} from "./project.mjs";
    import {inspectDocumentModelDefinition} from "document-model";
    import {loadRustModel${workflows ? ",loadRustModels" : ""}} from ${quote(wasm)};
    import drive from ${quote(example("reactor_drive"))};
    import structuredDrive from ${quote(example("document_drive"))};
    import group from ${quote(example("reactor_group"))};
    ${workflows ? `import workflows from ${quote(resolve("target/wasm32-unknown-unknown/release/examples/workflow_models.wasm"))};` : ""}
    export {documentModels};
    export {approvedModels} from "./project.mjs";
    export const baseDocumentModels=[...documentModels];
    for (const extra of [drive,group,structuredDrive]){
      const model=loadRustModel(extra);
      if(!documentModels.some(m=>m.documentModel.global.id===model.documentModel.global.id))baseDocumentModels.push(model);
    }
    ${
      workflows
        ? `const own=loadRustModels(workflows).documentModels.filter(model=>!documentModels.some(m=>m.documentModel.global.id===model.documentModel.global.id));
    baseDocumentModels.push(...own);
    export const workflowDocumentModels=own;`
        : ""
    }
    for(const model of baseDocumentModels)if(inspectDocumentModelDefinition(model).kind!=="structured")throw Error("Code-first models required");
    export const baseDocumentModelsMap=Object.fromEntries(baseDocumentModels.map(m=>[m.documentModel.global.id,m]));
  `,
  );
  // The editors, tools and description of the published package, with the Rust
  // models in place of its own ones.
  if (workflows)
    writeFileSync(
      local("workflow"),
      `
    export {aiTools,editors,manifest} from "@powerhousedao/workflow";
    export {workflowDocumentModels as documentModels} from "./models.mjs";
    export const upgradeManifests=[];
  `,
    );
  const types = await observe({ approved, local });
  // The official drive explorer is available even when the project has
  // no local editor. Other editors can come from approved packages.
  const editors = await web({ project, binary, local, temp, types });
  writeFileSync(
    local("app"),
    `
    import {GenericDriveExplorer} from "@powerhousedao/powerhouse-vetra-packages/editors";
    ${editors}
    ${
      existsSync(app)
        ? `
      import {editors as applicationEditors} from ${quote(app)};
      export * from ${quote(app)};
    `
        : `
      const applicationEditors=[];
      export const manifest={name:${quote(namespace)},category:"app"};
    `
    }
    import {baseDocumentModels${workflows ? ",workflowDocumentModels" : ""}} from "./models.mjs";
    import {application,dependencies} from "./project.mjs";
    const provided=new Set([...dependencies.flatMap(p=>p.documentModels)${workflows ? ",...workflowDocumentModels" : ""}]);
    export const documentModels=baseDocumentModels.filter(m=>!provided.has(m));
    export const upgradeManifests=application.upgradeManifests;
    export const editors=[GenericDriveExplorer,...applicationEditors,...nativeEditors];
  `,
  );
  writeFileSync(
    local("owner"),
    `
    import * as models from "./project.mjs";
    import {processors} from "./processors.mjs";
    ${desktop ? `import {desktopProfile} from ${quote(resolve("crates/ph-connect-worker/js/desktop.mjs"))};` : ""}
    ${wallet || enforces ? `import {renownWallet,signerCredentials} from ${quote(resolve("crates/ph-connect-worker/js/renown.mjs"))};` : ""}
    ${existsSync(worker) ? `import configure from ${quote(worker)};` : "const configure=()=>({});"}
    export default async function project(context) {
      const options=await configure(context);
      ${desktop ? `await desktopProfile(${quote({ connectPort: desktop.connectPort, signIn: desktop.signIn })},options);` : ""}
      ${
        wallet
          ? `if(options.wallet||options.keyProvider||options.user)throw Error("Choose one Connect identity provider");
      const {switchboardUrl}=context.settings.connect?.renown??{};
      options.wallet=renownWallet({...${quote(wallet)},...(switchboardUrl?{authority:switchboardUrl}:{})});`
          : ""
      }
      ${enforces ? "options.signerCredentials??=signerCredentials(context.settings.connect?.renown);" : ""}
      return {...options,processors:[...(options.processors??[]),...processors],protocol:${quote(config.connect.reactor)},documentDrive:true,localDrives:${quote(localDrives)},storage:${instance.storage === "memory" ? ' {...options.storage,directory:"memory://"}' : "options.storage"},localAttachments:${localAttachments},typescriptStore:${typescriptStore},catalog:models.documentModels.length?{...options.catalog,project:{load:async()=>models}}:options.catalog,packages:[...new Set([...(models.documentModels.length?["project"]:[]),...(options.packages??[])])]};
    }
  `,
  );
  mkdirSync(out, { recursive: true });
  // A setting that cannot be applied stops the build before the slow part.
  const { manifest, page, copy } = brand({
    project,
    config,
    assets: shell ?? resolve(root, "apps/connect/assets"),
    path: base,
  });
  await buildClient({
    root,
    shell,
    out,
    common: local("app"),
    models: local("models"),
    bundled: local("register"),
    localAttachments,
    typescriptStore,
    workflows: workflows ? local("workflow") : undefined,
    profileNamespace: wallet ? namespace : undefined,
    production: true,
    base,
  });
  copy(out);
  const index = file("index.html");
  writeFileSync(index, page(readFileSync(index, "utf8")));
  if (!storeless) {
    const folder = "__reactor_worker__";
    const pack = await packWorker(local("owner"), file(folder), { workflows });
    const hashed = JSON.parse(readFileSync(file(HASHED), "utf8"));
    hashed.push(...pack.lasting.map((name) => folder + "/" + name));
    writeFileSync(file(HASHED), quote(hashed.sort()));
  }
  writeFileSync(
    file("bootstrap.js"),
    `(${siteMode})(${quote(namespace)});\n` +
      (storeless || desktop
        ? 'await import("./main.js");'
        : `
    import {prepareConnect} from "./__reactor_worker__/prepare.js";
    await prepareConnect({namespace:${quote(namespace)}});
    await import("./main.js");
  `),
  );
  mkdirSync(file("__vendor__"));
  writeFileSync(
    file("__vendor__/shared-deps.js"),
    "export const imports={}, versions={};\n",
  );
  writeFileSync(
    file("powerhouse.config.json"),
    JSON.stringify(config, null, 2) + "\n",
  );
  if (desktop)
    writeFileSync(
      file("desktop-host.json"),
      quote({ connectPort: desktop.connectPort, signIn: desktop.signIn }),
    );
  writeFileSync(file("manifest.webmanifest"), quote(manifest));
  if (existsSync(input("icon.png")))
    copyFileSync(input("icon.png"), file("icon.png"));
  // As in TypeScript, a site works offline unless the setting is false.
  if (config.connect.app?.offline ?? true)
    await offline({
      root,
      shell,
      out,
      manifest,
      base,
      pwa: config.connect.pwa,
    });
  save();
} finally {
  rmSync(temp, { recursive: true, force: true });
}
