import { build } from "esbuild";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join, dirname, resolve } from "node:path";
import { pathToFileURL } from "node:url";
const q = JSON.stringify;

// All paths for application dependencies are private copies made by Rust
// from bytes verified against a local manifest. Never use server entries.
export function compose({ approved, local, models, wasm }) {
  const { native, packages } = JSON.parse(readFileSync(approved, "utf8"));
  const inputs = [
    ...native.map((path) => ({ path, wasm: true })),
    ...packages.flatMap((p) => p.models),
  ];
  // A host may have only the platform drive and group models that the
  // compiler adds to the editor, worker and public inventory below.
  const picker = resolve("crates/ph-model-js/runtime.mjs");
  const generated = inputs.map((item, i) =>
    item.wasm
      ? `import input${i} from ${q(item.path)};
    const m${i}=loadRustModels(input${i});`
      : `import * as input${i} from ${q(item.path)};
    const host${i}=codeFirstRuntime(runtime,modelPackageScalars);
    await host${i}.open(input${i},${q(item.export)},${q(item.args)});
    const m${i}=host${i}.modules();`,
  );
  const nativeVars = native.map((_, i) => "m" + i);
  let next = native.length;
  const groups = packages.map(
    (pkg) => `merge([${pkg.models.map(() => "m" + next++).join(",")}])`,
  );
  writeFileSync(
    local("project"),
    `
    ${existsSync(models) ? `import * as project from ${q(models)};` : "const project={};"}
    import * as runtime from "document-model";
    import {modelPackageScalars} from "document-model/scalars";
    import {loadRustModels} from ${q(wasm)};
    import {codeFirstRuntime} from ${q(picker)};
    function merge(all){return {
      documentModels: all.flatMap(p=>p.documentModels??[]),
      upgradeManifests: all.flatMap(p=>p.upgradeManifests??[]),
    }}
    ${generated.join("\n")}
    export const application=merge([project,${nativeVars.join(",")}]);
    export const dependencies=[${groups.join(",")}];
    export const {documentModels,upgradeManifests}=merge([application,...dependencies]);
    export const approvedModels=[${inputs.map((_, i) => "m" + i + ".documentModels").join(",")}];
  `,
  );

  const processors = packages.flatMap((p) => p.processors ?? []);
  if (new Set(processors.map((p) => p.name)).size !== processors.length)
    throw Error("Duplicate browser processor name");
  // Factories and their configuration belong only to the owner module.
  writeFileSync(
    local("processors"),
    `
    ${processors.map((p, i) => `import * as source${i} from ${q(p.path)};`).join("\n")}
    function factory(ns,path){
      const keys=path.split(".");
      const start=Object.hasOwn(ns,keys[0])?ns:ns.default;
      const fn=keys.reduce((v,k)=>v&&Object.hasOwn(v,k)?v[k]:undefined,start);
      if(typeof fn!=="function")throw Error("Invalid processor export "+path);
      return fn;
    }
    export const processors=[${processors.map(({ path, export: symbol, ...spec }, i) => `{...${q(spec)},create:factory(source${i},${q(symbol)})}`).join(",")}];
  `,
  );
  const imports = ["import {dependencies} from './project.mjs';"];
  const register = [];
  for (const [i, pkg] of packages.entries()) {
    const editors = pkg.editors.map((item, j) => {
      const name = "ui" + i + "_" + j;
      imports.push(`import * as ${name} from ${q(item.path)};`);
      if (item.editorList)
        return item.editorList
          .map(
            ({ id, documentTypes }) =>
              `selected(${name},${q(item.export)},${q(documentTypes)},${q(id)})`,
          )
          .join(",");
      return `selected(${name},${q(item.export)},${q(item.types)},${q(item.editorId)})`;
    });
    for (const style of pkg.styles) imports.push(`import ${q(style)};`);
    const tools = (pkg.tools ?? []).map((entry, j) => {
      const name = "tools" + i + "_" + j;
      imports.push(`import * as ${name} from ${q(entry.path)};`);
      return `descriptors(${name},${q(entry.export)})`;
    });
    register.push(`manager.addLocalPackage(${q(pkg.name)},{
        ...dependencies[${i}],manifest:{name:${q(pkg.name)},category:"app"},
        editors:[${editors.join(",")}].flat(),aiTools:[${tools.join(",")}].flat()
      },${q(pkg.version)}??undefined);`);
  }
  writeFileSync(
    local("register"),
    `
    ${imports.join("\n")}
    function valueOf(ns,path){
      const keys=path.split(".");
      const start=Object.hasOwn(ns,keys[0])?ns:ns.default;
      return keys.reduce((v,k)=>v&&Object.hasOwn(v,k)?v[k]:undefined,start);
    }
    function descriptors(ns,path){
      const tools=valueOf(ns,path);
      if(!Array.isArray(tools)||tools.some(t=>!t?.name||typeof t.callback!=="function"||!t.inputSchema))
        throw Error("Invalid Connect assistant tools "+path);
      return tools;
    }
    function selected(ns,path,types,editorId){
      const value=valueOf(ns,path);
      if(typeof value==="function"&&types?.length)return {config:{id:path,name:path},documentTypes:types,Component:value};
      const entries=[value].flat().filter(e=>!editorId||e?.config?.id===editorId);
      if (editorId && (entries.length!==1||types?.some(t=>!entries[0].documentTypes?.includes(t))))
        throw Error("Missing or inconsistent Connect editor "+editorId);
      if(!entries.length||entries.some(e=>!e?.config?.id||!e.Component||!e.documentTypes?.length))
        throw Error("Invalid Connect editor export "+path);
      return editorId && types ? entries.map(e=>({...e,documentTypes:types})) : entries;
    }
    const registered=new WeakSet();
    export default function register(manager){
      if(registered.has(manager))return;
      ${register.join("\n")}
      registered.add(manager);
    }
  `,
  );
  return packages;
}

// Run the model-only graph in isolation before publishing it, including
// each Wasm adapter and each selected export/factory. The CLI compares
// the actual materialized definitions against every approved binding.
export async function observe({ approved, local }) {
  const destination = local("observed");
  await build({
    entryPoints: [local("models")],
    outfile: destination,
    bundle: true,
    platform: "node",
    target: "node24",
    packages: "external",
    format: "esm",
    loader: { ".wasm": "binary" },
    define: { "process.env.NODE_ENV": '"production"' },
  });
  const { baseDocumentModels, approvedModels } = await import(
    pathToFileURL(destination).href
  );
  const handled = new Set(approvedModels.flat());
  const groups = [
    ...approvedModels,
    baseDocumentModels.filter((m) => !handled.has(m)),
  ];
  writeFileSync(
    join(dirname(approved), "observed.json"),
    JSON.stringify(
      groups.map((group) =>
        group.map(({ version, definition }) => ({ version, definition })),
      ),
    ),
  );
  return new Set(baseDocumentModels.map((m) => m.documentModel.global.id));
}
