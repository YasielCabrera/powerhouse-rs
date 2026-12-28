// Model, public Subgraph classes, processor factory and a browser-only editor
// exposed the way the Powerhouse package generator publishes them.
import { writeFile, readFile, access } from "node:fs/promises";
import { join } from "node:path";
import assert from "node:assert/strict";
import { setTimeout as pause } from "node:timers/promises";

export async function fixture(root, cwd) {
  const pkg = JSON.parse(await readFile(join(root, "package.json")));
  Object.assign(pkg.exports, {
    "./subgraphs": "./subgraphs.ts",
    "./processors": "./processors.ts",
    "./editors": { node: "./not-ui.ts", browser: "./editors.tsx" },
  });
  const put = (name, content) =>
    writeFile(
      join(root, name),
      typeof content === "string" ? content : JSON.stringify(content),
    );
  await put("package.json", pkg);
  await put("not-ui.ts", 'throw Error("Wrong platform selected");');
  await put(
    "subgraphs.ts",
    `
    // Two aliases, regular functions and config. Only one graph may load.
    export * as PlanningAPI from "./extensions.ts";
    export * as Duplicate from "./extensions.ts";
    export const other={junk(){return ""}};
    export function notAGraph(){}
  `,
  );
  await put(
    "processors.ts",
    `
    import { writeFileSync } from "node:fs";
    export async function processorFactory(host){
      if(!host.host.key||host.processorApp!=="switchboard")throw Error("wrong host");
      return async (drive)=>{
        writeFileSync(${JSON.stringify(join(cwd, "drive.id"))},drive.id);
        return [];
      };
    }
  `,
  );
  await put(
    "editors.tsx",
    `
    import {useEffect,useRef} from "react";
    import {Sprint} from "./sprint.ts";
    if(typeof window==="undefined") throw Error("Editors belong in a browser");
    const wrong={config:{name:"Wrong",id:"wrong"},documentTypes:["lab/sprint"],Component(){throw Error("stale export order")}};
    const ui={config:{name:"Sprint",id:"studio-editor"},documentTypes:["lab/sprint"],
      Component({document,dispatch}){
        const started=useRef(false);
        useEffect(()=>{
          if(started.current)return;
          started.current=true;
          dispatch([Sprint.actions.setGoal({goal:"Web editor callbacks verified"}),Sprint.actions.addTask({id:"web-1",title:"Verify the release build"})]);
        },[]);
        return <section><h3>{document.state.global.goal}</h3></section>;
      }};
    export const editors=[wrong,ui];
  `,
  );
  await put("powerhouse.manifest.json", {
    documentModels: [{ id: "lab/sprint" }],
    editors: [{ id: "studio-editor", documentTypes: ["lab/sprint"] }],
    processors: [{ name: "opened" }],
    subgraphs: [{ id: "planning" }],
  });
}
export async function confirmFactory(cwd) {
  const path = join(cwd, "drive.id");
  for (let i = 0; i < 80; i++) {
    if (
      await access(path).then(
        () => true,
        () => false,
      )
    )
      break;
    await pause(100);
  }
  assert.ok((await readFile(path, "utf8")).trim().length);
  console.log(
    "PASS discovered a namespace subgraph, its duplicate alias, a drive processor and a browser-only editor array",
  );
}
export async function negativeCases(root, exec) {
  await writeFile(
    join(root, "powerhouse.manifest.json"),
    JSON.stringify({ subgraphs: [{ id: "one" }, { id: "two" }] }),
  );
  await assert.rejects(
    exec(
      "import",
      root,
      "short",
      "--discover",
      "--no-models",
      "--editor",
      "editors.1=lab/sprint",
    ),
    /Found 1 of 2 subgraphs/,
  );
  await writeFile(
    join(root, "powerhouse.manifest.json"),
    JSON.stringify({ documentModels: [] }),
  );
  const pkg = JSON.parse(await readFile(join(root, "package.json")));
  pkg.exports = {
    "./pieces": "./pieces.ts",
    "./scalars": "./scalars.ts",
  };
  await writeFile(join(root, "package.json"), JSON.stringify(pkg));
  await writeFile(
    join(root, "pieces.ts"),
    'export const pieces=[{name:"@sample/format",entry:"format.ts"}];',
  );
  await writeFile(
    join(root, "format.ts"),
    "export default {actions(){return {}},triggers(){return {}}};",
  );
  // A new project has the entry before it has a scalar.
  await writeFile(join(root, "scalars.ts"), "export {};");
  const release = await exec("import", root, "pieces", "--discover");
  assert.deepEqual(
    release.extensions.map((e) => e.kind),
    ["piece"],
  );
  assert.deepEqual(release.extensions[0].options, {
    name: "@sample/format",
    version: pkg.version,
  });
  await writeFile(
    join(root, "scalars.ts"),
    'import {defineScalar} from "document-model/scalars"; import {z} from "zod"; export const Sku=defineScalar({name:"Sku",schema:z.string()});',
  );
  const shared = await exec("import", root, "scalars", "--discover");
  assert.deepEqual(
    shared.extensions.map((e) => [e.kind, e.export]),
    [
      ["piece", "default"],
      ["scalars", "*"],
    ],
  );
  await writeFile(
    join(root, "pieces.ts"),
    'export const pieces=[{name:"@sample/outside",entry:"../outside.ts"}];',
  );
  await writeFile(join(root, "../outside.ts"), "export default {}");
  await assert.rejects(
    exec("import", root, "escaped", "--discover"),
    /Entry escapes/,
  );
  console.log(
    "PASS rejected a missing promised graph and an escaped piece entry, discovered a versioned piece and the scalars of a package",
  );
}
