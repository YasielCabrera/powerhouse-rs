// Send identical GraphQL operations over HTTP to two independently running
// authorities. The input is one signed, replicated collection. Preserve
// ordering and nullability, and report the first differing JSON path.
import { mkdir, writeFile, rm } from "node:fs/promises";
import { isDeepStrictEqual as equal } from "node:util";
import assert from "node:assert/strict";
import {
  buildClientSchema,
  getIntrospectionQuery,
  lexicographicSortSchema,
  printSchema,
  parse,
  print,
  visit,
} from "graphql";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { Sprint } from "./sprint.ts";
import { startServer } from "./server.ts";
import { rust, until } from "./mesh-peer.mjs";

const dir = "target/conformance/reactor-api";
await mkdir(dir, { recursive: true });
const record = (name, value) =>
  writeFile(dir + "/" + name + ".json", JSON.stringify(value, null, 2) + "\n");
const keys = await new RenownCryptoBuilder()
  .withKeyPairStorage(new MemoryKeyStorage())
  .build();
const rs = await rust("--lab");
let ts;
const results = [];
const preview = (value) => JSON.stringify(value)?.slice(0, 130) ?? "(missing)";
function first(a, b, path = "$") {
  if (equal(a, b)) return;
  if (
    a &&
    b &&
    typeof a === "object" &&
    typeof b === "object" &&
    Array.isArray(a) === Array.isArray(b)
  ) {
    for (const key of new Set([...Object.keys(a), ...Object.keys(b)])) {
      const mismatch = first(a[key], b[key], path + "." + key);
      if (mismatch) return mismatch;
    }
  }
  return { path, typescript: preview(a), rust: preview(b) };
}
async function compare(name, a, b) {
  const diff = first(a, b);
  if (diff) {
    console.error("DIFF", name, diff.path, diff.typescript, "vs", diff.rust);
    await record(name, { typescript: a, rust: b });
  } else await rm(dir + "/" + name + ".json", { force: true });
  results.push({ name, match: !diff, diff });
}
async function send(peer, query, variables = {}) {
  const res = await fetch(peer.url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query, variables }),
    signal: AbortSignal.timeout(8000),
  });
  const text = await res.text();
  try {
    return { status: res.status, ...JSON.parse(text) };
  } catch {
    throw new Error(
      "Invalid response for " +
        query.slice(0, 45) +
        " " +
        res.status +
        " " +
        text.slice(0, 160),
    );
  }
}
function schema(body) {
  assert.equal(body.errors, undefined);
  const doc = visit(
    parse(printSchema(lexicographicSortSchema(buildClientSchema(body.data)))),
    { StringValue: (v, k) => (k === "description" ? null : v) },
  );
  return Object.fromEntries(
    doc.definitions.map((d) => [d.name?.value ?? d.kind, print(d).split("\n")]),
  );
}
function canonical({ status, data, errors }) {
  // Fields resolve at the same time, so their errors come in either order.
  const clean = errors
    ?.map(({ path, extensions }) => ({ path, code: extensions?.code }))
    .sort((a, b) => (JSON.stringify(a) < JSON.stringify(b) ? -1 : 1));
  return { status, data, errors: clean };
}
// Relationship clocks are local to the index. Check their wire format,
// monotonicity and identity across both directions of the same edge.
const seenEdges = [new Map(), new Map()];
function compareEdges(i, reply) {
  const page = Object.values(reply.data)[0];
  assert.ok(page.items.length);
  for (const e of page.items) {
    const key = JSON.stringify([e.sourceId, e.targetId, e.relationshipType]);
    for (const t of [e.createdAt, e.updatedAt])
      assert.equal(new Date(t).toISOString(), t);
    assert.ok(e.createdAt <= e.updatedAt);
    assert.equal(e.createdAt, e.updatedAt, "fresh edge");
    if (seenEdges[i].has(key)) assert.deepEqual(seenEdges[i].get(key), e);
    seenEdges[i].set(key, { ...e });
    delete e.createdAt;
    delete e.updatedAt;
  }
}
try {
  ts = await startServer([], undefined, {
    keys,
    modelGraphs: true,
    address: "0x0000000000000000000000000000000000000011",
    token: async () => undefined,
    trusted: { address: rs.address, key: rs.did },
  });
  const drive = ts.driveId;
  const a = (await ts.create("lab/sprint")).header.id;
  const b = (await ts.create("lab/sprint")).header.id;
  const ids = { a, b, drive, missing: "no-such-record" };
  for (const action of [
    Sprint.actions.addTask({ id: "p1", title: "Plan" }),
    Sprint.actions.completeTask({ id: "p1" }),
    Sprint.actions.setGoal({ goal: "Launch" }),
  ]) {
    await (
      await ts.write.execute(a, "main", [action])
    ).readable;
  }
  await (
    await ts.write.rename(a, "Quarterly review")
  ).readable;
  await (
    await ts.write.rename(b, "Planning")
  ).readable;
  await (
    await ts.write.setPreferredEditor(a, "lab/initial")
  ).readable;
  await rs.sync("suite", ts, drive);
  await rs.apply(b, "SET_SLUG", { slug: "next-cycle" });
  await rs.sync("suite", ts, drive);
  await until(
    async () =>
      assert.equal(
        (await send(ts, '{document(idOrSlug:"next-cycle"){document{id}}}')).data
          ?.document?.document?.id,
        b,
      ),
    "header stream from Rust",
  );
  const request = (q, v) =>
    Promise.all([ts, rs].map((peer) => send(peer, q, v)));
  const [left, right] = await request(
    getIntrospectionQuery({ inputValueDeprecation: true }),
  );
  const source = schema(left),
    target = schema(right);
  await compare("introspection", source, target);
  const service = await request("{_service{sdl}}");
  for (const [i, reply] of service.entries()) {
    assert.equal(reply.status, 200);
    assert.equal(reply.errors, undefined);
    const text = reply.data._service.sdl;
    await writeFile(dir + "/" + (i ? "rust" : "typescript") + ".graphql", text);
    const definitions = parse(text).definitions;
    assert.ok(
      definitions.some(
        (d) =>
          d.name?.value === "Query" &&
          d.fields.some((f) => f.name.value === "findDocuments"),
      ),
    );
    assert.ok(definitions.some((d) => d.name?.value === "Sprint_SprintState"));
  }
  const id = "id slug meta protocolVersions preferredEditor documentType name";
  const page = "hasNextPage hasPreviousPage cursor";
  const op =
    "index id hash skip timestampUtcMs error deniedReason action{id type scope input timestampUtcMs}";
  const item = "{items{" + id + "} " + page + "}";
  const ops = "{items{" + op + "} " + page + "}";
  const models = "{items{id name namespace version} " + page + "}";
  const edge =
    "{items{sourceId targetId relationshipType metadata createdAt updatedAt} " +
    page +
    "}";
  const tests = {
    discoveryAndData:
      'doc:document(idOrSlug:$a){document{id}} model:__type(name:"Sprint"){name interfaces{name}}',
    defaults: "createDefaults{signaturePolicy protocolVersions}",
    placement:
      'createDefaults(parentIdOrSlug:$drive,documentType:"lab/sprint"){signaturePolicy protocolVersions}',
    models: 'documentModels(namespace:"lab")' + models,
    specifications: 'documentModels(namespace:"lab"){items{id specification}}',
    holds:
      "syncHolds(documentId:$a){documentId branch remoteName heldAtUtcMs reason{protocol version peerSupports}}",
    hints:
      "createDefaults(parentIdOrSlug:$a){protocolVersions signaturePolicy}",
    modelCursor:
      'documentModels(namespace:"lab",paging:{limit:1,cursor:"1"})' + models,
    modelPage: 'documentModels(namespace:"lab",paging:{limit:1})' + models,
    header:
      "document(idOrSlug:$a){childIds document{" +
      id +
      " revisionsList{scope revision} createdAtUtcIso lastModifiedAtUtcIso}}",
    slug:
      'document(idOrSlug:"next-cycle"){document{' +
      id +
      " revisionsList{scope revision}}}",
    editorOps:
      'documentOperations(filter:{documentIdOrSlug:$a,scopes:["header"]})' +
      ops,
    slugOps:
      'documentOperations(filter:{documentIdOrSlug:$b,scopes:["header"]})' +
      ops,
    state: "document(idOrSlug:$a){document{state}}",
    scopes:
      'document(idOrSlug:$a,view:{scopes:["global"]}){document{state revisionsList{scope revision}}}',
    localOnly:
      'document(idOrSlug:$a,view:{scopes:["local"]}){document{state revisionsList{scope revision}}}',
    headerOnly:
      'document(idOrSlug:$a,view:{scopes:["header"]}){document{state revisionsList{scope revision}}}',
    unknownScope:
      'document(idOrSlug:$a,view:{scopes:["never"]}){document{state revisionsList{scope revision}}}',
    scopedChildren:
      'findDocuments(search:{parentId:$drive},view:{scopes:["local"]}){items{id state revisionsList{scope revision}}}',
    scopedList:
      'findDocuments(search:{type:"lab/sprint"},view:{scopes:["local"]}){items{id state revisionsList{scope revision}}}',
    drive: "document(idOrSlug:$drive){childIds document{state}}",
    documents: 'findDocuments(search:{type:"lab/sprint"})' + item,
    children: "findDocuments(search:{parentId:$drive})" + item,
    first: 'findDocuments(search:{type:"lab/sprint"},paging:{limit:1})' + item,
    offset:
      'findDocuments(search:{type:"lab/sprint"},paging:{limit:1,offset:1})' +
      item,
    after:
      'findDocuments(search:{type:"lab/sprint"},paging:{limit:1,cursor:"1"})' +
      item,
    outgoing:
      'documentOutgoingRelationships(sourceIdOrSlug:$drive,relationshipType:"child")' +
      item,
    incoming:
      'documentIncomingRelationships(targetIdOrSlug:$a,relationshipType:"child")' +
      item,
    outEdges: "documentOutgoingRelationshipEdges(sourceIdOrSlug:$drive)" + edge,
    inEdges: "documentIncomingRelationshipEdges(targetIdOrSlug:$a)" + edge,
    served:
      "known:documentServed(idOrSlug:$a) unknown:documentServed(idOrSlug:$missing)",
    undo: 'undoRedoTargets(documentIdOrSlug:$a,scope:"global"){undoTarget redoTarget}',
    allOps: "documentOperations(filter:{documentIdOrSlug:$a})" + ops,
    ops:
      'documentOperations(filter:{documentIdOrSlug:$a,scopes:["global"]})' +
      ops,
    opPage:
      "documentOperations(filter:{documentIdOrSlug:$a},paging:{limit:1})" + ops,
    opPage2:
      'documentOperations(filter:{documentIdOrSlug:$a,scopes:["global"]},paging:{limit:2,cursor:"1"})' +
      ops,
    signedOps:
      "documentOperations(filter:{documentIdOrSlug:$a}){items{id action{context{signer{signatures app{key name} user{address chainId networkId}}}}}}",
    filteredOps:
      'documentOperations(filter:{documentIdOrSlug:$a,scopes:["global"],actionTypes:["SET_GOAL"]})' +
      ops,
    since:
      'documentOperations(filter:{documentIdOrSlug:$a,scopes:["global"],sinceRevision:1})' +
      ops,
    nested:
      'document(idOrSlug:$a){document{operations(filter:{scopes:["global"]},paging:{limit:1})' +
      ops +
      "}}",
    evaluate:
      'evaluateActions(documentIdOrSlug:$a,candidates:[{type:"SET_GOAL",scope:"global",input:{goal:"Ship"}}]){evaluations{decision reason} allAllowed anyAllowed allDenied anyDenied}',
    empty:
      "evaluateActions(documentIdOrSlug:$a,candidates:[]){evaluations{decision reason} allAllowed anyAllowed allDenied anyDenied}",
    unknownJob:
      "jobStatus(jobId:$missing){id documentId status error errorName meta{batchId batchJobIds}}",
    unknownDocument: "document(idOrSlug:$missing){document{id}}",
    partial:
      "present:document(idOrSlug:$a){document{id}} absent:document(idOrSlug:$missing){document{id}}",
    invalidCursor:
      'findDocuments(search:{type:"lab/sprint"},paging:{cursor:"bad"})' + item,
    noSearch: "findDocuments" + item,
    invalidBranch:
      'document(idOrSlug:$a,view:{branch:"nonexistent"}){document{id}}',
    unknownModel:
      'createDefaults(documentType:"lab/unknown"){protocolVersions signaturePolicy}',
  };
  const controls = {};
  for (const [name, field] of Object.entries(tests)) {
    const vars = Object.fromEntries(
      Object.entries(ids).filter(([key]) => field.includes("$" + key)),
    );
    const args = Object.keys(vars).map((k) => "$" + k + ":String!");
    const query =
      "query Test" +
      (args.length ? "(" + args.join(",") + ")" : "") +
      "{" +
      field +
      "}";
    const [a, b] = await request(query, vars);
    if (name === "outEdges" || name === "inEdges") {
      compareEdges(0, a);
      compareEdges(1, b);
    }
    if (a.errors)
      controls[name] = a.errors.map((e) => [e.extensions?.code, e.message]);
    await compare(name, canonical(a), canonical(b));
  }
  // Follow the cursor of each server through three pages.
  for (let n = 0; n < 4; n++) await ts.create("lab/sprint");
  await rs.sync("suite", ts, drive);
  for (const [name, field] of Object.entries({
    pagesByType: 'findDocuments(search:{type:"lab/sprint"}',
    pagesByParent: "findDocuments(search:{parentId:$drive}",
    pagesOutgoing:
      'documentOutgoingRelationships(sourceIdOrSlug:$drive,relationshipType:"child"',
    pagesOutEdges: "documentOutgoingRelationshipEdges(sourceIdOrSlug:$drive",
  })) {
    const items = name === "pagesOutEdges" ? "targetId" : "id";
    const [a, b] = await Promise.all(
      [ts, rs].map(async (peer) => {
        const pages = [];
        for (let cursor = ""; cursor !== null && pages.length < 4;) {
          const reply = await send(
            peer,
            "query Pages(" +
              (field.includes("$drive") ? "$drive:String!," : "") +
              "$cursor:String){page:" +
              field +
              ",paging:{limit:2,cursor:$cursor}){items{" +
              items +
              "} " +
              page +
              "}}",
            field.includes("$drive") ? { drive, cursor } : { cursor },
          );
          pages.push(canonical(reply));
          cursor = reply.data?.page?.cursor ?? null;
        }
        return pages;
      }),
    );
    assert.equal(b.length, 3, name + " " + preview(b));
    assert.ok(b.every(({ data }) => data.page.items.length === 2));
    if (name === "pagesByParent") {
      // TypeScript drops the cursor of this search, so its other pages are lost.
      assert.equal(a.length, 1, name + " " + preview(a));
      await compare(name, a[0].data.page.items, b[0].data.page.items);
    } else await compare(name, a, b);
  }
  // Per-model API uses a distinct projection and typed operations.
  const typed = (q, v) =>
    Promise.all(
      [ts, rs].map((peer) => send({ url: new URL("sprint", peer.url) }, q, v)),
    );
  const projection = await typed(
    getIntrospectionQuery({ inputValueDeprecation: true }),
  );
  await compare("typedDiscovery", ...projection.map(schema));
  const state =
    "slug name preferredEditor documentType revisionsList{scope revision} state{global{name goal tasks{id title done}} local auth document{version hash{algorithm encoding}}}";
  const fields = "id " + state;
  const typedPage = "{items{" + fields + "} " + page + "}";
  const typedCases = {
    typedDocument: "document(idOrSlug:$a){document{" + fields + "} childIds}",
    typedMissing: "document(idOrSlug:$missing){document{id}}",
    typedWrongModel: "document(idOrSlug:$drive){document{id}}",
    typedDocuments: "documents" + typedPage,
    typedPage: "documents(paging:{limit:1})" + typedPage,
    typedFind: "findDocuments(search:{parentId:$drive})" + typedPage,
    typedBySlug: 'document(idOrSlug:"next-cycle"){document{' + fields + "}}",
    typedIncoming:
      'documentIncomingRelationships(targetIdOrSlug:$a,relationshipType:"child"){items{id name documentType} ' +
      page +
      "}",
    typedOutgoing:
      'documentOutgoingRelationships(sourceIdOrSlug:$drive,relationshipType:"child")' +
      typedPage,
    typedGoal:
      'setGoal(documentIdOrSlug:$b,input:{goal:"Typed"}){' + fields + "}",
    typedFailure:
      'completeTask(documentIdOrSlug:$b,input:{id:"bogus"}){' + fields + "}",
    typedBadTarget: 'setGoal(documentIdOrSlug:$drive,input:{goal:"Never"}){id}',
    typedCreate:
      'createDocument(name:"Progress",parentIdOrSlug:$drive,slug:"tracking",preferredEditor:"lab/tasks",initialState:{global:{goal:"Test model"}}){' +
      state +
      "}",
    typedCreateEmpty:
      "createEmptyDocument(parentIdOrSlug:$drive){name preferredEditor documentType state{global{goal tasks{id}}} revisionsList{scope revision}}",
  };
  const typedErrors = {};
  for (const [name, field] of Object.entries(typedCases)) {
    const vars = Object.fromEntries(
      Object.entries(ids).filter(([key]) => field.includes("$" + key)),
    );
    const args = Object.keys(vars).map((k) => "$" + k + ":String!");
    const op = /^(document|findDocuments)/.test(field) ? "query" : "mutation";
    const q =
      op +
      " Typed" +
      (args.length ? "(" + args.join(",") + ")" : "") +
      "{Sprint{" +
      field +
      "}}";
    const pair = await typed(q, vars);
    if (pair.some((p) => p.errors))
      typedErrors[name] = pair.map((p) =>
        p.errors?.map((e) => [e.message, e.extensions?.code]),
      );
    await compare(name, ...pair.map(canonical));
  }
  await record("typed-errors", typedErrors);
  assert.deepEqual(Object.keys(typedErrors), [
    "typedMissing",
    "typedWrongModel",
    "typedFailure",
    "typedBadTarget",
  ]);
  const doc = "{" + id + " state revisionsList{scope revision}}";
  const selectJob =
    "documentId status error errorName consistencyToken{version coordinates{documentId scope branch operationIndex}}";
  const writeTests = async (name, fields, extra = {}, transform = (x) => x) => {
    const variables = Object.fromEntries(
      Object.entries(ids).filter(([key]) => fields.includes("$" + key)),
    );
    const args = Object.keys(variables).map((k) => "$" + k + ":String!");
    for (const [key, [type, value]] of Object.entries(extra)) {
      args.push("$" + key + ":" + type);
      variables[key] = value;
    }
    const q =
      "mutation Write" +
      (args.length ? "(" + args.join(",") + ")" : "") +
      "{" +
      fields +
      "}";
    const pair = await request(q, variables);
    await record(name + "-responses", pair);
    if (pair[0].errors)
      controls[name] = pair[0].errors.map((e) => [
        e.extensions?.code,
        e.message,
      ]);
    const compared = pair.map((r, i) =>
      transform(canonical(structuredClone(r)), i),
    );
    await compare(name, ...compared);
    return pair;
  };
  const setGoal = (goal) => Sprint.actions.setGoal({ goal });
  const execution = (name, action, target = "a") =>
    writeTests(
      name,
      "execute(documentIdOrSlug:$" + target + ",actions:$ops)" + doc,
      { ops: ["[ActionInput!]!", [action]] },
    );
  await execution("execute", setGoal("Build"));
  await execution(
    "reducerRejection",
    Sprint.actions.completeTask({ id: "absent" }),
  );
  await execution("missingWrite", setGoal("Invalid"), "missing");
  await writeTests(
    "emptyWrite",
    "execute(documentIdOrSlug:$a,actions:[])" + doc,
  );
  await writeTests(
    "rename",
    'renameDocument(documentIdOrSlug:$a,name:"Beta")' + doc,
  );
  await writeTests(
    "editor",
    'setPreferredEditor(documentIdOrSlug:$a,preferredEditor:"lab/editor")' +
      doc,
  );
  await writeTests(
    "editorClear",
    "setPreferredEditor(documentIdOrSlug:$a,preferredEditor:null)" + doc,
  );
  const different = (name, args, label = name) =>
    writeTests(
      label,
      name +
        '(sourceIdOrSlug:$a,targetIdOrSlug:$b,relationshipType:"references"' +
        args +
        ")" +
        doc,
    );
  await different("addRelationship", ",metadata:{priority:1}");
  const metadata = async () => {
    const pair = await request(
      'query Edges($a:String!){documentOutgoingRelationshipEdges(sourceIdOrSlug:$a,relationshipType:"references"){items{metadata}}}',
      { a },
    );
    return pair.map(
      (reply) => reply.data.documentOutgoingRelationshipEdges.items,
    );
  };
  const again = ",metadata:{priority:99}";
  await different("addRelationship", again, "addRelationshipAgain");
  const original = [{ metadata: { priority: 1 } }];
  assert.deepEqual(await metadata(), [original, original]);
  await different("updateRelationship", ",metadata:{priority:2}");
  const updated = [{ metadata: { priority: 2 } }];
  assert.deepEqual(await metadata(), [updated, updated]);
  await different("removeRelationship", "");
  const absent = await request(
    'mutation Write($a:String!,$b:String!){updateRelationship(sourceIdOrSlug:$a,targetIdOrSlug:$b,relationshipType:"references",metadata:{priority:3}){id}}',
    { a, b },
  );
  // Rust also gives the name as the code. See docs/differences.md.
  assert.equal(
    absent[1].errors[0].extensions.code,
    "RelationshipNotFoundError",
  );
  for (const { errors } of absent)
    assert.match(errors[0].message, /No references relationship from/);
  assert.deepEqual(await metadata(), [[], []]);
  const handles = await writeTests(
    "async",
    "executeAsync(documentIdOrSlug:$a,actions:$ops){id " + selectJob + "}",
    { ops: ["[ActionInput!]!", [setGoal("Queue")]] },
    (reply) => {
      // Both services read their job tracker after admission. Their workers
      // can reach different stages before this response is serialized.
      if (reply.data) {
        const job = reply.data.executeAsync;
        assert.ok(
          job.id &&
            ["PENDING", "RUNNING", "WRITE_READY", "READ_READY"].includes(
              job.status,
            ),
        );
        const coords = job.consistencyToken.coordinates;
        if (["WRITE_READY", "READ_READY"].includes(job.status)) {
          assert.equal(coords.length, 1);
          assert.equal(coords[0].documentId, a);
          assert.equal(coords[0].scope, "global");
          assert.ok(coords[0].operationIndex > 0);
        } else assert.deepEqual(coords, []);
        delete job.id;
        delete job.status;
        delete job.consistencyToken.coordinates;
      }
      return reply;
    },
  );
  if (handles.every((r) => r.data?.executeAsync?.id)) {
    const jobs = await Promise.all(
      [ts, rs].map(async (peer, i) => {
        const job = handles[i].data.executeAsync.id;
        return until(async () => {
          const r = await send(
            peer,
            "query Status($job:String!){jobStatus(jobId:$job){result " +
              selectJob +
              "}}",
            { job },
          );
          const outcome = r.data?.jobStatus;
          assert.equal(outcome?.status, "READ_READY");
          assert.equal(outcome.result?.allApplied, true);
          const coords =
            handles[i].data.executeAsync.consistencyToken.coordinates;
          if (coords.length)
            assert.deepEqual(coords, outcome.consistencyToken.coordinates);
          return canonical(r);
        }, "job state");
      }),
    );
    await compare("asyncResult", ...jobs);
  }
  const plan = [
    {
      key: "release",
      documentIdOrSlug: a,
      scope: "global",
      actions: [setGoal("Release")],
      dependsOn: [],
    },
    {
      key: "review",
      documentIdOrSlug: b,
      scope: "global",
      actions: [setGoal("Review")],
      dependsOn: ["release"],
    },
  ];
  const batch = (values) => ({ plan: ["[ExecutionJobInput!]!", values] });
  const executeBatch =
    "executeBatch(jobs:$plan){jobs{key job{" + selectJob + "}}}";
  await writeTests("batch", executeBatch, batch(plan));
  await writeTests(
    "badBatch",
    executeBatch,
    batch([
      {
        ...plan[0],
        actions: [setGoal("Should fail")],
        dependsOn: ["unavailable"],
      },
    ]),
  );
  await writeTests(
    "createEmpty",
    'createEmptyDocument(documentType:"lab/sprint",parentIdOrSlug:$drive)' +
      doc,
    {},
    (reply) => {
      if (reply.data) {
        const created = reply.data.createEmptyDocument;
        assert.ok(created.id);
        assert.equal(created.slug, created.id);
        delete created.id;
        delete created.slug;
      }
      return reply;
    },
  );
  await writeTests(
    "unregistered",
    'createEmptyDocument(documentType:"unknown/never")' + doc,
  );
  const after = await request(
    "query After($a:String!,$b:String!){one:document(idOrSlug:$a){document" +
      doc +
      "}two:document(idOrSlug:$b){document" +
      doc +
      "}}",
    { a, b },
  );
  await compare("afterWrites", ...after.map(canonical));
  for (const reply of after) {
    assert.equal(reply.data?.one.document.state.global.goal, "Release");
    assert.equal(reply.data?.two.document.state.global.goal, "Review");
  }
  await writeTests("deleteOne", "deleteDocument(idOrSlug:$a,propagate:ORPHAN)");
  await writeTests(
    "deleteMultiple",
    "deleteDocuments(idsOrSlugs:[$b],propagate:ORPHAN)",
  );
  const deleted = await request(
    "query Deleted($a:String!,$b:String!){one:documentServed(idOrSlug:$a) two:documentServed(idOrSlug:$b)}",
    { a, b },
  );
  await record("served-after-delete", deleted.map(canonical));
  await compare("afterDeletion", ...deleted.map(canonical));
  const tombstones = await request(
    "query Tombstones($a:String!,$b:String!){one:document(idOrSlug:$a){document{id state}} two:document(idOrSlug:$b){document{id state}}}",
    { a, b },
  );
  // With document decisions, TypeScript shows the state at the deletion. Rust
  // answers as TypeScript does by default. See docs/differences.md.
  const [kept, missing] = tombstones;
  for (const { document } of [kept.data.one, kept.data.two])
    assert.equal(document.state.document.isDeleted, true);
  assert.deepEqual(missing.data, { one: null, two: null });
  assert.deepEqual(
    missing.errors.map((e) => [e.path[0], e.extensions.code]).sort(),
    [
      ["one", "NOT_FOUND"],
      ["two", "NOT_FOUND"],
    ],
  );
  await record("source-errors", controls);
  assert.deepEqual(Object.keys(controls), [
    "unknownDocument",
    "partial",
    "invalidCursor",
    "noSearch",
    "invalidBranch",
    "missingWrite",
    "emptyWrite",
    "badBatch",
    "unregistered",
  ]);
  await record("report", { results, definitions: Object.keys(source).length });
  const passed = results.filter((x) => x.match).length;
  console.log(
    passed +
      "/" +
      results.length +
      " matched live HTTP cases. Compared " +
      Object.keys(source).length +
      " schema declarations.",
  );
  assert.equal(passed, results.length, "Reactor API differences: " + dir);
} finally {
  await rs?.close();
  await ts?.close();
}
