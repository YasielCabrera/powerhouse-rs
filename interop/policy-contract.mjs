// Differential contract for the code-first auth scope. Run from the workspace with
// node interop/policy-contract.mjs after installing the pinned TypeScript packages.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import * as ts from "@powerhousedao/shared/document-model";
import { RenownCryptoBuilder, MemoryKeyStorage } from "@renown/sdk/crypto";

const cases = [];
const add = (method, args) => cases.push({ method, ...args });
const user = { address: "0xAlice", key: "app-A" };
const conditions = {
  scopeState: {
    owner: user.address,
    data: { total: 5, archived: false, title: null },
    list: [1, 2],
  },
  actionInput: { amount: 2 },
};
const groups = { team: { members: ["0xalice", "bob"] } };
const lit = (lit) => ({ lit });
const attr = (attr) => ({ attr });
const owner = { eq: [attr("doc.global.owner"), attr("subject.address")] };
const fee = {
  gt: [attr("doc.global.data.total"), attr("action.input.amount")],
};
const grant = (id, extra = {}) => ({
  id,
  description: "",
  effect: "allow",
  principal: { anyone: true },
  capability: { can: "execute", scope: "global" },
  ...extra,
});
const admin = grant("admin", {
  principal: { address: "0xalice" },
  capability: { can: "execute", scope: "auth", operation: ["SET_GRANT"] },
});
const deny = grant("deny", { effect: "deny", capability: { can: "execute" } });
const group = grant("group", { principal: { group: "team" } });
const restrict = grant("read", {
  effect: "deny",
  capability: { can: "read", scope: "global" },
});
const requests = [
  { verb: "read", scope: "global" },
  { verb: "read", scope: "local" },
  { verb: "execute", scope: "global", operation: "ADD" },
  { verb: "execute", scope: "global", operation: "EDIT" },
  { verb: "execute", scope: "auth", operation: "SET_GRANT" },
];
for (const grants of [
  [],
  [admin],
  [admin, deny],
  [deny, admin],
  [group],
  [group, deny],
  [deny, group],
  [restrict, group],
  [group, restrict],
  [grant("owner", { principal: { match: owner }, where: fee })],
  [
    grant("editor", {
      capability: { can: "execute", scope: "*", operation: ["EDIT"] },
    }),
  ],
  [grant("empty", { capability: { can: "execute", operation: [] } })],
  [grant("all", { capability: { can: "read" } })],
]) {
  for (const subject of [user, { address: "0xALICE" }, { key: "app-A" }, {}]) {
    for (const request of requests) {
      for (const extra of [
        {},
        { groups },
        { conditions },
        { conditions, groups },
      ]) {
        add("evaluate", {
          auth: { version: 1, grants },
          subject,
          request,
          ...extra,
        });
      }
    }
  }
}
for (const version of [0, 1, 2]) {
  for (const request of requests) {
    add("evaluate", {
      auth: { version, grants: [], creator: user.key },
      subject: user,
      request,
    });
  }
}

const values = [
  "",
  "hello",
  "\ue000",
  "𐀀",
  "ß",
  null,
  0,
  -1.5,
  1,
  false,
  true,
].map(lit);
values.push(
  attr("missing"),
  attr("doc.global.data.title"),
  attr("subject.address"),
);
const nodes = [
  owner,
  fee,
  { and: [] },
  { or: [] },
  { not: { not: owner } },
  { and: [owner, fee] },
  { or: [owner, { invalid: [] }] },
  { not: { exists: { foo: 1 } } },
  { not: { exists: attr("doc.global.missing") } },
  { exists: attr("doc.global.list.0") },
  { exists: attr("doc.global.toString") },
  { exists: attr("action.input.amount") },
  { exists: attr("doc.local.owner") },
  { exists: attr("subject.key") },
  { in: [lit(2), [lit(1), lit(2)]] },
  { notIn: [attr("missing"), []] },
  { notIn: [lit(null), [attr("missing")]] },
  { in: [attr("subject.address"), [lit(user.address), null]] },
];
for (const op of ["eq", "ne", "lt", "lte", "gt", "gte"]) {
  for (const left of values)
    for (const right of values) nodes.push({ [op]: [left, right] });
}
for (const condition of nodes) {
  add("evaluateCondition", {
    condition,
    subject: user,
    request: requests[2],
    conditions,
  });
}
const deep = (n) =>
  Array.from({ length: n }).reduce((x) => ({ not: x }), owner);
for (const where of [
  null,
  [],
  {},
  { eq: [] },
  { eq: [attr(""), lit(1)] },
  { in: [lit(2)] },
  { exists: { lit: [1] } },
  { exists: { lit: {}, attr: "bad" } },
  { exists: attr("doc.local.owner") },
  { exists: attr("doc.") },
  deep(9),
  deep(10),
  { and: Array(33).fill(owner) },
  { and: Array(34).fill(owner) },
])
  add("grantProblem", { grant: grant("test", { where }) });
for (const principal of [
  {},
  { anyone: false },
  { address: "" },
  { group: "" },
  { group: "team", anyone: true },
  { match: owner },
  { match: { unknown: 3 } },
]) {
  add("grantProblem", { grant: grant("test", { principal }) });
}
for (const capability of [
  { can: "read", operation: [] },
  {},
  { can: "read", scope: "" },
  { can: "execute", operation: [null] },
  { can: "execute", operation: Array(101).fill("ADD") },
]) {
  add("grantProblem", { grant: grant("test", { capability }) });
}
for (const value of [
  null,
  1,
  {},
  group,
  grant("bad", { z: true, a: false }),
  grant("", {}),
  grant("bad", { description: null }),
  grant("bad", { effect: "other" }),
]) {
  add("grantProblem", { grant: value });
}

const key = await new RenownCryptoBuilder()
  .withSubtleCrypto(crypto.subtle)
  .withKeyPairStorage(new MemoryKeyStorage())
  .build();
const jwk = await crypto.subtle.exportKey("jwk", key.publicKey);
const context = { signer: { app: { key: key.did } } };
const initial = { version: 0, grants: [] };
const auth = { version: 1, grants: [deny, admin, group] };
const init = (input, extra = {}) =>
  add("applyAuthAction", {
    auth: initial,
    action: { type: "INITIALIZE_AUTH", scope: "auth", input, context },
    ...extra,
  });
for (const creator of [jwk, {}, { kty: "RSA" }]) {
  add("isDocumentCreator", { jwk: creator, key: key.did });
  init({ version: 1, grants: [] }, { jwk: creator });
  init(auth, { jwk: creator });
}
for (const version of [0, -1, 0.5, 1, 2, null, "1"])
  init({ version, grants: [admin] });
init(auth, { auth });
init(auth, { documentType: ts.groupDocumentType });
init({ version: 1, grants: [admin, deny] });
init({
  version: 1,
  grants: [admin, { ...deny, principal: { address: "0xALICE" } }],
});
init({ version: 1, grants: Array(101).fill(admin) });
init({ version: 1, grants: null });
init(null);
const action = (type, input) => ({ type, input, scope: "auth" });
for (const change of [
  action("REMOVE_GRANT", { id: "admin" }),
  action("REMOVE_GRANT", { id: "missing" }),
  action("REMOVE_GRANT", { id: "group" }),
  action("MOVE_GRANT", { id: "admin", index: -1 }),
  action("MOVE_GRANT", { id: "deny", index: 99 }),
  action("MOVE_GRANT", { id: "group", index: 0 }),
  action("SET_GRANT", { grant: { ...admin, effect: "deny" } }),
  action("SET_GRANT", { grant: group }),
  action("SET_GRANT", { grant: { ...deny, id: "late" } }),
  action("SET_GRANT", { grant: { id: "x" } }),
  action("UNDO", {}),
  action("REDO", {}),
]) {
  add("applyAuthAction", { auth, action: change });
  add("applyAuthAction", {
    auth: { ...auth, creator: key.did },
    action: change,
  });
  add("mentionedGroupIds", { action: change });
}
add("mentionedGroupIds", {
  action: action("INITIALIZE_AUTH", { grants: [group, null, group, {}] }),
});
add("referencedGroupIds", { auth: { grants: [group, admin, group] } });
for (const incoming of [
  undefined,
  initial,
  auth,
  { ...auth, creator: key.did },
  { version: 1, grants: [] },
]) {
  for (const current of [initial, auth]) {
    add("resolveSnapshotAuth", { auth: current, incoming });
    add("assertAuthPreservedOnDuplicate", { auth: current, incoming });
  }
}

function expected({
  method,
  auth,
  subject,
  request,
  groups,
  conditions,
  grant,
  condition,
  jwk = {},
  key,
  action,
  incoming,
  documentType = "sample/code-first",
}) {
  try {
    switch (method) {
      case "evaluate":
        return ts.evaluate(auth, subject, request, groups, conditions);
      case "evaluateCondition":
        return ts.evaluateCondition(condition, subject, request, conditions);
      case "grantProblem":
        return ts.grantProblem(grant);
      case "mentionedGroupIds":
        return ts.mentionedGroupIds(action);
      case "referencedGroupIds":
        return ts.referencedGroupIds(auth.grants);
      case "isDocumentCreator":
        return ts.isDocumentCreator(jwk, key);
      case "applyAuthAction":
        ts.assertAuthScopeActionAllowed(action);
        return ts.applyAuthAction(
          {
            header: { id: "sample", documentType, sig: { publicKey: jwk } },
            state: { auth },
          },
          action,
        ).state.auth;
      case "resolveSnapshotAuth":
        return ts.resolveSnapshotAuth("sample", documentType, auth, incoming);
      case "assertAuthPreservedOnDuplicate":
        ts.assertAuthPreservedOnDuplicate("sample", auth, incoming);
        return null;
    }
    throw new Error("unhandled case " + method);
  } catch (error) {
    return { error: error.name, message: error.message };
  }
}
const result = spawnSync(
  "cargo",
  [
    "run",
    "--quiet",
    "--locked",
    "-p",
    "ph-policy",
    "--example",
    "policy-contract",
  ],
  {
    cwd: new URL("../", import.meta.url),
    encoding: "utf8",
    input: JSON.stringify(cases),
    maxBuffer: 16 * 1024 * 1024,
  },
);
assert.equal(result.status, 0, result.stderr);
const actual = JSON.parse(result.stdout);
assert.equal(actual.length, cases.length);
for (const [i, test] of cases.entries()) {
  assert.deepEqual(actual[i], expected(test), JSON.stringify(test));
}
console.log(
  "PASS",
  cases.length,
  "code-first policy cases matched the TypeScript evaluator and auth reducer.",
);
