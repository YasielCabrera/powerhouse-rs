// The group model has the same rules in TypeScript and Rust. `--record` writes
// what the TypeScript reducer gives for each step to group-cases.json, which
// crates/ph-history/tests/group.rs compares with Rust. Without it, the
// script checks that record. Then a TypeScript and a Rust peer refuse the same
// changes of one group.
import assert from "node:assert/strict";
import { readFile, writeFile } from "node:fs/promises";
import { ph } from "document-model";
import { ReactorGroupV1 as Group } from "@powerhousedao/reactor-group";
import { hashDocumentStateForScope } from "@powerhousedao/shared/document-model";
import { equivalent, rust, until } from "./mesh-peer.mjs";
import { startServer } from "./server.ts";

const path = new URL("./group-cases.json", import.meta.url);
const cases = JSON.parse(await readFile(path, "utf8"));
const creators = {
  SET_GROUP_NAME: Group.actions.setGroupName,
  SET_GROUP_DESCRIPTION: Group.actions.setGroupDescription,
  ADD_MEMBER: Group.actions.addMember,
  REMOVE_MEMBER: Group.actions.removeMember,
};
/** A text can be a list of parts, each with the number of its repetitions. */
const text = (value) =>
  typeof value === "string"
    ? value
    : value.map(([part, times]) => part.repeat(times)).join("");
for (const { steps } of cases) {
  let doc = Group.utils.createDocument();
  const send = (type, input) => {
    doc = Group.reducer(doc, creators[type](input));
    const { error, errorCode } = doc.operations.global.at(-1);
    return error === undefined ? null : [errorCode, error];
  };
  for (const step of steps) {
    step.error = null;
    if (step.members)
      for (let n = 0; n < step.members; n++)
        assert.equal(send(step.type, { address: `0x${n}` }), null);
    else {
      const [[field, value]] = Object.entries(step.input);
      step.error = send(step.type, { [field]: text(value) });
    }
    step.hash = hashDocumentStateForScope(doc);
  }
}
const observed = JSON.stringify(cases, null, 2) + "\n";
if (process.argv.includes("--record")) {
  await writeFile(path, observed);
  process.exit();
}
assert.deepEqual(
  JSON.parse(observed),
  JSON.parse(await readFile(path, "utf8")),
  "the recorded results of TypeScript",
);
console.log("PASS  The record has what the TypeScript reducer gives");

const ts = await startServer([Group]);
const node = await rust();
try {
  const drive = ts.driveId;
  await node.sync("upstream", ts, drive);
  const group = await node.create("powerhouse/reactor-group", "Team", drive);
  const plan = await node.create("lab/sprint", "Plan", drive);
  const grant = (id, principal, can) => ({
    id,
    effect: "allow",
    description: id,
    principal,
    capability: { can },
  });
  const writer = {
    match: { eq: [{ attr: "subject.key" }, { lit: node.did }] },
  };
  await node.call("auth", {
    id: plan,
    kind: "INITIALIZE_AUTH",
    input: {
      version: 1,
      grants: [
        grant("writer", writer, "execute"),
        grant("group", { group }, "read"),
      ],
    },
  });
  await node.sync("upstream", ts, drive);

  const long = (count) => "🙂".repeat(count / 2);
  const steps = [
    ["SET_GROUP_NAME", { name: "\ufeff Team " }],
    ["SET_GROUP_NAME", { name: " \n" }, "InvalidGroupName"],
    ["SET_GROUP_NAME", { name: long(202) }, "InvalidGroupName"],
    ["SET_GROUP_DESCRIPTION", { description: long(2000) }],
    [
      "SET_GROUP_DESCRIPTION",
      { description: long(2002) },
      "InvalidGroupDescription",
    ],
    ["ADD_MEMBER", { address: " " }, "InvalidMemberAddress"],
    ["ADD_MEMBER", { address: "0xAb" }],
    ["ADD_MEMBER", { address: "0xaB " }, "DuplicateMember"],
    ["REMOVE_MEMBER", { address: "0xcd" }, "MemberNotFound"],
  ];
  const messages = {};
  // Rust decides first about these, and TypeScript about the same ones after it.
  for (const [type, input, code] of steps) {
    if (!code) await node.apply(group, type, input);
    else
      await assert.rejects(node.apply(group, type, input), (error) => {
        messages[code] = error.message;
        return true;
      });
  }
  // The identity of an error is its declared name and code, not its message.
  const Duplicate = ph.error("DuplicateMember", { code: "DUPLICATE_MEMBER" });
  const Missing = ph.error("MemberNotFound", { code: "MEMBER_NOT_FOUND" });
  const ask = async (query, variables) => {
    const response = await fetch(node.url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query, variables }),
    });
    const { data, errors } = await response.json();
    assert.equal(errors, undefined, JSON.stringify(errors));
    return data;
  };
  const sent = {
    ...Group.actions.removeMember({ address: "0xcd" }),
    context: undefined,
  };
  const { job } = await ask(
    "mutation($id:String!,$actions:[ActionInput!]!){job:executeAsync(documentIdOrSlug:$id,actions:$actions){id}}",
    { id: group, actions: [sent] },
  );
  await until(async () => {
    const { status } = await ask(
      "query($id:String!){status:jobStatus(jobId:$id){result}}",
      { id: job.id },
    );
    const [refused] = status.result.actions;
    assert(Missing.is(refused) && !Duplicate.is(refused));
    assert.equal(refused.message, "Address is not a member: 0xcd");
  }, "the refused change");
  await node.sync("upstream", ts, drive);
  await until(() => equivalent(ts, node, group), "the changes from Rust");
  for (const [type, input, code] of steps) {
    // The address is already there.
    const again = type === "ADD_MEMBER" && !code ? "DuplicateMember" : code;
    const job = await ts.write.execute(group, "main", [creators[type](input)]);
    const { operations } = await ts.module.reactor
      .getOperations(group)
      .then((all) => ({ operations: all.global.results }));
    await job.readable;
    const last = operations.at(-1);
    assert.equal(last.error !== undefined, again !== undefined, type);
    if (code) assert(messages[code].includes(last.error), messages[code]);
  }
  const read = () => node.call("readAs", { id: plan, address: "0xAb" });
  await node.sync("upstream", ts, drive);
  await until(() => equivalent(ts, node, group), "the changes from TypeScript");
  assert.equal((await read()).header.id, plan);

  const remove = Group.actions.removeMember({ address: " 0xAb" });
  await (
    await ts.write.execute(group, "main", [remove])
  ).readable;
  await node.sync("upstream", ts, drive);
  await until(async () => {
    assert.deepEqual((await equivalent(ts, node, group)).state.members, []);
    assert.equal(await read(), null);
  }, "the removal");
  console.log(
    "PASS  Both peers refuse the same changes of a group, and TypeScript knows the errors of Rust",
  );
} finally {
  await node.close();
  await ts.close();
}
