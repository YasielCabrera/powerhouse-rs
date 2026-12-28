// The rules of the TypeScript workflow engine: conditions, assertions, dates,
// inputs of a manual trigger, what a step can read of the steps before it, the
// time limit of a run, the way into the body of a loop, when a schedule fires,
// when a trigger keeps its position, and what the history has of a document.
// `--record` writes the results of TypeScript to workflow-rules.json. Without
// it, the script checks that record.
// crates/ph-workflow/src/rules.rs compares Rust with the record.
// PH_TS_SOURCE names a TypeScript checkout. It needs no build.
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { build } from "esbuild";

const source = process.env.PH_TS_SOURCE;
assert(source, "Set PH_TS_SOURCE to the TypeScript checkout");
const pieces = resolve(source, "packages/reactor-workflow/src/pieces");
const reactor = resolve(source, "packages/reactor-workflow/src/reactor");
const framework = resolve(source, "packages/pieces-framework/src");
const from = (names, ...path) =>
  `export { ${names} } from ${JSON.stringify(resolve(...path))};`;
const result = await build({
  stdin: {
    contents: [
      from("BRANCH_OPERATORS", pieces, "core/branch-operators.ts"),
      from("corePiece", pieces, "core/index.ts"),
      from("runWorkflow", pieces, "engine/coordinator.ts"),
      from("loopStructure", pieces, "engine/loops.ts"),
      from("parseScheduleConfig, nextFireAt", reactor, "schedule.ts"),
      from("resolveStepInput", pieces, "engine/step-input.ts"),
      from("unavailableValue", pieces, "engine/expressions.ts"),
      from(
        "parseManualInputs, coerceManualPayload",
        framework,
        "workflow/manual-inputs.ts",
      ),
      from("referenceDocuments", framework, "workflow/document-reference.ts"),
      from("fieldsFromSdl", reactor, "output-tree.ts"),
      from("createPieceStorePort", reactor, "piece-store-port.ts"),
      from("configHash", reactor, "trigger-binding.ts"),
      from("splitPollInterval", reactor, "service.ts"),
    ].join("\n"),
    resolveDir: resolve("."),
  },
  bundle: true,
  write: false,
  format: "esm",
  platform: "node",
  logLevel: "error",
  nodePaths: [resolve("node_modules")],
  banner: {
    js: 'import { createRequire as requires } from "node:module"; const require = requires(process.cwd() + "/");',
  },
});
const text = Buffer.from(result.outputFiles[0].contents).toString("base64");
const ts = await import("data:text/javascript;base64," + text);

const CORE = "@powerhousedao/piece-core";
const plain = (value) => JSON.parse(JSON.stringify(value));
const core = ts.corePiece.actions;
const actions = typeof core === "function" ? ts.corePiece.actions() : core;

/** What a core step gives for a configuration and a payload. */
async function step(actionName, config, payload) {
  const scope = { trigger: { payload }, steps: {}, variables: {} };
  try {
    const propsValue = ts.resolveStepInput(
      { pieceName: CORE, actionName, config },
      scope,
    );
    const action = actions[actionName];
    const output = await action.run({ propsValue });
    if (actionName === "loop") return { items: output.count };
    return plain({ port: action.portOf(output), output });
  } catch (error) {
    return { name: error.name, message: error.message };
  }
}

// The values that conditions test. A payload has no field "missing".
const values = {
  text: "Hello World",
  word: "hello",
  upper: "HELLO",
  empty: "",
  space: " ",
  number: 7,
  seven: "7",
  spaced: " 7 ",
  exponent: "1e3",
  thousand: 1000,
  hex: "0x10",
  point: "7.",
  tiny: 1e-7,
  huge: 1e21,
  yes: true,
  no: "false",
  nothing: null,
  list: ["Hello", 7, { a: 1 }, null, true],
  none: [],
  object: { a: 1 },
  day: "2026-01-02",
  time: "2026-01-02T00:00:00Z",
  offset: "2026-01-02T02:00:00+02:00",
  moment: 1767312000000,
  later: "Sat, 03 Jan 2026 10:00:00 GMT",
  long: "é".repeat(80),
};
const pairs = [
  ["text", "word"],
  ["text", "text"],
  ["word", "upper"],
  ["word", "empty"],
  ["number", "seven"],
  ["number", "spaced"],
  ["number", "point"],
  ["number", "text"],
  ["exponent", "thousand"],
  ["hex", "number"],
  ["tiny", "tiny"],
  ["huge", "huge"],
  ["yes", "yes"],
  ["yes", "no"],
  ["nothing", "word"],
  ["missing", "word"],
  ["word", "missing"],
  ["word", "nothing"],
  ["list", "word"],
  ["list", "number"],
  ["list", "yes"],
  ["list", "object"],
  ["none", "word"],
  ["object", "word"],
  ["day", "time"],
  ["time", "offset"],
  ["moment", "day"],
  ["day", "later"],
  ["later", "time"],
  ["space", "day"],
  ["long", "number"],
];
const term = (name) => `{{trigger.payload.${name}}}`;

async function conditions() {
  const observed = {};
  for (const [operator, { binary }] of Object.entries(ts.BRANCH_OPERATORS)) {
    const cases = binary ? pairs : [...Object.keys(values), "missing"];
    observed[operator] = [];
    for (const names of cases) {
      const [left, right] = [names].flat();
      const config = { left: term(left), operator };
      if (right) config.right = term(right);
      const branch = await step("branch", config, values);
      const router = await step("router", { branches: [config] }, values);
      const failed = branch.message !== undefined;
      // Both blocks test the same condition. The router names its branch.
      if (branch.name === "BranchConfigError") {
        const reason = branch.message.replace("Branch: ", "");
        assert.deepEqual(router, {
          name: "Error",
          message: `Router: branch "Branch 1": ${reason}`,
        });
      } else if (failed) {
        assert.deepEqual(router, branch);
      } else {
        assert.equal(router.output.index, branch.output.result ? 1 : null);
      }
      observed[operator].push([
        left,
        right ?? null,
        failed ? [branch.name, branch.message] : branch.output.result,
      ]);
    }
  }
  return observed;
}

const left = "{{trigger.payload.text}}";
const equal = (left, right) => ({
  left,
  operator: "TEXT_EXACTLY_MATCHES",
  right,
});
const missing = "{{trigger.payload.missing}}";
const steps = [
  ["branch", { left, operator: "TEXT_CONTAINS", right: "world" }],
  [
    "branch",
    { left, operator: "TEXT_CONTAINS", right: "world", caseSensitive: true },
  ],
  [
    "branch",
    { left, operator: "TEXT_CONTAINS", right: "x", caseSensitive: "true" },
  ],
  ["branch", { left, operator: "EXISTS" }],
  ["branch", { left, operator: "EXISTS", right: "unused" }],
  ["branch", { left: missing, operator: "DOES_NOT_EXIST" }],
  ["branch", { left: missing, operator: "{{trigger.payload.operator}}" }],
  ["branch", { left: `x ${missing}`, operator: "EXISTS" }],
  ["branch", { left, operator: "EXISTS", right: missing }],
  ["branch", { operator: "EXISTS" }],
  ["branch", { left }],
  ["branch", { left, operator: "" }],
  ["branch", { left, operator: "SOUNDS_LIKE", right: "x" }],
  ["branch", { left, operator: 5 }],
  ["branch", { left, operator: "TEXT_EXACTLY_MATCHES" }],
  ["branch", "text"],
  ["router", {}],
  ["router", { branches: [] }],
  ["router", { branches: "{{trigger.payload.branches}}" }],
  [
    "router",
    { branches: [equal(left, "no"), { name: " Named ", ...equal("a", "A") }] },
  ],
  ["router", { branches: [{ name: "Named", ...equal(missing, "x") }] }],
  [
    "router",
    {
      branches: [
        { left: missing, operator: "EXISTS" },
        { left: missing, operator: "DOES_NOT_EXIST" },
      ],
    },
  ],
  ["router", { branches: [{ name: "Named", left }] }],
  ["router", { branches: ["text"] }],
  ["assert", { value: 7, rejectValues: [7] }],
  ["assert", { value: "bad", rejectValues: "bad" }],
  ["assert", { value: " BAD ", rejectValues: ["bad"] }],
  ["assert", { value: 7, allowValues: [7] }],
  ["assert", { value: 8, allowValues: [7, "nine"] }],
  ["assert", { value: 7.5, allowValues: ["7.5"] }],
  ["assert", { value: true, rejectValues: [true] }],
  ["assert", { value: "null", rejectValues: [null] }],
  ["assert", { value: { a: 1 }, rejectValues: [{ a: 1 }] }],
  ["assert", { value: "[object Object]", rejectValues: [{ a: 1 }] }],
  ["assert", { value: "1,2", rejectValues: [[1, 2]] }],
  ["assert", { value: [1, 2], rejectValues: ["[1,2]"] }],
  ["assert", { value: "x", allowValues: [{ a: 1 }] }],
  ["assert", { value: "x", allowValues: ["", " "] }],
  ["assert", { value: "x", allowValues: 7 }],
  ["assert", { value: "" }],
  ["assert", { value: null }],
  ["assert", {}],
  ["assert", { allowEmpty: true }],
  ["assert", { value: " ", allowEmpty: true }],
  ["assert", { value: "", allowEmpty: "true" }],
  ["assert", { value: "", allowEmpty: true, rejectValues: [""] }],
  ["assert", { value: "", message: "Say something" }],
  ["assert", { value: missing }],
  ["loop", { items: [1, "a", null] }],
  ["loop", { items: [] }],
  ["loop", { items: "{{trigger.payload.list}}" }],
  ["loop", { items: { a: 1 } }],
  ["loop", { items: "text" }],
  ["loop", { items: 5 }],
  ["loop", { items: false }],
  ["loop", { items: null }],
  ["loop", {}],
  ["loop", { items: missing }],
];

const inputs = [
  { name: " email ", type: "text", required: true },
  { name: "notes", type: "text_area" },
  { name: "count", type: "number" },
  { name: "urgent", type: "toggle", defaultValue: true },
  { name: "due", type: "date" },
  {
    name: "priority",
    type: "dropdown",
    options: "Low = 1\nHigh = 2\n\n2",
    defaultValue: "High",
  },
  {
    name: "size",
    type: "dropdown",
    options: ["s", { label: "Large", value: 9 }, 5, {}, null],
  },
  { name: "free", type: "dropdown" },
  { name: "extra", type: "json", defaultValue: '{"a":[1]}' },
  { name: "later", type: "unknown", required: true },
  { type: "text", required: true },
];
const email = "ada@example.test";
const payloads = [
  [inputs, { email }],
  [inputs, null],
  [inputs, {}],
  [inputs, { email: "" }],
  [inputs, { email: 5, notes: true, more: [1] }],
  [inputs, { email: { a: 1 }, notes: [1] }],
  ...["5", " 5 ", "5.5", "1e3", "0x10", "-0", "", " ", "five", "Infinity"].map(
    (count) => [inputs, { email, count }],
  ),
  ...[5, 5.5, true, null, [5]].map((count) => [inputs, { email, count }]),
  ...["true", " FALSE ", "yes", false, 1, 0].map((urgent) => [
    inputs,
    { email, urgent },
  ]),
  ...[
    "2026-02-03",
    "2026-02-30",
    "2026-13-01",
    " 2026-02-03T04:05Z ",
    "2026-02-03T04:05:06.789+02:00",
    "2026-02-03 04:05:06+0200",
    "Feb 3, 2026",
    "2026",
    1767312000000,
  ].map((due) => [inputs, { email, due }]),
  ...["1", "2", "3", 2, "High", true].map((priority) => [
    inputs,
    { email, priority },
  ]),
  ...["s", "9", 9, "Large", 5].map((size) => [inputs, { email, size }]),
  ...["x", 5, true, {}].map((free) => [inputs, { email, free }]),
  ...["text", 0, false, null, { b: 2 }].map((extra) => [
    inputs,
    { email, extra },
  ]),
  [inputs, [email]],
  [inputs, "text"],
  [[], [1]],
  [[], null],
  ["none", "text"],
  [
    [
      { name: "a", type: "text", defaultValue: 5 },
      { name: "b", type: "number", defaultValue: "many" },
      { name: "c", type: "number", required: true, defaultValue: "many" },
      { name: "d", type: "json", defaultValue: "{" },
      { name: "e", type: "dropdown", options: ["x"], defaultValue: "y" },
      { name: "f", type: "toggle", defaultValue: "TRUE" },
      { name: "g", type: "text", defaultValue: { a: 1 } },
    ],
    { c: 1 },
  ],
  [
    [
      { name: "a", type: "number" },
      { name: "b", type: "text" },
      { name: "a", type: "text", required: true },
    ],
    { b: 1 },
  ],
];
function manual([inputs, payload]) {
  try {
    const parsed = ts.parseManualInputs({ inputs });
    // As in the service.
    if (parsed.length === 0) return [inputs, payload, { value: payload }];
    return [
      inputs,
      payload,
      plain({ value: ts.coerceManualPayload(parsed, payload) }),
    ];
  } catch (error) {
    return [inputs, payload, { error: error.message }];
  }
}

/** Steps are `[id, action, config, skip]` and edges `[from, port, to]`. */
const flows = [
  ...[
    "{{steps.t.output}}",
    "{{steps.t}}",
    '{{steps.t.output || "none"}}',
    "{{steps.t.output?}}",
    "text {{steps.t.output.value}}",
    "{{steps.b.output.result}}",
    "{{steps.b.error}}",
  ].map((value) => ({
    name: `a step that was not taken: ${value}`,
    steps: [
      ["b", "branch", { left: "true", operator: "BOOLEAN_IS_FALSE" }],
      ["t", "assert", { value: "taken" }],
      ["join", "assert", { value, allowEmpty: true }],
      ["failed", "assert", { value: "{{steps.join.error}}" }],
    ],
    edges: [
      ["start", "next", "b"],
      ["b", "true", "t"],
      ["b", "false", "join"],
      ["t", "next", "join"],
      ["join", "error", "failed"],
    ],
  })),
  ...[
    "{{steps.f.error}}",
    "{{steps.f.output}}",
    '{{steps.f.output || "none"}}',
  ].map((value) => ({
    name: `a step that failed: ${value}`,
    steps: [
      ["f", "assert", { value: "" }],
      ["after", "assert", { value }],
      ["failed", "assert", { value: "{{steps.after.error}}" }],
    ],
    edges: [
      ["start", "next", "f"],
      ["f", "error", "after"],
      ["after", "error", "failed"],
    ],
  })),
  ...[
    "{{steps.s.output}}",
    '{{steps.s.output || "none"}}',
    "{{steps.s.x}}",
  ].map((value) => ({
    name: `a step that is switched off: ${value}`,
    steps: [
      ["s", "assert", { value: "" }, true],
      ["after", "assert", { value, allowEmpty: true }],
    ],
    edges: [
      ["start", "next", "s"],
      ["s", "next", "after"],
    ],
  })),
  {
    name: "a loop with a branch in it",
    payload: [1, 2, 3, 2],
    steps: [
      ["loop", "loop", { items: "{{trigger.payload}}" }],
      [
        "b",
        "branch",
        {
          left: "{{steps.loop.output.item}}",
          operator: "NUMBER_IS_EQUAL_TO",
          right: 2,
        },
      ],
      ["two", "assert", { value: "{{steps.loop.output.index}}" }],
      ["old", "assert", { value: "{{steps.two.output.value}}" }],
      [
        "end",
        "assert",
        {
          value:
            '{{steps.two.output.value || "no"}} {{steps.old.error || "no"}}',
        },
      ],
      ["after", "assert", { value: "{{steps.two.output.value}}" }],
      ["list", "assert", { value: "{{steps.loop.output}}" }],
    ],
    edges: [
      ["start", "next", "loop"],
      ["loop", "each", "b"],
      ["b", "true", "two"],
      ["b", "false", "old"],
      ["two", "next", "end"],
      ["old", "error", "end"],
      ["loop", "next", "after"],
      ["after", "next", "list"],
    ],
  },
  {
    name: "a loop in a loop",
    payload: [[1, 2], [], [3]],
    steps: [
      ["outer", "loop", { items: "{{trigger.payload}}" }],
      ["before", "assert", { value: "{{steps.outer.output.index}}" }],
      ["inner", "loop", { items: "{{steps.outer.output.item}}" }],
      ["row", "assert", { value: "{{steps.inner.output.item}}" }],
      ["count", "assert", { value: "{{steps.inner.output.count}}" }],
      ["last", "assert", { value: "{{steps.row.output.value}}" }],
      ["all", "assert", { value: "{{steps.outer.output.iterations}}" }],
    ],
    edges: [
      ["start", "next", "outer"],
      ["outer", "each", "before"],
      ["before", "next", "inner"],
      ["inner", "each", "row"],
      ["inner", "next", "count"],
      ["outer", "next", "last"],
      ["last", "next", "all"],
    ],
  },
  {
    name: "a loop without items",
    payload: [],
    steps: [
      ["loop", "loop", { items: "{{trigger.payload}}" }],
      ["row", "assert", { value: "x" }],
      ["after", "assert", { value: '{{steps.row.output || "none"}}' }],
    ],
    edges: [
      ["start", "next", "loop"],
      ["loop", "each", "row"],
      ["loop", "next", "after"],
    ],
  },
  {
    name: "a loop without a body",
    payload: ["a", "b"],
    steps: [["loop", "loop", { items: "{{trigger.payload}}" }]],
    edges: [["start", "next", "loop"]],
  },
  {
    name: "a loop over something else",
    payload: { a: 1 },
    steps: [
      ["loop", "loop", { items: "{{trigger.payload}}" }],
      ["row", "assert", { value: "x" }],
      ["failed", "assert", { value: "{{steps.loop.error}}" }],
    ],
    edges: [
      ["start", "next", "loop"],
      ["loop", "each", "row"],
      ["loop", "error", "failed"],
    ],
  },
];
function definition({ steps, edges }) {
  return {
    trigger: {
      id: "start",
      pieceName: CORE,
      pieceVersion: "1",
      triggerName: "manual",
      config: {},
    },
    steps: steps.map(([id, actionName, config, skip]) => ({
      id,
      key: id,
      pieceName: CORE,
      pieceVersion: "1",
      actionName,
      config,
      ...(skip ? { skip } : {}),
    })),
    edges: edges.map(([from, port, to]) => ({
      id: `${from}-${port}-${to}`,
      from,
      to,
      port,
    })),
  };
}
/** The clock of these runs moves by two seconds in a slow step. */
const slow = (id, value, skip) => [id, "wait", { value }, skip];
const late = [
  {
    name: "a last step that ends too late",
    steps: [slow("a", "slow")],
    edges: [["start", "next", "a"]],
  },
  {
    name: "a step after the deadline",
    steps: [slow("a", "slow"), slow("b", "fast")],
    edges: [
      ["start", "next", "a"],
      ["a", "next", "b"],
    ],
  },
  {
    name: "a step after the deadline that is switched off",
    steps: [slow("a", "slow"), slow("b", "fast", true)],
    edges: [
      ["start", "next", "a"],
      ["a", "next", "b"],
    ],
  },
  {
    name: "a branch after the deadline that nobody takes",
    steps: [slow("a", "slow"), slow("b", "fast")],
    edges: [
      ["start", "next", "a"],
      ["a", "error", "b"],
    ],
  },
  ...[
    ["fast", "slow", "fast"],
    ["fast", "fast", "slow"],
  ].map((payload) => ({
    name: `a loop: ${payload}`,
    payload,
    steps: [
      ["loop", "loop", { items: "{{trigger.payload}}" }],
      slow("row", "{{steps.loop.output.item}}"),
    ],
    edges: [
      ["start", "next", "loop"],
      ["loop", "each", "row"],
    ],
  })),
];
async function limited(flow) {
  const clock = Date.now;
  let now = clock();
  Date.now = () => now;
  try {
    const steps = {};
    const bodies = new Set();
    const { status, errorName } = await ts.runWorkflow({
      definition: definition(flow),
      triggerPayload: flow.payload ?? null,
      deadline: now + 1000,
      executor: {
        async execute({ config }) {
          if (config.value === "slow") now += 2000;
          return { output: config.value, port: "next" };
        },
      },
      onStep(record) {
        if (record.path) bodies.add(record.stepId);
        // The copy of the last iteration.
        else if (bodies.has(record.stepId)) return;
        steps[record.path ?? record.stepId] = record.status;
      },
    });
    return plain({ status, errorName: errorName ?? null, steps });
  } finally {
    Date.now = clock;
  }
}

/** Whether the loops of a workflow can run. */
const loops = [
  {
    name: "a second way into a body",
    steps: [["loop"], ["B"], ["A"]],
    edges: [
      ["start", "next", "loop"],
      ["loop", "each", "A"],
      ["start", "next", "B"],
      ["B", "next", "A"],
    ],
  },
  {
    name: "a body that joins the steps after the loop",
    steps: [["loop"], ["row"], ["last"]],
    edges: [
      ["start", "next", "loop"],
      ["loop", "each", "row"],
      ["row", "next", "last"],
      ["loop", "next", "last"],
    ],
  },
  {
    name: "a body that leads back",
    steps: [["loop"], ["one"], ["two"]],
    edges: [
      ["start", "next", "loop"],
      ["two", "next", "loop"],
      ["loop", "each", "one"],
      ["one", "next", "two"],
      ["one", "error", "loop"],
    ],
  },
  {
    name: "a trigger that starts the body",
    steps: [["loop"], ["row"]],
    edges: [
      ["start", "next", "loop"],
      ["loop", "each", "row"],
      ["start", "next", "row"],
    ],
  },
  {
    name: "an inner loop that leaves the outer one",
    steps: [["outer"], ["inner"], ["row"], ["after"]],
    edges: [
      ["start", "next", "outer"],
      ["outer", "each", "inner"],
      ["inner", "each", "row"],
      ["inner", "next", "after"],
      ["outer", "next", "after"],
    ],
  },
  {
    name: "a loop in a loop",
    steps: [["outer"], ["inner"], ["row"], ["count"], ["after"]],
    edges: [
      ["start", "next", "outer"],
      ["outer", "each", "inner"],
      ["inner", "each", "row"],
      ["inner", "next", "count"],
      ["outer", "next", "after"],
    ],
  },
].map(({ name, steps, edges }) => {
  const flow = definition({
    steps: steps.map(([id]) => [
      id,
      ["loop", "outer", "inner"].includes(id) ? "loop" : "assert",
      { value: "x", items: [1] },
    ]),
    edges,
  });
  const { violation } = ts.loopStructure(flow);
  return { name, definition: flow, violation: violation ?? null };
});

/** The times after which a schedule fires, or why it cannot. */
const instants = [
  "2026-01-01T00:00:00.000Z",
  "2026-03-28T23:30:00.000Z",
  "2026-10-24T23:30:00.000Z",
];
const crons = [
  // The first Monday of a month, and others with both days.
  "0 9 1-7 * 1",
  "0 9 13 * FRI",
  "30 6 */10 * 1-5",
  "0 0 29 2 *",
  "0 12 1,15 JAN-JUN SUN",
  "*/15 8-17 * * MON-FRI",
  "5 4 * * *",
  "  0   9 *\t* 7 ",
  "0 0 L * *",
  "0 9 ? * 1",
  "30 2 * * *",
  "30 1 * * *",
  "15 * * * *",
  "0 ? * * *",
  "0 ?/6 ? ? 1",
];
const schedules = [
  ...crons.flatMap((cron) => [
    { mode: "cron", cron },
    { mode: "cron", cron, timezone: "Europe/Lisbon" },
  ]),
  { mode: "cron", cron: "0 9 1-7 * 1", timezone: "America/New_York" },
  { mode: "cron", cron: "0 9 * * *", timezone: "" },
  { mode: "cron", cron: "0 9 * * *", timezone: null },
  { mode: "cron", cron: "0 9 1-7 * 1", timezone: "+02:00" },
  { mode: "cron", cron: "0 9 * * *", timezone: "-0530" },
  { mode: "cron", cron: "0 9 * * *", timezone: "+14" },
  { mode: "interval", every: 90, unit: "minutes", timezone: "" },
  { mode: "interval", every: 2, unit: "days" },
  // Each of these is refused.
  { cron: "0 9 * * *" },
  { mode: "daily", cron: "0 9 * * *" },
  { mode: null, cron: "0 9 * * *" },
  { mode: "cron" },
  { mode: "cron", cron: " " },
  { mode: "cron", cron: "0 9 * *" },
  { mode: "cron", cron: "0 0 9 * * *" },
  { mode: "cron", cron: "0 9 * * 5#2" },
  { mode: "cron", cron: "0 9 * * +5" },
  { mode: "cron", cron: "0 9 1- * *" },
  { mode: "cron", cron: "0 9 ,1 * *" },
  { mode: "cron", cron: "@daily" },
  { mode: "cron", cron: "0 9 30 2 *" },
  { mode: "cron", cron: "0 9 * * *", timezone: "Mars/Olympus" },
  { mode: "cron", cron: "0 9 * * *", timezone: 1 },
  { mode: "cron", cron: "0 9 * * *", timezone: "+2" },
  { mode: "cron", cron: "0 9 * * *", timezone: "+24:00" },
  { mode: "cron", cron: "0 9 * * *", timezone: "+02:60" },
  { mode: "cron", cron: "0 9 * * *", timezone: "+02:" },
  { mode: "interval", every: 0, unit: "days" },
  { mode: "interval", every: 1.5, unit: "days" },
  { mode: "interval", every: "2", unit: "days" },
  { mode: "interval", every: 1, unit: "weeks" },
  // The rest of these texts comes from the parser of each language.
  { mode: "cron", cron: "60 9 * * *" },
  { mode: "cron", cron: "0 9 * * MOO" },
  { mode: "cron", cron: "0 9 7-1 * *" },
].map((config) => {
  try {
    const schedule = ts.parseScheduleConfig(config);
    const times = instants.map((from) => {
      let at = new Date(from);
      return Array.from({ length: 4 }, () => {
        at = ts.nextFireAt(schedule, at);
        return at.toISOString();
      });
    });
    return { config, times };
  } catch (error) {
    return {
      config,
      error: error.message.replace(/(invalid cron "[^"]*").*/, "$1"),
    };
  }
});

/** What the history has of an output with documents. */
const header = {
  id: "doc",
  documentType: "lab/sprint",
  branch: "main",
  revision: { global: 3, auth: 1 },
  createdAtUtcIso: "2026-01-01T00:00:00.000Z",
  lastModifiedAtUtcIso: "2026-01-02T00:00:00.000Z",
  name: "Sprint",
  slug: "sprint",
};
const document = { header, state: { global: { goal: "secret" } } };
const documents = [
  document,
  { ...document, initialState: {}, operations: {}, clipboard: [] },
  { ...document, extractedFrom: { page: 1, inner: document } },
  { results: [document, { header }], nextCursor: null },
  { state: {}, header: { ...header, revision: {} } },
  // Each of these is something else.
  { header },
  { header, state: "text" },
  { header, state: null },
  { header, state: [] },
  { ...document, header: { ...header, id: "" } },
  { ...document, header: { ...header, documentType: "" } },
  { ...document, header: { ...header, branch: "" } },
  { ...document, header: { ...header, branch: null } },
  { ...document, header: { ...header, revision: { global: "3" } } },
  { ...document, header: { ...header, revision: [1] } },
  { ...document, header: { ...header, createdAtUtcIso: 1 } },
  { ...document, header: { ...header, lastModifiedAtUtcIso: undefined } },
  { $documentRef: { documentId: "doc" } },
  "text",
  null,
]
  .map(plain)
  .map((value) => [value, plain(ts.referenceDocuments(value))]);

/** The fields that the picker of the editor shows of a state. */
const states = [
  [
    "Sprint",
    `type SprintState { goal: String! items: [Item!]! "The owner" by: Person }
     type Item { id: OID! parts: [[Item]] } input Other { a: Int }`,
  ],
  ["To-do List", "type todolistGlobalState { done: Boolean }"],
  ["Sprint", "type Another { goal: String }"],
  ["Sprint", "type SprintState {"],
  ["Sprint", ""],
].map(([model, schema]) => [
  model,
  schema,
  plain(ts.fieldsFromSdl(schema, { state: model })),
]);

/** What a trigger has as its position after it stores a value. TypeScript warns
 * about each value that it refuses. */
const now = 1_800_000_000_000;
const day = 86_400_000;
async function positions() {
  const values = [null, 0, -5, 5, now, now + day, now + day + 1, "text", {}];
  const observed = [];
  const { warn } = console;
  console.warn = () => {};
  for (const key of ["lastPoll", "feed/lastPoll", "my-lastPoll"])
    for (const kept of [undefined, null, now - day, now + 2 * day, "text"])
      for (const value of values) {
        let row = kept;
        const store = {
          getPieceStoreValue: async () => row,
          setPieceStoreValue: async (...args) => (row = args[3]),
          deletePieceStoreValue: async () => (row = undefined),
        };
        const port = ts.createPieceStorePort(
          store,
          () => "flow",
          false,
          () => now,
        );
        await port.put(key, value, "FLOW");
        const show = (value) => (value === undefined ? [] : [value]);
        observed.push([key, show(kept), value, show(row)]);
      }
  console.warn = warn;
  return observed;
}

/** Whether a trigger is the same after an edit, and keeps its position. */
function edits() {
  const trigger = {
    pieceName: "piece-mail",
    pieceVersion: "1.0.0",
    triggerName: "new-mail",
    connectionId: "one",
    config: { folder: "inbox", pollEverySeconds: 60 },
  };
  const hash = ({ pieceName, pieceVersion, triggerName, config }) => {
    const block = { pieceName, version: pieceVersion, name: triggerName };
    return ts.configHash(block, ts.splitPollInterval(config ?? {}).config);
  };
  const cases = [
    {},
    { pieceVersion: "1.0.1" },
    { connectionId: "two" },
    { config: { folder: "inbox", pollEverySeconds: 90 } },
    { config: { folder: "inbox" } },
    { config: { folder: "spam", pollEverySeconds: 60 } },
    { config: {} },
    { pieceName: "piece-post" },
    { triggerName: "new-letter" },
  ].map((edit) => [edit, hash(trigger) === hash({ ...trigger, ...edit })]);
  return { trigger, cases };
}

async function run(flow) {
  const journal = {};
  const bodies = new Set();
  const { status } = await ts.runWorkflow({
    definition: definition(flow),
    triggerPayload: flow.payload,
    executor: {
      async execute({ block, config, step }) {
        const action = actions[step?.actionName ?? block.name];
        const output = await action.run({ propsValue: config });
        return { output, port: action.portOf(output) };
      },
    },
    onStep(record) {
      if (record.path) bodies.add(record.stepId);
      // The copy of the last iteration.
      else if (bodies.has(record.stepId)) return;
      const { status, port, input, output, error, errorName } = record;
      journal[record.path ?? record.stepId] = plain({
        status,
        port,
        input,
        output,
        error,
        errorName,
      });
    },
  });
  return { status, steps: journal };
}
/** The names of the errors of expressions. `gone` stands for a lost value. */
const mistakes = [
  "{{trigger.payload.name}}",
  "{{trigger.payload.none}}",
  "{{trigger.payload.none?}}",
  "{{trigger.payload.none || 'a'}}",
  "{{}}",
  "{{'a' 'b'}}",
  "{{trigger[}}",
  "{{trigger[+1]}}",
  "{{trigger.payload | upper}}",
  "text {{'a' || }}",
  "{{steps.gone.output}}",
  "{{steps.gone.output.name}}",
  "{{steps.gone}}",
  "{{steps.gone.none || 'a'}}",
].map((text) => {
  const scope = {
    trigger: { payload: { name: "a" } },
    steps: { gone: { output: ts.unavailableValue("gone") } },
    variables: {},
  };
  const step = { pieceName: CORE, actionName: "assert", config: { text } };
  try {
    ts.resolveStepInput(step, scope);
    return [text, null];
  } catch (error) {
    return [text, error.name];
  }
});
/** How many of 300 items the output of a loop shows. */
async function truncation() {
  const item = "x".repeat(1000);
  const flow = flows.find(({ name }) => name === "a loop without a body");
  const { steps } = await run({ ...flow, payload: Array(300).fill(item) });
  const { count, iterations, iterationsTruncated } = steps.loop.output;
  return { count, shown: iterations.length, iterationsTruncated };
}

const texts = [
  "2026-01-02",
  "2026-01-02T03:04",
  "2026-01-02T03:04:05",
  "2026-01-02T03:04:05.678",
  "2026-01-02T03:04:05Z",
  "2026-01-02T03:04:05+05:30",
  "2026-01-02 03:04:05",
  "2026-07-02 03:04:05",
  "2026-07-02T24:00:00",
  "2026-02-30",
  "2026-02-30T00:00:00",
  "2026-03-29T01:30:00",
  "2026-03-29T02:30:00",
  "2026-03-08T02:30:00",
  "2026-10-25T02:30:00",
  "2026-11-01T01:30:00",
  "2011-12-30T12:00:00",
  "Jan 2, 2026",
  "2 January 2026 10:00",
  "Fri, 02 Jan 2026 10:00:00 GMT",
  "Fri, 02 Jan 2026 10:00:00 +0200",
  "Fri Jan 02 2026 10:00:00 GMT+0100 (CET)",
  "1/2/2026",
  "1/2/26",
  "13/2/2026",
  "2026/1/2",
  "2026-1-2",
  "2026",
  "2026-01",
  "+002026-01-02T00:00:00Z",
  "10:00",
  "Jan 2 2026 5:06 pm",
  "Jan 2 2026 12:06 am",
  "Jan 2 2026 (a note) 5:06 EST",
  "tomorrow",
  "",
  " ",
  "7",
  "2026-01-02T03:04:05z",
  "20260102",
];
const zones = [
  "UTC",
  "Europe/Berlin",
  "America/New_York",
  "Asia/Kolkata",
  "Pacific/Apia",
  "Australia/Lord_Howe",
];
function dates() {
  const own = process.env.TZ;
  const observed = {};
  for (const zone of zones) {
    process.env.TZ = zone;
    observed[zone] = texts.map((text) => {
      const time = Date.parse(text);
      return [text, Number.isNaN(time) ? null : time];
    });
  }
  if (own === undefined) delete process.env.TZ;
  else process.env.TZ = own;
  return observed;
}

const observed = plain({
  values,
  conditions: await conditions(),
  steps: await Promise.all(
    steps.map(async ([action, config]) => [
      action,
      config,
      await step(action, config, values),
    ]),
  ),
  inputs: payloads.map(manual),
  flows: await Promise.all(
    flows.map(async (flow) => ({
      name: flow.name,
      payload: flow.payload ?? null,
      definition: definition(flow),
      result: await run(flow),
    })),
  ),
  late: [],
  loops,
  instants,
  schedules,
  documents,
  states,
  positions: await positions(),
  edits: edits(),
  truncation: await truncation(),
  mistakes,
  dates: dates(),
});
// One by one, because each of them moves the clock.
for (const flow of late)
  observed.late.push(
    plain({
      name: flow.name,
      payload: flow.payload ?? null,
      definition: definition(flow),
      result: await limited(flow),
    }),
  );
/** JSON with a line for each case. */
function lines(value, depth) {
  if (depth === 0 || value === null || typeof value !== "object")
    return JSON.stringify(value);
  const list = Array.isArray(value);
  const parts = Object.entries(value).map(
    ([key, item]) =>
      (list ? "" : JSON.stringify(key) + ": ") + lines(item, depth - 1),
  );
  const body = parts.join(",\n");
  return list ? `[\n${body}\n]` : `{\n${body}\n}`;
}
const file = resolve("interop/workflow-rules.json");
if (process.argv.includes("--record")) {
  writeFileSync(file, lines(observed, 2) + "\n");
} else {
  assert.deepEqual(observed, JSON.parse(readFileSync(file, "utf8")));
}
console.log("The workflow rules match the record");
