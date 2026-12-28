// A workflow piece in the shape Activepieces publishes. Each block exercises
// one part of the context that the host provides.
import { createSocket } from "node:dgram";
import dns, { resolve4 } from "node:dns";
import { appendFile, readFile } from "node:fs/promises";
import { createServer } from "node:net";

const exists = (path) =>
  readFile(path).then(
    () => true,
    () => false,
  );

const text = (required = false, extra = {}) => ({
  type: "SHORT_TEXT",
  displayName: "Text",
  required,
  ...extra,
});
const number = { type: "NUMBER", displayName: "Number", required: false };
const block = (name, props, run, extra = {}) => ({
  name,
  displayName: name,
  description: name,
  requireAuth: false,
  props,
  run,
  test: run,
  ...extra,
});
let attempts = 0;
const kept = [];
const enabled = [];

const actions = {
  props: block(
    "props",
    {
      count: number,
      on: { type: "CHECKBOX", displayName: "On", required: false },
      tags: { type: "ARRAY", displayName: "Tags", required: false },
      day: { type: "DATE_TIME", displayName: "Day", required: false },
      mode: text(false, { defaultValue: "fast" }),
      name: text(true),
    },
    async ({ propsValue }) => propsValue,
  ),
  measure: block("measure", { text: text(true) }, async ({ propsValue }) => ({
    text: propsValue.text,
    length: propsValue.text.length,
  })),
  // Its module keeps five megabytes of each call.
  hoard: block("hoard", {}, async () => ({
    kept: kept.push(new Array(655_360).fill(Math.PI)),
  })),
  count: block("count", {}, async () => ({ count: ++attempts })),
  flaky: block(
    "flaky",
    {},
    async () => {
      if (++attempts < 2)
        throw Object.assign(new Error("Too many requests"), {
          name: "RateLimitError",
        });
      return { attempts };
    },
    { errorHandlingOptions: { retryOnFailure: { defaultValue: true } } },
  ),
  leak: block(
    "leak",
    {
      folder: {
        type: "DROPDOWN",
        displayName: "Folder",
        required: false,
        options: async ({ auth: { props } }) => ({
          options: [{ label: props.user, value: props.password }],
        }),
      },
    },
    async ({ auth }) => {
      throw new Error("login failed for " + auth.props.password);
    },
    { requireAuth: true },
  ),
  knows: block(
    "knows",
    { guess: text(true) },
    async ({ auth, propsValue }) => ({
      right: auth.props.password === propsValue.guess,
    }),
    { requireAuth: true },
  ),
  whoami: block("whoami", {}, async ({ auth }) => auth.props, {
    requireAuth: true,
  }),
  store: block(
    "store",
    { add: number, scope: text() },
    async ({ store, propsValue, project }) => {
      const scope = propsValue.scope;
      const total = ((await store.get("total", scope)) ?? 0) + propsValue.add;
      await store.put("total", total, scope);
      return { total, project: project.id };
    },
  ),
  respond: block("respond", { stop: text() }, async ({ run, propsValue }) => {
    const response = {
      status: 201,
      headers: { "X-Kind": "fixture", "Set-Cookie": "a=b" },
      body: { said: "hello" },
    };
    if (propsValue.stop) run.stop({ response });
    else run.respond({ response });
    return response.body;
  }),
  wait: block(
    "wait",
    { early: text(), legacy: text() },
    async ({ run, executionType, resumePayload, propsValue, ...context }) => {
      if (executionType === "RESUME") return { resumed: resumePayload.body };
      if (propsValue.legacy) {
        const url = context.generateResumeUrl({
          queryParams: { action: "approve" },
        });
        run.pause({
          pauseMetadata: {
            type: "WEBHOOK",
            response: { body: { link: url } },
          },
        });
        return { url };
      }
      const point = await run.createWaitpoint({
        type: "WEBHOOK",
        responseToSend: { body: { waiting: true } },
      });
      if (propsValue.early) await context.store.put("early", point.resumeUrl);
      run.waitForWaitpoint(point.id);
      if (propsValue.early)
        await new Promise((resolve) => setTimeout(resolve, 700));
      return { url: point.resumeUrl };
    },
  ),
  delay: block("delay", { ms: number }, async ({ run, ...context }) => {
    if (context.executionType === "RESUME") return { resumed: true };
    const point = await run.createWaitpoint({
      type: "DELAY",
      resumeDateTime: new Date(
        Date.now() + context.propsValue.ms,
      ).toISOString(),
    });
    run.waitForWaitpoint(point.id);
    return {};
  }),
  write: block("write", {}, async ({ files }) => ({
    file: await files.write({
      fileName: "report.txt",
      data: Buffer.from("quarterly numbers"),
    }),
  })),
  read: block(
    "read",
    { file: { type: "FILE", displayName: "File", required: true } },
    async ({ propsValue: { file } }) => ({
      name: file.filename,
      text: Buffer.from(file.data).toString(),
    }),
  ),
  connect: block("connect", { url: text(true) }, async ({ propsValue }) => ({
    status: (await fetch(propsValue.url)).status,
  })),
  // What each way to the network gives. Its own DNS server knows no name.
  network: block("network", { url: text(true) }, async ({ propsValue }) => {
    const outcome = (start) =>
      new Promise(start).then(
        () => "works",
        ({ code, name }) => (code === "ENOTFOUND" ? "works" : name),
      );
    const answer = (start) =>
      outcome((done, fail) => start((error) => (error ? fail(error) : done())));
    const named = resolve4 === dns.resolve4;
    const udp = createSocket("udp4");
    const server = createServer();
    const found = {
      named,
      fetch: (await fetch(propsValue.url)).status,
      listen: await outcome((done, fail) =>
        server.once("error", fail).listen(0, "127.0.0.1", done),
      ),
      bind: await outcome((done, fail) =>
        udp.once("error", fail).bind(0, "127.0.0.1", done),
      ),
      send: await answer((done) => udp.send("text", 9, "127.0.0.1", done)),
    };
    const resolvers = [new dns.Resolver(), new dns.promises.Resolver()];
    if (found.bind === "works") {
      const { port } = udp.address();
      for (const resolver of [dns, ...resolvers])
        resolver.setServers([`127.0.0.1:${port}`]);
      udp.on("message", (query, from) => {
        query.set([0x81, 0x83], 2);
        udp.send(query, from.port, from.address);
      });
    }
    const [resolver, promised] = resolvers;
    const name = "piece.invalid";
    found.resolve4 = await answer((done) => dns.resolve4(name, done));
    found.reverse = await outcome((done, fail) =>
      dns.promises.reverse("192.0.2.7").then(done, fail),
    );
    found.resolver = await answer((done) => resolver.resolveTxt(name, done));
    found.promised = await outcome((done, fail) =>
      promised.resolve(name).then(done, fail),
    );
    udp.close();
    server.close();
    return found;
  }),
  stubborn: block(
    "stubborn",
    {},
    async () => {
      throw new Error("not today");
    },
    { defaultRetry: { maxAttempts: 3, initialDelaySeconds: 0 } },
  ),
  sluggish: block(
    "sluggish",
    {},
    () => new Promise((resolve) => setTimeout(resolve, 20_000)),
    { defaultTimeoutSeconds: 1 },
  ),
  // Describes itself differently in each process.
  nap: block(
    "nap",
    { ms: { ...number, defaultValue: process.pid } },
    async ({ propsValue: { ms } }) => {
      await new Promise((resolve) => setTimeout(resolve, ms));
      return { process: process.pid };
    },
  ),
  // Ends its process, after words that only its author should read.
  quit: block("quit", { name: text(true) }, ({ propsValue: { name } }) => {
    console.error("no place for", name);
    process.exit(3);
  }),
  // Never ends, and leaves a trace for as long as it works.
  haunt: block(
    "haunt",
    { file: text(true) },
    ({ propsValue: { file } }) =>
      new Promise(() => setInterval(() => void appendFile(file, "."), 20)),
    { defaultTimeoutSeconds: 1 },
  ),
  // The name of the published HTTP piece's action.
  send_request: block(
    "send_request",
    { method: text(true), url: text(true) },
    async ({ propsValue: { method, url } }) => ({
      status: (await fetch(url, { method })).status,
    }),
    { classification: "WRITE" },
  ),
  look: block(
    "look",
    { url: text(true) },
    async ({ propsValue }) => ({
      status: (await fetch(propsValue.url)).status,
    }),
    { classification: "READ" },
  ),
  // Ends when the test creates the file.
  progress: block(
    "progress",
    { file: text(true) },
    async ({ output, propsValue: { file } }) => {
      await output.update({ percent: 40 });
      while (!(await exists(file)))
        await new Promise((resolve) => setTimeout(resolve, 20));
      return { percent: 100 };
    },
  ),
};

const trigger = (name, type, props, hooks) => ({
  name,
  displayName: name,
  description: name,
  type,
  requireAuth: false,
  props,
  sampleData: {},
  handshakeConfiguration: { strategy: "NONE" },
  onEnable: async () => {},
  onDisable: async () => {},
  test: async () => [{ sample: true }],
  ...hooks,
});
const triggers = {
  feed: trigger(
    "feed",
    "POLLING",
    { size: number, crash: text() },
    {
      async onEnable({ store, setSchedule }) {
        enabled.push("feed");
        await store.put("cursor", 0);
        setSchedule({ cronExpression: "*/5 * * * *", timezone: "UTC" });
      },
      async run({ store, propsValue }) {
        const from = await store.get("cursor");
        const size = propsValue.size ?? 2;
        await store.put("cursor", from + size);
        const failed = await store.get("failed");
        if (propsValue.crash && !failed) {
          await store.put("failed", true);
          throw new Error("provider is down");
        }
        return Array.from({ length: size }, (_, i) => ({ id: from + i }));
      },
    },
  ),
  counts: trigger(
    "counts",
    "POLLING",
    {},
    {
      async onEnable({ store, isRepublish }) {
        if (!isRepublish) await store.put("next", 0);
        await store.put("republished", isRepublish);
      },
      async run({ store }) {
        const next = await store.get("next");
        await store.put("next", next + 1);
        return [{ next, republished: await store.get("republished") }];
      },
    },
  ),
  // As the polling helper of the published pieces: the position is the time of
  // the newest item. The file has the items of the provider.
  mail: trigger(
    "mail",
    "POLLING",
    { file: text(true), folder: text() },
    {
      async onEnable({ store, isRepublish, propsValue }) {
        while (await exists(`${propsValue.file}.wait`))
          await new Promise((resolve) => setTimeout(resolve, 20));
        const known = (await store.get("lastPoll")) !== null;
        if (!isRepublish || !known) await store.put("lastPoll", Date.now());
        await store.put("republished", isRepublish);
      },
      async run({ store, propsValue }) {
        const last = await store.get("lastPoll");
        if (last === null)
          throw new Error("lastPoll doesn't exist in the store.");
        const items = JSON.parse(await readFile(propsValue.file, "utf8"));
        const times = items.map(({ at }) => (at === null ? NaN : at));
        await store.put("lastPoll", Math.max(last, ...times));
        const polls = ((await store.get("polls")) ?? 0) + 1;
        await store.put("polls", polls);
        return items.filter(({ at }) => at > last);
      },
    },
  ),
  measured: trigger(
    "measured",
    "POLLING",
    { text: text(true) },
    {
      test: async ({ propsValue: { text } }) => [{ text, length: text.length }],
      run: async () => [],
    },
  ),
  registers: trigger(
    "registers",
    "WEBHOOK",
    { log: text() },
    {
      onEnable: async ({ auth, propsValue }) =>
        appendFile(propsValue.log, `on ${auth.props.user}\n`),
      onDisable: async ({ auth, propsValue }) =>
        appendFile(propsValue.log, `off ${auth.props.user}\n`),
      run: async () => [],
    },
  ),
  hook: trigger(
    "hook",
    "WEBHOOK",
    {},
    {
      handshakeConfiguration: {
        strategy: "QUERY_PRESENT",
        paramName: "challenge",
      },
      onHandshake: async ({ payload }) => ({
        status: 200,
        body: payload.queryParams.challenge,
      }),
      async onEnable({ store, webhookUrl }) {
        await store.put("address", webhookUrl, "PROJECT");
      },
      async onDisable({ store }) {
        await store.put("address", null, "PROJECT");
      },
      async onStart({ store, run, payload }) {
        await store.put("started", [run.id, payload.body?.n ?? null]);
      },
      async run({ payload }) {
        if (!payload.headers) return [];
        if (payload.headers["x-signature"] !== "right-signature") return [];
        return [payload];
      },
    },
  ),
};

export const piece = {
  displayName: "Fixture",
  logoUrl: "",
  auth: {
    type: "CUSTOM_AUTH",
    required: true,
    props: {
      user: { type: "SHORT_TEXT", displayName: "User", required: true },
      password: {
        type: "SECRET_TEXT",
        displayName: "Password",
        required: true,
      },
    },
    validate: async ({ auth }) =>
      auth.password === "hunter2-secret"
        ? { valid: true }
        : { valid: false, error: "wrong password" },
    getConnectionIdentifier: async ({ auth }) => auth.user,
  },
  actions: () => actions,
  triggers: () => triggers,
};
