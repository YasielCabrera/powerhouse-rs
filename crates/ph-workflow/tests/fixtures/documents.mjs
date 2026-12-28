// A piece that reads documents and calls other workflows, with the name and the
// trigger that the host expects of the published subflows piece.
const text = { type: "SHORT_TEXT", displayName: "Text", required: false };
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
const send = (url, headers, body) =>
  fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(body),
  });

const actions = {
  read: block(
    "read",
    { id: { ...text, options: undefined } },
    async ({ reactor, propsValue }) => ({
      goal: (await reactor.get(propsValue.id)).state.global.goal,
    }),
    { requireReactor: "read" },
  ),
  get: block(
    "get",
    { id: text },
    ({ reactor, propsValue }) => reactor.get(propsValue.id),
    { requireReactor: "read" },
  ),
  pick: block(
    "pick",
    {
      id: {
        ...text,
        type: "DROPDOWN",
        options: async ({ id }, { reactor }) => {
          if (!id) return { options: [] };
          const { state } = await reactor.get(id);
          return { options: [{ label: state.global.goal, value: id }] };
        },
      },
    },
    async () => ({}),
    { requireReactor: "read" },
  ),
  choose: block(
    "choose",
    {
      id: {
        ...text,
        type: "DROPDOWN",
        options: async (_, { flows, searchValue }) => ({
          options: searchValue
            ? (await flows.list()).data.map(({ id }) => id)
            : [],
        }),
      },
    },
    async () => ({}),
  ),
  call: block(
    "call",
    { flow: text },
    async ({ run, server, executionType, resumePayload, propsValue }) => {
      if (executionType === "RESUME") return resumePayload.body;
      const point = await run.createWaitpoint({ type: "WEBHOOK" });
      await send(
        new URL(`v1/webhooks/${propsValue.flow}`, server.publicUrl),
        { "ap-parent-run-id": run.id, "ap-fail-parent-on-failure": "true" },
        { data: {}, callbackUrl: point.resumeUrl },
      );
      run.waitForWaitpoint(point.id);
      return {};
    },
  ),
  reply: block("reply", { url: text, value: text }, async ({ propsValue }) => {
    await send(
      propsValue.url,
      {},
      { status: "success", data: propsValue.value },
    );
    return {};
  }),
};
const trigger = {
  name: "callableFlow",
  displayName: "Callable",
  description: "Callable",
  type: "WEBHOOK",
  requireAuth: false,
  props: {},
  sampleData: {},
  handshakeConfiguration: { strategy: "NONE" },
  onEnable: async () => {},
  onDisable: async () => {},
  run: async ({ payload }) => [payload.body],
  test: async () => [],
};
export const piece = {
  displayName: "Documents",
  logoUrl: "",
  actions: () => actions,
  triggers: () => ({
    callableFlow: trigger,
    app: { ...trigger, name: "app", type: "APP_WEBHOOK" },
    renews: {
      ...trigger,
      name: "renews",
      renewConfiguration: { strategy: "CRON", cronExpression: "bad" },
    },
  }),
};
