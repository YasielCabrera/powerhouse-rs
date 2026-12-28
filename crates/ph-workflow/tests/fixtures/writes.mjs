// A piece that changes documents in each way that `ctx.reactor` has.
const text = { type: "SHORT_TEXT", displayName: "Text", required: true };
const block = (name, run) => ({
  name,
  displayName: name,
  description: name,
  requireAuth: false,
  requireReactor: "write",
  props: {
    how: text,
    id: text,
    actions: { type: "ARRAY", displayName: "Actions", required: false },
  },
  run,
  test: run,
});

async function change({ reactor, propsValue: { how, id, actions } }) {
  if (how === "delete") return reactor.deleteDocument(id);
  if (how === "cascade") return reactor.deleteDocument(id, "cascade");
  if (how === "executeAsync")
    return { job: (await reactor.executeAsync(id, "main", actions)).status };
  if (how === "addFolder") {
    const { id: node, ...folder } = await reactor.drives.addFolder(
      id,
      "Folder",
    );
    return { ...folder, known: typeof node === "string" };
  }
  if (how === "create") {
    const document = await reactor.newDocument("lab/sprint", { name: "New" });
    return { id: (await reactor.create(document)).header.id };
  }
  if (how === "addFile") {
    const document = await reactor.newDocument("lab/sprint", { name: "New" });
    return { name: (await reactor.drives.addFile(id, document)).header.name };
  }
  if (how === "write") {
    const { readable } = await reactor.write.execute(id, "main", actions);
    const { job } = await readable;
    return { kinds: job.result.actions.map(({ kind }) => kind) };
  }
  const { state } = await reactor.execute(id, "main", actions);
  return { goal: state.global.goal };
}

const actions = {
  change: block("change", change),
  // What the code of a piece knows about an error.
  explain: block("explain", async (ctx) => {
    try {
      return { done: await change(ctx) };
    } catch ({ name, message, rejected }) {
      const denied = /denied action indexes: \[([\d,]+)\]$/.exec(message);
      return {
        name,
        message,
        indexes: denied?.[1].split(",").map(Number),
        rejected: rejected?.map(({ kind }) => kind),
      };
    }
  }),
};

export const piece = {
  displayName: "Writes",
  logoUrl: "",
  actions: () => actions,
  triggers: () => ({}),
};
