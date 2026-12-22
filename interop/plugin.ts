// An ordinary code-first TypeScript Switchboard plugin. The integration
// test also imports it in TypeScript's host-core to compare composition.
import { appendFileSync } from "node:fs";
import { z } from "zod";
import type { IReactorReadClient } from "@powerhousedao/reactor";

const settings = z.object({
  journal: z.string().min(1),
  title: z.string().min(1),
  fail: z.boolean().optional(),
});
type Options = { metrics: boolean };
type Context = {
  api: {
    http: {
      get(
        path: string,
        options: { auth: "public" },
        handler: () => Response,
      ): void;
    };
  };
  read: IReactorReadClient;
  contributions: Record<string, unknown[]>;
  graphqlManager: {
    registerSubgraphInstance(instance: unknown): Promise<unknown>;
  };
  lateSubgraphs: Promise<unknown>[];
};

export const foundation = {
  name: "foundation",
  enforce: "post",
  contributions: { slots: ["foundation"] },
  hooks: {
    transformServerOptions: (options: Options) => ({
      ...options,
      metrics: false,
    }),
  },
};

export default function inbox(config: z.infer<typeof settings>) {
  const events: string[] = [];
  const record = (event: string) => {
    events.push(event);
    appendFileSync(config.journal, event + "\n");
  };
  return {
    name: "inbox",
    appliesTo: "switchboard",
    enforce: "pre",
    dependsOn: ["foundation"],
    configSchema: settings,
    contributions: {
      drives: [
        {
          slug: "incoming",
          name: config.title,
          documentType: "powerhouse/reactor-drive",
        },
      ],
      slots: ["inbox"],
    },
    hooks: {
      transformServerOptions(options: Options) {
        if (options.metrics) throw Error("A dependency transform did not run");
        record("transform");
        return options;
      },
      onReadModelsRegistering() {
        record("models");
      },
      onHttpMounting(ctx: Context) {
        record("http");
        ctx.api.http.get("status", { auth: "public" }, () =>
          Response.json(events),
        );
      },
      onReactorReady(ctx: Context) {
        if (!ctx.read) throw Error("missing read client");
        record("reactor");
      },
      async onSubgraphsRegistering(ctx: Context) {
        record("graphs");
        if (config.fail) throw Error("Deliberate lifecycle failure");
        ctx.lateSubgraphs.push(
          ctx.graphqlManager.registerSubgraphInstance({
            name: "mailbox",
            typeDefs: `type Query{ inboxName:String!, slots: String! }
                    type Subscription{inboxChanges(id:String!):String!}`,
            resolvers: {
              Query: {
                inboxName: async () =>
                  (await ctx.read.get("incoming")).header.name,
                slots: () => JSON.stringify(ctx.contributions.slots),
              },
              Subscription: {
                inboxChanges: {
                  async *subscribe(
                    _: unknown,
                    { id }: { id: string },
                    { signal }: { signal: AbortSignal },
                  ) {
                    const updates: string[] = [];
                    let wake: (() => void) | undefined;
                    const off = ctx.read.subscribe(
                      { ids: [id] },
                      async (event) => {
                        if (event.type !== "updated") return;
                        const doc = await ctx.read.get(id);
                        updates.push(doc.header.name);
                        wake?.();
                      },
                    );
                    const finish = () => wake?.();
                    signal.addEventListener("abort", finish, { once: true });
                    try {
                      yield { inboxChanges: "ready" };
                      while (!signal.aborted) {
                        if (!updates.length)
                          await new Promise<void>((resolve) => {
                            wake = resolve;
                          });
                        if (!signal.aborted)
                          yield { inboxChanges: updates.shift() };
                      }
                    } finally {
                      signal.removeEventListener("abort", finish);
                      off();
                    }
                  },
                },
              },
            },
          }),
        );
      },
      async onDrivesReady(ctx: Context) {
        const drive = await ctx.read.get("incoming");
        if (drive.header.name !== config.title)
          throw Error("Missing contributed drive");
        record("drives");
      },
      onShutdown() {
        record("stop");
      },
    },
  };
}
