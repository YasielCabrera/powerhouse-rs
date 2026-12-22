// An optional client-side tool. It only uses the text passed by the caller.
import type { PhAiToolDescriptor } from "document-model";
import { z } from "zod";

export const aiTools: PhAiToolDescriptor[] = [
  {
    name: "summarizeFieldTasks",
    description: "Count completed and open tasks in a field checklist.",
    inputSchema: {
      tasks: z.array(z.object({ title: z.string(), done: z.boolean() })),
    },
    annotations: { readOnlyHint: true, openWorldHint: false },
    callback: async ({
      tasks,
    }: {
      tasks: { title: string; done: boolean }[];
    }) => ({
      content: [
        {
          type: "text",
          text: JSON.stringify({
            total: tasks.length,
            open: tasks.filter((t) => !t.done).map((t) => t.title),
          }),
        },
      ],
    }),
  },
];
