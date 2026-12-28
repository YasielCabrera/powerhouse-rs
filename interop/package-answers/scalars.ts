// The scalars of one package. The subgraph of the other one names them.
import { defineScalar } from "document-model/scalars";
import { z } from "zod";

export const Sku = defineScalar({
  name: "Sku",
  description: "Two letters and a number",
  schema: z
    .string()
    .trim()
    .toUpperCase()
    .regex(/^[A-Z]{2}-\d+$/, "Expected a code such as AB-12"),
});
export const Range = defineScalar({
  name: "Range",
  schema: z.strictObject({ from: z.number().int(), to: z.number().int() }),
});
/** An object that gets a field and loses the unknown ones. */
export const Span = defineScalar({
  name: "Span",
  schema: z.object({ to: z.number(), from: z.number().default(0) }),
});
/** Its schema changes a value each time, so no value is possible. */
export const Growing = defineScalar({
  name: "Growing",
  schema: z.string().transform((text) => text + "!"),
});
