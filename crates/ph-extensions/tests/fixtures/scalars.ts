import { defineScalar } from "document-model/scalars";
import { z } from "zod";

export const Sku = defineScalar({
  name: "Sku",
  description: 'Letters and a "number"',
  schema: z
    .string()
    .trim()
    .toUpperCase()
    .regex(/^[A-Z]{2}-\d+$/, "no SKU"),
});
export const Range = defineScalar({
  name: "Range",
  schema: z.strictObject({ from: z.number(), "to-day": z.array(z.number()) }),
});
export const Growing = defineScalar({
  name: "Growing",
  schema: z.string().transform((text) => text + "!"),
});
// The type of defineScalar refuses these two, and code in JavaScript has none.
export const Big = defineScalar({
  name: "Big",
  schema: z.string().transform((text) => BigInt(text)) as never,
});
export const Counted = defineScalar({
  name: "Counted",
  schema: z.string().transform(Number) as never,
});
/** Not used: a scalar has the name of its export. */
export const Other = defineScalar({ name: "Another", schema: z.string() });
export const helper = () => 7;
