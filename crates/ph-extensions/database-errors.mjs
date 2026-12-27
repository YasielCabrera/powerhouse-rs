// What package code sees of an error of PostgreSQL. A process and a Worker both
// send it as a message.
const errorFields = [
  "code",
  "detail",
  "hint",
  "severity",
  "position",
  "schema",
  "table",
  "column",
  "dataType",
  "constraint",
  "where",
  "routine",
];
export function describe(error) {
  const known = { message: String(error?.message ?? error) };
  for (const field of errorFields)
    if (typeof error?.[field] === "string") known[field] = error[field];
  return known;
}
