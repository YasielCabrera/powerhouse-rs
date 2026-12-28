// The scalars that a package exports at `./scalars`. The server asks for the
// values of a whole request at once, before a resolver runs.
import { inspect, isDeepStrictEqual } from "node:util";
const SCALAR = Symbol.for("powerhouse.scalar-definition");
const SCALAR_VERSION = 1;
let scalars = new Map();

/** Answer the names and a schema, or say why an export is not used. */
function openScalars(module, owner) {
  scalars = new Map();
  const lines = [];
  for (const [key, value] of Object.entries(module)) {
    const version = Object(value) === value ? value[SCALAR] : undefined;
    if (version === undefined) continue;
    if (version !== SCALAR_VERSION) {
      console.warn(
        `The scalar ${key} of ${owner} is not used: this server supports version ${SCALAR_VERSION} of scalars, and it has version ${String(version)}`,
      );
      continue;
    }
    if (key !== value.name) {
      console.warn(
        `The scalar ${value.name} of ${owner} is not used: export it as ${value.name}, and not as ${key}`,
      );
      continue;
    }
    scalars.set(key, value);
    if (value.description) lines.push(JSON.stringify(value.description));
    lines.push("scalar " + key);
  }
  return { name: "scalars of " + owner, sdl: lines.join("\n"), fields: [] };
}

/** The text of an error of Zod, as `z.prettifyError` writes it. */
function scalarIssues({ issues }) {
  const step = (text, key) => {
    if (typeof key === "number") return `${text}[${key}]`;
    if (typeof key === "symbol" || /[^\w$]/.test(key))
      return `${text}[${JSON.stringify(String(key))}]`;
    return text ? `${text}.${key}` : key;
  };
  return issues
    .toSorted((a, b) => (a.path ?? []).length - (b.path ?? []).length)
    .flatMap(({ message, path }) => [
      "✖ " + message,
      ...(path?.length ? ["  → at " + path.reduce(step, "")] : []),
    ])
    .join("\n");
}

function losslessJson(value) {
  try {
    const json = JSON.parse(JSON.stringify(value));
    return isDeepStrictEqual(json, value) ? { json } : undefined;
  } catch {
    return undefined;
  }
}

function showScalar(value) {
  try {
    return losslessJson(value)
      ? JSON.stringify(value)
      : inspect(value, { customInspect: false, breakLength: Infinity });
  } catch {
    return "a value that cannot be printed";
  }
}

/** Only a value that the schema leaves as it is reaches a resolver. */
function parseScalar({ schema }, value) {
  const result = schema.safeParse(value);
  if (!result.success) throw Error(scalarIssues(result.error));
  const output = losslessJson(result.data);
  if (!output)
    throw Error("the schema output is not JSON: " + showScalar(result.data));
  const again = schema.safeParse(output.json);
  if (again.success && isDeepStrictEqual(again.data, result.data))
    return result.data;
  const outcome = again.success
    ? `parses to ${showScalar(again.data)}.`
    : `fails it: ${scalarIssues(again.error)}`;
  throw Error(
    `the schema must accept its own output unchanged, but ${showScalar(result.data)} ${outcome}`,
  );
}

function parseScalars(values) {
  return values.map(([name, value]) => {
    try {
      const scalar = scalars.get(name);
      if (!scalar) throw Error("the package does not export this scalar");
      return { value: parseScalar(scalar, value) };
    } catch (error) {
      return { refused: `${name}: ${error?.message ?? error}` };
    }
  });
}
