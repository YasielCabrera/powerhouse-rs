// No Node APIs here. A host can provide bytes from disk or a fetch.
import {
  defineDocumentModel,
  materialize,
  ph,
  type AnyFieldDescriptor,
} from "document-model";

type Schema = {
  type?: string;
  format?: string;
  $ref?: string;
  $defs?: Record<string, Schema>;
  properties?: Record<string, Schema>;
  required?: string[];
  items?: Schema;
};
type Description = {
  id: string;
  name: string;
  extension: string;
  version: number;
  initial: Record<string, unknown>;
  state: Schema;
  actions: Schema & {
    oneOf: { properties: { type: { const: string }; input: Schema } }[];
  };
};

type Exports = {
  memory: WebAssembly.Memory;
  prepare: (length: number) => number;
  run: () => number;
  output: () => number;
};

function bind(bytes: Uint8Array<ArrayBuffer>) {
  const wasm = new WebAssembly.Instance(new WebAssembly.Module(bytes))
    .exports as Exports;
  const encoder = new TextEncoder();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  return (request: object) => {
    const data = encoder.encode(JSON.stringify(request));
    const ptr = wasm.prepare(data.length);
    new Uint8Array(wasm.memory.buffer, ptr, data.length).set(data);
    // Both calls above and run() can grow the module's linear memory.
    const length = wasm.run();
    const response = new Uint8Array(wasm.memory.buffer, wasm.output(), length);
    const reply = JSON.parse(decoder.decode(response));
    if (reply.error !== undefined) throw new Error(reply.error);
    return reply.value;
  };
}

// Deliberately narrow subset of the schemas emitted by schemars. Refuse a
// change outside it rather than publish a model with a different contract.
function fieldsOf(root: Schema, schema: Schema, prefix: string) {
  function resolve(schema: Schema) {
    if (!schema.$ref) return schema;
    const key = schema.$ref.match(/^#\/\$defs\/(\w+)$/)?.[1];
    const target = key && root.$defs?.[key];
    if (!target) throw new Error("Unknown schema reference " + schema.$ref);
    return target;
  }
  function field(s: Schema): AnyFieldDescriptor {
    const required = { required: true } as const;
    if (s.type === "string") return ph.String(required);
    if (s.type === "integer" && s.format === "int32") return ph.Int(required);
    if (s.type === "boolean") return ph.Boolean(required);
    if (s.type === "array" && s.items) return ph.list(field(s.items), required);
    if (s.$ref) {
      const name = prefix + s.$ref.split("/").at(-1);
      return ph.ref(
        ph.object(name, { fields: fieldsOf(root, resolve(s), prefix) }),
        required,
      );
    }
    throw new Error("Unsupported field " + JSON.stringify(s));
  }
  const source = resolve(schema);
  if (source.type !== "object" || !source.properties)
    throw new Error("Expected a record");
  const fields: Record<string, AnyFieldDescriptor> = {};
  for (const [name, s] of Object.entries(source.properties)) {
    if (!source.required?.includes(name))
      throw new Error("Optional field " + name);
    fields[name] = field(s);
  }
  return fields;
}

export function loadRustModel(bytes: Uint8Array<ArrayBuffer>) {
  const invoke = bind(bytes);
  const spec: Description = invoke({ method: "describe" });
  const { id, version, name, extension, state, actions } = spec;
  const model = defineDocumentModel({
    id,
    version,
    name,
    extension,
    description: "Rust document model",
    author: { name: "Powerhouse Rust Lab" },
    scopes: {
      global: {
        schema: ph.object(name + "State", {
          fields: fieldsOf(state, state, name),
        }),
        initialValue: spec.initial,
      },
      local: { schema: null, initialValue: {} },
    },
  });
  const module = model.module("operations", {
    operations: ({ global }) =>
      Object.fromEntries(
        actions.oneOf.map(({ properties }) => {
          const kind = properties.type.const;
          const key = kind
            .toLowerCase()
            .replace(/_(\w)/g, (_, c) => c.toUpperCase());
          const operation = global({
            input: ph.input({
              fields: fieldsOf(actions, properties.input, name),
            }),
            reduce(state, input) {
              Object.assign(
                state,
                invoke({ method: "reduce", kind, state, input }),
              );
            },
          });
          return [key, operation];
        }),
      ),
  });
  return materialize(model.version({ modules: [module] }));
}
