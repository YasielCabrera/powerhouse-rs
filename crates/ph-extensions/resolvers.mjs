// The resolvers of a subgraph: the context that the fields of one operation
// share, the facts that GraphQL gives a resolver, and its result as JSON.

/** The open operations of clients. The server names the ones that ended in its
 * next request for the same subgraph. */
const operations = new Map();
/** The requests of one operation, and the context that they share. */
class Operation {
  requests = new Set();
  constructor(stream) {
    this.stream = stream;
    this.controller = local.getStore().controller;
  }
  /** The request that runs, or another one of this operation. */
  request() {
    const own = local.getStore();
    const mine = own?.active && own.operation === this;
    if (mine && own.stream === undefined) return own;
    // A subscription has one scope for all of its time.
    const live = subscriptions.get(this.stream)?.scope;
    const open = live ? [live, ...this.requests] : [...this.requests];
    return open.find((request) => request.active);
  }
  /**
   * Run work with the rights of this operation, whoever calls it. The
   * operations of a package share its memory, so its code can use the context
   * of one caller inside a request of another one.
   */
  run(work) {
    const request = this.request();
    if (!request) throw new RequestEnded();
    return local.getStore() === request ? work() : local.run(request, work);
  }
  signal() {
    // Each field of a query ends on its own, and a stream as a whole.
    if (this.stream === undefined)
      this.controller = this.request()?.controller ?? this.controller;
    return this.controller.signal;
  }
}
/** The clients of `ctx`, with the rights of its caller only. */
function callerClients(run, write) {
  let reads, writes;
  return Object.freeze(
    Object.defineProperties(
      {},
      {
        read: {
          enumerable: true,
          get: () => (reads ??= bound(read, run)),
        },
        // Copying or printing the clients in a query must not fail.
        write: {
          enumerable: write,
          get: () => (writes ??= bound(run(writeClient), run)),
        },
      },
    ),
  );
}
/** Begin a request of an operation. `end` runs when it has its answer. */
function enter(q, user) {
  const scope = local.getStore();
  const name = (number) => `${q.pluginGraph ?? ""}:${number}`;
  for (const number of q.ended ?? []) operations.delete(name(number));
  let operation = operations.get(name(q.operation));
  if (!operation) {
    operation = new Operation(q.stream);
    operations.set(name(q.operation), operation);
  }
  operation.requests.add(scope);
  scope.operation = operation;
  operation.context ??= refuseMembers(
    {
      user: user ?? undefined,
      clients: callerClients((work) => operation.run(work), scope.write),
      headers: q.headers,
      driveId: q.driveId ?? undefined,
      get signal() {
        return operation.signal();
      },
      set signal(value) {
        Object.defineProperty(this, "signal", { value, writable: true });
      },
    },
    "ctx",
    ["db"],
  );
  return {
    context: operation.context,
    end: () => operation.requests.delete(scope),
  };
}

/** `[Pet!]` as the parts of its lists. The code of a resolver sees the names,
 * and no objects of the library `graphql`. */
function typeOf(text) {
  const toString = () => text;
  if (text.endsWith("!"))
    return { nonNull: true, ofType: typeOf(text.slice(0, -1)), toString };
  if (text.startsWith("["))
    return { list: true, ofType: typeOf(text.slice(1, -1)), toString };
  return { name: text, toString };
}
const nameNode = (value) => ({ kind: "Name", value });
function valueNode(value) {
  if (value === null || value === undefined) return { kind: "NullValue" };
  if (typeof value === "boolean") return { kind: "BooleanValue", value };
  if (typeof value === "string") return { kind: "StringValue", value };
  if (typeof value === "number")
    return {
      kind: Number.isInteger(value) ? "IntValue" : "FloatValue",
      value: String(value),
    };
  if (Array.isArray(value))
    return { kind: "ListValue", values: value.map(valueNode) };
  return {
    kind: "ObjectValue",
    fields: Object.entries(value).map(([name, field]) => ({
      kind: "ObjectField",
      name: nameNode(name),
      value: valueNode(field),
    })),
  };
}
/** The field in the text of the client. The server has put in the parts of
 * fragments and the values of variables. */
function fieldNode({ name, alias, arguments: args, selection }) {
  return {
    kind: "Field",
    name: nameNode(name),
    alias: alias ? nameNode(alias) : undefined,
    arguments: Object.entries(args ?? {}).map(([name, value]) => ({
      kind: "Argument",
      name: nameNode(name),
      value: valueNode(value),
    })),
    directives: [],
    selectionSet: selection?.length
      ? { kind: "SelectionSet", selections: selection.map(fieldNode) }
      : undefined,
  };
}
/** The `info` of a field with a resolver, or of a method below it. */
function resolveInfo(shared, parentType, field, type, path) {
  const { facts, operation } = shared;
  const info = {
    fieldName: field.name,
    fieldNodes: [fieldNode(field)],
    returnType: type,
    parentType: typeOf(parentType),
    path,
    fragments: {},
    rootValue: undefined,
    operation: refuseMembers(
      {
        kind: "OperationDefinition",
        operation,
        name: facts.operationName ? nameNode(facts.operationName) : undefined,
      },
      "info.operation",
      ["variableDefinitions", "directives", "selectionSet"],
    ),
    selection: field.selection,
  };
  if (facts.variables) info.variableValues = facts.variables;
  else refuseMembers(info, "info", ["variableValues"]);
  return refuseMembers(info, "info", ["schema"]);
}

const isObject = (value) => typeof value === "object" && value !== null;
/** A type that changes values: a scalar of the library, or the values of an
 * enum by their names. */
const isScalar = (type) =>
  typeof type?.serialize === "function" &&
  typeof type.parseValue === "function";
const isEnum = (type) =>
  isObject(type) &&
  !isScalar(type) &&
  Object.values(type).some(
    (value) =>
      typeof value !== "function" &&
      !(isObject(value) && (value.resolve || value.subscribe)),
  );
const leavesOf = (resolvers) =>
  Object.keys(resolvers).filter(
    (name) => isScalar(resolvers[name]) || isEnum(resolvers[name]),
  );
/** The arguments with the values that the code of the package gave its enums
 * and scalars. */
function convertArguments(resolvers, { inputs }, args) {
  if (!inputs) return args;
  const convert = (type, value) => {
    if (value === null || value === undefined) return value;
    if (type.nonNull) return convert(type.ofType, value);
    if (type.list) return value.map((item) => convert(type.ofType, item));
    const fields = inputs.types[type.name];
    if (fields) return convertFields(fields, value);
    const leaf = resolvers[type.name];
    if (isScalar(leaf)) return leaf.parseValue(value);
    return isEnum(leaf) && Object.hasOwn(leaf, value) ? leaf[value] : value;
  };
  const convertFields = (types, values) =>
    Object.fromEntries(
      Object.entries(values).map(([name, value]) => [
        name,
        types[name] ? convert(typeOf(types[name]), value) : value,
      ]),
    );
  return convertFields(inputs.arguments, args);
}

/**
 * Wait for a result and read it as GraphQL does: a field can be a promise or a
 * method, and a list can be anything that iterates. Only then it can become
 * JSON. A field with a resolver of its own stays for that resolver.
 */
class Reading {
  constructor(resolvers, facts, operation, context) {
    this.resolvers = resolvers;
    this.facts = facts;
    this.operation = operation;
    this.context = context;
  }
  async value(type, value, field, parentType, path) {
    value = await value;
    if (value instanceof Error) throw value;
    if (value === null || value === undefined) return null;
    if (type.nonNull)
      return this.value(type.ofType, value, field, parentType, path);
    if (type.list) {
      // The server refuses what is not a list.
      if (!isObject(value) || !value[Symbol.iterator]) return value;
      const items = Array.from(value);
      if (items.every((item) => this.isDone(type.ofType, item))) return items;
      return Promise.all(
        items.map((item, key) =>
          this.value(type.ofType, item, field, parentType, { prev: path, key }),
        ),
      );
    }
    const known = this.facts.types[type.name];
    if (!known) return this.leaf(type.name, value);
    if (!isObject(value) && typeof value !== "function") return value;
    if (!Array.isArray(known))
      return this.object(type.name, value, field, path);
    const info = resolveInfo(this, parentType, field, type, path);
    const name = await this.typeName(type.name, known, value, info);
    if (!name) return value;
    const object = await this.object(name, value, field, path);
    return { ...object, __typename: name };
  }
  /** Whether this value of a scalar can go into the answer as it is. */
  isDone(type, value) {
    if (value === undefined || isObject(value) || typeof value === "function")
      return false;
    while (type.ofType) type = type.ofType;
    return !this.resolvers[type.name];
  }
  leaf(name, value) {
    const leaf = this.resolvers[name];
    if (isScalar(leaf)) return leaf.serialize(value);
    if (!isEnum(leaf)) return value;
    const found = Object.keys(leaf).find((key) => leaf[key] === value);
    return found ?? value;
  }
  /** The object type of a value of an interface or a union. */
  async typeName(type, possible, value, info) {
    const { __resolveType: resolve } = this.resolvers[type] ?? {};
    if (resolve) {
      const name = await resolve(value, this.context, info);
      if (possible.includes(name)) return name;
      throw new Error(
        `The __resolveType of ${type} gave ${typeof name === "string" ? name : typeof name} for the field ${info.parentType}.${info.fieldName}. Return the name of one of its types: ${possible.join(", ")}`,
      );
    }
    if (typeof value.__typename === "string") return value.__typename;
    for (const name of possible)
      if (await this.resolvers[name]?.__isTypeOf?.(value, this.context, info))
        return name;
    return undefined;
  }
  async object(name, value, { selection = [] }, path) {
    const types = this.facts.types[name] ?? {};
    const object = {
      ...(typeof value.toJSON === "function" ? value.toJSON() : value),
    };
    // One field can have several aliases and come from several fragments.
    const fields = new Map();
    let resolvers = false;
    for (const field of selection) {
      if (!types[field.name]) continue;
      if (this.resolvers[name]?.[field.name]) resolvers = true;
      else {
        const same = fields.get(field.name);
        same ? same.push(field) : fields.set(field.name, [field]);
      }
    }
    const read = async (key, content, field) => {
      const type = typeOf(types[field.name]);
      const below = { prev: path, key: field.alias ?? field.name };
      if (typeof content === "function") {
        const info = resolveInfo(this, name, field, type, below);
        content = value[field.name](field.arguments, this.context, info);
      }
      object[key] = await this.value(type, content, field, name, below);
    };
    const work = [...fields].flatMap(([key, same]) => {
      const content = value[key];
      if (typeof content !== "function") {
        if (this.isDone(typeOf(types[key]), content)) {
          // It can come from a getter of a class.
          object[key] = content;
          return [];
        }
        const selection = same.flatMap((field) => field.selection ?? []);
        return [read(key, content, { ...same[0], selection })];
      }
      return same.map((field) =>
        // The server looks for the result of an alias first.
        read(field.alias ? `${field.alias}:${key}` : key, content, field),
      );
    });
    // The resolvers of other fields get what is left of the object.
    if (resolvers)
      for (const [key, content] of Object.entries(object))
        if (!fields.has(key) && typeof content?.then === "function")
          work.push(
            Promise.resolve(content).then(
              (content) => (object[key] = content),
              () => (object[key] = undefined),
            ),
          );
    await Promise.all(work);
    return object;
  }
}

/** Run a resolver of this subgraph. Gives its result as JSON. */
async function resolveField(q, user) {
  const { context, end } = enter(q, user);
  try {
    const { resolver, args, info, answer } = fieldOf(q, context);
    const resolve = resolver.resolve ?? resolver;
    return await answer(resolve(q.field.parent, args, context, info));
  } finally {
    end();
  }
}
function fieldOf(q, context) {
  const f = q.field;
  const { resolvers } = q.pluginGraph ? pluginGraphs.get(q.pluginGraph) : graph;
  const resolver = resolvers[f.parentType]?.[f.field];
  if (!resolver)
    throw new Error("Unknown field " + f.parentType + "." + f.field);
  const type = typeOf(f.info.returnType);
  const field = {
    name: f.field,
    alias: f.info.alias,
    arguments: f.arguments,
    selection: f.selection,
  };
  const path = f.info.path.reduce((prev, key) => ({ prev, key }), undefined);
  const reading = new Reading(resolvers, f.info, f.operation, context);
  return {
    resolver,
    args: convertArguments(resolvers, f.info, f.arguments),
    info: resolveInfo(reading, f.parentType, field, type, path),
    answer: (value) => reading.value(type, value, field, f.parentType, path),
  };
}
/** Open the stream of a subscription field. */
async function subscribeField(q, user) {
  const slot = subscription(q.stream);
  if (slot.controller) throw new Error("Invalid subscription stream");
  const { context } = enter(q, user);
  const field = fieldOf(q, context);
  const { resolver, args, info } = field;
  const { controller } = local.getStore();
  Object.assign(slot, { controller, context, field, name: q.field.field });
  try {
    const source = await (resolver.subscribe ?? resolver)(
      q.field.parent,
      args,
      context,
      info,
    );
    slot.iterator = source[Symbol.asyncIterator]();
    if (slot.controller.signal.aborted) {
      await slot.iterator.return?.();
      throw new Error("Subscription cancelled");
    }
    return true;
  } catch (error) {
    await closeSubscription(q.stream);
    throw error;
  }
}
/** The next event of a subscription. */
async function nextEvent(q) {
  const slot = subscriptions.get(q.stream);
  if (!slot?.iterator) throw new Error("No live subscription");
  const { iterator, context, name } = slot;
  const { resolver, args, info, answer } = slot.field;
  const { done, value } = await iterator.next();
  if (done) return { done: true };
  let event = value;
  if (resolver.resolve) event = resolver.resolve(value, args, context, info);
  else if (isObject(value) && name in value) {
    event = value[name];
    if (typeof event === "function") event = value[name](args, context, info);
  }
  return { done: false, value: await answer(event) };
}
