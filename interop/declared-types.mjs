// Check a value against a type that a published package declares. The types come
// from the package, so a new release that reads another field is checked too.
import { basename } from "node:path";
import ts from "typescript";

const { TypeFlags, SymbolFlags, SignatureKind } = ts;

/** The types that one declaration file exports. */
export function declaredTypes(file) {
  const program = ts.createProgram([file], {
    strict: true,
    module: ts.ModuleKind.ESNext,
    moduleResolution: ts.ModuleResolutionKind.Bundler,
    skipLibCheck: true,
    noEmit: true,
    types: [],
  });
  const checker = program.getTypeChecker();
  const source = program.getSourceFile(file);
  // The fields of these types that no value had, by the name of the type.
  const seen = new Set();
  const declared = new Set();
  const own = (symbol) => symbol?.declarations?.[0]?.getSourceFile() === source;

  /** What is wrong with a value, and the fields that it has. */
  function check(type, value, path) {
    const wrong = (message) => ({
      problems: [`${path}: ${message}`],
      fields: [],
    });
    const right = { problems: [], fields: [] };
    const expected = () => {
      const text = JSON.stringify(value)?.slice(0, 80);
      return wrong(`expected ${checker.typeToString(type)}, got ${text}`);
    };
    const { flags } = type;
    // An import that TypeScript cannot find also has this type.
    if (flags & TypeFlags.Any) return wrong("the package declares no type");
    if (flags & TypeFlags.Unknown) return right;
    if (type.isUnion()) {
      const results = type.types.map((member) => check(member, value, path));
      results.sort((a, b) => a.problems.length - b.problems.length);
      if (!results[0].problems.length) return results[0];
      const near = results.filter((r) => !r.problems[0].startsWith(path + ":"));
      return near[0] ?? expected();
    }
    if (type.isIntersection())
      return merge(type.types.map((member) => check(member, value, path)));
    if (flags & TypeFlags.Null) return value === null ? right : expected();
    if (flags & (TypeFlags.Undefined | TypeFlags.Void))
      return value === undefined ? right : expected();
    if (type.isLiteral()) return value === type.value ? right : expected();
    if (flags & TypeFlags.BooleanLiteral)
      return String(value) === checker.typeToString(type) &&
        typeof value === "boolean"
        ? right
        : expected();
    if (flags & TypeFlags.String)
      return typeof value === "string" ? right : expected();
    if (flags & TypeFlags.Number)
      return typeof value === "number" ? right : expected();
    if (checker.isArrayType(type)) {
      if (!Array.isArray(value)) return expected();
      const [item] = checker.getTypeArguments(type);
      return merge(value.map((v, i) => check(item, v, `${path}[${i}]`)));
    }
    if (!(flags & TypeFlags.Object))
      return wrong(`cannot check ${checker.typeToString(type)}`);
    if (typeof value !== "object" || value === null || Array.isArray(value))
      return expected();
    const symbol = type.aliasSymbol ?? type.symbol;
    const results = checker.getPropertiesOfType(type).map((property) => {
      const { name } = property;
      const field = `${symbol.name}.${name}`;
      if (own(symbol)) declared.add(field);
      const optional = property.flags & SymbolFlags.Optional;
      if (value[name] === undefined && optional) return right;
      const result = check(
        checker.getTypeOfSymbol(property),
        value[name],
        `${path}.${name}`,
      );
      if (value[name] !== null && value[name] !== undefined)
        result.fields = [...result.fields, field];
      return result;
    });
    const index = checker.getIndexInfoOfType(type, ts.IndexKind.String);
    if (index)
      for (const [name, v] of Object.entries(value))
        results.push(check(index.type, v, `${path}.${name}`));
    return merge(results);
  }
  const merge = (results) => ({
    problems: results.flatMap((r) => r.problems),
    fields: results.flatMap((r) => r.fields),
  });

  const exported = checker.getExportsOfModule(
    checker.getSymbolAtLocation(source),
  );
  /** Each method of an exported type, with the type that its promise gives. */
  function methods(name) {
    const symbol = exported.find((v) => v.name === name);
    if (!symbol) throw Error(`${basename(file)} does not export ${name}`);
    const found = new Map();
    const type = checker.getDeclaredTypeOfSymbol(symbol);
    for (const property of checker.getPropertiesOfType(type)) {
      const [signature] = checker.getSignaturesOfType(
        checker.getTypeOfSymbol(property),
        SignatureKind.Call,
      );
      if (!signature) continue;
      const answer = checker.getAwaitedType(signature.getReturnType());
      found.set(property.name, answer);
    }
    return found;
  }
  return {
    methods,
    /** Fail if a value does not have the declared type. */
    check(type, value, name) {
      const { problems, fields } = check(type, value, name);
      if (problems.length)
        throw Error("Not the declared type\n" + problems.join("\n"));
      for (const field of fields) seen.add(field);
    },
    /** The declared fields that had no value in any check. */
    unseen: () => [...declared].filter((field) => !seen.has(field)).sort(),
  };
}
