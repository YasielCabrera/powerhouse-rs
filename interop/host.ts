// Common one-action bridge shared by the Node worker and embedded QuickJS.
import {
  deserializeSignature,
  hashDocumentStateForScope,
  inspectDocumentModelDefinition,
  reduceOne,
  stateReducerOf,
  type Action,
  type MaterializedDocumentModelModule,
  type PHBaseState,
} from "document-model";

export function openModel<T extends PHBaseState>(
  module: MaterializedDocumentModelModule<T>,
) {
  if (!module?.definition || !module?.utils?.createDocument)
    throw new Error("Expected a materialized code-first module export");
  const inspection = inspectDocumentModelDefinition(module);
  if (inspection.kind !== "structured")
    throw new Error(
      "Expected a structured code-first definition, got " +
        JSON.stringify(inspection),
    );
  const { definition, specification } = inspection;
  if (definition.compatibility.identity !== "derived-v1")
    throw new Error("Expected code-first identities");
  const version = specification.version;
  if (definition.specifications.length !== 1)
    throw new Error("Expected one model version");
  const reducer = stateReducerOf(module.reducer);
  if (!reducer) throw new Error("Expected a base-reducer 3 state reducer");
  const declared = new Set(
    specification.modules.flatMap((m) =>
      m.operations
        .filter((op) => op.scope === "global")
        .map((op) => op.actionType),
    ),
  );
  const template = module.utils.createDocument();
  // The same one-row application used by the v3 derivation in shared.
  // Ordering, retractions, persistence and sync stay in the Rust process.
  const step = (line: string) => {
    const { state, action }: { state: object; action: Action } =
      JSON.parse(line);
    if (action.scope !== "global")
      throw new Error("Only global actions are supported");
    if (!declared.has(action.type))
      throw new Error("Undeclared global action " + action.type);
    const signer = action.context?.signer;
    if (signer) signer.signatures = signer.signatures.map(deserializeSignature);
    const document = {
      ...template,
      state: {
        ...template.state,
        global: state,
        document: { ...template.state.document, version },
      },
    };
    const next = reduceOne(
      document,
      {
        action,
        id: action.id,
        timestampUtcMs: action.timestampUtcMs,
        index: 0,
        hash: "",
        skip: 0,
      },
      () => reducer,
    );
    return JSON.stringify({
      state: Reflect.get(next.state, "global"),
      hash: hashDocumentStateForScope(next),
    });
  };
  return { definition, step };
}
