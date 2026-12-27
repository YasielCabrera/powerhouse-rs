// Workflows for the settings of a server that a test starts.
const core = { pieceName: "@powerhousedao/piece-core", pieceVersion: "1" };
/** A step of the core piece. */
export const step = (id, actionName, config) => ({
  ...{ id, key: id, ...core, actionName, config },
});
/** A workflow whose steps run one after the other. The trigger is the name of
 * one of the core piece, or the fields of another one. */
export const flow = (id, trigger, config, ...steps) => {
  const all = ["start", ...steps.map(({ id }) => id)];
  const edges = steps.map(({ id: to }, n) => {
    return { id: `${n}`, from: all[n], to, port: "next" };
  });
  const own = typeof trigger === "string" ? { triggerName: trigger } : trigger;
  const start = { id: "start", ...core, ...own, config };
  return { id, definition: { trigger: start, steps, edges } };
};
