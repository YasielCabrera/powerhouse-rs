// The settings of the server that all tests of the list share. The starter adds
// the sign-in and the administrator.
import { PUBLIC } from "../target.mjs";
import { flow, step } from "../workflows.mjs";

const core = { pieceName: "@powerhousedao/piece-core", pieceVersion: "1" };
/** A workflow that a webhook starts. */
const hook = (config) => ({
  trigger: { id: "start", ...core, triggerName: "webhook", config },
  steps: [
    {
      id: "pause",
      key: "pause",
      ...core,
      actionName: "delay",
      config: { amount: 1, unit: "seconds" },
    },
  ],
  edges: [{ id: "1", from: "start", to: "pause", port: "next" }],
});

export const SECRETS = {
  PH_WORKFLOWS_SECRETS_MASTER_KEY: "7".repeat(64),
  PH_ATTACHMENT_URL_SIGNING_SECRET: "example-attachment-key-for-test-only",
  PH_PRIVACY_DEPLOYMENT_SECRET: "example-privacy-key-for-the-tests-only",
};
const SETTINGS = {
  node: { examples: true },
  // A Worker takes the name from the public address.
  server: { modelGraphs: true, allowedHosts: [new URL(PUBLIC).hostname] },
  authorization: { policy: "DOCUMENT_PERMISSIONS" },
  mcp: { allowWrites: true },
  analytics: true,
  privacy: { intervalMs: 200 },
  workflows: [
    { id: "hook", definition: hook({ scheme: "none", dedupeField: "id" }) },
    flow("tool", "manual", {}, step("check", "assert", { value: true })),
  ],
};
/** The settings for this kind of server. */
export function settings(kind) {
  // Several servers with one store refuse it, and several objects too.
  const { privacy, ...others } = SETTINGS;
  const several = kind === "fleet" || process.env.PH_TEST_OBJECTS;
  return several ? others : SETTINGS;
}
