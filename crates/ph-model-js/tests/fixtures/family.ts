import {
  defineDocumentModel,
  defineDocumentModelFamily,
  materialize,
  ph,
} from "document-model";

const modelType = "example/quota";
const QuotaExceeded = ph.error("QuotaExceeded");
function version(number: number) {
  const model = defineDocumentModel({
    id: modelType,
    name: "Quota",
    version: number,
    description: "Models the time quota available to a team.",
    extension: "quota",
    author: { name: "Powerhouse" },
    scopes: {
      global: {
        schema: ph.object("QuotaState", {
          fields: {
            minutes: ph.Int({ required: true }),
            ...(number > 1 ? { label: ph.String({ required: true }) } : {}),
          },
        }),
        initialValue: {
          minutes: 10,
          ...(number > 1 ? { label: "Initial" } : {}),
        },
      },
      local: {
        schema: ph.object("QuotaLocalState", {
          fields: { visible: ph.Boolean({ required: true }) },
        }),
        initialValue: { visible: false },
      },
    },
  });
  const tracking = model.module("tracking", {
    operations: ({ global, local }) => ({
      logMinutes: global({
        input: ph.input({ fields: { minutes: ph.Int({ required: true }) } }),
        errors: [QuotaExceeded],
        reduce(state, { minutes }, ctx) {
          if (state.minutes < minutes) throw new ctx.errors.QuotaExceeded();
          state.minutes -= minutes;
          ctx.dispatch?.({
            type: "COPY_CHILD_DOCUMENT",
            input: {
              id: ctx.action.id,
              newId:
                "entry-" +
                (ctx.action.context?.signer?.signatures?.[0]?.[4] ??
                  "unsigned"),
            },
          });
        },
      }),
      toggleQuota: local({
        input: ph.input({ fields: {} }),
        reduce(state) {
          state.visible = !state.visible;
        },
      }),
    }),
  });
  return model.version({ modules: [tracking] });
}

export const token = defineDocumentModelFamily({
  versions: [version(1), version(2)],
  upgradeManifest: {
    documentType: modelType,
    latestVersion: 2,
    supportedVersions: [1, 2],
    upgrades: {
      v2: {
        toVersion: 2,
        upgradeReducer(document, action) {
          const model =
            action.input &&
            typeof action.input === "object" &&
            "model" in action.input &&
            typeof action.input.model === "string"
              ? action.input.model
              : modelType;
          for (const key of ["initialState", "state"] as const) {
            document[key].global.label = document.header.name ?? model;
          }
          return document;
        },
      },
    },
  },
});

export const family = materialize(token);
export const documentModels = family.modules;
export const upgradeManifests = [family.upgradeManifest];
export const editors = [{ id: "example/edit" }];
export async function create() {
  console.log("Initializing the trusted package");
  return { documentModels, upgradeManifests };
}

export function configured(version: number) {
  return family.at(version);
}
