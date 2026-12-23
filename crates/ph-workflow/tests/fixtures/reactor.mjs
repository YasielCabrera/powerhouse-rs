// The trigger of the published Reactor piece that the host serves from its log.
export const piece = {
  displayName: "Reactor",
  logoUrl: "",
  actions: () => ({}),
  triggers: () => ({
    "document-event": {
      name: "document-event",
      displayName: "Document event",
      description: "Document event",
      type: "POLLING",
      requireAuth: false,
      requireReactor: "read",
      props: {},
      sampleData: {},
      onEnable: async () => {},
      onDisable: async () => {},
      run: async () => [],
      test: async () => [],
    },
  }),
};
