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
      props: {
        documentId: {
          type: "SHORT_TEXT",
          displayName: "Document",
          required: false,
        },
      },
      sampleData: {},
      onEnable: async () => {},
      onDisable: async () => {},
      run: async () => [],
      test: async ({ reactor, propsValue: { documentId } }) => {
        const { state } = await reactor.get(documentId);
        return [{ documentId, goal: state.global.goal }];
      },
    },
    "document-created": {
      name: "document-created",
      displayName: "Document created",
      description: "Document created",
      type: "POLLING",
      requireAuth: false,
      requireReactor: "read",
      props: {},
      sampleData: {},
      onEnable: async () => {},
      onDisable: async () => {},
      run: async () => [],
    },
  }),
};
