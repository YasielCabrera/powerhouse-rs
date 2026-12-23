// A piece whose sign-in has no person, which the runtime cannot do.
const block = {
  name: "go",
  displayName: "Go",
  description: "Go",
  requireAuth: true,
  props: {},
  run: async () => ({}),
};
export const piece = {
  displayName: "Machine",
  logoUrl: "",
  auth: {
    type: "OAUTH2",
    required: true,
    grantType: "client_credentials",
    authUrl: "https://provider.example.test/authorize",
    tokenUrl: "https://provider.example.test/token",
    scope: [],
  },
  actions: () => ({ go: block }),
  triggers: () => ({ go: { ...block, type: "POLLING", sampleData: {} } }),
};
