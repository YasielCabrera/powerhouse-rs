// A piece with an OAuth2 sign-in, whose addresses the connection completes.
export const piece = {
  displayName: "Sign-in",
  logoUrl: "",
  auth: {
    type: "OAUTH2",
    required: true,
    props: {
      port: { type: "NUMBER", displayName: "Port", required: true },
    },
    authUrl: "http://127.0.0.1:{port}/authorize?kept=1",
    tokenUrl: "http://127.0.0.1:{port}/token",
    scope: ["read", "write"],
    extra: { audience: "tests" },
    authorizationMethod: "HEADER",
    validate: async ({ auth }) => ({
      valid: auth.access_token.startsWith("access-") && !auth.props.closed,
      error: `bad token ${auth.access_token}`,
    }),
  },
  actions: () => ({
    whoami: {
      name: "whoami",
      displayName: "Who am I",
      description: "Who am I",
      requireAuth: true,
      props: {},
      run: async ({ auth }) => ({
        refreshed: auth.access_token === "access-refreshed",
        echo: auth.access_token,
        shop: auth.props.shop,
        team: auth.data.team?.id,
        // The server keeps what it needs for the next token.
        refresh: Boolean(auth.refresh_token || auth.data.refresh_token),
      }),
    },
    compare: {
      name: "compare",
      displayName: "Compare",
      description: "Compare",
      requireAuth: true,
      props: {
        token: {
          type: "DROPDOWN",
          displayName: "Token",
          required: true,
          options: async ({ auth }) => ({
            options: [{ label: "Now", value: auth.access_token }],
          }),
        },
      },
      run: async ({ auth, propsValue: { token } }) => ({
        same: token === auth.access_token,
        given: token,
      }),
    },
    refuse: {
      name: "refuse",
      displayName: "Refuse",
      description: "Refuse",
      requireAuth: true,
      props: {},
      run: async ({ auth }) => {
        throw new Error(`refused ${auth.access_token}`);
      },
    },
  }),
  triggers: () => ({
    orders: {
      name: "orders",
      displayName: "Orders",
      description: "Orders",
      type: "POLLING",
      requireAuth: true,
      props: {},
      sampleData: {},
      onEnable: async () => {},
      onDisable: async () => {},
      run: async ({ auth }) => [
        { shop: auth.props.shop, team: auth.data.team?.id },
      ],
    },
  }),
};
