// A piece that takes an API key and no OAuth2 sign-in.
export const piece = {
  displayName: "API key",
  logoUrl: "",
  auth: { type: "SECRET_TEXT", displayName: "Key", required: true },
  actions: () => ({
    knows: {
      name: "knows",
      displayName: "Knows",
      description: "Knows",
      requireAuth: true,
      props: {
        guess: { type: "SHORT_TEXT", displayName: "Guess", required: true },
      },
      run: async ({ auth, propsValue }) => ({
        right: auth.secret_text === propsValue.guess,
      }),
    },
  }),
  triggers: () => ({}),
};
