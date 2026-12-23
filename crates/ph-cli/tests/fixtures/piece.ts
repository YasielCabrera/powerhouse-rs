// The smallest workflow piece that a server accepts.
export default {
  displayName: "Hello",
  actions: () => ({
    look: { name: "look", displayName: "Look", props: {}, run() {} },
  }),
  triggers: () => ({}),
};
