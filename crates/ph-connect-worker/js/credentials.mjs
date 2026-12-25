// The worker asks here for the credentials of the signers that it does not know.
// It verifies each answer, so the service can hold back a proof but not invent
// one.
const services = [];
globalThis.phCredentials = async (handle, request) =>
  JSON.stringify(await services[handle](JSON.parse(request)));

// Returns the number that Wasm uses for this function.
export function bindCredentials(ask) {
  return ask && services.push(ask) - 1;
}
