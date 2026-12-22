// Only this trusted module can permit a remote or select an app key provider.
export default function configure() {
  return {
    interval: 1250,
    allowRemote: (url) => url.origin === self.location.origin,
  };
}
