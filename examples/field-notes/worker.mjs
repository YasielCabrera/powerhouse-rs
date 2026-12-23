// Only this trusted module can replace the policy for remotes or select an app
// key provider.
export default function configure() {
  return {
    interval: 1250,
  };
}
