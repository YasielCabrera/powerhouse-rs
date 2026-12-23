// The servers that a site without an `allowRemote` policy can sync with.
const SETTING = "connect.drives.allowedOrigins";

// An address can start with ${origin} until the page replaces it. The origin of
// the site is always permitted.
const origins = (urls) =>
  urls.flatMap((url) => (URL.canParse(url) ? [new URL(url).origin] : []));

export function remotePolicy(own, { connect } = {}) {
  const { defaultDrives, allowedOrigins } = connect?.drives ?? {};
  const allowed = allowedOrigins ?? [];
  const listed = [
    ...(defaultDrives ?? []),
    ...(connect?.instance?.remoteBackends ?? []),
  ].map(({ url }) => url);
  const known = new Set([own, ...origins([...listed, ...allowed])]);
  return ({ origin }) => {
    if (allowed.includes("*") || known.has(origin)) return true;
    throw Error(
      `RemoteDenied: this site does not sync with ${origin}. Its setting ${SETTING} can permit it`,
    );
  };
}
