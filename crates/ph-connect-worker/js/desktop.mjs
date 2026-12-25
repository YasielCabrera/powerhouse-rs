// Only included by a desktop build bound to a fixed loopback origin. Use
// Renown's application identity created by the original sign-in page. A
// wallet password or Ethereum key never enters the Reactor.
import {
  BrowserKeyStorage,
  RenownCryptoBuilder,
  resolveSwitchboardEndpoint,
} from "@renown/sdk";
import { renownWallet, signerCredentials } from "./renown.mjs";

export async function desktopProfile({ connectPort, signIn }, options) {
  const origin = new URL(`http://127.0.0.1:${connectPort}/`).origin;
  if (self.location.origin !== origin) throw Error("Desktop origin mismatch");
  if (options.keyProvider || options.wallet || options.user)
    throw Error("Choose one desktop identity provider");
  options.keyProvider = async () =>
    navigator.locks.request("ph-desktop-renown", async () => {
      const store = await BrowserKeyStorage.create();
      if (!signIn) {
        // Ungated shells have no sign-in page to initialize the SDK.
        await new RenownCryptoBuilder().withKeyPairStorage(store).build();
      }
      const pair = await store.loadKeyPair();
      if (
        !pair?.privateKey ||
        pair.publicKey?.x !== pair.privateKey.x ||
        pair.publicKey?.y !== pair.privateKey.y
      )
        throw Error("The desktop session has no matching application key");
      const key = await crypto.subtle.importKey(
        "jwk",
        pair.privateKey,
        { name: "ECDSA", namedCurve: "P-256" },
        true,
        ["sign"],
      );
      return new Uint8Array(await crypto.subtle.exportKey("pkcs8", key));
    });
  if (!signIn) return;
  const response = await fetch(origin + "/api/ph-desktop/session", {
    redirect: "error",
    credentials: "omit",
    cache: "no-store",
    signal: AbortSignal.timeout(10000),
  });
  if (!response.ok) throw Error("Desktop session unavailable");
  const gate = await response.json();
  if (typeof gate.local !== "boolean") throw Error("Missing desktop session");
  const authority = gate.local
    ? origin + "/graphql/renown"
    : await resolveSwitchboardEndpoint({
        baseUrl: gate.baseUrl,
        switchboardUrl: gate.authority,
      });
  if (!authority)
    throw Error("Cannot resolve Renown authority for this desktop");
  options.signerCredentials ??= signerCredentials({
    switchboardUrl: authority,
  });
  options.wallet = renownWallet({
    authority,
    peers: [{ url: origin + "/graphql/r" }],
  });
}
