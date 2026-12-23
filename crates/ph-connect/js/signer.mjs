// Reuse the official Renown builder, signer, bearer format and DID encoding.
// Its Web Crypto signing call goes to a dedicated profile worker so the
// browser shell never imports the Reactor's private key.
import { RenownCrypto } from "@renown/sdk";
import { encodeDIDFromPub, getPublicKey } from "@didtools/key-webcrypto";
import { RenownBuilder as Builder } from "@renown/sdk";
import { showProblem } from "./problem.mjs";
let current;
export class RenownBuilder extends Builder {
  async build() {
    current = await super.build();
    // The SDK rechecks a restored user at startup. Also revalidate an open
    // tab when connectivity returns or the user switches back to the page.
    let checking;
    const check = () => {
      if (current.user && !checking && document.visibilityState === "visible") {
        checking = current
          .revalidate()
          .catch(() => {})
          .finally(() => {
            checking = undefined;
          });
      }
    };
    window.addEventListener("online", check);
    document.addEventListener("visibilitychange", check);
    setInterval(check, 60000);
    return current;
  }
}

// Never loop between the worker and a page with stale cached credentials.
// Rejected sessions stay closed, including when the issuer is unavailable.
export function rejected(reason) {
  showProblem(
    "ph-identity-rejected",
    [
      "The workspace couldn’t open this profile. Check the connection and try again, or sign out to open the guest workspace.",
      ...(reason ? [reason] : []),
    ],
    { Retry: undefined, "Sign out": () => current?.logout() },
  );
}

function receive(port, send) {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(
      () => reject(Error("Profile signer unavailable")),
      15000,
    );
    port.onmessage = ({ data }) => {
      clearTimeout(timeout);
      if (data.error) reject(Error(data.error));
      else resolve(data);
    };
    send();
  });
}
export function storage(namespace) {
  return class BrowserKeyStorage {
    static async create() {
      const worker =
        globalThis.__phProfileWorker?.() ??
        new Worker(
          import.meta.env.BASE_URL + "__reactor_worker__/key-worker.js",
          { type: "module" },
        );
      const { port1, port2 } = new MessageChannel();
      const close = () => {
        port1.close();
        worker.terminate();
      };
      try {
        const { publicKey } = await receive(port1, () =>
          worker.postMessage({ type: "signer", namespace }, [port2]),
        );
        const key = await crypto.subtle.importKey(
          "jwk",
          publicKey,
          RenownCrypto.algorithm,
          true,
          ["verify"],
        );
        window.addEventListener("pagehide", (e) => {
          if (!e.persisted) close();
        });
        return {
          key,
          async sign(bytes) {
            const { port1: listener, port2: reply } = new MessageChannel();
            try {
              return (
                await receive(listener, () => port1.postMessage(bytes, [reply]))
              ).signature;
            } finally {
              listener.close();
            }
          },
          async removeKeyPair() {
            throw Error(
              "Clear the application profile to rotate both the Reactor and Renown keys",
            );
          },
        };
      } catch (error) {
        close();
        throw error;
      }
    }
  };
}
export class RenownCryptoBuilder {
  withKeyPairStorage(profile) {
    this.profile = profile;
    return this;
  }
  withChainId(chainId) {
    this.chainId = chainId;
    return this;
  }
  async build() {
    const profile = this.profile;
    const keyPair = { publicKey: profile.key };
    const did = encodeDIDFromPub(await getPublicKey(keyPair));
    const subtle = {
      sign: (_algorithm, _key, bytes) => profile.sign(bytes),
      verify: (...args) => crypto.subtle.verify(...args),
    };
    return new RenownCrypto(profile, subtle, keyPair, did, this.chainId);
  }
}
