import * as tls from "node:tls";

type TlsCaApi = {
  getCACertificates?: (type: "default" | "system" | "bundled" | "extra") => string[];
  setDefaultCACertificates?: (certs: string[]) => void;
};

/**
 * Adds certificates from the OS trust store to Node's default CA list so endpoints behind
 * local roots or VPN proxies verify cleanly inside Paseo's plugin runtime.
 */
export function trustSystemCertificates(): number {
  const api = tls as unknown as TlsCaApi;
  if (typeof api.getCACertificates !== "function" || typeof api.setDefaultCACertificates !== "function") {
    return 0;
  }
  try {
    const system = api.getCACertificates("system");
    if (system.length === 0) return 0;
    const current = api.getCACertificates("default");
    const merged = [...new Set([...current, ...system])];
    if (merged.length === current.length) return 0;
    api.setDefaultCACertificates(merged);
    return merged.length - current.length;
  } catch (error) {
    console.error("[paseo-attention-push] could not load system certificates", error);
    return 0;
  }
}
