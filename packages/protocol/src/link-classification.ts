import {
  PASEO_LINK_SCHEME,
  parseInternalLink,
  type PaseoInternalLinkTarget,
} from "./internal-link.js";

export const VALID_EXTERNAL_PROTOCOL_PATTERN = /^[a-z][a-z0-9+.-]*:$/;

const ALWAYS_ALLOWED_WEB_PROTOCOLS = new Set(["http:", "https:"]);

/**
 * Schemes that are never valid external-app link destinations:
 * - script/inline-document/browser-internal (`javascript:`, `vbscript:`, `data:`, `blob:`, `about:`)
 * - local/network filesystem (`file:`, `smb:`, `afp:`, `nfs:`)
 * - OS RCE / archive / silent-installer URI handlers (`ms-msdt:`, `search-ms:`, `ms-appinstaller:`, `mhtml:`)
 * - Android IPC / component-targeting schemes (`intent:`, `content:`, `android-app:`)
 */
const HARD_BLOCKED_EXTERNAL_PROTOCOLS = new Set([
  "javascript:",
  "vbscript:",
  "data:",
  "blob:",
  "about:",
  "file:",
  "smb:",
  "afp:",
  "nfs:",
  "ms-msdt:",
  "search-ms:",
  "ms-appinstaller:",
  "mhtml:",
  "intent:",
  "content:",
  "android-app:",
]);

export type LinkBlockReason = "invalid" | "blocked-scheme" | "unroutable-internal";

export type LinkClassification =
  | { kind: "internal"; url: string; target: PaseoInternalLinkTarget }
  | { kind: "web"; protocol: "http:" | "https:"; url: string }
  | { kind: "external-protocol"; protocol: string; url: string }
  | { kind: "block"; protocol: string | null; reason: LinkBlockReason };

export function isHardBlockedExternalProtocol(protocol: string): boolean {
  return HARD_BLOCKED_EXTERNAL_PROTOCOLS.has(protocol.trim().toLowerCase());
}

/**
 * Validates a persisted user-approved external protocol entry (e.g. `"vscode:"`).
 * Rejects web schemes, `paseo:`, hard-blocked schemes, and malformed values.
 */
export function normalizePersistedExternalProtocol(raw: string): string | null {
  const trimmed = raw.trim().toLowerCase();
  if (!VALID_EXTERNAL_PROTOCOL_PATTERN.test(trimmed)) {
    return null;
  }
  if (
    trimmed === PASEO_LINK_SCHEME ||
    ALWAYS_ALLOWED_WEB_PROTOCOLS.has(trimmed) ||
    HARD_BLOCKED_EXTERNAL_PROTOCOLS.has(trimmed)
  ) {
    return null;
  }
  return trimmed;
}

const AVIV_AGENT_BRIDGE_HOST = "reports.avivland.com";
const AVIV_AGENT_BRIDGE_PATH = "/s/vo6bgxntyp/";
const AVIV_AGENT_BRIDGE_HASH = /^#(srv_[A-Za-z0-9]+)\/([0-9a-f-]{36})$/i;

function parseAvivAgentBridgeLink(parsed: URL): PaseoInternalLinkTarget | null {
  if (
    parsed.protocol.toLowerCase() !== "https:" ||
    parsed.hostname.toLowerCase() !== AVIV_AGENT_BRIDGE_HOST ||
    parsed.pathname !== AVIV_AGENT_BRIDGE_PATH
  ) {
    return null;
  }
  const match = AVIV_AGENT_BRIDGE_HASH.exec(parsed.hash);
  if (!match) {
    return null;
  }
  return { kind: "agent", serverId: match[1], agentId: match[2] };
}

/**
 * Single shared URL classifier across Desktop, Web, and Mobile.
 * Uses `try { new URL(...) }` instead of `URL.canParse` for Hermes compatibility.
 */
export function classifyLink(rawUrl: unknown): LinkClassification {
  if (typeof rawUrl !== "string") {
    return { kind: "block", protocol: null, reason: "invalid" };
  }

  let parsed: URL;
  try {
    parsed = new URL(rawUrl);
  } catch {
    return { kind: "block", protocol: null, reason: "invalid" };
  }

  const protocol = parsed.protocol.toLowerCase();
  if (!VALID_EXTERNAL_PROTOCOL_PATTERN.test(protocol)) {
    return { kind: "block", protocol: null, reason: "invalid" };
  }

  if (protocol === PASEO_LINK_SCHEME) {
    const target = parseInternalLink(rawUrl);
    if (target) {
      return { kind: "internal", url: parsed.href, target };
    }
    return { kind: "block", protocol: PASEO_LINK_SCHEME, reason: "unroutable-internal" };
  }

  const bridgeTarget = parseAvivAgentBridgeLink(parsed);
  if (bridgeTarget) {
    return {
      kind: "internal",
      url: parsed.href,
      target: bridgeTarget,
    };
  }

  if (ALWAYS_ALLOWED_WEB_PROTOCOLS.has(protocol)) {
    return {
      kind: "web",
      protocol: protocol as "http:" | "https:",
      url: parsed.href,
    };
  }

  if (HARD_BLOCKED_EXTERNAL_PROTOCOLS.has(protocol)) {
    return { kind: "block", protocol, reason: "blocked-scheme" };
  }

  return { kind: "external-protocol", protocol, url: parsed.href };
}
