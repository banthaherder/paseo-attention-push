import { createHash } from "node:crypto";

export interface RedactionOptions {
  summaryMaxChars: number;
  redactPatterns: readonly string[];
}

export interface PermissionSummaryInput {
  name?: string | null;
  kind?: string | null;
  input?: Record<string, unknown> | null;
}

export interface PermissionSummary {
  tool: string;
  summary: string;
}

export interface SanitizedPermissionDetail {
  requestId: string;
  kind: string;
  tool: string;
  summary: string;
}

/** Identifier shape for tool names, permission kinds, outcomes, behaviors, and statuses. */
export const IDENTIFIER_PATTERN = /^[A-Za-z][A-Za-z0-9_.:-]{0,63}$/;

/** Opaque identifier shape for permission request IDs and turn IDs (no whitespace or shell metacharacters). */
export const OPAQUE_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.:/@-]{0,119}$/;

/** Generic ticket key shape (allows e.g. PROJ-42 or owner/repo#123; no whitespace, quotes, or =). */
export const CORRELATION_KEY_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_./#:-]{0,79}$/;

/** Identifier shape for dispatch and Hub execution IDs. */
export const CORRELATION_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}$/;

const BUILTIN_REDACTORS: readonly [RegExp, string][] = [
  [/-----BEGIN [A-Z0-9 ]+ PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]+ PRIVATE KEY-----/g, "[REDACTED]"],
  [/\bBearer\s+[A-Za-z0-9._~+/=-]{8,}/gi, "Bearer [REDACTED]"],
  [
    /\b(?:sk-[A-Za-z0-9_-]{12,}|gh[pousr]_[A-Za-z0-9]{12,}|github_pat_[A-Za-z0-9_]{12,}|xox[baprs]-[A-Za-z0-9-]{10,}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{20,})\b/g,
    "[REDACTED]",
  ],
  [
    /\b([A-Za-z0-9_]*(?:token|secret|password|passwd|api[_-]?key|auth[_-]?key)[A-Za-z0-9_]*)\s*([=:])\s*(['"]?)[^\s'"]{4,}\3/gi,
    "$1$2[REDACTED]",
  ],
];

export function redactText(text: string, redactPatterns: readonly string[]): string {
  let result = text;
  for (const [pattern, replacement] of BUILTIN_REDACTORS) {
    result = result.replace(pattern, replacement);
  }
  for (const rawPattern of redactPatterns) {
    if (!rawPattern) continue;
    try {
      const regex = new RegExp(rawPattern, "g");
      result = result.replace(regex, "[REDACTED]");
    } catch {
      // Invalid user pattern is skipped safely.
    }
  }
  return result;
}

export function clampText(text: string, maxChars: number): string {
  const collapsed = text.replace(/\s+/g, " ").trim();
  const limit = Math.max(1, Math.floor(maxChars));
  if (collapsed.length <= limit) return collapsed;
  if (limit === 1) return "…";
  return `${collapsed.slice(0, limit - 1).trimEnd()}…`;
}

export function sanitizeText(text: string, options: RedactionOptions): string {
  if (!text) return "";
  return clampText(redactText(text, options.redactPatterns), options.summaryMaxChars);
}

/**
 * Validates that a value has a strict identifier shape and does not match any redaction rule.
 * Rejects free text, spaces, commands, paths, and bare secret tokens, falling back to `fallback`.
 */
export function sanitizeIdentifier(
  value: unknown,
  fallback: string,
  redactPatterns: readonly string[] = [],
): string {
  if (typeof value !== "string") return fallback;
  const trimmed = value.trim();
  if (!trimmed || !IDENTIFIER_PATTERN.test(trimmed)) return fallback;
  if (redactText(trimmed, redactPatterns) !== trimmed) return fallback;
  return trimmed;
}

/**
 * Validates an opaque request ID. If a provider ever passes whitespace, commands, or secret-like text
 * in a request ID, hashes it deterministically so requested/resolved still correlate without leaking.
 */
export function sanitizeRequestId(value: unknown, redactPatterns: readonly string[] = []): string {
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (trimmed && OPAQUE_ID_PATTERN.test(trimmed) && redactText(trimmed, redactPatterns) === trimmed) {
      return trimmed;
    }
  }
  const raw = typeof value === "string" ? value : String(value ?? "");
  if (!raw.trim()) return "";
  return `req-h-${createHash("sha256").update(raw).digest("hex").slice(0, 16)}`;
}

export function sanitizeTurnId(value: unknown, redactPatterns: readonly string[] = []): string | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim();
  if (!trimmed || !OPAQUE_ID_PATTERN.test(trimmed)) return null;
  if (redactText(trimmed, redactPatterns) !== trimmed) return null;
  return trimmed;
}

export function sanitizeAgentStatus(value: unknown): string {
  return sanitizeIdentifier(value, "unknown").toLowerCase();
}

export function sanitizeBehavior(value: unknown): string {
  return sanitizeIdentifier(value, "unknown").toLowerCase();
}

export function sanitizeOutcome(value: unknown): string {
  return sanitizeIdentifier(value, "unknown").toLowerCase();
}

export function sanitizeCorrelationValue(
  value: string | null | undefined,
  kind: "key" | "id",
  redactPatterns: readonly string[] = [],
): string | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim();
  if (!trimmed) return null;
  const pattern = kind === "key" ? CORRELATION_KEY_PATTERN : CORRELATION_ID_PATTERN;
  if (!pattern.test(trimmed)) return null;
  if (redactText(trimmed, redactPatterns) !== trimmed) return null;
  return trimmed;
}

/**
 * Single sanitizing boundary for permission summaries.
 * - `kind` must match IDENTIFIER_PATTERN (else "tool").
 * - `tool` is `request.name` ONLY if it matches IDENTIFIER_PATTERN and no secret redactor;
 *   otherwise falls back to `kind` (preventing ACP title-as-name command leaks).
 * - `summary` uses only `tool` and redacted `input.description`; never reads `title`,
 *   `description`, `input.command`, `detail`, or raw `input`.
 */
export function summarizePermission(
  request: PermissionSummaryInput,
  options: RedactionOptions,
): PermissionSummary {
  const safeKind = sanitizeIdentifier(request.kind, "tool", options.redactPatterns);
  const tool = sanitizeIdentifier(request.name, safeKind, options.redactPatterns);
  const inputDescription =
    request.input && typeof request.input.description === "string"
      ? request.input.description.trim()
      : "";

  const rawSummary = inputDescription
    ? inputDescription.toLowerCase().startsWith(tool.toLowerCase())
      ? inputDescription
      : `${tool}: ${inputDescription}`
    : tool;

  return {
    tool,
    summary: sanitizeText(rawSummary, options),
  };
}

/**
 * Single sanitizing boundary for every outbound permission detail across hooks,
 * API snapshots, and the CLI fallback path.
 */
export function sanitizePermissionDetail(
  request: PermissionSummaryInput & { id: string },
  options: RedactionOptions,
): SanitizedPermissionDetail {
  const kind = sanitizeIdentifier(request.kind, "tool", options.redactPatterns);
  const { tool, summary } = summarizePermission(
    { name: request.name, kind, input: request.input },
    options,
  );
  return {
    requestId: sanitizeRequestId(request.id, options.redactPatterns),
    kind,
    tool,
    summary,
  };
}
