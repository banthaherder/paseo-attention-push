export interface RedactionOptions {
  summaryMaxChars: number;
  redactPatterns: readonly string[];
}

export interface PermissionSummaryInput {
  name?: string | null;
  kind?: string | null;
  title?: string | null;
  description?: string | null;
  input?: Record<string, unknown> | null;
}

export interface PermissionSummary {
  tool: string;
  title: string;
  summary: string;
}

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
 * Builds a bounded, redacted summary from safe permission fields only:
 * tool name, title, description, or input.description.
 * Never reads input.command, detail, or raw input payloads.
 */
export function summarizePermission(
  request: PermissionSummaryInput,
  options: RedactionOptions,
): PermissionSummary {
  const tool = typeof request.name === "string" ? clampText(request.name, 80) : "";
  const rawTitle = typeof request.title === "string" ? request.title : "";
  const title = sanitizeText(rawTitle, options);

  const safeDescription =
    (typeof request.title === "string" && request.title.trim()) ||
    (typeof request.description === "string" && request.description.trim()) ||
    (request.input && typeof request.input.description === "string" && request.input.description.trim()) ||
    "";

  let rawSummary = "";
  if (tool && safeDescription) {
    rawSummary = safeDescription.toLowerCase().startsWith(tool.toLowerCase())
      ? safeDescription
      : `${tool}: ${safeDescription}`;
  } else if (tool) {
    rawSummary = tool;
  } else if (safeDescription) {
    rawSummary = safeDescription;
  } else if (typeof request.kind === "string" && request.kind.trim()) {
    rawSummary = request.kind.trim();
  } else {
    rawSummary = "permission";
  }

  return {
    tool,
    title,
    summary: sanitizeText(rawSummary, options),
  };
}
