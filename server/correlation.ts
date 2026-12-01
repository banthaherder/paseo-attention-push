import type { CorrelationSettings } from "../shared/settings.ts";
import { sanitizeCorrelationValue, sanitizeIdentifier } from "./redaction.ts";

export interface CorrelationMatch {
  key: string | null;
  dispatch: string | null;
  hubExecution: string | null;
}

export interface TurnFooter {
  status?: string;
  needsYou?: string;
}

const HUB_EXECUTION_RE = /^Hub execution:\s*(\S+)\s*$/m;
const STATUS_LINE_RE = /^STATUS:\s*(.+)$/gm;
const NEEDS_YOU_LINE_RE = /^NEEDS YOU:\s*(.+)$/gm;

function matchPattern(text: string, pattern: string): string | null {
  if (!pattern) return null;
  try {
    const regex = new RegExp(pattern, "m");
    const match = text.match(regex);
    if (!match) return null;
    const raw = (match[1] ?? match[0] ?? "").trim();
    return raw || null;
  } catch {
    return null;
  }
}

export function parseMessageHeaders(
  text: string,
  correlation: CorrelationSettings,
): CorrelationMatch {
  const key = sanitizeCorrelationValue(matchPattern(text, correlation.ticket), "key");
  const dispatch = sanitizeCorrelationValue(matchPattern(text, correlation.dispatch), "id");
  const hubMatch = text.match(HUB_EXECUTION_RE);
  const hubExecution = sanitizeCorrelationValue(hubMatch?.[1]?.trim() || null, "id");
  return { key, dispatch, hubExecution };
}

/**
 * Scans user messages from newest to oldest. Returns the newest message that matches the
 * ticket correlation pattern; if none matches ticket, returns the newest message that carries
 * a Hub execution or dispatch header.
 */
export function findLatestCorrelation(
  userMessages: readonly string[],
  correlation: CorrelationSettings,
): CorrelationMatch {
  let fallback: CorrelationMatch | null = null;
  for (let i = userMessages.length - 1; i >= 0; i -= 1) {
    const parsed = parseMessageHeaders(userMessages[i] ?? "", correlation);
    if (parsed.key) return parsed;
    if (!fallback && (parsed.hubExecution || parsed.dispatch)) {
      fallback = parsed;
    }
  }
  return fallback ?? { key: null, dispatch: null, hubExecution: null };
}

function lastCapture(text: string, regex: RegExp): string | undefined {
  regex.lastIndex = 0;
  let last: string | undefined;
  let match: RegExpExecArray | null;
  while ((match = regex.exec(text)) !== null) {
    const value = (match[1] ?? "").trim();
    if (value) last = value;
  }
  return last;
}

/**
 * Reads STATUS: and NEEDS YOU: lines from the final assistant message of a turn.
 * Missing lines stay undefined so the server never treats missing text as clearing a need.
 */
export function parseTurnFooter(text: string): TurnFooter {
  const out: TurnFooter = {};
  const rawStatus = lastCapture(text, STATUS_LINE_RE);
  if (rawStatus) {
    const firstWord = sanitizeIdentifier(rawStatus.split(/\s+/)[0] ?? "", "").toLowerCase();
    if (firstWord) out.status = firstWord;
  }
  const rawNeedsYou = lastCapture(text, NEEDS_YOU_LINE_RE);
  if (rawNeedsYou) {
    out.needsYou = rawNeedsYou;
  }
  return out;
}
