import { defineSettings } from "@getpaseo/plugin";
import { z } from "zod";

export const PLUGIN_ID = "paseo-attention-push";

export const LANE_PATTERN = /^[a-z][a-z0-9-]{0,30}$/;

export const EVENT_KINDS = [
  "permission.requested",
  "permission.resolved",
  "turn.started",
  "turn.finished",
  "agent.archived",
  "workspace.archived",
  "snapshot",
] as const;

export type AttentionEventKind = (typeof EVENT_KINDS)[number];

/** What sent the message that started a turn (`turn.started`): a Hub run, a person, another agent, or not known. */
export const TURN_STARTERS = ["hub", "user", "agent", "unknown"] as const;
export type TurnStarter = (typeof TURN_STARTERS)[number];

/** How much of an agent's folder each event carries: the full path, the path inside its route, or nothing. */
export const AGENT_CWD_MODES = ["full", "relative", "none"] as const;
export type AgentCwdMode = (typeof AGENT_CWD_MODES)[number];

function isValidRegex(pattern: string): boolean {
  try {
    new RegExp(pattern, "m");
    return true;
  } catch {
    return false;
  }
}

export function isLoopbackHost(hostname: string): boolean {
  const lower = hostname.trim().toLowerCase().replace(/^\[|\]$/g, "").replace(/\.$/, "");
  if (lower === "localhost" || lower === "::1") return true;
  const ipv4 = /^127\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(lower);
  if (!ipv4) return false;
  return ipv4.slice(1).every((part) => Number(part) <= 255);
}

export function validateEndpointUrl(value: string, allowInsecureHttp: boolean): string | null {
  const trimmed = value.trim();
  if (!trimmed) return null;
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return "Endpoint must be a valid URL";
  }
  if (parsed.username || parsed.password) {
    return "Endpoint must not include embedded credentials";
  }
  if (parsed.protocol === "https:") return null;
  if (parsed.protocol === "http:") {
    if (allowInsecureHttp || isLoopbackHost(parsed.hostname)) return null;
    return "Non-loopback http:// endpoints require allowInsecureHttp to be enabled";
  }
  return "Endpoint must use https:// (or http:// for loopback)";
}

export const RouteSchema = z.object({
  cwdPrefix: z.string().trim().min(1, "Folder prefix is required"),
  lane: z
    .string()
    .trim()
    .regex(LANE_PATTERN, "Lane must start with a lowercase letter and use only a-z, 0-9, or -"),
});

export type PushRoute = z.output<typeof RouteSchema>;

export const CorrelationSchema = z.object({
  ticket: z
    .string()
    .min(1)
    .refine(isValidRegex, "Invalid ticket regex")
    .default("^Ticket: (\\S+)$"),
  dispatch: z
    .string()
    .min(1)
    .refine(isValidRegex, "Invalid dispatch regex")
    .default("^Dispatch: (\\S+)$"),
});

export type CorrelationSettings = z.output<typeof CorrelationSchema>;

export const EventsSettingsSchema = z.object({
  "permission.requested": z.boolean().default(true),
  "permission.resolved": z.boolean().default(true),
  "turn.started": z.boolean().default(true),
  "turn.finished": z.boolean().default(true),
  "agent.archived": z.boolean().default(true),
  "workspace.archived": z.boolean().default(true),
  snapshot: z.boolean().default(true),
});

export type EventsSettings = z.output<typeof EventsSettingsSchema>;

export const RetrySettingsSchema = z.object({
  maxAgeHours: z.number().min(1).max(720).default(72),
  maxQueue: z.number().int().min(1).max(10000).default(1000),
});

export type RetrySettings = z.output<typeof RetrySettingsSchema>;

export const DEFAULT_CORRELATION: CorrelationSettings = {
  ticket: "^Ticket: (\\S+)$",
  dispatch: "^Dispatch: (\\S+)$",
};

export const DEFAULT_EVENTS: EventsSettings = {
  "permission.requested": true,
  "permission.resolved": true,
  "turn.started": true,
  "turn.finished": true,
  "agent.archived": true,
  "workspace.archived": true,
  snapshot: true,
};

export const DEFAULT_RETRY: RetrySettings = {
  maxAgeHours: 72,
  maxQueue: 1000,
};

export const AttentionPushSettingsSchema = z
  .object({
    enabled: z.boolean().default(false),
    endpoint: z.string().trim().default(""),
    allowInsecureHttp: z.boolean().default(false),
    routes: z.array(RouteSchema).max(100).default([]),
    hubAgentsOnly: z.boolean().default(true),
    includeBackground: z.boolean().default(false),
    agentCwd: z.enum(AGENT_CWD_MODES).default("full"),
    correlation: CorrelationSchema.default(DEFAULT_CORRELATION),
    events: EventsSettingsSchema.default(DEFAULT_EVENTS),
    summaryMaxChars: z.number().int().min(20).max(1000).default(160),
    redactPatterns: z
      .array(z.string().min(1).refine(isValidRegex, "Invalid redact regex"))
      .max(50)
      .default([]),
    retry: RetrySettingsSchema.default(DEFAULT_RETRY),
    snapshotEverySec: z.number().int().min(0).max(86400).default(300),
  })
  .superRefine((values, ctx) => {
    const error = validateEndpointUrl(values.endpoint, values.allowInsecureHttp);
    if (error) {
      ctx.addIssue({
        code: "custom",
        path: ["endpoint"],
        message: error,
      });
    }
  });

export type AttentionPushSettings = z.output<typeof AttentionPushSettingsSchema>;

export const DEFAULT_SETTINGS: AttentionPushSettings = AttentionPushSettingsSchema.parse({});

export const ATTENTION_PUSH_SETTINGS = defineSettings({
  id: "config",
  scope: "host",
  version: 1,
  schema: AttentionPushSettingsSchema,
});
