import { defineSettings } from "@getpaseo/plugin";
import { z } from "zod";

export const PLUGIN_ID = "paseo-attention-push";

export const LANE_PATTERN = /^[a-z][a-z0-9-]{0,30}$/;

export const EVENT_KINDS = [
  "permission.requested",
  "permission.resolved",
  "turn.finished",
  "agent.archived",
  "workspace.archived",
  "snapshot",
] as const;

export type AttentionEventKind = (typeof EVENT_KINDS)[number];

function isValidRegex(pattern: string): boolean {
  try {
    new RegExp(pattern, "m");
    return true;
  } catch {
    return false;
  }
}

function isValidEndpoint(value: string): boolean {
  if (!value) return true;
  try {
    const parsed = new URL(value);
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return false;
    if (parsed.username || parsed.password) return false;
    return true;
  } catch {
    return false;
  }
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
  "turn.finished": true,
  "agent.archived": true,
  "workspace.archived": true,
  snapshot: true,
};

export const DEFAULT_RETRY: RetrySettings = {
  maxAgeHours: 72,
  maxQueue: 1000,
};

export const AttentionPushSettingsSchema = z.object({
  enabled: z.boolean().default(false),
  endpoint: z
    .string()
    .trim()
    .refine(isValidEndpoint, "Endpoint must be an http:// or https:// URL without embedded credentials")
    .default(""),
  routes: z.array(RouteSchema).max(100).default([]),
  hubAgentsOnly: z.boolean().default(true),
  includeBackground: z.boolean().default(false),
  correlation: CorrelationSchema.default(DEFAULT_CORRELATION),
  events: EventsSettingsSchema.default(DEFAULT_EVENTS),
  summaryMaxChars: z.number().int().min(20).max(1000).default(160),
  redactPatterns: z
    .array(z.string().min(1).refine(isValidRegex, "Invalid redact regex"))
    .max(50)
    .default([]),
  retry: RetrySettingsSchema.default(DEFAULT_RETRY),
  snapshotEverySec: z.number().int().min(0).max(86400).default(300),
});

export type AttentionPushSettings = z.output<typeof AttentionPushSettingsSchema>;

export const DEFAULT_SETTINGS: AttentionPushSettings = AttentionPushSettingsSchema.parse({});

export const ATTENTION_PUSH_SETTINGS = defineSettings({
  id: "config",
  scope: "host",
  version: 1,
  schema: AttentionPushSettingsSchema,
});
