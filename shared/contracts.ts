import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

export const LaneTokenStatusSchema = z.object({
  lane: z.string(),
  tokenPath: z.string(),
  hasToken: z.boolean(),
  queued: z.number().int().min(0),
  lastDeliveryAt: z.string().nullable(),
  lastError: z.string().nullable(),
});

export const PluginStatusSchema = z.object({
  install: z.string(),
  seq: z.number().int().min(0),
  enabled: z.boolean(),
  endpoint: z.string(),
  queueLength: z.number().int().min(0),
  lastSnapshotAt: z.string().nullable(),
  paseoAttached: z.boolean(),
  lanes: z.array(LaneTokenStatusSchema),
});

export type PluginStatus = z.output<typeof PluginStatusSchema>;

export const getStatusRpc = defineRpc({
  name: "attention_push.status",
  input: z.object({}),
  output: PluginStatusSchema,
});

export const attachClientRpc = defineRpc({
  name: "attention_push.attach",
  input: z.object({}),
  output: z.object({ ok: z.literal(true) }),
});

export const sendSnapshotRpc = defineRpc({
  name: "attention_push.snapshot",
  input: z.object({}),
  output: z.object({ ok: z.literal(true), queued: z.number().int().min(0) }),
});
