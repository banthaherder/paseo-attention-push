import type { AttentionEventKind, RetrySettings } from "../shared/settings.ts";

export interface EventAgentRef {
  id: string;
  workspaceId: string | null;
  cwd: string;
}

export interface AttentionEnvelope {
  v: 1;
  id: string;
  seq: number;
  at: string;
  install: string;
  lane: string;
  kind: AttentionEventKind;
  key?: string;
  dispatch?: string;
  hubExecution?: string;
  agent?: EventAgentRef;
  data: Record<string, unknown>;
}

export const MAX_BATCH_SIZE = 50;
export const MIN_BACKOFF_MS = 15_000;
export const MAX_BACKOFF_MS = 15 * 60_000;

export interface PruneResult {
  queue: AttentionEnvelope[];
  droppedExpired: number;
  droppedOverflow: number;
}

/**
 * Drops events older than maxAgeHours, then trims oldest events above maxQueue.
 * Preserves FIFO order of surviving events.
 */
export function pruneQueue(
  queue: readonly AttentionEnvelope[],
  limits: RetrySettings,
  nowMs = Date.now(),
): PruneResult {
  const maxAgeMs = Math.max(1, limits.maxAgeHours) * 3_600_000;
  const maxQueue = Math.max(1, Math.floor(limits.maxQueue));

  let droppedExpired = 0;
  const fresh: AttentionEnvelope[] = [];
  for (const item of queue) {
    const parsed = Date.parse(item.at);
    if (Number.isFinite(parsed) && nowMs - parsed > maxAgeMs) {
      droppedExpired += 1;
      continue;
    }
    fresh.push(item);
  }

  let droppedOverflow = 0;
  let surviving = fresh;
  if (fresh.length > maxQueue) {
    droppedOverflow = fresh.length - maxQueue;
    surviving = fresh.slice(fresh.length - maxQueue);
  }

  return { queue: surviving, droppedExpired, droppedOverflow };
}

/**
 * Selects up to maxBatch queued events for a single lane in strict FIFO order.
 */
export function selectLaneBatch(
  queue: readonly AttentionEnvelope[],
  lane: string,
  maxBatch = MAX_BATCH_SIZE,
): AttentionEnvelope[] {
  const limit = Math.max(1, Math.min(MAX_BATCH_SIZE, Math.floor(maxBatch)));
  const batch: AttentionEnvelope[] = [];
  for (const item of queue) {
    if (item.lane !== lane) continue;
    batch.push(item);
    if (batch.length >= limit) break;
  }
  return batch;
}

/**
 * Removes delivered event IDs from the queue while keeping all other events in order.
 */
export function removeDelivered(
  queue: readonly AttentionEnvelope[],
  deliveredIds: ReadonlySet<string>,
): AttentionEnvelope[] {
  return queue.filter((item) => !deliveredIds.has(item.id));
}

/**
 * Exponential backoff with +/-20% jitter, strictly bounded to [15 s, 15 min].
 */
export function backoffDelayMs(attempts: number, random: () => number = Math.random): number {
  const step = Math.max(0, Math.floor(attempts) - 1);
  const base = Math.min(MAX_BACKOFF_MS, MIN_BACKOFF_MS * 2 ** Math.min(step, 10));
  const clampedRandom = Math.min(1, Math.max(0, random()));
  const jittered = Math.round(base * (0.8 + clampedRandom * 0.4));
  return Math.min(MAX_BACKOFF_MS, Math.max(MIN_BACKOFF_MS, jittered));
}
