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
  droppedSupersededSnapshots: number;
}

/**
 * Keeps only the newest (highest-seq) unsent snapshot per lane so repeated periodic snapshots
 * cannot crowd out real events during a long outage.
 */
export function coalesceLaneSnapshots(queue: readonly AttentionEnvelope[]): {
  queue: AttentionEnvelope[];
  dropped: number;
} {
  const newestSeqByLane = new Map<string, number>();
  for (const item of queue) {
    if (item.kind !== "snapshot") continue;
    const prev = newestSeqByLane.get(item.lane);
    if (prev === undefined || item.seq > prev) {
      newestSeqByLane.set(item.lane, item.seq);
    }
  }
  let dropped = 0;
  const kept: AttentionEnvelope[] = [];
  for (const item of queue) {
    if (item.kind === "snapshot" && item.seq !== newestSeqByLane.get(item.lane)) {
      dropped += 1;
      continue;
    }
    kept.push(item);
  }
  return { queue: kept, dropped };
}

/**
 * Coalesces superseded per-lane snapshots, drops events older than maxAgeHours,
 * then trims oldest events above maxQueue. Preserves seq/FIFO order of surviving events.
 */
export function pruneQueue(
  queue: readonly AttentionEnvelope[],
  limits: RetrySettings,
  nowMs = Date.now(),
): PruneResult {
  const maxAgeMs = Math.max(1, limits.maxAgeHours) * 3_600_000;
  const maxQueue = Math.max(1, Math.floor(limits.maxQueue));

  const coalesced = coalesceLaneSnapshots(queue);
  let droppedExpired = 0;
  const fresh: AttentionEnvelope[] = [];
  for (const item of coalesced.queue) {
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

  return {
    queue: surviving,
    droppedExpired,
    droppedOverflow,
    droppedSupersededSnapshots: coalesced.dropped,
  };
}

/**
 * Inserts an envelope into the queue ordered by monotonic seq.
 */
export function insertBySeq(queue: AttentionEnvelope[], envelope: AttentionEnvelope): void {
  if (queue.length === 0 || queue[queue.length - 1]!.seq <= envelope.seq) {
    queue.push(envelope);
    return;
  }
  let idx = queue.length;
  while (idx > 0 && queue[idx - 1]!.seq > envelope.seq) {
    idx -= 1;
  }
  queue.splice(idx, 0, envelope);
}

/**
 * Selects up to maxBatch queued events for a single lane in strict FIFO (seq) order.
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
