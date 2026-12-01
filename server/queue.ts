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

interface SnapshotAgentLike {
  id?: unknown;
  workspaceId?: unknown;
  key?: unknown;
  dispatch?: unknown;
  pending?: unknown;
  pendingDetails?: unknown;
}

function canonicalSnapshotEntrySig(entry: SnapshotAgentLike): string {
  const pending = Array.isArray(entry.pending)
    ? entry.pending.map((r) => String(r ?? "").trim()).filter(Boolean).sort()
    : [];
  const rawDetails = Array.isArray(entry.pendingDetails) ? entry.pendingDetails : [];
  const details = rawDetails
    .filter((d): d is Record<string, unknown> => Boolean(d && typeof d === "object"))
    .map((d) => ({
      requestId: String(d.requestId ?? "").trim(),
      kind: String(d.kind ?? "tool").trim(),
      tool: String(d.tool ?? "").trim(),
      summary: String(d.summary ?? "").trim(),
    }))
    .sort((a, b) => a.requestId.localeCompare(b.requestId));

  return JSON.stringify({
    id: typeof entry.id === "string" ? entry.id.trim() : "",
    workspaceId: typeof entry.workspaceId === "string" ? entry.workspaceId.trim() : null,
    key: typeof entry.key === "string" ? entry.key.trim() : "",
    dispatch: typeof entry.dispatch === "string" ? entry.dispatch.trim() : "",
    pending,
    details,
  });
}

function snapshotAgentsMap(envelope: AttentionEnvelope): Map<string, string> {
  const map = new Map<string, string>();
  const rawAgents = envelope.data?.agents;
  if (!Array.isArray(rawAgents)) return map;
  for (const item of rawAgents) {
    if (!item || typeof item !== "object") continue;
    const entry = item as SnapshotAgentLike;
    const id = typeof entry.id === "string" ? entry.id.trim() : "";
    if (!id) continue;
    map.set(id, canonicalSnapshotEntrySig(entry));
  }
  return map;
}

function envelopeTimeMs(at: string): number {
  const parsed = Date.parse(at);
  return Number.isFinite(parsed) ? parsed : 0;
}

/**
 * Losslessly drops provably redundant unsent snapshots per (lane, install) without ever
 * changing what `fold()` concludes:
 * - An empty snapshot (`agents: []`) is dropped whenever a newer snapshot for the same
 *   (lane, install) with `at >= S.at` exists in the queue.
 * - A non-empty snapshot `S` is dropped ONLY when (1) every agent entry in `S` was already
 *   identically established by a kept earlier snapshot with zero intervening non-snapshot
 *   events, AND (2) a newer snapshot after `S` with zero intervening non-snapshot events and
 *   `at >= S.at` also covers every agent entry in `S` identically.
 *
 * This preserves partial-snapshot clears when a later read fails, never copies old entries
 * into a newer seq, preserves first-observed `since`/`changedAt`, and still collapses long
 * outage snapshot floods to at most 1 (empty) or 2 (anchor + newest) snapshots per steady state.
 */
export function coalesceLaneSnapshots(queue: readonly AttentionEnvelope[]): {
  queue: AttentionEnvelope[];
  dropped: number;
} {
  // Group queue indices by (lane, install) stream, sorted by ascending seq.
  const streams = new Map<string, number[]>();
  for (let i = 0; i < queue.length; i += 1) {
    const item = queue[i]!;
    const key = `${item.lane}\0${item.install}`;
    let list = streams.get(key);
    if (!list) {
      list = [];
      streams.set(key, list);
    }
    list.push(i);
  }

  const droppedIndices = new Set<number>();

  for (const indices of streams.values()) {
    indices.sort((a, b) => queue[a]!.seq - queue[b]!.seq);

    // Precompute snapshot agent maps and max snapshot timestamp from the right.
    const snapMaps = new Map<number, Map<string, string>>();
    for (const idx of indices) {
      if (queue[idx]!.kind === "snapshot") {
        snapMaps.set(idx, snapshotAgentsMap(queue[idx]!));
      }
    }

    // For each position p in `indices`, track whether a later snapshot with >= timestamp exists.
    const maxFutureSnapTime = new Array<number>(indices.length).fill(-Infinity);
    let maxSnapSoFar = -Infinity;
    for (let p = indices.length - 1; p >= 0; p -= 1) {
      maxFutureSnapTime[p] = maxSnapSoFar;
      const ev = queue[indices[p]!]!;
      if (ev.kind === "snapshot") {
        maxSnapSoFar = Math.max(maxSnapSoFar, envelopeTimeMs(ev.at));
      }
    }

    // For each contiguous run of snapshots (no intervening non-snapshot events), precompute
    // the union of agent entries covered identically by later snapshots in that run (with >= time).
    // Walk left-to-right maintaining `anchored`: agent entries already applied by a kept earlier snapshot
    // in the current run (cleared whenever any non-snapshot event occurs in this stream).
    const anchored = new Map<string, string>();

    for (let p = 0; p < indices.length; p += 1) {
      const idx = indices[p]!;
      const ev = queue[idx]!;
      if (ev.kind !== "snapshot") {
        anchored.clear();
        continue;
      }

      const evTime = envelopeTimeMs(ev.at);
      const agents = snapMaps.get(idx)!;

      // Case 1: Empty snapshot (`agents: []`) has no per-agent effects; drop if any later snapshot exists.
      if (agents.size === 0) {
        if (maxFutureSnapTime[p]! >= evTime) {
          droppedIndices.add(idx);
          continue;
        }
        continue;
      }

      // Case 2: Non-empty snapshot — drop only if every agent entry is already identically anchored
      // AND a later snapshot in the same contiguous run (before the next non-snapshot event)
      // with `at >= ev.at` also covers every agent entry identically.
      let allAnchored = true;
      for (const [agentId, sig] of agents) {
        if (anchored.get(agentId) !== sig) {
          allAnchored = false;
          break;
        }
      }

      if (allAnchored) {
        let coveredByLater = false;
        for (let q = p + 1; q < indices.length; q += 1) {
          const laterIdx = indices[q]!;
          const laterEv = queue[laterIdx]!;
          if (laterEv.kind !== "snapshot") break;
          if (envelopeTimeMs(laterEv.at) < evTime) continue;
          const laterAgents = snapMaps.get(laterIdx)!;
          let matchesAll = true;
          for (const [agentId, sig] of agents) {
            if (laterAgents.get(agentId) !== sig) {
              matchesAll = false;
              break;
            }
          }
          if (matchesAll) {
            coveredByLater = true;
            break;
          }
        }
        if (coveredByLater) {
          droppedIndices.add(idx);
          continue;
        }
      }

      // Kept: record all agent entries from this snapshot as anchored for this contiguous run.
      for (const [agentId, sig] of agents) {
        anchored.set(agentId, sig);
      }
    }
  }

  if (droppedIndices.size === 0) {
    return { queue: [...queue], dropped: 0 };
  }
  const kept: AttentionEnvelope[] = [];
  for (let i = 0; i < queue.length; i += 1) {
    if (!droppedIndices.has(i)) {
      kept.push(queue[i]!);
    }
  }
  return { queue: kept, dropped: droppedIndices.size };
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
