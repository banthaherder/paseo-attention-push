import { randomBytes } from "node:crypto";
import { access, mkdir, readFile, rename, stat, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { LANE_PATTERN, PLUGIN_ID, type RetrySettings } from "../shared/settings.ts";
import { pruneQueue, removeDelivered, type AttentionEnvelope } from "./queue.ts";

export interface CachedAgentRecord {
  lane: string;
  cwd: string;
  workspaceId: string | null;
  key: string | null;
  dispatch: string | null;
  hubExecution: string | null;
  background: boolean;
  updatedAt: string;
}

export interface StoredState {
  version: 1;
  install: string;
  seq: number;
  queue: AttentionEnvelope[];
  agents: Record<string, CachedAgentRecord>;
}

const MAX_CACHED_AGENTS = 500;

export function paseoHome(): string {
  return process.env.PASEO_HOME || join(homedir(), ".paseo");
}

export function defaultDataDir(home = paseoHome()): string {
  return join(home, "plugin-data", PLUGIN_ID);
}

export function tokenFilePath(lane: string, dir = defaultDataDir()): string {
  if (!LANE_PATTERN.test(lane)) {
    throw new Error(`Invalid lane name: ${lane}`);
  }
  return join(dir, "tokens", `${lane}.token`);
}

export interface TokenReadResult {
  token: string | null;
  path: string;
  insecureMode: boolean;
}

export async function readLaneToken(lane: string, dir = defaultDataDir()): Promise<TokenReadResult> {
  const path = tokenFilePath(lane, dir);
  try {
    const info = await stat(path);
    const insecureMode = (info.mode & 0o077) !== 0;
    const raw = await readFile(path, "utf8");
    const token = raw.split(/\r?\n/, 1)[0]?.trim() || "";
    return { token: token || null, path, insecureMode };
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      return { token: null, path, insecureMode: false };
    }
    throw error;
  }
}

export async function hasLaneToken(lane: string, dir = defaultDataDir()): Promise<boolean> {
  const path = tokenFilePath(lane, dir);
  try {
    await access(path);
    const result = await readLaneToken(lane, dir);
    return result.token !== null;
  } catch {
    return false;
  }
}

function createInstallId(): string {
  return `inst-${randomBytes(8).toString("hex")}`;
}

function emptyState(): StoredState {
  return {
    version: 1,
    install: createInstallId(),
    seq: 0,
    queue: [],
    agents: {},
  };
}

export class Store {
  readonly dir: string;
  state: StoredState;
  private chain: Promise<void> = Promise.resolve();
  private readonly statePath: string;

  private constructor(dir: string, state: StoredState) {
    this.dir = dir;
    this.state = state;
    this.statePath = join(dir, "state.json");
  }

  static async open(dir = defaultDataDir()): Promise<Store> {
    await mkdir(dir, { recursive: true, mode: 0o700 });
    const path = join(dir, "state.json");
    let state: StoredState;
    try {
      const parsed = JSON.parse(await readFile(path, "utf8")) as Partial<StoredState>;
      const validInstall = typeof parsed.install === "string" && parsed.install.trim() ? parsed.install.trim() : createInstallId();
      const validSeq = typeof parsed.seq === "number" && Number.isSafeInteger(parsed.seq) && parsed.seq >= 0 ? parsed.seq : 0;
      const validQueue = Array.isArray(parsed.queue) ? parsed.queue : [];
      const validAgents =
        parsed.agents && typeof parsed.agents === "object" && !Array.isArray(parsed.agents)
          ? (parsed.agents as Record<string, CachedAgentRecord>)
          : {};
      state = {
        version: 1,
        install: validInstall,
        seq: validSeq,
        queue: validQueue,
        agents: validAgents,
      };
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
        console.error("[paseo-attention-push] state file could not be read; starting fresh", error);
      }
      state = emptyState();
    }
    const store = new Store(dir, state);
    await store.save();
    return store;
  }

  nextSeq(): number {
    this.state.seq += 1;
    return this.state.seq;
  }

  enqueue(envelope: AttentionEnvelope, limits: RetrySettings, nowMs = Date.now()): { droppedExpired: number; droppedOverflow: number } {
    this.state.queue.push(envelope);
    const pruned = pruneQueue(this.state.queue, limits, nowMs);
    this.state.queue = pruned.queue;
    void this.save();
    return { droppedExpired: pruned.droppedExpired, droppedOverflow: pruned.droppedOverflow };
  }

  prune(limits: RetrySettings, nowMs = Date.now()): { droppedExpired: number; droppedOverflow: number } {
    const pruned = pruneQueue(this.state.queue, limits, nowMs);
    if (pruned.droppedExpired > 0 || pruned.droppedOverflow > 0) {
      this.state.queue = pruned.queue;
      void this.save();
    }
    return { droppedExpired: pruned.droppedExpired, droppedOverflow: pruned.droppedOverflow };
  }

  markDelivered(ids: ReadonlySet<string>): void {
    const before = this.state.queue.length;
    this.state.queue = removeDelivered(this.state.queue, ids);
    if (this.state.queue.length !== before) {
      void this.save();
    }
  }

  rememberAgent(agentId: string, record: CachedAgentRecord): void {
    this.state.agents[agentId] = record;
    const entries = Object.entries(this.state.agents);
    if (entries.length > MAX_CACHED_AGENTS) {
      entries.sort((a, b) => a[1].updatedAt.localeCompare(b[1].updatedAt));
      const keep = entries.slice(entries.length - MAX_CACHED_AGENTS);
      this.state.agents = Object.fromEntries(keep);
    }
    void this.save();
  }

  getAgent(agentId: string): CachedAgentRecord | undefined {
    return this.state.agents[agentId];
  }

  forgetAgent(agentId: string): void {
    if (agentId in this.state.agents) {
      delete this.state.agents[agentId];
      void this.save();
    }
  }

  agentsInWorkspace(workspaceId: string): Array<[string, CachedAgentRecord]> {
    return Object.entries(this.state.agents).filter(([, rec]) => rec.workspaceId === workspaceId);
  }

  forgetWorkspace(workspaceId: string): void {
    let changed = false;
    for (const [id, rec] of Object.entries(this.state.agents)) {
      if (rec.workspaceId === workspaceId) {
        delete this.state.agents[id];
        changed = true;
      }
    }
    if (changed) void this.save();
  }

  /** Serialized atomic write with mode 0600. */
  save(): Promise<void> {
    this.chain = this.chain
      .catch(() => undefined)
      .then(async () => {
        await mkdir(this.dir, { recursive: true, mode: 0o700 });
        const tmp = `${this.statePath}.${process.pid}.${randomBytes(4).toString("hex")}.tmp`;
        await writeFile(tmp, `${JSON.stringify(this.state, null, 1)}\n`, { mode: 0o600 });
        await rename(tmp, this.statePath);
      });
    return this.chain;
  }

  flush(): Promise<void> {
    return this.chain.catch(() => undefined);
  }
}
