import { randomBytes } from "node:crypto";
import { access, mkdir, readFile, rename, stat, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { LANE_PATTERN, PLUGIN_ID, type RetrySettings } from "../shared/settings.ts";
import { insertBySeq, pruneQueue, removeDelivered, type AttentionEnvelope } from "./queue.ts";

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

/**
 * An agent that this install reported with a pending permission request. The receiver keeps such a request until an
 * event of this install removes it, so the plugin keeps the agent here until a delivered event removes them all:
 * `agent.archived`, `workspace.archived` of its workspace, or a snapshot that lists it with no request. If the agent
 * is archived or gone and that event was lost, a snapshot sends it late (the archive catch-up).
 */
export interface ReportedAgentRecord {
  lane: string;
  workspaceId: string | null;
  cwd: string;
  key: string | null;
  dispatch: string | null;
  hubExecution: string | null;
  /** The seq of the latest event that reported a pending request: only a delivered event with a higher seq clears it. */
  seq: number;
}

export interface StoredState {
  version: 1;
  install: string;
  seq: number;
  queue: AttentionEnvelope[];
  agents: Record<string, CachedAgentRecord>;
  reported: Record<string, ReportedAgentRecord>;
}

const MAX_CACHED_AGENTS = 500;
const MAX_REPORTED_AGENTS = 1000;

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
    reported: {},
  };
}

function formatSaveError(error: unknown): string {
  if (error instanceof Error) {
    const code = (error as NodeJS.ErrnoException).code;
    return code ? `${code}: ${error.message}` : error.message;
  }
  return String(error);
}

export interface StoreWriteHooks {
  writeFile?: typeof writeFile;
  rename?: typeof rename;
  mkdir?: typeof mkdir;
  onSaveError?: (message: string) => void;
}

export class Store {
  readonly dir: string;
  state: StoredState;
  private chain: Promise<void> = Promise.resolve();
  private readonly statePath: string;
  private closed = false;
  private mutationGen = 0;
  private persistedGen = 0;
  private readonly fsWriteFile: typeof writeFile;
  private readonly fsRename: typeof rename;
  private readonly fsMkdir: typeof mkdir;
  private readonly onSaveError: (message: string) => void;

  private constructor(dir: string, state: StoredState, hooks: StoreWriteHooks = {}) {
    this.dir = dir;
    this.state = state;
    this.statePath = join(dir, "state.json");
    this.fsWriteFile = hooks.writeFile ?? writeFile;
    this.fsRename = hooks.rename ?? rename;
    this.fsMkdir = hooks.mkdir ?? mkdir;
    this.onSaveError =
      hooks.onSaveError ?? ((message) => console.error(`[paseo-attention-push] state save failed: ${message}`));
  }

  static async open(dir = defaultDataDir(), hooks: StoreWriteHooks = {}): Promise<Store> {
    const mk = hooks.mkdir ?? mkdir;
    await mk(dir, { recursive: true, mode: 0o700 });
    const path = join(dir, "state.json");
    let state: StoredState;
    try {
      const parsed = JSON.parse(await readFile(path, "utf8")) as Partial<StoredState>;
      const validInstall =
        typeof parsed.install === "string" && parsed.install.trim() ? parsed.install.trim() : createInstallId();
      const validSeq =
        typeof parsed.seq === "number" && Number.isSafeInteger(parsed.seq) && parsed.seq >= 0 ? parsed.seq : 0;
      const validQueue = Array.isArray(parsed.queue) ? parsed.queue : [];
      const validAgents =
        parsed.agents && typeof parsed.agents === "object" && !Array.isArray(parsed.agents)
          ? (parsed.agents as Record<string, CachedAgentRecord>)
          : {};
      const validReported =
        parsed.reported && typeof parsed.reported === "object" && !Array.isArray(parsed.reported)
          ? (parsed.reported as Record<string, ReportedAgentRecord>)
          : {};
      state = {
        version: 1,
        install: validInstall,
        seq: validSeq,
        queue: validQueue,
        agents: validAgents,
        reported: validReported,
      };
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
        console.error("[paseo-attention-push] state file could not be read; starting fresh", error);
      }
      state = emptyState();
    }
    const store = new Store(dir, state, hooks);
    await store.save();
    return store;
  }

  get isClosed(): boolean {
    return this.closed;
  }

  nextSeq(): number {
    this.state.seq += 1;
    this.mutationGen += 1;
    return this.state.seq;
  }

  enqueue(
    envelope: AttentionEnvelope,
    limits: RetrySettings,
    nowMs = Date.now(),
  ): { droppedExpired: number; droppedOverflow: number } {
    if (this.closed) {
      return { droppedExpired: 0, droppedOverflow: 0 };
    }
    insertBySeq(this.state.queue, envelope);
    const pruned = pruneQueue(this.state.queue, limits, nowMs);
    this.state.queue = pruned.queue;
    this.mutationGen += 1;
    this.saveBackground();
    return {
      droppedExpired: pruned.droppedExpired,
      droppedOverflow: pruned.droppedOverflow,
    };
  }

  prune(
    limits: RetrySettings,
    nowMs = Date.now(),
  ): { droppedExpired: number; droppedOverflow: number } {
    if (this.closed) {
      return { droppedExpired: 0, droppedOverflow: 0 };
    }
    const pruned = pruneQueue(this.state.queue, limits, nowMs);
    if (pruned.droppedExpired > 0 || pruned.droppedOverflow > 0) {
      this.state.queue = pruned.queue;
      this.mutationGen += 1;
      this.saveBackground();
    }
    return {
      droppedExpired: pruned.droppedExpired,
      droppedOverflow: pruned.droppedOverflow,
    };
  }

  markDelivered(ids: ReadonlySet<string>): void {
    if (this.closed) return;
    const before = this.state.queue.length;
    this.state.queue = removeDelivered(this.state.queue, ids);
    if (this.state.queue.length !== before) {
      this.mutationGen += 1;
      this.saveBackground();
    }
  }

  rememberAgent(agentId: string, record: CachedAgentRecord): void {
    if (this.closed) return;
    this.state.agents[agentId] = record;
    const entries = Object.entries(this.state.agents);
    if (entries.length > MAX_CACHED_AGENTS) {
      entries.sort((a, b) => a[1].updatedAt.localeCompare(b[1].updatedAt));
      const keep = entries.slice(entries.length - MAX_CACHED_AGENTS);
      this.state.agents = Object.fromEntries(keep);
    }
    this.mutationGen += 1;
    this.saveBackground();
  }

  getAgent(agentId: string): CachedAgentRecord | undefined {
    return this.state.agents[agentId];
  }

  forgetAgent(agentId: string): void {
    if (this.closed) return;
    if (agentId in this.state.agents) {
      delete this.state.agents[agentId];
      this.mutationGen += 1;
      this.saveBackground();
    }
  }

  /** Remembers that an event with this seq reported a pending request of the agent (see ReportedAgentRecord). */
  markReported(agentId: string, record: ReportedAgentRecord): void {
    if (this.closed) return;
    const previous = this.state.reported[agentId];
    this.state.reported[agentId] = { ...record, seq: Math.max(record.seq, previous?.seq ?? -1) };
    const entries = Object.entries(this.state.reported);
    if (entries.length > MAX_REPORTED_AGENTS) {
      entries.sort((a, b) => a[1].seq - b[1].seq);
      this.state.reported = Object.fromEntries(entries.slice(entries.length - MAX_REPORTED_AGENTS));
    }
    this.mutationGen += 1;
    this.saveBackground();
  }

  /** Forgets the agent when a delivered event with a higher seq than its latest report removed its requests. */
  clearReported(agentId: string, deliveredSeq: number): void {
    if (this.closed) return;
    const record = this.state.reported[agentId];
    if (record && deliveredSeq > record.seq) {
      delete this.state.reported[agentId];
      this.mutationGen += 1;
      this.saveBackground();
    }
  }

  reportedAgents(): Array<[string, ReportedAgentRecord]> {
    return Object.entries(this.state.reported);
  }

  agentsInWorkspace(workspaceId: string): Array<[string, CachedAgentRecord]> {
    return Object.entries(this.state.agents).filter(([, rec]) => rec.workspaceId === workspaceId);
  }

  forgetWorkspace(workspaceId: string): void {
    if (this.closed) return;
    let changed = false;
    for (const [id, rec] of Object.entries(this.state.agents)) {
      if (rec.workspaceId === workspaceId) {
        delete this.state.agents[id];
        changed = true;
      }
    }
    if (changed) {
      this.mutationGen += 1;
      this.saveBackground();
    }
  }

  private saveBackground(): void {
    this.save().catch((error) => {
      this.onSaveError(formatSaveError(error));
    });
  }

  /** Serialized atomic write with mode 0600. No-op after close(). */
  save(): Promise<void> {
    if (this.closed) return Promise.resolve();
    const next = this.chain
      .catch(() => undefined)
      .then(async () => {
        if (this.closed) return;
        await this.fsMkdir(this.dir, { recursive: true, mode: 0o700 });
        if (this.closed) return;
        const snapshotGen = this.mutationGen;
        const payload = `${JSON.stringify(this.state, null, 1)}\n`;
        const tmp = `${this.statePath}.${process.pid}.${randomBytes(4).toString("hex")}.tmp`;
        await this.fsWriteFile(tmp, payload, { mode: 0o600 });
        if (this.closed) return;
        await this.fsRename(tmp, this.statePath);
        this.persistedGen = Math.max(this.persistedGen, snapshotGen);
      });
    this.chain = next.catch(() => undefined);
    return next;
  }

  /** Ensures every mutation up to this point (including seq) is durably written before returning. */
  async persistNow(): Promise<void> {
    if (this.closed) return;
    const targetGen = this.mutationGen;
    if (this.persistedGen >= targetGen) {
      await this.chain;
      return;
    }
    while (!this.closed && this.persistedGen < targetGen) {
      await this.save();
    }
  }

  flush(): Promise<void> {
    return this.chain.catch(() => undefined);
  }

  /** Flushes in-flight writes, then disables all further writes from this Store instance. */
  async close(): Promise<void> {
    if (this.closed) return;
    if (this.persistedGen < this.mutationGen) {
      await this.save().catch((error) => {
        this.onSaveError(formatSaveError(error));
      });
    } else {
      await this.flush();
    }
    this.closed = true;
  }
}
