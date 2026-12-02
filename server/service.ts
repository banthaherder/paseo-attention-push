import { randomUUID } from "node:crypto";
import type {
  PluginHandlerContext,
  PluginHookAgent,
  PluginHookWorkspace,
  PluginSettings,
  PluginSettingsState,
  PluginTurnOutcome,
} from "@getpaseo/plugin/server";
import type { PluginStatus } from "../shared/contracts.ts";
import {
  DEFAULT_SETTINGS,
  type AttentionEventKind,
  type AttentionPushSettings,
  type AttentionPushSettingsSchema,
  type TurnStarter,
} from "../shared/settings.ts";
import { findLatestCorrelation, parseMessageHeaders, parseTurnFooter, type CorrelationMatch } from "./correlation.ts";
import { postEventsBatch } from "./http.ts";
import { inspectAgentViaCli, isAgentNotFoundError, listAgentsViaCli } from "./paseo-cli.ts";
import {
  backoffDelayMs,
  hasUnsentSnapshot,
  MAX_BATCH_SIZE,
  selectLaneBatch,
  type AttentionEnvelope,
  type EventAgentRef,
} from "./queue.ts";
import {
  sanitizeAgentStatus,
  sanitizeBehavior,
  sanitizeIdentifier,
  sanitizeOutcome,
  sanitizePermissionDetail,
  sanitizeRequestId,
  sanitizeText,
  sanitizeTurnId,
  type PermissionSummaryInput,
  type SanitizedPermissionDetail,
} from "./redaction.ts";
import { configuredLanes, matchRoute, outboundCwd } from "./routes.ts";
import { readLaneToken, tokenFilePath, type ReportedAgentRecord, type Store } from "./store.ts";

type PaseoApi = PluginHandlerContext["paseo"];
type SettingsHandle = PluginSettings<typeof AttentionPushSettingsSchema>;

export interface ServiceDeps {
  now: () => number;
  postBatch: typeof postEventsBatch;
  readToken: typeof readLaneToken;
  listAgentsCli: typeof listAgentsViaCli;
  inspectAgentCli: typeof inspectAgentViaCli;
  backoffMs: (attempts: number) => number;
  startupDelayMs: number;
}

const DEFAULT_DEPS: ServiceDeps = {
  now: () => Date.now(),
  postBatch: postEventsBatch,
  readToken: readLaneToken,
  listAgentsCli: listAgentsViaCli,
  inspectAgentCli: inspectAgentViaCli,
  backoffMs: backoffDelayMs,
  startupDelayMs: 600,
};

interface LaneDeliveryState {
  attempts: number;
  timer: ReturnType<typeof setTimeout> | null;
  inFlight: boolean;
  disconnected: boolean;
  lastDeliveryAt: string | null;
  lastError: string | null;
  warnedMissingToken: boolean;
  warnedInsecureToken: boolean;
  batchLimit: number;
}

interface ResolvedScope {
  lane: string;
  key: string | null;
  dispatch: string | null;
  hubExecution: string | null;
}

interface ReservedSlot {
  seq: number;
  at: string;
}

interface SnapshotAgentEntry {
  id: string;
  workspaceId: string | null;
  key?: string;
  dispatch?: string;
  status: string;
  pending: string[];
  pendingDetails?: SanitizedPermissionDetail[];
}

type TimelinePage = {
  entries?: Array<{
    turnId?: string | null;
    item?: { type?: string; text?: string; name?: string };
  }>;
};

/** An archive catch-up older than this uses the lookup time: the queue drops events older than `retry.maxAgeHours`. */
const CATCH_UP_MAX_AGE_MS = 48 * 3_600_000;

type AgentListPage = {
  entries: Array<{
    agent: {
      id: string;
      cwd?: string | null;
      status?: string | null;
      archivedAt?: string | null;
      background?: boolean | null;
      workspaceId?: string | null;
    };
  }>;
  pageInfo?: { nextCursor?: string | null; hasMore?: boolean } | null;
};

type AgentRefSnapshot = {
  id: string;
  cwd?: string | null;
  status?: string | null;
  archivedAt?: string | null;
  background?: boolean | null;
  workspaceId?: string | null;
  pendingPermissions?: Array<PermissionSummaryInput & { id: string }>;
};

/**
 * Matches only errors that indicate the cached PaseoApi handle or its daemon transport is dead,
 * never ordinary domain or RPC errors (including messages mentioning a closed agent/workspace).
 */
export function isDeadApiError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error);
  return (
    /\b(?:paseo\s+api|daemon\s+client|client|api|handle|transport|connection)\s+(?:is\s+)?(?:disposed|destroyed)\b/i.test(
      message,
    ) ||
    /\b(?:daemon\s+client|client|transport|connection|socket|channel|rpc)\s+(?:is\s+)?closed\b/i.test(message) ||
    /\b(?:transport\s+not\s+connected|connection\s+lost|client_closed|transport_closed)\b/i.test(message) ||
    /\b(?:paseo\s+api|daemon\s+client|connection|transport)\s+(?:is\s+)?disconnected\b/i.test(message)
  );
}

export class AttentionPushService {
  private readonly store: Store;
  private readonly settingsHandle: SettingsHandle;
  private readonly deps: ServiceDeps;

  private settings: AttentionPushSettings = DEFAULT_SETTINGS;
  private settingsLoaded = false;
  private settingsReady: Promise<void> = Promise.resolve();
  private unsubSettings: (() => void) | null = null;
  private paseo: PaseoApi | null = null;
  private stopped = false;
  private readonly stopController = new AbortController();
  private snapshotTimer: ReturnType<typeof setInterval> | null = null;
  private startupTimer: ReturnType<typeof setTimeout> | null = null;
  private startupSnapshotInFlightOrDoneWithApi = false;
  private lastSnapshotAt: string | null = null;
  private readonly lanes = new Map<string, LaneDeliveryState>();
  private readonly catchUpInFlight = new Set<string>();

  constructor(store: Store, settingsHandle: SettingsHandle, deps: Partial<ServiceDeps> = {}) {
    this.store = store;
    this.settingsHandle = settingsHandle;
    this.deps = { ...DEFAULT_DEPS, ...deps };
  }

  get isPaseoAttached(): boolean {
    return this.paseo !== null;
  }

  start(): void {
    const applyState = (state: PluginSettingsState<typeof AttentionPushSettingsSchema>) => {
      this.settingsLoaded = true;
      if (state.status === "ready") {
        this.settings = state.values;
      } else {
        console.warn(`[paseo-attention-push] settings invalid (${state.error}); keeping safe defaults`);
        this.settings = DEFAULT_SETTINGS;
      }
      this.reconfigureTimers();
      this.scheduleAllQueuedLanes(true);
    };

    this.settingsReady = this.settingsHandle
      .read()
      .then((state) => {
        if (this.stopped) return;
        applyState(state);
        if (this.isActive()) {
          // Wait briefly so a connected client attach RPC can deliver PaseoApi before the start snapshot.
          this.startupTimer = setTimeout(() => {
            this.startupTimer = null;
            if (!this.stopped && this.isActive()) {
              void this.takeSnapshot("start");
            }
          }, this.deps.startupDelayMs);
        }
      })
      .catch((error: unknown) => {
        this.settingsLoaded = true;
        console.error("[paseo-attention-push] failed to read settings", error);
      });

    this.unsubSettings = this.settingsHandle.subscribe((state) => {
      if (this.stopped) return;
      const wasActive = this.isActive();
      applyState(state);
      if (!wasActive && this.isActive()) {
        void this.takeSnapshot("enabled");
      }
    });
  }

  attach(paseo: PaseoApi): void {
    if (this.stopped) return;
    const wasNull = this.paseo === null;
    this.paseo = paseo;
    if (wasNull && this.startupTimer) {
      clearTimeout(this.startupTimer);
      this.startupTimer = null;
    }
    if (!this.startupSnapshotInFlightOrDoneWithApi) {
      this.startupSnapshotInFlightOrDoneWithApi = true;
      void this.settingsReady.then(() => {
        if (!this.stopped && this.isActive() && this.paseo) {
          void this.takeSnapshot("start");
        } else {
          this.startupSnapshotInFlightOrDoneWithApi = false;
        }
      });
    }
  }

  private dropPaseoApi(api: PaseoApi, reason: unknown): void {
    if (this.paseo !== api) return;
    this.paseo = null;
    this.startupSnapshotInFlightOrDoneWithApi = false;
    console.warn(
      `[paseo-attention-push] dropped stale PaseoApi (${reason instanceof Error ? reason.message : String(reason)})`,
    );
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.stopController.abort();
    if (this.startupTimer) {
      clearTimeout(this.startupTimer);
      this.startupTimer = null;
    }
    if (this.snapshotTimer) {
      clearInterval(this.snapshotTimer);
      this.snapshotTimer = null;
    }
    if (this.unsubSettings) {
      this.unsubSettings();
      this.unsubSettings = null;
    }
    for (const laneState of this.lanes.values()) {
      if (laneState.timer) {
        clearTimeout(laneState.timer);
        laneState.timer = null;
      }
    }
    await this.store.close();
  }

  private isActive(): boolean {
    return Boolean(this.settings.enabled && this.settings.endpoint.trim());
  }

  private nowIso(): string {
    return new Date(this.deps.now()).toISOString();
  }

  /**
   * Reserves seq and timestamp synchronously at hook entry (before any await) so concurrent
   * fire-and-forget hooks and snapshots always receive monotonic seq values in arrival order.
   */
  private reserveEventSlot(
    kind: AttentionEventKind,
    agent?: Pick<PluginHookAgent, "cwd" | "background">,
  ): ReservedSlot | null {
    if (this.stopped || this.store.isClosed) return null;
    if (this.settingsLoaded) {
      if (!this.isActive() || !this.settings.events[kind]) return null;
      if (agent) {
        if (agent.background && !this.settings.includeBackground) return null;
        if (!matchRoute(agent.cwd, this.settings.routes)) return null;
      }
    }
    return { seq: this.store.nextSeq(), at: this.nowIso() };
  }

  private reconfigureTimers(): void {
    if (this.snapshotTimer) {
      clearInterval(this.snapshotTimer);
      this.snapshotTimer = null;
    }
    if (this.stopped || !this.isActive() || !this.settings.events.snapshot) return;
    const everySec = this.settings.snapshotEverySec;
    if (everySec <= 0) return;
    this.snapshotTimer = setInterval(() => {
      if (!this.stopped && this.isActive()) {
        void this.takeSnapshot("periodic");
      }
    }, everySec * 1000);
  }

  private laneState(lane: string): LaneDeliveryState {
    let state = this.lanes.get(lane);
    if (!state) {
      state = {
        attempts: 0,
        timer: null,
        inFlight: false,
        disconnected: false,
        lastDeliveryAt: null,
        lastError: null,
        warnedMissingToken: false,
        warnedInsecureToken: false,
        batchLimit: MAX_BATCH_SIZE,
      };
      this.lanes.set(lane, state);
    }
    return state;
  }

  async getStatus(): Promise<PluginStatus> {
    await this.settingsReady;
    const lanes = new Set<string>(configuredLanes(this.settings.routes));
    for (const item of this.store.state.queue) lanes.add(item.lane);

    const laneStatuses = await Promise.all(
      [...lanes].sort().map(async (lane) => {
        const state = this.lanes.get(lane);
        let tokenPath = "";
        let hasToken = false;
        try {
          tokenPath = tokenFilePath(lane, this.store.dir);
          const read = await this.deps.readToken(lane, this.store.dir);
          hasToken = read.token !== null;
        } catch {
          hasToken = false;
        }
        return {
          lane,
          tokenPath,
          hasToken,
          queued: this.store.state.queue.filter((e) => e.lane === lane).length,
          lastDeliveryAt: state?.lastDeliveryAt ?? null,
          lastError: state?.lastError ?? null,
        };
      }),
    );

    return {
      install: this.store.state.install,
      seq: this.store.state.seq,
      enabled: this.settings.enabled,
      endpoint: this.settings.endpoint,
      queueLength: this.store.state.queue.length,
      lastSnapshotAt: this.lastSnapshotAt,
      paseoAttached: this.paseo !== null,
      lanes: laneStatuses,
    };
  }

  // ---------------------------------------------------------------- hook handlers

  /**
   * A turn starts. Sends `turn.started` with what sent the message that started it (`startedBy`) and that message's own
   * Dispatch line, so the receiver can tell a turn that it sent from one that started elsewhere (a message typed in
   * Paseo, another agent, a run it did not send). Never sends the message text.
   */
  async onTurnBefore(agent: PluginHookAgent, turnId: string | null, paseo: PaseoApi): Promise<void> {
    this.attach(paseo);
    const slot = this.reserveEventSlot("turn.started", agent);
    await this.settingsReady;
    if (this.stopped || !this.isActive()) return;
    // Populate correlation cache early so permission and archive hooks always have it.
    const scope = await this.resolveAgentScope(agent, paseo, true);
    if (!slot || !scope || this.stopped || !this.settings.events["turn.started"]) return;

    const start = await this.readTurnStart(paseo, agent.id, turnId);
    if (this.stopped) return;
    this.enqueueEvent({
      seq: slot.seq,
      at: slot.at,
      lane: scope.lane,
      kind: "turn.started",
      scope,
      agent: toAgentRef(agent),
      data: {
        turnId: sanitizeTurnId(turnId, this.settings.redactPatterns),
        startedBy: start.startedBy,
        ...(start.dispatch ? { dispatch: start.dispatch } : {}),
      },
    });
  }

  async onPermissionBefore(
    agent: PluginHookAgent,
    request: PermissionSummaryInput & { id: string },
    paseo: PaseoApi,
  ): Promise<void> {
    this.attach(paseo);
    const slot = this.reserveEventSlot("permission.requested", agent);
    if (!slot) return;

    await this.settingsReady;
    if (this.stopped || !this.isActive() || !this.settings.events["permission.requested"]) return;
    const scope = await this.resolveAgentScope(agent, paseo, true);
    if (!scope || this.stopped) return;

    const detail = sanitizePermissionDetail(request, {
      summaryMaxChars: this.settings.summaryMaxChars,
      redactPatterns: this.settings.redactPatterns,
    });
    this.enqueueEvent({
      seq: slot.seq,
      at: slot.at,
      lane: scope.lane,
      kind: "permission.requested",
      scope,
      agent: toAgentRef(agent),
      data: {
        requestId: detail.requestId,
        kind: detail.kind,
        tool: detail.tool,
        summary: detail.summary,
      },
    });
  }

  async onPermissionAfter(
    agent: PluginHookAgent,
    requestId: string,
    behavior: string,
    paseo: PaseoApi,
  ): Promise<void> {
    this.attach(paseo);
    const slot = this.reserveEventSlot("permission.resolved", agent);
    if (!slot) return;

    await this.settingsReady;
    if (this.stopped || !this.isActive() || !this.settings.events["permission.resolved"]) return;
    const scope = await this.resolveAgentScope(agent, paseo, true);
    if (!scope || this.stopped) return;

    this.enqueueEvent({
      seq: slot.seq,
      at: slot.at,
      lane: scope.lane,
      kind: "permission.resolved",
      scope,
      agent: toAgentRef(agent),
      data: {
        requestId: sanitizeRequestId(requestId, this.settings.redactPatterns),
        behavior: sanitizeBehavior(behavior),
      },
    });
  }

  async onTurnAfter(
    agent: PluginHookAgent,
    turnId: string | null,
    outcome: PluginTurnOutcome,
    paseo: PaseoApi,
  ): Promise<void> {
    this.attach(paseo);
    const slot = this.reserveEventSlot("turn.finished", agent);
    if (!slot) return;

    await this.settingsReady;
    if (this.stopped || !this.isActive() || !this.settings.events["turn.finished"]) return;
    const scope = await this.resolveAgentScope(agent, paseo, true);
    if (!scope || this.stopped) return;

    const data: Record<string, unknown> = {
      turnId: sanitizeTurnId(turnId, this.settings.redactPatterns),
      outcome: sanitizeOutcome(outcome.kind),
    };

    if (turnId) {
      const footer = await this.readTurnFooter(paseo, agent.id, turnId);
      const safeStatus = sanitizeIdentifier(footer.status, "", this.settings.redactPatterns).toLowerCase();
      if (safeStatus) data.status = safeStatus;
      if (footer.needsYou) {
        const cleaned = sanitizeText(footer.needsYou, {
          summaryMaxChars: this.settings.summaryMaxChars,
          redactPatterns: this.settings.redactPatterns,
        });
        if (cleaned) data.needsYou = cleaned;
      }
    }

    if (this.stopped) return;
    this.enqueueEvent({
      seq: slot.seq,
      at: slot.at,
      lane: scope.lane,
      kind: "turn.finished",
      scope,
      agent: toAgentRef(agent),
      data,
    });
  }

  async onAgentArchiveAfter(
    agent: PluginHookAgent,
    archivedAt: string,
    paseo: PaseoApi,
  ): Promise<void> {
    this.attach(paseo);
    const slot = this.reserveEventSlot("agent.archived", agent);

    await this.settingsReady;
    if (this.stopped) return;
    if (!slot || !this.isActive() || !this.settings.events["agent.archived"]) {
      this.store.forgetAgent(agent.id);
      return;
    }
    const scope = await this.resolveAgentScope(agent, paseo, false);
    this.store.forgetAgent(agent.id);
    if (!scope || this.stopped) return;

    this.enqueueEvent({
      seq: slot.seq,
      at: slot.at,
      lane: scope.lane,
      kind: "agent.archived",
      scope,
      agent: toAgentRef(agent),
      data: { archivedAt },
    });
  }

  async onWorkspaceArchiveAfter(workspace: PluginHookWorkspace, paseo: PaseoApi): Promise<void> {
    this.attach(paseo);
    const slot = this.reserveEventSlot("workspace.archived", {
      cwd: workspace.cwd,
      background: false,
    });

    await this.settingsReady;
    if (this.stopped) return;
    const trackedInWorkspace = this.store.agentsInWorkspace(workspace.id);
    this.store.forgetWorkspace(workspace.id);
    if (!slot || !this.isActive() || !this.settings.events["workspace.archived"]) return;

    const route = matchRoute(workspace.cwd, this.settings.routes);
    if (!route) return;
    if (this.settings.hubAgentsOnly && trackedInWorkspace.length === 0) return;

    this.enqueueEvent({
      seq: slot.seq,
      at: slot.at,
      lane: route.lane,
      kind: "workspace.archived",
      agent: {
        id: "",
        workspaceId: workspace.id,
        cwd: workspace.cwd,
      },
      data: {
        workspaceId: workspace.id,
        archivedAt: workspace.archivedAt,
      },
    });
  }

  // ---------------------------------------------------------------- scope & timeline reads

  private async readTimelineCorrelation(paseo: PaseoApi, agentId: string): Promise<CorrelationMatch | null> {
    try {
      const page = (await paseo.agents.ref(agentId).timeline.refetch({
        direction: "tail",
        limit: 40,
      })) as TimelinePage;
      const userMessages = (page.entries ?? [])
        .filter((entry) => entry.item?.type === "user_message" && typeof entry.item.text === "string")
        .map((entry) => entry.item!.text!);
      return findLatestCorrelation(userMessages, this.settings.correlation);
    } catch (error) {
      if (isDeadApiError(error)) this.dropPaseoApi(paseo, error);
      return null;
    }
  }

  private async readTurnFooter(
    paseo: PaseoApi,
    agentId: string,
    turnId: string,
  ): Promise<{ status?: string; needsYou?: string }> {
    try {
      const page = (await paseo.agents.ref(agentId).timeline.refetch({
        direction: "tail",
        limit: 1,
        wholeTurns: true,
      })) as TimelinePage;
      const entries = (page.entries ?? []).filter((entry) => entry.turnId === turnId);
      let lastAssistantText = "";
      for (const entry of entries) {
        if (entry.item?.type === "assistant_message" && typeof entry.item.text === "string") {
          lastAssistantText = entry.item.text;
        }
      }
      return lastAssistantText ? parseTurnFooter(lastAssistantText) : {};
    } catch (error) {
      if (isDeadApiError(error)) this.dropPaseoApi(paseo, error);
      return {};
    }
  }

  /**
   * The message that started the turn is the timeline entry with the same `turnId`: a `user_message` (with the Hub
   * header lines when Hub sent it) or an `agent_message` tool call (another agent sent it). Only header values that pass
   * the correlation patterns leave the plugin.
   */
  private async readTurnStart(
    paseo: PaseoApi,
    agentId: string,
    turnId: string | null,
  ): Promise<{ startedBy: TurnStarter; dispatch: string | null }> {
    if (!turnId) return { startedBy: "unknown", dispatch: null };
    try {
      const page = (await paseo.agents.ref(agentId).timeline.refetch({
        direction: "tail",
        limit: 1,
        wholeTurns: true,
      })) as TimelinePage;
      const entries = (page.entries ?? []).filter((entry) => entry.turnId === turnId);
      const message = entries.find((entry) => entry.item?.type === "user_message" && typeof entry.item.text === "string");
      if (message) {
        const headers = parseMessageHeaders(message.item!.text!, this.settings.correlation);
        return headers.hubExecution ? { startedBy: "hub", dispatch: headers.dispatch } : { startedBy: "user", dispatch: null };
      }
      if (entries.some((entry) => entry.item?.type === "tool_call" && entry.item.name === "agent_message")) {
        return { startedBy: "agent", dispatch: null };
      }
      return { startedBy: "unknown", dispatch: null };
    } catch (error) {
      if (isDeadApiError(error)) this.dropPaseoApi(paseo, error);
      return { startedBy: "unknown", dispatch: null };
    }
  }

  private async resolveAgentScope(
    agent: Pick<PluginHookAgent, "id" | "cwd" | "workspaceId" | "background">,
    paseo: PaseoApi | null,
    preferFreshTimeline: boolean,
  ): Promise<ResolvedScope | null> {
    if (agent.background && !this.settings.includeBackground) return null;
    const route = matchRoute(agent.cwd, this.settings.routes);
    if (!route) return null;

    const cached = this.store.getAgent(agent.id);
    let fresh: CorrelationMatch | null = null;
    if (paseo && (preferFreshTimeline || !cached)) {
      fresh = await this.readTimelineCorrelation(paseo, agent.id);
    }

    const key = fresh?.key ?? cached?.key ?? null;
    const dispatch = fresh?.dispatch ?? cached?.dispatch ?? null;
    const hubExecution = fresh?.hubExecution ?? cached?.hubExecution ?? null;

    if (this.settings.hubAgentsOnly && (!hubExecution || !key)) {
      return null;
    }

    if (!this.stopped) {
      this.store.rememberAgent(agent.id, {
        lane: route.lane,
        cwd: agent.cwd,
        workspaceId: agent.workspaceId ?? null,
        key,
        dispatch,
        hubExecution,
        background: Boolean(agent.background),
        updatedAt: this.nowIso(),
      });
    }

    return {
      lane: route.lane,
      key,
      dispatch,
      hubExecution,
    };
  }

  // ---------------------------------------------------------------- snapshots

  /**
   * While a lane is offline and already holds an unsent snapshot, a periodic snapshot adds nothing: the reconnect
   * snapshot brings the current state. Limiting snapshots here, at the source, means the queue never has to drop one,
   * so the receiver always sees every snapshot the plugin made.
   */
  /** The agent reference an event carries: the folder per the `agentCwd` setting (state inside the plugin keeps the full path). */
  private outboundAgent(agent: EventAgentRef): EventAgentRef {
    const { cwd, ...rest } = agent;
    const sent = outboundCwd(cwd, this.settings.agentCwd, this.settings.routes);
    return sent === undefined ? rest : { ...rest, cwd: sent };
  }

  private skipPeriodicSnapshot(reason: string, lane: string): boolean {
    return reason === "periodic" && this.laneState(lane).disconnected && hasUnsentSnapshot(this.store.state.queue, lane);
  }

  async takeSnapshot(reason: string, onlyLane?: string): Promise<number> {
    if (this.stopped || this.store.isClosed) return 0;

    // Reserve snapshot seq(s) synchronously BEFORE any await / agent read so any hook that fires
    // while this snapshot reads agents receives a strictly higher seq and cannot be erased by it.
    const snapshotAt = this.nowIso();
    let reservedByLane: Map<string, number> | null = null;
    let preWaitSeq: number | null = null;

    if (this.settingsLoaded) {
      if (!this.isActive() || !this.settings.events.snapshot) return 0;
      const lanesNow = (onlyLane ? [onlyLane] : configuredLanes(this.settings.routes)).filter(
        (lane) => !this.skipPeriodicSnapshot(reason, lane),
      );
      if (lanesNow.length === 0) return 0;
      reservedByLane = new Map(lanesNow.map((lane) => [lane, this.store.nextSeq()]));
    } else {
      preWaitSeq = this.store.nextSeq();
    }

    await this.settingsReady;
    if (this.stopped || !this.isActive() || !this.settings.events.snapshot) return 0;

    const targetLanes = reservedByLane
      ? [...reservedByLane.keys()]
      : (onlyLane ? [onlyLane] : configuredLanes(this.settings.routes)).filter(
          (lane) => !this.skipPeriodicSnapshot(reason, lane),
        );
    if (targetLanes.length === 0) return 0;
    if (!reservedByLane) {
      reservedByLane = new Map(
        targetLanes.map((lane, index) => [
          lane,
          index === 0 && preWaitSeq !== null ? preWaitSeq : this.store.nextSeq(),
        ]),
      );
    }

    const targetSet = new Set(targetLanes);
    const byLane = new Map<string, SnapshotAgentEntry[]>();
    for (const lane of targetLanes) byLane.set(lane, []);
    const liveIds = new Set<string>();

    let collected = false;
    let usedApi = false;
    const api = this.paseo;
    if (api) {
      const apiOutcome = await this.collectSnapshotViaApi(api, targetSet, byLane, liveIds);
      if (apiOutcome === "ok") {
        collected = true;
        usedApi = true;
      } else if (apiOutcome === "api-dead") {
        // Drop dead PaseoApi and fall back immediately to CLI for this snapshot.
        for (const lane of targetLanes) byLane.set(lane, []);
        liveIds.clear();
        collected = await this.collectSnapshotViaCli(targetSet, byLane, liveIds);
      }
    } else {
      collected = await this.collectSnapshotViaCli(targetSet, byLane, liveIds);
    }

    if (this.stopped) return 0;
    if (!collected) {
      console.warn(`[paseo-attention-push] skipped ${reason} snapshot because agent listing failed`);
      return 0;
    }
    if (usedApi) {
      this.startupSnapshotInFlightOrDoneWithApi = true;
    } else if (reason === "start") {
      this.startupSnapshotInFlightOrDoneWithApi = false;
    }

    this.lastSnapshotAt = this.nowIso();
    let queued = 0;
    for (const lane of targetLanes) {
      const seq = reservedByLane.get(lane)!;
      this.enqueueEvent({
        seq,
        at: snapshotAt,
        lane,
        kind: "snapshot",
        data: {
          agents: byLane.get(lane) ?? [],
        },
      });
      queued += 1;
    }
    console.log(`[paseo-attention-push] queued ${reason} snapshot for ${targetLanes.join(", ")}`);
    await this.catchUpArchives(targetSet, liveIds, usedApi ? api : null);
    return queued;
  }

  /**
   * The archive catch-up. Each agent that this install reported with a pending request and that the listing no longer
   * shows is looked up on its own. When it is archived or gone, the plugin sends the `agent.archived` event that the
   * receiver did not get (a lost hook, a disabled plugin, a full queue). Its seq is reserved before the lookup, so it
   * can only remove older requests. A failed lookup sends nothing; the next snapshot tries again.
   */
  private async catchUpArchives(lanes: ReadonlySet<string>, liveIds: ReadonlySet<string>, api: PaseoApi | null): Promise<void> {
    const queuedArchives = new Set(
      this.store.state.queue.filter((e) => e.kind === "agent.archived" && e.agent?.id).map((e) => e.agent!.id),
    );
    const missing = this.store
      .reportedAgents()
      .filter(([id, rec]) => lanes.has(rec.lane) && !liveIds.has(id) && !queuedArchives.has(id) && !this.catchUpInFlight.has(id));
    for (const [id, rec] of missing) {
      if (this.stopped || this.store.isClosed || !this.isActive() || !this.settings.events["agent.archived"]) return;
      this.catchUpInFlight.add(id);
      try {
        const seq = this.store.nextSeq();
        const found = await this.lookUpArchive(id, api);
        if (this.stopped || found === "live" || found === "unknown") continue;
        this.enqueueCatchUp(id, rec, seq, found === "gone" ? null : found.archivedAt);
      } finally {
        this.catchUpInFlight.delete(id);
      }
    }
  }

  private async lookUpArchive(
    agentId: string,
    api: PaseoApi | null,
  ): Promise<"live" | "gone" | "unknown" | { archivedAt: string | null }> {
    if (api) {
      try {
        const result = await api.agents.ref(agentId).refresh();
        if (!result) return "gone";
        return result.agent.archivedAt ? { archivedAt: String(result.agent.archivedAt) } : "live";
      } catch (error) {
        if (isDeadApiError(error)) this.dropPaseoApi(api, error);
        return "unknown";
      }
    }
    try {
      const inspected = await this.deps.inspectAgentCli(agentId, this.stopController.signal);
      if (!inspected) return "unknown";
      return inspected.archived ? { archivedAt: inspected.archivedAt } : "live";
    } catch (error) {
      return isAgentNotFoundError(error) ? "gone" : "unknown";
    }
  }

  private enqueueCatchUp(agentId: string, rec: ReportedAgentRecord, seq: number, archivedAt: string | null): void {
    const nowMs = this.deps.now();
    const archivedMs = archivedAt ? Date.parse(archivedAt) : Number.NaN;
    // The event time is the archive time when known (the receiver ends the wait there), else the lookup time.
    const usable = Number.isFinite(archivedMs) && archivedMs <= nowMs && nowMs - archivedMs <= CATCH_UP_MAX_AGE_MS;
    const at = usable ? new Date(archivedMs).toISOString() : this.nowIso();
    console.log(`[paseo-attention-push] archive catch-up for an agent in lane ${rec.lane} (seq ${seq})`);
    this.enqueueEvent({
      seq,
      at,
      lane: rec.lane,
      kind: "agent.archived",
      scope: { lane: rec.lane, key: rec.key, dispatch: rec.dispatch, hubExecution: rec.hubExecution },
      agent: { id: agentId, workspaceId: rec.workspaceId, cwd: rec.cwd },
      data: { archivedAt: at },
    });
  }

  private async collectSnapshotViaApi(
    paseo: PaseoApi,
    targetLanes: ReadonlySet<string>,
    byLane: Map<string, SnapshotAgentEntry[]>,
    liveIds: Set<string>,
  ): Promise<"ok" | "api-dead" | "failed"> {
    const candidates: AgentListPage["entries"] = [];
    let cursor: string | undefined;
    try {
      for (let pageIndex = 0; pageIndex < 20; pageIndex += 1) {
        const result = (await paseo.agents.list({
          page: cursor ? { limit: 200, cursor } : { limit: 200 },
          includeBackground: this.settings.includeBackground,
          filter: {
            includeArchived: false,
            includeBackground: this.settings.includeBackground,
          },
        })) as AgentListPage;
        candidates.push(...result.entries);
        if (!result.pageInfo?.hasMore || !result.pageInfo.nextCursor) break;
        cursor = result.pageInfo.nextCursor;
      }
    } catch (error) {
      if (isDeadApiError(error)) {
        this.dropPaseoApi(paseo, error);
        return "api-dead";
      }
      return "failed";
    }

    const redactionOpts = {
      summaryMaxChars: this.settings.summaryMaxChars,
      redactPatterns: this.settings.redactPatterns,
    };

    for (const { agent } of candidates) {
      if (!agent.archivedAt) liveIds.add(agent.id);
    }
    for (const { agent } of candidates) {
      if (this.stopped) return "failed";
      if (agent.archivedAt) continue;
      if (agent.background && !this.settings.includeBackground) continue;
      const route = matchRoute(agent.cwd, this.settings.routes);
      if (!route || !targetLanes.has(route.lane)) continue;

      let snap: AgentRefSnapshot | null = null;
      try {
        const ref = paseo.agents.ref(agent.id);
        await ref.refresh();
        snap = ref.current() as AgentRefSnapshot | null;
      } catch (error) {
        if (isDeadApiError(error)) {
          this.dropPaseoApi(paseo, error);
          return "api-dead";
        }
        // Spec 4.2: omit agents we failed to read so the server keeps their existing pending state.
        continue;
      }
      if (!snap || snap.archivedAt) continue;

      const scope = await this.resolveAgentScope(
        {
          id: snap.id,
          cwd: snap.cwd ?? agent.cwd ?? "",
          workspaceId: snap.workspaceId ?? agent.workspaceId ?? null,
          background: Boolean(snap.background ?? agent.background),
        },
        paseo,
        true,
      );
      if (!scope) continue;

      const pendingRaw = Array.isArray(snap.pendingPermissions) ? snap.pendingPermissions : [];
      const pendingDetails = pendingRaw
        .map((p) => sanitizePermissionDetail(p, redactionOpts))
        .filter((d) => Boolean(d.requestId));
      const pending = pendingDetails.map((d) => d.requestId);

      byLane.get(scope.lane)?.push({
        id: snap.id,
        workspaceId: snap.workspaceId ?? agent.workspaceId ?? null,
        ...(scope.key ? { key: scope.key } : {}),
        ...(scope.dispatch ? { dispatch: scope.dispatch } : {}),
        status: sanitizeAgentStatus(snap.status),
        pending,
        ...(pendingDetails.length ? { pendingDetails } : {}),
      });
    }
    return "ok";
  }

  private async collectSnapshotViaCli(
    targetLanes: ReadonlySet<string>,
    byLane: Map<string, SnapshotAgentEntry[]>,
    liveIds: Set<string>,
  ): Promise<boolean> {
    let listed;
    try {
      listed = await this.deps.listAgentsCli(this.settings.includeBackground, this.stopController.signal);
    } catch (error) {
      console.warn(
        `[paseo-attention-push] CLI fallback snapshot unavailable (${error instanceof Error ? error.message : String(error)})`,
      );
      return false;
    }

    const redactionOpts = {
      summaryMaxChars: this.settings.summaryMaxChars,
      redactPatterns: this.settings.redactPatterns,
    };

    for (const item of listed) liveIds.add(item.id);
    for (const item of listed) {
      if (this.stopped) return false;
      if (item.background && !this.settings.includeBackground) continue;
      const route = matchRoute(item.cwd, this.settings.routes);
      if (!route || !targetLanes.has(route.lane)) continue;

      let inspected;
      try {
        inspected = await this.deps.inspectAgentCli(item.id, this.stopController.signal);
      } catch {
        continue;
      }
      if (!inspected || inspected.archived) continue;

      const cached = this.store.getAgent(item.id);
      const key = cached?.key ?? null;
      const dispatch = cached?.dispatch ?? null;
      const hubExecution = cached?.hubExecution ?? null;
      if (this.settings.hubAgentsOnly && (!hubExecution || !key)) continue;

      const pendingDetails = inspected.pendingPermissions
        .map((p) => sanitizePermissionDetail(p, redactionOpts))
        .filter((d) => Boolean(d.requestId));
      const pending = pendingDetails.map((d) => d.requestId);

      byLane.get(route.lane)?.push({
        id: inspected.id,
        workspaceId: item.workspaceId ?? cached?.workspaceId ?? null,
        ...(key ? { key } : {}),
        ...(dispatch ? { dispatch } : {}),
        status: sanitizeAgentStatus(inspected.status),
        pending,
        ...(pendingDetails.length ? { pendingDetails } : {}),
      });
    }
    return true;
  }

  // ---------------------------------------------------------------- queueing & delivery

  private enqueueEvent(input: {
    seq: number;
    at: string;
    lane: string;
    kind: AttentionEventKind;
    scope?: ResolvedScope;
    agent?: EventAgentRef;
    data: Record<string, unknown>;
  }): void {
    if (this.stopped || this.store.isClosed) return;
    const envelope: AttentionEnvelope = {
      v: 1,
      id: randomUUID(),
      seq: input.seq,
      at: input.at,
      install: this.store.state.install,
      lane: input.lane,
      kind: input.kind,
      ...(input.scope?.key ? { key: input.scope.key } : {}),
      ...(input.scope?.dispatch ? { dispatch: input.scope.dispatch } : {}),
      ...(input.scope?.hubExecution ? { hubExecution: input.scope.hubExecution } : {}),
      ...(input.agent ? { agent: this.outboundAgent(input.agent) } : {}),
      data: input.data,
    };

    this.rememberReported(envelope, input.agent);
    const { droppedExpired, droppedOverflow } = this.store.enqueue(
      envelope,
      this.settings.retry,
      this.deps.now(),
    );
    if (droppedExpired > 0 || droppedOverflow > 0) {
      console.warn(
        `[paseo-attention-push] queue pruned (expired=${droppedExpired}, overflow=${droppedOverflow})`,
      );
    }
    this.scheduleLaneFlush(input.lane, false);
  }

  /** Keeps the agents that this event reports with a pending request (the archive catch-up list). */
  private rememberReported(envelope: AttentionEnvelope, agent: EventAgentRef | undefined): void {
    const base = {
      lane: envelope.lane,
      key: envelope.key ?? null,
      dispatch: envelope.dispatch ?? null,
      hubExecution: envelope.hubExecution ?? null,
      seq: envelope.seq,
    };
    if (envelope.kind === "permission.requested" && agent?.id) {
      this.store.markReported(agent.id, { ...base, workspaceId: agent.workspaceId, cwd: agent.cwd ?? "" });
      return;
    }
    if (envelope.kind !== "snapshot") return;
    for (const entry of (envelope.data.agents as SnapshotAgentEntry[] | undefined) ?? []) {
      if (!entry.pending.length) continue;
      const cached = this.store.getAgent(entry.id);
      this.store.markReported(entry.id, {
        ...base,
        key: entry.key ?? null,
        dispatch: entry.dispatch ?? null,
        hubExecution: cached?.hubExecution ?? null,
        workspaceId: entry.workspaceId,
        cwd: cached?.cwd ?? "",
      });
    }
  }

  /** A delivered event with a higher seq than an agent's latest report removed its requests on the receiver. */
  private forgetDeliveredReports(batch: readonly AttentionEnvelope[]): void {
    for (const envelope of batch) {
      if (envelope.kind === "agent.archived" && envelope.agent?.id) {
        this.store.clearReported(envelope.agent.id, envelope.seq);
      } else if (envelope.kind === "workspace.archived") {
        const workspaceId = String(envelope.data.workspaceId ?? "");
        for (const [id, rec] of this.store.reportedAgents()) {
          if (workspaceId && rec.workspaceId === workspaceId) this.store.clearReported(id, envelope.seq);
        }
      } else if (envelope.kind === "snapshot") {
        for (const entry of (envelope.data.agents as SnapshotAgentEntry[] | undefined) ?? []) {
          if (!entry.pending.length) this.store.clearReported(entry.id, envelope.seq);
        }
      }
    }
  }

  private scheduleAllQueuedLanes(resetBackoff: boolean): void {
    if (this.stopped || !this.isActive()) return;
    const queuedLanes = new Set(this.store.state.queue.map((item) => item.lane));
    for (const lane of queuedLanes) {
      if (resetBackoff) {
        const st = this.laneState(lane);
        st.attempts = 0;
        if (st.timer) {
          clearTimeout(st.timer);
          st.timer = null;
        }
      }
      this.scheduleLaneFlush(lane, false);
    }
  }

  private scheduleLaneFlush(lane: string, useBackoff: boolean): void {
    if (this.stopped || !this.isActive()) return;
    const st = this.laneState(lane);
    if (st.inFlight || st.timer) return;
    const delayMs = useBackoff ? this.deps.backoffMs(st.attempts) : 0;
    st.timer = setTimeout(() => {
      st.timer = null;
      void this.flushLane(lane);
    }, delayMs);
  }

  async flushLane(lane: string): Promise<void> {
    if (this.stopped || !this.isActive()) return;
    const st = this.laneState(lane);
    if (st.inFlight) return;

    this.store.prune(this.settings.retry, this.deps.now());
    const batch = selectLaneBatch(this.store.state.queue, lane, st.batchLimit);
    if (batch.length === 0) return;

    st.inFlight = true;
    let triggerReconnectSnapshot = false;
    try {
      let tokenResult;
      try {
        tokenResult = await this.deps.readToken(lane, this.store.dir);
      } catch (error) {
        st.attempts += 1;
        st.disconnected = true;
        st.lastError = `Token read error: ${error instanceof Error ? error.message : String(error)}`;
        console.error(`[paseo-attention-push] lane ${lane} token read failed`);
        return;
      }

      if (tokenResult.insecureMode && !st.warnedInsecureToken) {
        st.warnedInsecureToken = true;
        console.warn(`[paseo-attention-push] token file for lane ${lane} should have mode 0600 (${tokenResult.path})`);
      }

      if (!tokenResult.token) {
        st.attempts += 1;
        st.disconnected = true;
        st.lastError = `Missing token file: ${tokenResult.path}`;
        if (!st.warnedMissingToken) {
          st.warnedMissingToken = true;
          console.warn(`[paseo-attention-push] missing token for lane ${lane} at ${tokenResult.path}`);
        }
        return;
      }
      st.warnedMissingToken = false;

      // Flush seq and queued batch to disk before sending so a crash can never reuse a sent seq.
      try {
        await this.store.persistNow();
      } catch (error) {
        st.attempts += 1;
        st.disconnected = true;
        st.lastError = `State persist failed: ${error instanceof Error ? error.message : String(error)}`;
        console.error(`[paseo-attention-push] state persist failed before send for lane ${lane}`);
        return;
      }
      if (this.stopped) return;

      const result = await this.deps.postBatch({
        endpoint: this.settings.endpoint,
        allowInsecureHttp: this.settings.allowInsecureHttp,
        lane,
        token: tokenResult.token,
        events: batch,
        signal: this.stopController.signal,
      });
      if (this.stopped) return;

      if (result.ok) {
        const deliveredIds = new Set(batch.map((e) => e.id));
        this.forgetDeliveredReports(batch);
        this.store.markDelivered(deliveredIds);
        const wasDisconnected = st.disconnected;
        st.attempts = 0;
        st.disconnected = false;
        st.batchLimit = MAX_BATCH_SIZE;
        st.lastDeliveryAt = this.nowIso();
        st.lastError = null;
        // Always: a snapshot in this batch can be older than the outage's last changes.
        if (wasDisconnected) triggerReconnectSnapshot = true;
        return;
      }

      st.lastError = result.error;
      if (result.splitBatch) {
        if (batch.length > 1) {
          st.batchLimit = Math.max(1, Math.floor(batch.length / 2));
          console.warn(`[paseo-attention-push] reducing batch size for lane ${lane} to ${st.batchLimit}`);
          return;
        }
        const dropped = batch[0]!;
        console.error(
          `[paseo-attention-push] dropping oversized event (HTTP 413): kind=${dropped.kind} seq=${dropped.seq}`,
        );
        this.store.markDelivered(new Set([dropped.id]));
        st.batchLimit = MAX_BATCH_SIZE;
        st.attempts = 0;
        return;
      }

      if (!result.retryable) {
        if (batch.length > 1) {
          st.batchLimit = 1;
          console.warn(`[paseo-attention-push] lane ${lane} payload rejected; retrying events individually`);
          return;
        }
        const dropped = batch[0]!;
        console.error(
          `[paseo-attention-push] dropping rejected event: kind=${dropped.kind} seq=${dropped.seq}`,
        );
        this.store.markDelivered(new Set([dropped.id]));
        st.batchLimit = MAX_BATCH_SIZE;
        return;
      }

      st.attempts += 1;
      st.disconnected = true;
      console.warn(`[paseo-attention-push] delivery failed for lane ${lane} (attempt ${st.attempts}): ${result.error}`);
    } finally {
      st.inFlight = false;
      if (!this.stopped && this.isActive()) {
        if (triggerReconnectSnapshot) {
          void this.takeSnapshot("reconnect", lane);
        }
        const remaining = selectLaneBatch(this.store.state.queue, lane, 1);
        if (remaining.length > 0) {
          this.scheduleLaneFlush(lane, st.attempts > 0);
        }
      }
    }
  }
}

function toAgentRef(agent: Pick<PluginHookAgent, "id" | "workspaceId" | "cwd">): EventAgentRef {
  return {
    id: agent.id,
    workspaceId: agent.workspaceId ?? null,
    cwd: agent.cwd,
  };
}
