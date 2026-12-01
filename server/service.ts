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
} from "../shared/settings.ts";
import { findLatestCorrelation, parseTurnFooter, type CorrelationMatch } from "./correlation.ts";
import { postEventsBatch } from "./http.ts";
import { inspectAgentViaCli, listAgentsViaCli } from "./paseo-cli.ts";
import {
  backoffDelayMs,
  MAX_BATCH_SIZE,
  selectLaneBatch,
  type AttentionEnvelope,
  type EventAgentRef,
} from "./queue.ts";
import { sanitizeText, summarizePermission, type PermissionSummaryInput } from "./redaction.ts";
import { configuredLanes, matchRoute } from "./routes.ts";
import { readLaneToken, tokenFilePath, type Store } from "./store.ts";

type PaseoApi = PluginHandlerContext["paseo"];
type SettingsHandle = PluginSettings<typeof AttentionPushSettingsSchema>;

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

interface SnapshotAgentEntry {
  id: string;
  workspaceId: string | null;
  key?: string;
  dispatch?: string;
  status: string;
  pending: string[];
  pendingDetails?: Array<{
    requestId: string;
    kind: string;
    tool: string;
    title: string;
    summary: string;
  }>;
}

type TimelinePage = {
  entries?: Array<{
    turnId?: string | null;
    item?: { type?: string; text?: string };
  }>;
};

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

export class AttentionPushService {
  private settings: AttentionPushSettings = DEFAULT_SETTINGS;
  private settingsReady: Promise<void> = Promise.resolve();
  private unsubSettings: (() => void) | null = null;
  private paseo: PaseoApi | null = null;
  private stopped = false;
  private readonly stopController = new AbortController();
  private snapshotTimer: ReturnType<typeof setInterval> | null = null;
  private startupTimer: ReturnType<typeof setTimeout> | null = null;
  private startupSnapshotDoneWithApi = false;
  private lastSnapshotAt: string | null = null;
  private readonly lanes = new Map<string, LaneDeliveryState>();

  private readonly store: Store;
  private readonly settingsHandle: SettingsHandle;

  constructor(store: Store, settingsHandle: SettingsHandle) {
    this.store = store;
    this.settingsHandle = settingsHandle;
  }

  start(): void {
    const applyState = (state: PluginSettingsState<typeof AttentionPushSettingsSchema>) => {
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
          }, 600);
        }
      })
      .catch((error: unknown) => {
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
    if (this.paseo || this.stopped) return;
    this.paseo = paseo;
    if (this.startupTimer) {
      clearTimeout(this.startupTimer);
      this.startupTimer = null;
    }
    if (!this.startupSnapshotDoneWithApi) {
      void this.settingsReady.then(() => {
        if (!this.stopped && this.isActive() && !this.startupSnapshotDoneWithApi) {
          void this.takeSnapshot("start");
        }
      });
    }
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
    await this.store.flush();
  }

  private isActive(): boolean {
    return Boolean(this.settings.enabled && this.settings.endpoint.trim());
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
          const read = await readLaneToken(lane, this.store.dir);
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

  async onTurnBefore(agent: PluginHookAgent, paseo: PaseoApi): Promise<void> {
    this.attach(paseo);
    await this.settingsReady;
    if (!this.isActive()) return;
    // Populate correlation cache early so permission and archive hooks always have it.
    await this.resolveAgentScope(agent, paseo, true);
  }

  async onPermissionBefore(
    agent: PluginHookAgent,
    request: PermissionSummaryInput & { id: string },
    paseo: PaseoApi,
  ): Promise<void> {
    this.attach(paseo);
    await this.settingsReady;
    if (!this.isActive() || !this.settings.events["permission.requested"]) return;
    const scope = await this.resolveAgentScope(agent, paseo, true);
    if (!scope) return;

    const { tool, title, summary } = summarizePermission(request, {
      summaryMaxChars: this.settings.summaryMaxChars,
      redactPatterns: this.settings.redactPatterns,
    });
    this.enqueueEvent({
      lane: scope.lane,
      kind: "permission.requested",
      scope,
      agent: toAgentRef(agent),
      data: {
        requestId: request.id,
        kind: request.kind ?? "tool",
        tool,
        title,
        summary,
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
    await this.settingsReady;
    if (!this.isActive() || !this.settings.events["permission.resolved"]) return;
    const scope = await this.resolveAgentScope(agent, paseo, true);
    if (!scope) return;

    this.enqueueEvent({
      lane: scope.lane,
      kind: "permission.resolved",
      scope,
      agent: toAgentRef(agent),
      data: {
        requestId,
        behavior,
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
    await this.settingsReady;
    if (!this.isActive() || !this.settings.events["turn.finished"]) return;
    const scope = await this.resolveAgentScope(agent, paseo, true);
    if (!scope) return;

    const data: Record<string, unknown> = {
      turnId,
      outcome: outcome.kind,
    };

    if (turnId) {
      const footer = await this.readTurnFooter(paseo, agent.id, turnId);
      if (footer.status) data.status = footer.status;
      if (footer.needsYou) {
        const cleaned = sanitizeText(footer.needsYou, {
          summaryMaxChars: this.settings.summaryMaxChars,
          redactPatterns: this.settings.redactPatterns,
        });
        if (cleaned) data.needsYou = cleaned;
      }
    }

    this.enqueueEvent({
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
    await this.settingsReady;
    if (!this.isActive() || !this.settings.events["agent.archived"]) {
      this.store.forgetAgent(agent.id);
      return;
    }
    const scope = await this.resolveAgentScope(agent, paseo, false);
    this.store.forgetAgent(agent.id);
    if (!scope) return;

    this.enqueueEvent({
      lane: scope.lane,
      kind: "agent.archived",
      scope,
      agent: toAgentRef(agent),
      data: { archivedAt },
    });
  }

  async onWorkspaceArchiveAfter(workspace: PluginHookWorkspace, paseo: PaseoApi): Promise<void> {
    this.attach(paseo);
    await this.settingsReady;
    const trackedInWorkspace = this.store.agentsInWorkspace(workspace.id);
    this.store.forgetWorkspace(workspace.id);
    if (!this.isActive() || !this.settings.events["workspace.archived"]) return;

    const route = matchRoute(workspace.cwd, this.settings.routes);
    if (!route) return;
    if (this.settings.hubAgentsOnly && trackedInWorkspace.length === 0) return;

    this.enqueueEvent({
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
    } catch {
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
    } catch {
      return {};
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

    this.store.rememberAgent(agent.id, {
      lane: route.lane,
      cwd: agent.cwd,
      workspaceId: agent.workspaceId ?? null,
      key,
      dispatch,
      hubExecution,
      background: Boolean(agent.background),
      updatedAt: new Date().toISOString(),
    });

    return {
      lane: route.lane,
      key,
      dispatch,
      hubExecution,
    };
  }

  // ---------------------------------------------------------------- snapshots

  async takeSnapshot(reason: string, onlyLane?: string): Promise<number> {
    await this.settingsReady;
    if (this.stopped || !this.isActive() || !this.settings.events.snapshot) return 0;

    const targetLanes = onlyLane ? [onlyLane] : configuredLanes(this.settings.routes);
    if (targetLanes.length === 0) return 0;
    const targetSet = new Set(targetLanes);

    const byLane = new Map<string, SnapshotAgentEntry[]>();
    for (const lane of targetLanes) byLane.set(lane, []);

    const collected = this.paseo
      ? await this.collectSnapshotViaApi(this.paseo, targetSet, byLane)
      : await this.collectSnapshotViaCli(targetSet, byLane);

    if (!collected) {
      console.warn(`[paseo-attention-push] skipped ${reason} snapshot because agent listing failed`);
      return 0;
    }
    if (this.paseo) this.startupSnapshotDoneWithApi = true;

    this.lastSnapshotAt = new Date().toISOString();
    let queued = 0;
    for (const lane of targetLanes) {
      this.enqueueEvent({
        lane,
        kind: "snapshot",
        data: {
          agents: byLane.get(lane) ?? [],
        },
      });
      queued += 1;
    }
    console.log(`[paseo-attention-push] queued ${reason} snapshot for ${targetLanes.join(", ")}`);
    return queued;
  }

  private async collectSnapshotViaApi(
    paseo: PaseoApi,
    targetLanes: ReadonlySet<string>,
    byLane: Map<string, SnapshotAgentEntry[]>,
  ): Promise<boolean> {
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
      console.error("[paseo-attention-push] agents.list failed for snapshot", error);
      return false;
    }

    const redactionOpts = {
      summaryMaxChars: this.settings.summaryMaxChars,
      redactPatterns: this.settings.redactPatterns,
    };

    for (const { agent } of candidates) {
      if (agent.archivedAt) continue;
      if (agent.background && !this.settings.includeBackground) continue;
      const route = matchRoute(agent.cwd, this.settings.routes);
      if (!route || !targetLanes.has(route.lane)) continue;

      let snap: AgentRefSnapshot | null = null;
      try {
        const ref = paseo.agents.ref(agent.id);
        await ref.refresh();
        snap = ref.current() as AgentRefSnapshot | null;
      } catch {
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
      const pending = pendingRaw.map((p) => p.id);
      const pendingDetails = pendingRaw.map((p) => ({
        requestId: p.id,
        kind: p.kind ?? "tool",
        ...summarizePermission(p, redactionOpts),
      }));

      byLane.get(scope.lane)?.push({
        id: snap.id,
        workspaceId: snap.workspaceId ?? agent.workspaceId ?? null,
        ...(scope.key ? { key: scope.key } : {}),
        ...(scope.dispatch ? { dispatch: scope.dispatch } : {}),
        status: snap.status ?? "unknown",
        pending,
        ...(pendingDetails.length ? { pendingDetails } : {}),
      });
    }
    return true;
  }

  private async collectSnapshotViaCli(
    targetLanes: ReadonlySet<string>,
    byLane: Map<string, SnapshotAgentEntry[]>,
  ): Promise<boolean> {
    let listed;
    try {
      listed = await listAgentsViaCli(this.settings.includeBackground, this.stopController.signal);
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

    for (const item of listed) {
      if (item.background && !this.settings.includeBackground) continue;
      const route = matchRoute(item.cwd, this.settings.routes);
      if (!route || !targetLanes.has(route.lane)) continue;

      let inspected;
      try {
        inspected = await inspectAgentViaCli(item.id, this.stopController.signal);
      } catch {
        continue;
      }
      if (!inspected || inspected.archived) continue;

      const cached = this.store.getAgent(item.id);
      const key = cached?.key ?? null;
      const dispatch = cached?.dispatch ?? null;
      const hubExecution = cached?.hubExecution ?? null;
      if (this.settings.hubAgentsOnly && (!hubExecution || !key)) continue;

      const pending = inspected.pendingPermissions.map((p) => p.id);
      const pendingDetails = inspected.pendingPermissions.map((p) => ({
        requestId: p.id,
        kind: p.kind ?? "tool",
        ...summarizePermission(p, redactionOpts),
      }));

      byLane.get(route.lane)?.push({
        id: inspected.id,
        workspaceId: item.workspaceId ?? cached?.workspaceId ?? null,
        ...(key ? { key } : {}),
        ...(dispatch ? { dispatch } : {}),
        status: inspected.status,
        pending,
        ...(pendingDetails.length ? { pendingDetails } : {}),
      });
    }
    return true;
  }

  // ---------------------------------------------------------------- queueing & delivery

  private enqueueEvent(input: {
    lane: string;
    kind: AttentionEventKind;
    scope?: ResolvedScope;
    agent?: EventAgentRef;
    data: Record<string, unknown>;
  }): void {
    const envelope: AttentionEnvelope = {
      v: 1,
      id: randomUUID(),
      seq: this.store.nextSeq(),
      at: new Date().toISOString(),
      install: this.store.state.install,
      lane: input.lane,
      kind: input.kind,
      ...(input.scope?.key ? { key: input.scope.key } : {}),
      ...(input.scope?.dispatch ? { dispatch: input.scope.dispatch } : {}),
      ...(input.scope?.hubExecution ? { hubExecution: input.scope.hubExecution } : {}),
      ...(input.agent ? { agent: input.agent } : {}),
      data: input.data,
    };

    const { droppedExpired, droppedOverflow } = this.store.enqueue(envelope, this.settings.retry);
    if (droppedExpired > 0 || droppedOverflow > 0) {
      console.warn(
        `[paseo-attention-push] queue pruned (expired=${droppedExpired}, overflow=${droppedOverflow})`,
      );
    }
    this.scheduleLaneFlush(input.lane, false);
  }

  private scheduleAllQueuedLanes(resetBackoff: boolean): void {
    if (!this.isActive()) return;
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
    const delayMs = useBackoff ? backoffDelayMs(st.attempts) : 0;
    st.timer = setTimeout(() => {
      st.timer = null;
      void this.flushLane(lane);
    }, delayMs);
  }

  private async flushLane(lane: string): Promise<void> {
    if (this.stopped || !this.isActive()) return;
    const st = this.laneState(lane);
    if (st.inFlight) return;

    this.store.prune(this.settings.retry);
    const batch = selectLaneBatch(this.store.state.queue, lane, st.batchLimit);
    if (batch.length === 0) return;

    st.inFlight = true;
    let triggerReconnectSnapshot = false;
    try {
      let tokenResult;
      try {
        tokenResult = await readLaneToken(lane, this.store.dir);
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

      const result = await postEventsBatch({
        endpoint: this.settings.endpoint,
        lane,
        token: tokenResult.token,
        events: batch,
        signal: this.stopController.signal,
      });

      if (result.ok) {
        const deliveredIds = new Set(batch.map((e) => e.id));
        this.store.markDelivered(deliveredIds);
        const wasDisconnected = st.disconnected;
        st.attempts = 0;
        st.disconnected = false;
        st.batchLimit = MAX_BATCH_SIZE;
        st.lastDeliveryAt = new Date().toISOString();
        st.lastError = null;
        if (wasDisconnected && !batch.some((e) => e.kind === "snapshot")) {
          triggerReconnectSnapshot = true;
        }
        return;
      }

      st.lastError = result.error;
      if (result.splitBatch && batch.length > 1) {
        st.batchLimit = Math.max(1, Math.floor(batch.length / 2));
        console.warn(`[paseo-attention-push] reducing batch size for lane ${lane} to ${st.batchLimit}`);
        return;
      }

      if (!result.retryable) {
        if (batch.length > 1) {
          st.batchLimit = 1;
          console.warn(`[paseo-attention-push] lane ${lane} payload rejected; retrying events individually`);
          return;
        }
        console.error(`[paseo-attention-push] dropping rejected event ${batch[0]?.id} for lane ${lane}: ${result.error}`);
        this.store.markDelivered(new Set(batch.map((e) => e.id)));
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
        } else {
          const remaining = selectLaneBatch(this.store.state.queue, lane, 1);
          if (remaining.length > 0) {
            this.scheduleLaneFlush(lane, st.attempts > 0);
          }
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
