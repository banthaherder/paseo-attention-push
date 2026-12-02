import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import type { PluginHandlerContext, PluginHookAgent, PluginSettings, PluginSettingsState } from "@getpaseo/plugin/server";
import { AttentionPushSettingsSchema, type AttentionPushSettings } from "../shared/settings.ts";
import { isAgentNotFoundError } from "./paseo-cli.ts";
import type { AttentionEnvelope } from "./queue.ts";
import { AttentionPushService, type ServiceDeps } from "./service.ts";
import { Store } from "./store.ts";

type PaseoApi = PluginHandlerContext["paseo"];
type Entry = { turnId: string | null; item: { type: string; text?: string; name?: string } };
type SettingsState = PluginSettingsState<typeof AttentionPushSettingsSchema>;

const HUB_PROMPT = (dispatch: string) =>
  `Hub execution: 00000000-0000-4000-8000-000000000001\nUse this executionId.\n\nTicket: ACME-1\nDispatch: ${dispatch}\n`;
const NOW = Date.parse("2026-12-02T10:00:00.000Z");

function settingsState(overrides: Partial<AttentionPushSettings> = {}): SettingsState {
  return {
    status: "ready",
    revision: "rev-1",
    values: AttentionPushSettingsSchema.parse({
      enabled: true,
      endpoint: "https://events.example.com",
      routes: [{ cwdPrefix: "/work/acme", lane: "acme" }],
      hubAgentsOnly: true,
      snapshotEverySec: 0,
      ...overrides,
    }),
  };
}

/** Settings that a test can change: `set()` calls the plugin's subscriber like a settings save. */
function settingsHandle(initial: SettingsState) {
  let state = initial;
  let listener: ((next: SettingsState) => void) | null = null;
  const handle: PluginSettings<typeof AttentionPushSettingsSchema> = {
    async read() {
      return state;
    },
    subscribe(cb) {
      listener = cb as (next: SettingsState) => void;
      return () => {
        listener = null;
      };
    },
  };
  return {
    handle,
    set(next: SettingsState) {
      state = next;
      listener?.(next);
    },
  };
}

function agent(id = "agent-1", workspaceId = "wks_1"): PluginHookAgent {
  return { id, workspaceId, parentAgentId: null, provider: "claude", cwd: "/work/acme", title: "Hub agent", background: false, metadata: {} };
}

interface FakeWorld {
  timeline: Entry[];
  live: Set<string>;
  /** agent id -> its pending permission requests (a waiting agent lists them in every snapshot). */
  pending: Map<string, Array<{ id: string; name: string; kind: string; input: { description: string } }>>;
  /** agent id -> its archive time; absent and not live = gone. */
  archived: Map<string, string>;
  refreshError: Error | null;
  refreshCalls: string[];
  timelineGate: Promise<void> | null;
}

function world(): FakeWorld {
  return {
    timeline: [{ turnId: "t1", item: { type: "user_message", text: HUB_PROMPT("dsp-1") } }],
    live: new Set(["agent-1"]),
    pending: new Map(),
    archived: new Map(),
    refreshError: null,
    refreshCalls: [],
    timelineGate: null,
  };
}

function fakePaseo(w: FakeWorld): PaseoApi {
  const snap = (id: string) => ({
    id,
    cwd: "/work/acme",
    workspaceId: "wks_1",
    status: "running",
    archivedAt: w.archived.get(id) ?? null,
    background: false,
    pendingPermissions: w.pending.get(id) ?? [],
  });
  return {
    agents: {
      list: async () => ({
        entries: [...w.live].map((id) => ({ agent: snap(id) })),
        pageInfo: { hasMore: false, nextCursor: null },
      }),
      ref: (id: string) => {
        let current: unknown = null;
        return {
          refresh: async () => {
            w.refreshCalls.push(id);
            if (w.refreshError) throw w.refreshError;
            if (!w.live.has(id) && !w.archived.has(id)) return null;
            current = snap(id);
            return { agent: current, project: null };
          },
          current: () => current,
          timeline: {
            refetch: async () => {
              if (w.timelineGate) await w.timelineGate;
              return { entries: w.timeline };
            },
          },
        };
      },
    },
  } as unknown as PaseoApi;
}

async function setup(w: FakeWorld, options: { settings?: SettingsState; deps?: Partial<ServiceDeps>; deliver?: () => boolean } = {}) {
  const dir = await mkdtemp(join(tmpdir(), "paseo-p3-"));
  const store = await Store.open(dir);
  const sent: AttentionEnvelope[] = [];
  const settings = settingsHandle(options.settings ?? settingsState());
  const service = new AttentionPushService(store, settings.handle, {
    startupDelayMs: 60_000,
    now: () => NOW,
    readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
    postBatch: async (input) => {
      if (options.deliver && !options.deliver()) return { ok: false, retryable: true, status: null, error: "offline" };
      sent.push(...input.events);
      return { ok: true, accepted: input.events.length, duplicate: 0 };
    },
    backoffMs: () => 60_000,
    ...options.deps,
  });
  service.start();
  await service.getStatus();
  const flush = async () => {
    for (let i = 0; i < 5; i += 1) {
      await service.flushLane("acme");
      await new Promise((r) => setTimeout(r, 5));
    }
  };
  const cleanup = async () => {
    await service.stop();
    await rm(dir, { recursive: true, force: true });
  };
  return { store, service, sent, settings, flush, cleanup };
}

const of = (sent: AttentionEnvelope[], kind: string) => sent.filter((e) => e.kind === kind);

describe("turn.started", () => {
  it("says what started the turn and sends only that message's own Dispatch, never its text", async () => {
    const w = world();
    const paseo = fakePaseo(w);
    const t = await setup(w);
    try {
      const cases: Array<[string | null, Entry[], string, string | undefined]> = [
        ["t2", [{ turnId: "t2", item: { type: "user_message", text: "Use the staging DB, not prod" } }], "user", undefined],
        ["t3", [{ turnId: "t3", item: { type: "user_message", text: HUB_PROMPT("dsp-2") } }], "hub", "dsp-2"],
        ["t4", [{ turnId: "t4", item: { type: "tool_call", name: "agent_message" } }], "agent", undefined],
        ["t5", [], "unknown", undefined],
        [null, [], "unknown", undefined],
      ];
      for (const [turnId, entries, startedBy] of cases) {
        w.timeline = [{ turnId: "t1", item: { type: "user_message", text: HUB_PROMPT("dsp-1") } }, ...entries];
        await t.service.onTurnBefore(agent(), turnId, paseo);
      }
      await t.flush();
      const starts = of(t.sent, "turn.started");
      assert.deepEqual(
        starts.map((e) => [e.data.startedBy, e.data.dispatch]),
        cases.map(([, , startedBy, dispatch]) => [startedBy, dispatch]),
      );
      // The envelope keeps the session's ticket (from the latest Hub message) for every start.
      assert.deepEqual([...new Set(starts.map((e) => e.key))], ["ACME-1"]);
      assert.equal(JSON.stringify(starts).includes("staging"), false);
    } finally {
      await t.cleanup();
    }
  });

  it("takes its seq at hook entry, before a slow timeline read", async () => {
    const w = world();
    let open!: () => void;
    w.timelineGate = new Promise<void>((resolve) => (open = resolve));
    const paseo = fakePaseo(w);
    const t = await setup(w);
    try {
      const started = t.service.onTurnBefore(agent(), "t1", paseo);
      w.timelineGate = null;
      const permission = t.service.onPermissionBefore(agent(), { id: "req-1", name: "Bash", kind: "tool", input: { description: "Build" } }, paseo);
      await permission;
      open();
      await started;
      await t.flush();
      const start = of(t.sent, "turn.started")[0]!;
      const request = of(t.sent, "permission.requested")[0]!;
      assert.ok(start.seq < request.seq, `turn.started ${start.seq} must come before permission ${request.seq}`);
    } finally {
      await t.cleanup();
    }
  });

  it("can be switched off", async () => {
    const w = world();
    const settings = settingsState();
    settings.status === "ready" && (settings.values.events["turn.started"] = false);
    const t = await setup(w, { settings });
    try {
      await t.service.onTurnBefore(agent(), "t1", fakePaseo(w));
      await t.flush();
      assert.equal(of(t.sent, "turn.started").length, 0);
    } finally {
      await t.cleanup();
    }
  });
});

describe("archive catch-up (item 15)", () => {
  /** agent-1 waits for an approval: the hook reports it, and every snapshot lists it until the agent is archived. */
  async function reportAndDeliver(t: Awaited<ReturnType<typeof setup>>, w: FakeWorld, paseo: PaseoApi) {
    const request = { id: "req-1", name: "Bash", kind: "tool", input: { description: "Build" } };
    w.pending.set("agent-1", [request]);
    await t.service.onPermissionBefore(agent(), request, paseo);
    await t.service.takeSnapshot("manual");
    await t.flush();
    assert.deepEqual(t.store.reportedAgents().map(([id]) => id), ["agent-1"]);
    assert.equal(t.store.state.queue.length, 0);
  }

  it("sends the lost agent.archived with the archive time, once", async () => {
    const w = world();
    const paseo = fakePaseo(w);
    const t = await setup(w);
    try {
      await reportAndDeliver(t, w, paseo);
      // The agent was archived and the hook event was lost: it is no longer live.
      w.live.delete("agent-1");
      w.archived.set("agent-1", "2026-12-02T09:30:00.000Z");
      await t.service.takeSnapshot("periodic");
      await t.flush();
      const archives = of(t.sent, "agent.archived");
      assert.equal(archives.length, 1);
      const late = archives[0]!;
      const snapshot = of(t.sent, "snapshot").at(-1)!;
      assert.equal(late.at, "2026-12-02T09:30:00.000Z");
      assert.equal(late.agent?.id, "agent-1");
      assert.equal(late.key, "ACME-1");
      assert.ok(late.seq > snapshot.seq && late.seq > of(t.sent, "permission.requested")[0]!.seq);
      // Delivered: the agent leaves the list, so the next snapshot sends nothing more.
      assert.deepEqual(t.store.reportedAgents(), []);
      await t.service.takeSnapshot("periodic");
      await t.flush();
      assert.equal(of(t.sent, "agent.archived").length, 1);
    } finally {
      await t.cleanup();
    }
  });

  it("sends it for a gone agent with the lookup time, and never for a live or unreadable one", async () => {
    const w = world();
    const paseo = fakePaseo(w);
    const t = await setup(w);
    try {
      await reportAndDeliver(t, w, paseo);
      w.live.delete("agent-1");
      w.refreshError = new Error("timeout while fetching the agent");        // unreadable: no proof
      await t.service.takeSnapshot("periodic");
      await t.flush();
      assert.equal(of(t.sent, "agent.archived").length, 0);
      w.refreshError = null;
      w.live.add("agent-1");                                                 // live again but not listed (a filter)
      const listed = paseo.agents.list;
      (paseo.agents as { list: unknown }).list = async () => ({ entries: [], pageInfo: { hasMore: false, nextCursor: null } });
      await t.service.takeSnapshot("periodic");
      await t.flush();
      assert.equal(of(t.sent, "agent.archived").length, 0);
      (paseo.agents as { list: unknown }).list = listed;
      w.live.delete("agent-1");                                              // gone: no record at all
      await t.service.takeSnapshot("periodic");
      await t.flush();
      const archives = of(t.sent, "agent.archived");
      assert.equal(archives.length, 1);
      assert.equal(archives[0]!.at, new Date(NOW).toISOString());
    } finally {
      await t.cleanup();
    }
  });

  it("uses the lookup time for an archive older than 48 hours", async () => {
    const w = world();
    const paseo = fakePaseo(w);
    const t = await setup(w);
    try {
      await reportAndDeliver(t, w, paseo);
      w.live.delete("agent-1");
      w.archived.set("agent-1", "2026-11-29T10:00:00.000Z");
      await t.service.takeSnapshot("periodic");
      await t.flush();
      assert.equal(of(t.sent, "agent.archived")[0]!.at, new Date(NOW).toISOString());
    } finally {
      await t.cleanup();
    }
  });

  it("catches up an archive that happened while the plugin was off", async () => {
    const w = world();
    const paseo = fakePaseo(w);
    const t = await setup(w);
    try {
      await reportAndDeliver(t, w, paseo);
      t.settings.set(settingsState({ enabled: false }));
      w.live.delete("agent-1");
      w.archived.set("agent-1", "2026-12-02T09:50:00.000Z");
      await t.service.onAgentArchiveAfter(agent(), "2026-12-02T09:50:00.000Z", paseo);    // off: not sent
      assert.equal(t.store.reportedAgents().length, 1);
      t.settings.set(settingsState());                                                    // on: "enabled" snapshot
      await new Promise((r) => setTimeout(r, 20));
      await t.flush();
      const archives = of(t.sent, "agent.archived");
      assert.equal(archives.length, 1);
      assert.equal(archives[0]!.at, "2026-12-02T09:50:00.000Z");
    } finally {
      await t.cleanup();
    }
  });

  it("keeps an agent when a delivered snapshot is older than its newest request", async () => {
    const w = world();
    const paseo = fakePaseo(w);
    let online = false;
    const t = await setup(w, { deliver: () => online });
    try {
      t.service.attach(paseo);
      await t.service.takeSnapshot("manual");                               // lists agent-1 with no request
      await t.service.onPermissionBefore(agent(), { id: "req-1", name: "Bash", kind: "tool", input: { description: "Build" } }, paseo);
      online = true;
      await t.flush();                                                       // one batch: the snapshot, then the request
      assert.deepEqual(t.store.reportedAgents().map(([id]) => id), ["agent-1"]);
    } finally {
      await t.cleanup();
    }
  });

  it("reserves the catch-up's seq before the lookup, so a newer request is never removed", async () => {
    const w = world();
    const paseo = fakePaseo(w);
    const t = await setup(w);
    try {
      await reportAndDeliver(t, w, paseo);
      w.live.delete("agent-1");
      w.archived.set("agent-1", "2026-12-02T09:30:00.000Z");
      let open!: () => void;
      const gate = new Promise<void>((resolve) => (open = resolve));
      const refresh = paseo.agents.ref("agent-1").refresh;
      const ref = paseo.agents.ref;
      (paseo.agents as { ref: unknown }).ref = (id: string) => {
        const handle = ref(id);
        return { ...handle, refresh: async () => (await gate, refresh()) };
      };
      const snapshot = t.service.takeSnapshot("periodic");
      await new Promise((r) => setTimeout(r, 20));                         // the lookup waits on the gate
      (paseo.agents as { ref: unknown }).ref = ref;
      // The agent is restored and asks again while the stale lookup is in flight.
      await t.service.onPermissionBefore(agent(), { id: "req-2", name: "Bash", kind: "tool", input: { description: "Test" } }, paseo);
      open();
      await snapshot;
      await t.flush();
      const late = of(t.sent, "agent.archived")[0]!;
      const request = of(t.sent, "permission.requested").find((e) => e.data.requestId === "req-2")!;
      assert.ok(late.seq < request.seq, `catch-up ${late.seq} must come before the new request ${request.seq}`);
    } finally {
      await t.cleanup();
    }
  });

  it("sends no second archive while the first one waits in the queue", async () => {
    const w = world();
    const paseo = fakePaseo(w);
    let online = true;
    const t = await setup(w, { deliver: () => online });
    try {
      await reportAndDeliver(t, w, paseo);
      online = false;                                                        // the lane is offline
      w.live.delete("agent-1");
      w.archived.set("agent-1", "2026-12-02T09:45:00.000Z");
      await t.service.onAgentArchiveAfter(agent(), "2026-12-02T09:45:00.000Z", paseo);   // queued, not delivered
      await t.service.takeSnapshot("manual");
      assert.equal(t.store.state.queue.filter((e) => e.kind === "agent.archived").length, 1);
      online = true;
      await t.flush();
      assert.equal(of(t.sent, "agent.archived").length, 1);
      assert.deepEqual(t.store.reportedAgents(), []);
    } finally {
      await t.cleanup();
    }
  });

  it("tracks an agent that only a snapshot reported (its hook event was never sent)", async () => {
    const w = world();
    const paseo = fakePaseo(w);
    const t = await setup(w);
    try {
      t.service.attach(paseo);
      w.pending.set("agent-1", [{ id: "req-1", name: "Bash", kind: "tool", input: { description: "Build" } }]);
      await t.service.onTurnBefore(agent(), "t1", paseo);                  // fills the ticket correlation only
      await t.service.takeSnapshot("manual");
      await t.flush();
      assert.equal(of(t.sent, "permission.requested").length, 0);
      w.live.delete("agent-1");
      w.archived.set("agent-1", "2026-12-02T09:40:00.000Z");
      await t.service.takeSnapshot("periodic");
      await t.flush();
      assert.equal(of(t.sent, "agent.archived").length, 1);
    } finally {
      await t.cleanup();
    }
  });

  it("uses the CLI before the PaseoApi attaches (after a reload): AGENT_NOT_FOUND means gone", async () => {
    const w = world();
    const notFound = Object.assign(new Error("Command failed: paseo agent inspect"), {
      stdout: JSON.stringify({ error: { code: "AGENT_NOT_FOUND", message: "Agent not found" } }),
    });
    let inspect: () => Promise<never> = async () => {
      throw Object.assign(new Error("timeout"), { stdout: "" });
    };
    const t = await setup(w, {
      deps: {
        listAgentsCli: async () => [],
        inspectAgentCli: async () => inspect(),
      },
    });
    try {
      // The reported list survives a reload in state.json.
      t.store.markReported("agent-1", { lane: "acme", workspaceId: "wks_1", cwd: "/work/acme", key: "ACME-1", dispatch: "dsp-1", hubExecution: null, seq: 1 });
      await t.service.takeSnapshot("start");
      await t.flush();
      assert.equal(of(t.sent, "agent.archived").length, 0);                 // a timeout proves nothing
      inspect = async () => {
        throw notFound;
      };
      await t.service.takeSnapshot("start");
      await t.flush();
      assert.equal(of(t.sent, "agent.archived").length, 1);
    } finally {
      await t.cleanup();
    }
  });
});

describe("isAgentNotFoundError", () => {
  it("accepts only the CLI's AGENT_NOT_FOUND error object", () => {
    assert.equal(isAgentNotFoundError({ stdout: '{"error":{"code":"AGENT_NOT_FOUND"}}' }), true);
    assert.equal(isAgentNotFoundError({ stdout: '{"error":{"code":"TIMEOUT"}}' }), false);
    assert.equal(isAgentNotFoundError({ stdout: "AGENT_NOT_FOUND" }), false);
    assert.equal(isAgentNotFoundError(new Error("AGENT_NOT_FOUND")), false);
    assert.equal(isAgentNotFoundError(null), false);
  });
});
