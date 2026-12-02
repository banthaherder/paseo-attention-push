import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import type {
  PluginHandlerContext,
  PluginHookAgent,
  PluginSettings,
  PluginSettingsState,
} from "@getpaseo/plugin/server";
import {
  AttentionPushSettingsSchema,
  type AttentionPushSettings,
} from "../shared/settings.ts";
import type { PostBatchInput, PostBatchResult } from "./http.ts";
import type { AttentionEnvelope } from "./queue.ts";
import { AttentionPushService, type ServiceDeps } from "./service.ts";
import { Store } from "./store.ts";

type PaseoApi = PluginHandlerContext["paseo"];

function deferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function makeSettingsHandle(
  overrides: Partial<AttentionPushSettings> = {},
): PluginSettings<typeof AttentionPushSettingsSchema> {
  const values = AttentionPushSettingsSchema.parse({
    enabled: true,
    endpoint: "https://events.example.com",
    routes: [{ cwdPrefix: "/work/acme", lane: "acme" }],
    hubAgentsOnly: true,
    snapshotEverySec: 0,
    ...overrides,
  });
  const state: PluginSettingsState<typeof AttentionPushSettingsSchema> = {
    status: "ready",
    revision: "rev-1",
    values,
  };
  return {
    async read() {
      return state;
    },
    subscribe() {
      return () => {};
    },
  };
}

function makeAgent(id = "agent-1", cwd = "/work/acme", workspaceId = "wks_1"): PluginHookAgent {
  return {
    id,
    workspaceId,
    parentAgentId: null,
    provider: "claude",
    cwd,
    title: "Hub agent",
    background: false,
    metadata: {},
  };
}

const HUB_PROMPT =
  "Hub execution: 00000000-0000-4000-8000-000000000001\nUse this executionId.\n\nTicket: ACME-1\nDispatch: dsp-1\n";

function makeFakePaseo(options: {
  listAgents?: () => Promise<unknown>;
  refreshAgent?: (id: string) => Promise<{
    id: string;
    cwd: string;
    workspaceId: string | null;
    status: string;
    archivedAt: string | null;
    background: boolean;
    pendingPermissions: Array<{ id: string; name: string; kind: string; input?: Record<string, unknown> }>;
  } | null>;
  refetchTimeline?: (id: string, opts?: Record<string, unknown>) => Promise<{ entries: unknown[] }>;
}): PaseoApi {
  const snapshots = new Map<string, unknown>();
  return {
    agents: {
      list: async () =>
        options.listAgents
          ? options.listAgents()
          : { entries: [], pageInfo: { hasMore: false, nextCursor: null } },
      ref: (id: string) => ({
        refresh: async () => {
          const snap = options.refreshAgent ? await options.refreshAgent(id) : null;
          snapshots.set(id, snap);
          return snap ? { agent: snap, project: null } : null;
        },
        current: () => snapshots.get(id) ?? null,
        timeline: {
          refetch: async (opts?: Record<string, unknown>) =>
            options.refetchTimeline
              ? options.refetchTimeline(id, opts)
              : {
                  entries: [
                    { turnId: "t1", item: { type: "user_message", text: HUB_PROMPT } },
                  ],
                },
        },
      }),
    },
  } as unknown as PaseoApi;
}

async function waitFor(predicate: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 10));
  }
  throw new Error("Timed out waiting for condition");
}

describe("AttentionPushService ordering (item 2)", () => {
  it("2(a): snapshot started before permission.before always gets lower seq", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-svc-2a-"));
    const store = await Store.open(dir);
    const snapGate = deferred<void>();
    const sent: AttentionEnvelope[] = [];

    const paseo = makeFakePaseo({
      listAgents: async () => ({
        entries: [{ agent: { id: "agent-1", cwd: "/work/acme", status: "running", archivedAt: null, background: false, workspaceId: "wks_1" } }],
        pageInfo: { hasMore: false, nextCursor: null },
      }),
      refreshAgent: async () => {
        await snapGate.promise;
        return {
          id: "agent-1",
          cwd: "/work/acme",
          workspaceId: "wks_1",
          status: "running",
          archivedAt: null,
          background: false,
          pendingPermissions: [],
        };
      },
    });

    const service = new AttentionPushService(store, makeSettingsHandle(), {
      startupDelayMs: 60_000,
      readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
      postBatch: async (input) => {
        sent.push(...input.events);
        return { ok: true, accepted: input.events.length, duplicate: 0 };
      },
    });
    service.start();
    await service.getStatus(); // ensure settingsReady resolved

    // attach() starts the initial API snapshot, which blocks inside refreshAgent on snapGate
    service.attach(paseo);
    await new Promise((r) => setTimeout(r, 15));

    // Fire permission.before while the snapshot is still blocked reading agents
    await service.onPermissionBefore(
      makeAgent(),
      { id: "req-1", name: "Bash", kind: "tool", input: { description: "Run checks" } },
      paseo,
    );

    // Now let the snapshot finish
    snapGate.resolve();
    await waitFor(() => sent.some((e) => e.kind === "snapshot") && sent.some((e) => e.kind === "permission.requested"));

    const snapEv = sent.find((e) => e.kind === "snapshot")!;
    const permEv = sent.find((e) => e.kind === "permission.requested")!;
    assert.ok(snapEv.seq < permEv.seq, `expected snapshot seq ${snapEv.seq} < permission seq ${permEv.seq}`);
    assert.equal("title" in permEv.data, false);

    await service.stop();
    await rm(dir, { recursive: true, force: true });
  });

  it("2(b): permission.before slower than permission.after still gets lower seq", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-svc-2b-"));
    const store = await Store.open(dir);
    const beforeGate = deferred<void>();
    let callCount = 0;
    const sent: AttentionEnvelope[] = [];

    const paseo = makeFakePaseo({
      refetchTimeline: async () => {
        callCount += 1;
        if (callCount === 1) await beforeGate.promise;
        return { entries: [{ turnId: "t1", item: { type: "user_message", text: HUB_PROMPT } }] };
      },
    });

    const service = new AttentionPushService(store, makeSettingsHandle({ events: { snapshot: false, "permission.requested": true, "permission.resolved": true, "turn.started": true, "turn.finished": true, "agent.archived": true, "workspace.archived": true } }), {
      startupDelayMs: 60_000,
      readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
      postBatch: async (input) => {
        sent.push(...input.events);
        return { ok: true, accepted: input.events.length, duplicate: 0 };
      },
    });
    service.start();
    await service.getStatus();

    const pBefore = service.onPermissionBefore(
      makeAgent(),
      { id: "req-2", name: "Bash", kind: "tool", input: { description: "Run build" } },
      paseo,
    );
    const pAfter = service.onPermissionAfter(makeAgent(), "req-2", "allow", paseo);

    // permission.after finishes BEFORE permission.before
    await pAfter;
    beforeGate.resolve();
    await pBefore;

    await waitFor(() => sent.some((e) => e.kind === "permission.requested") && sent.some((e) => e.kind === "permission.resolved"));
    const reqEv = sent.find((e) => e.kind === "permission.requested")!;
    const resEv = sent.find((e) => e.kind === "permission.resolved")!;
    assert.ok(reqEv.seq < resEv.seq, `expected requested seq ${reqEv.seq} < resolved seq ${resEv.seq}`);

    await service.stop();
    await rm(dir, { recursive: true, force: true });
  });

  it("2(c): canceled turn.after slower than next turn permission.before gets lower seq", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-svc-2c-"));
    const store = await Store.open(dir);
    const turnAfterGate = deferred<void>();
    let callCount = 0;
    const sent: AttentionEnvelope[] = [];

    const paseo = makeFakePaseo({
      refetchTimeline: async () => {
        callCount += 1;
        if (callCount === 1) await turnAfterGate.promise;
        return { entries: [{ turnId: "t2", item: { type: "user_message", text: HUB_PROMPT } }] };
      },
    });

    const service = new AttentionPushService(store, makeSettingsHandle({ events: { snapshot: false, "permission.requested": true, "permission.resolved": true, "turn.started": true, "turn.finished": true, "agent.archived": true, "workspace.archived": true } }), {
      startupDelayMs: 60_000,
      readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
      postBatch: async (input) => {
        sent.push(...input.events);
        return { ok: true, accepted: input.events.length, duplicate: 0 };
      },
    });
    service.start();
    await service.getStatus();

    const pTurn = service.onTurnAfter(makeAgent(), "t1", { kind: "canceled", reason: "user" }, paseo);
    const pNextPerm = service.onPermissionBefore(
      makeAgent(),
      { id: "req-next", name: "Bash", kind: "tool", input: { description: "Next turn work" } },
      paseo,
    );

    await pNextPerm;
    turnAfterGate.resolve();
    await pTurn;

    await waitFor(() => sent.some((e) => e.kind === "turn.finished") && sent.some((e) => e.kind === "permission.requested"));
    const turnEv = sent.find((e) => e.kind === "turn.finished")!;
    const permEv = sent.find((e) => e.kind === "permission.requested")!;
    assert.ok(turnEv.seq < permEv.seq, `expected canceled turn seq ${turnEv.seq} < next perm seq ${permEv.seq}`);

    await service.stop();
    await rm(dir, { recursive: true, force: true });
  });
});

describe("AttentionPushService delivery, persistence, stop, 413, snapshots, and dead API", () => {
  it("item 4: reconnect drains >50 queued events even when snapshots are disabled or fail", async () => {
    for (const snapshotEnabled of [false, true]) {
      const dir = await mkdtemp(join(tmpdir(), "paseo-svc-4-"));
      const store = await Store.open(dir);
      for (let i = 1; i <= 75; i += 1) {
        const seq = store.nextSeq();
        store.enqueue(
          {
            v: 1,
            id: `ev-${i}`,
            seq,
            at: new Date().toISOString(),
            install: store.state.install,
            lane: "acme",
            kind: "permission.resolved",
            data: { requestId: `r-${i}`, behavior: "allow" },
          },
          { maxAgeHours: 72, maxQueue: 1000 },
        );
      }
      await store.flush();

      let failFirst = true;
      const deliveredIds: string[] = [];
      const batchSizes: number[] = [];

      const service = new AttentionPushService(
        store,
        makeSettingsHandle({
          events: {
            "permission.requested": true,
            "permission.resolved": true,
            "turn.started": true,
            "turn.finished": true,
            "agent.archived": true,
            "workspace.archived": true,
            snapshot: snapshotEnabled,
          },
        }),
        {
          startupDelayMs: 60_000,
          backoffMs: () => 10,
          readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
          // Fail CLI snapshot listing when snapshotEnabled=true to test reconnect backlog drain on snapshot failure.
          listAgentsCli: async () => {
            throw new Error("cli unavailable");
          },
          postBatch: async (input) => {
            if (failFirst) {
              failFirst = false;
              return { ok: false, retryable: true, status: 503, error: "offline" };
            }
            batchSizes.push(input.events.length);
            deliveredIds.push(...input.events.map((e) => e.id));
            return { ok: true, accepted: input.events.length, duplicate: 0 };
          },
        },
      );

      service.start();
      await waitFor(() => deliveredIds.length === 75);
      assert.deepEqual(batchSizes, [50, 25]);
      assert.equal(store.state.queue.length, 0);

      await service.stop();
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("item 6 (deterministic): waits for slow writeFile holding batch highest seq before postBatch starts", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-svc-6-"));
    let blockWrites = false;
    let writeGate = deferred<void>();
    const finishedWriteSeqs: number[] = [];

    const store = await Store.open(dir, {
      writeFile: (async (...args: Parameters<typeof writeFile>) => {
        const content = typeof args[1] === "string" ? args[1] : String(args[1]);
        const parsed = JSON.parse(content) as { seq?: number };
        if (blockWrites) {
          await writeGate.promise;
        }
        const res = await writeFile(...args);
        if (typeof parsed.seq === "number") {
          finishedWriteSeqs.push(parsed.seq);
        }
        return res;
      }) as typeof writeFile,
    });

    // Block all writes AFTER Store.open() so background saves stay in flight until we release writeGate.
    blockWrites = true;

    let postBatchStarted = false;
    let diskSeqWhenPostStarted = -1;
    let finishedSeqsWhenPostStarted: number[] = [];
    let sentBatchMaxSeq = -1;

    const service = new AttentionPushService(
      store,
      makeSettingsHandle({
        events: {
          "permission.requested": true,
          "permission.resolved": true,
          "turn.started": true,
          "turn.finished": true,
          "agent.archived": true,
          "workspace.archived": true,
          snapshot: false,
        },
      }),
      {
        startupDelayMs: 60_000,
        readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
        postBatch: async (input) => {
          postBatchStarted = true;
          sentBatchMaxSeq = Math.max(...input.events.map((e) => e.seq));
          finishedSeqsWhenPostStarted = [...finishedWriteSeqs];
          const onDisk = JSON.parse(await readFile(join(dir, "state.json"), "utf8")) as { seq: number };
          diskSeqWhenPostStarted = onDisk.seq;
          return { ok: true, accepted: input.events.length, duplicate: 0 };
        },
      },
    );
    service.start();
    try {
      await service.getStatus();

      // Enqueue event with seq 1 while writeFile is blocked on writeGate.
      const seq1 = store.nextSeq();
      store.enqueue(
        {
          v: 1,
          id: "ev-slow-persist-1",
          seq: seq1,
          at: new Date().toISOString(),
          install: store.state.install,
          lane: "acme",
          kind: "permission.resolved",
          data: { requestId: "req-p1", behavior: "allow" },
        },
        { maxAgeHours: 72, maxQueue: 1000 },
      );

      // Trigger flushLane while writeFile is STILL blocked.
      const flushPromise = service.flushLane("acme");
      await new Promise((r) => setTimeout(r, 30));

      // While writeFile is still paused, postBatch MUST NOT have started yet!
      assert.equal(postBatchStarted, false, "postBatch started before slow writeFile finished");

      // Also advance seq to 2 WHILE write #1 (which captured seq 1) is paused on disk -> tests dirty-flag race too!
      const seq2 = store.nextSeq();
      assert.equal(seq2, 2);

      // Release writes; persistNow() must complete the write holding seq 2 before postBatch runs.
      blockWrites = false;
      writeGate.resolve();
      await flushPromise;

      assert.equal(postBatchStarted, true);
      assert.ok(sentBatchMaxSeq >= 1);
      assert.ok(
        finishedSeqsWhenPostStarted.some((s) => s >= sentBatchMaxSeq),
        `expected completed write with seq >= ${sentBatchMaxSeq}, saw ${JSON.stringify(finishedSeqsWhenPostStarted)}`,
      );
      assert.ok(
        diskSeqWhenPostStarted >= seq2,
        `expected on-disk seq >= ${seq2} (latest mutation during in-flight write), got ${diskSeqWhenPostStarted}`,
      );
    } finally {
      blockWrites = false;
      writeGate.resolve();
      await service.stop();
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("item 7: stopped service never overwrites state.json from late hooks", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-svc-7-"));
    const store = await Store.open(dir);
    const gate = deferred<void>();
    const paseo = makeFakePaseo({
      refetchTimeline: async () => {
        await gate.promise;
        return { entries: [{ turnId: "t1", item: { type: "user_message", text: HUB_PROMPT } }] };
      },
    });

    const service = new AttentionPushService(
      store,
      makeSettingsHandle({ events: { snapshot: false, "permission.requested": true, "permission.resolved": true, "turn.started": true, "turn.finished": true, "agent.archived": true, "workspace.archived": true } }),
      {
        startupDelayMs: 60_000,
        readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
        postBatch: async () => ({ ok: true, accepted: 1, duplicate: 0 }),
      },
    );
    service.start();
    await service.getStatus();

    const inFlightHook = service.onPermissionBefore(
      makeAgent(),
      { id: "req-late", name: "Bash", kind: "tool", input: { description: "Late hook" } },
      paseo,
    );
    await service.stop();

    // Simulate a new reloaded instance updating state.json on disk
    const reloadedStore = await Store.open(dir);
    reloadedStore.state.seq = 500;
    await reloadedStore.persistNow();
    const expectedOnDisk = await readFile(join(dir, "state.json"), "utf8");

    // Now unblock the old stopped instance's in-flight hook
    gate.resolve();
    await inFlightHook;
    await new Promise((r) => setTimeout(r, 20));

    assert.equal(await readFile(join(dir, "state.json"), "utf8"), expectedOnDisk);
    await reloadedStore.close();
    await rm(dir, { recursive: true, force: true });
  });

  it("item 8: HTTP 413 splits batch and drops an oversized single event so lane continues", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-svc-8-"));
    const store = await Store.open(dir);
    const seq1 = store.nextSeq();
    const seq2 = store.nextSeq();
    store.enqueue(
      {
        v: 1,
        id: "ev-huge",
        seq: seq1,
        at: new Date().toISOString(),
        install: store.state.install,
        lane: "acme",
        kind: "permission.requested",
        data: { requestId: "r-huge" },
      },
      { maxAgeHours: 72, maxQueue: 1000 },
    );
    store.enqueue(
      {
        v: 1,
        id: "ev-ok",
        seq: seq2,
        at: new Date().toISOString(),
        install: store.state.install,
        lane: "acme",
        kind: "permission.resolved",
        data: { requestId: "r-ok", behavior: "allow" },
      },
      { maxAgeHours: 72, maxQueue: 1000 },
    );
    await store.flush();

    const delivered: string[] = [];
    const seenAttempts: number[] = [];
    const service = new AttentionPushService(
      store,
      makeSettingsHandle({ events: { snapshot: false, "permission.requested": true, "permission.resolved": true, "turn.started": true, "turn.finished": true, "agent.archived": true, "workspace.archived": true } }),
      {
        startupDelayMs: 60_000,
        backoffMs: () => 10,
        readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
        postBatch: async (input: PostBatchInput): Promise<PostBatchResult> => {
          seenAttempts.push(input.events.length);
          if (input.events.some((e) => e.id === "ev-huge")) {
            return { ok: false, retryable: true, splitBatch: true, status: 413, error: "Batch too large (HTTP 413)" };
          }
          delivered.push(...input.events.map((e) => e.id));
          return { ok: true, accepted: input.events.length, duplicate: 0 };
        },
      },
    );

    service.start();
    await waitFor(() => delivered.includes("ev-ok") && store.state.queue.length === 0);
    assert.deepEqual(seenAttempts, [2, 1, 1]);
    assert.deepEqual(delivered, ["ev-ok"]);

    await service.stop();
    await rm(dir, { recursive: true, force: true });
  });

  it("item 9: no periodic snapshot while a lane is offline with an unsent one, a reconnect snapshot, nothing dropped", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-svc-9-"));
    const store = await Store.open(dir);
    let online = false;
    let failures = 0;
    const sent: AttentionEnvelope[] = [];
    const service = new AttentionPushService(
      store,
      makeSettingsHandle({ hubAgentsOnly: false }),
      {
        startupDelayMs: 60_000,
        backoffMs: () => 10,
        readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
        listAgentsCli: async () => [],
        postBatch: async (input) => {
          if (!online) {
            failures += 1;
            return { ok: false, retryable: true, status: 503, error: "down" };
          }
          sent.push(...input.events);
          return { ok: true, accepted: input.events.length, duplicate: 0 };
        },
      },
    );
    // try/finally: a failed assertion must still stop the service, or its retry timer keeps the test run alive.
    try {
      service.start();
      await service.getStatus();

      // The lane goes offline with one unsent snapshot.
      await service.takeSnapshot("start");
      await waitFor(() => failures >= 1);
      await new Promise((r) => setTimeout(r, 20));
      const snapshots = () => store.state.queue.filter((e) => e.kind === "snapshot");
      assert.equal(snapshots().length, 1);

      // Periodic snapshots add nothing while the lane is offline and one is already waiting.
      assert.equal(await service.takeSnapshot("periodic"), 0);
      assert.equal(await service.takeSnapshot("periodic"), 0);
      assert.equal(snapshots().length, 1);

      // Any other snapshot (start after a reload, an explicit request) is still made, and the queue keeps both.
      assert.equal(await service.takeSnapshot("start"), 1);
      assert.equal(snapshots().length, 2);
      const queuedIds = snapshots().map((e) => e.id);
      const highestQueuedSeq = Math.max(...store.state.queue.map((e) => e.seq));

      // Back online: every queued snapshot is delivered (none dropped), then a fresh reconnect snapshot follows,
      // although the first delivered batch already held snapshots.
      online = true;
      await waitFor(() => sent.some((e) => e.kind === "snapshot" && e.seq > highestQueuedSeq));
      const sentIds = new Set(sent.map((e) => e.id));
      for (const id of queuedIds) assert.ok(sentIds.has(id), `queued snapshot ${id} was dropped`);
      const reconnect = sent.find((e) => e.kind === "snapshot" && e.seq > highestQueuedSeq);
      assert.ok(reconnect, "no reconnect snapshot after the outage");

    } finally {
      await service.stop();
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("applies the agentCwd setting to every event it sends", async () => {
    for (const [mode, expected] of [
      ["full", "/work/acme/.worktrees/ACME-1/api"],
      ["relative", ".worktrees/ACME-1/api"],
      ["none", undefined],
    ] as const) {
      const dir = await mkdtemp(join(tmpdir(), "paseo-svc-cwd-"));
      const store = await Store.open(dir);
      const service = new AttentionPushService(
        store,
        makeSettingsHandle({ hubAgentsOnly: false, agentCwd: mode }),
        {
          startupDelayMs: 60_000,
          backoffMs: () => 60_000,
          readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
          postBatch: async () => ({ ok: false, retryable: true, status: 503, error: "hold the queue" }),
        },
      );
      try {
        service.start();
        await service.getStatus();
        await service.onPermissionBefore(
          makeAgent("agent-1", "/work/acme/.worktrees/ACME-1/api"),
          { id: "req-1", name: "Bash", kind: "tool", input: { description: "Run checks" } },
          makeFakePaseo({}),
        );
        const event = store.state.queue.find((e) => e.kind === "permission.requested");
        assert.ok(event?.agent, `mode ${mode}: no agent on the event`);
        assert.equal(event.agent.id, "agent-1");
        assert.equal(event.agent.cwd, expected, `mode ${mode}`);
        assert.equal("cwd" in event.agent, expected !== undefined, `mode ${mode}: cwd key present`);
      } finally {
        await service.stop();
        await rm(dir, { recursive: true, force: true });
      }
    }
  });

  it("item 10: drops disposed PaseoApi, falls back to CLI, and re-attaches fresh PaseoApi", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-svc-10-"));
    const store = await Store.open(dir);
    let cliListCalls = 0;
    const sent: AttentionEnvelope[] = [];

    const deadApi = makeFakePaseo({
      listAgents: async () => {
        throw new Error("Paseo API is disposed");
      },
    });
    const freshApi = makeFakePaseo({
      listAgents: async () => ({ entries: [], pageInfo: { hasMore: false, nextCursor: null } }),
    });

    const deps: Partial<ServiceDeps> = {
      startupDelayMs: 60_000,
      readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
      listAgentsCli: async () => {
        cliListCalls += 1;
        return [];
      },
      postBatch: async (input) => {
        sent.push(...input.events);
        return { ok: true, accepted: input.events.length, duplicate: 0 };
      },
    };

    const service = new AttentionPushService(store, makeSettingsHandle({ hubAgentsOnly: false }), deps);
    service.start();
    await service.getStatus();

    service.attach(deadApi);
    // Give start snapshot a moment or trigger explicitly
    await waitFor(() => cliListCalls >= 1 && sent.some((e) => e.kind === "snapshot"));
    assert.equal(service.isPaseoAttached, false);

    // Re-attaching a fresh PaseoApi succeeds and takes API snapshot without calling CLI again
    const cliCountBefore = cliListCalls;
    service.attach(freshApi);
    assert.equal(service.isPaseoAttached, true);
    await service.takeSnapshot("after-reattach");
    assert.equal(cliListCalls, cliCountBefore);

    await service.stop();
    await rm(dir, { recursive: true, force: true });
  });

  it("item 6 (round 2): keeps PaseoApi on ordinary errors and domain 'closed' messages; drops only on dead handle", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-svc-dead-api-"));
    const store = await Store.open(dir);
    let cliListCalls = 0;
    let listError: Error | null = null;
    let refreshError: Error | null = null;

    const flakyApi = makeFakePaseo({
      listAgents: async () => {
        if (listError) throw listError;
        return {
          entries: [{ agent: { id: "agent-1", cwd: "/work/acme", status: "running", archivedAt: null, background: false, workspaceId: "wks_1" } }],
          pageInfo: { hasMore: false, nextCursor: null },
        };
      },
      refreshAgent: async () => {
        if (refreshError) throw refreshError;
        return {
          id: "agent-1",
          cwd: "/work/acme",
          workspaceId: "wks_1",
          status: "running",
          archivedAt: null,
          background: false,
          pendingPermissions: [],
        };
      },
    });

    const service = new AttentionPushService(store, makeSettingsHandle({ hubAgentsOnly: false }), {
      startupDelayMs: 60_000,
      readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
      listAgentsCli: async () => {
        cliListCalls += 1;
        return [];
      },
      postBatch: async (input) => ({ ok: true, accepted: input.events.length, duplicate: 0 }),
    });
    service.start();
    await service.getStatus();
    service.attach(flakyApi);
    await waitFor(() => store.state.seq >= 1);

    // 1. Ordinary agents.list error (timeout) MUST NOT drop cached PaseoApi or trigger CLI fallback
    listError = new Error("Request timed out");
    await service.takeSnapshot("transient-timeout");
    assert.equal(service.isPaseoAttached, true, "ordinary agents.list error dropped PaseoApi");
    assert.equal(cliListCalls, 0);

    // 2. Domain error containing the word "closed" MUST NOT drop cached PaseoApi
    listError = null;
    refreshError = new Error("Agent session is closed");
    await service.takeSnapshot("domain-closed");
    assert.equal(service.isPaseoAttached, true, "domain 'Agent session is closed' dropped PaseoApi");
    assert.equal(cliListCalls, 0);

    listError = new Error("Workspace is closed");
    refreshError = null;
    await service.takeSnapshot("workspace-closed");
    assert.equal(service.isPaseoAttached, true, "domain 'Workspace is closed' dropped PaseoApi");
    assert.equal(cliListCalls, 0);

    // 3. Genuine dead handle ("Daemon client closed") MUST drop PaseoApi and fall back to CLI
    listError = new Error("Daemon client closed");
    await service.takeSnapshot("dead-client");
    assert.equal(service.isPaseoAttached, false, "genuine 'Daemon client closed' did not drop PaseoApi");
    assert.equal(cliListCalls, 1);

    await service.stop();
    await rm(dir, { recursive: true, force: true });
  });

  it("item 1 (round 2): sanitizes ACP command-in-name across hook, API snapshot, and CLI snapshot paths", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-svc-acp-"));
    const store = await Store.open(dir);
    const sent: AttentionEnvelope[] = [];
    const acpCmd = "Run command: curl -H 'Authorization: Bearer ACP_LIVE_SECRET_77' https://vault.internal";

    const paseo = makeFakePaseo({
      listAgents: async () => ({
        entries: [{ agent: { id: "agent-1", cwd: "/work/acme", status: "running", archivedAt: null, background: false, workspaceId: "wks_1" } }],
        pageInfo: { hasMore: false, nextCursor: null },
      }),
      refreshAgent: async () => ({
        id: "agent-1",
        cwd: "/work/acme",
        workspaceId: "wks_1",
        status: "running",
        archivedAt: null,
        background: false,
        pendingPermissions: [{ id: "req-api", name: acpCmd, kind: "shell", input: {} }],
      }),
    });

    const service = new AttentionPushService(store, makeSettingsHandle({ hubAgentsOnly: false }), {
      startupDelayMs: 60_000,
      readToken: async (lane) => ({ token: "tok-test", path: `/tmp/${lane}.token`, insecureMode: false }),
      listAgentsCli: async () => [
        { id: "agent-1", cwd: "/work/acme", status: "running", background: false, workspaceId: "wks_1" },
      ],
      inspectAgentCli: async () => ({
        id: "agent-1",
        cwd: "/work/acme",
        status: "running",
        archived: false,
        archivedAt: null,
        pendingPermissions: [{ id: "req-cli", name: acpCmd, kind: "shell", input: null }],
      }),
      postBatch: async (input) => {
        sent.push(...input.events);
        return { ok: true, accepted: input.events.length, duplicate: 0 };
      },
    });
    service.start();
    await service.getStatus();

    // 1. CLI snapshot path (before PaseoApi attached)
    await service.takeSnapshot("cli-check");
    // 2. Hook path + API snapshot path
    await service.onPermissionBefore(makeAgent(), { id: "req-hook", name: acpCmd, kind: "shell", input: {} }, paseo);
    await service.takeSnapshot("api-check");
    await waitFor(() => sent.length >= 3);

    const serialized = JSON.stringify(sent);
    for (const forbidden of ["ACP_LIVE_SECRET_77", "vault.internal", "curl", "Run command"]) {
      assert.equal(serialized.includes(forbidden), false, `leaked ${forbidden} in ${serialized}`);
    }
    const permEv = sent.find((e) => e.kind === "permission.requested")!;
    assert.equal(permEv.data.tool, "shell");
    assert.equal(permEv.data.summary, "shell");

    await service.stop();
    await rm(dir, { recursive: true, force: true });
  });
});
