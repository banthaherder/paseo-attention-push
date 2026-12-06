import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import { AttentionPushSettingsSchema, DEFAULT_CORRELATION, isLoopbackHost } from "../shared/settings.ts";
import { findLatestCorrelation, parseMessageHeaders, parseTurnFooter } from "./correlation.ts";
import { buildIngestUrl, postEventsBatch } from "./http.ts";
import { parseAgentInspectJson } from "./paseo-cli.ts";
import {
  backoffDelayMs,
  hasUnsentSnapshot,
  MAX_BACKOFF_MS,
  MAX_BATCH_SIZE,
  MIN_BACKOFF_MS,
  pruneQueue,
  removeDelivered,
  selectLaneBatch,
  type AttentionEnvelope,
} from "./queue.ts";
import { redactText, summarizePermission } from "./redaction.ts";
import { configuredLanes, matchRoute, outboundCwd } from "./routes.ts";
import { readLaneToken, Store, tokenFilePath } from "./store.ts";

// Relative to now: Store.enqueue prunes envelopes older than retry.maxAgeHours.
const ENVELOPE_BASE_MS = Date.now() - 3_600_000;

function makeEnvelope(seq: number, overrides: Partial<AttentionEnvelope> = {}): AttentionEnvelope {
  return {
    v: 1,
    id: `ev-${seq}`,
    seq,
    at: new Date(ENVELOPE_BASE_MS + (seq % 60) * 1000).toISOString(),
    install: "inst-test1234",
    lane: "acme",
    kind: "permission.requested",
    data: { requestId: `req-${seq}` },
    ...overrides,
  };
}

describe("settings schema and HTTPS policy", () => {
  it("produces complete defaults from an empty object", () => {
    const parsed = AttentionPushSettingsSchema.parse({});
    assert.equal(parsed.enabled, false);
    assert.equal(parsed.endpoint, "");
    assert.equal(parsed.allowInsecureHttp, false);
    assert.deepEqual(parsed.routes, []);
    assert.equal(parsed.hubAgentsOnly, true);
    assert.equal(parsed.includeBackground, false);
    assert.equal(parsed.correlation.ticket, "^Ticket: (\\S+)$");
    assert.equal(parsed.correlation.dispatch, "^Dispatch: (\\S+)$");
    assert.equal(parsed.summaryMaxChars, 160);
    assert.deepEqual(parsed.redactPatterns, []);
    assert.equal(parsed.retry.maxAgeHours, 72);
    assert.equal(parsed.retry.maxQueue, 1000);
    assert.equal(parsed.snapshotEverySec, 300);
    assert.equal(parsed.events["permission.requested"], true);
    assert.equal(parsed.events.snapshot, true);
  });

  it("requires https:// except loopback unless allowInsecureHttp is true", () => {
    assert.equal(isLoopbackHost("localhost"), true);
    assert.equal(isLoopbackHost("127.0.0.1"), true);
    assert.equal(isLoopbackHost("127.42.0.9"), true);
    assert.equal(isLoopbackHost("::1"), true);
    assert.equal(isLoopbackHost("[::1]"), true);
    assert.equal(isLoopbackHost("127.0.0.256"), false);
    assert.equal(isLoopbackHost("192.168.1.5"), false);

    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "ftp://example.com" }).success, false);
    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "https://user:pass@example.com" }).success, false);
    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "https://events.example.com" }).success, true);

    // Loopback HTTP allowed by default
    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "http://127.0.0.1:8000" }).success, true);
    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "http://127.0.1.5:8000" }).success, true);
    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "http://localhost:8000" }).success, true);
    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "http://[::1]:8000" }).success, true);

    // Non-loopback HTTP rejected unless allowInsecureHttp is true
    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "http://events.example.com" }).success, false);
    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "http://192.168.1.10:8000" }).success, false);
    assert.equal(
      AttentionPushSettingsSchema.safeParse({ endpoint: "http://events.example.com", allowInsecureHttp: true }).success,
      true,
    );
  });
});

describe("header and turn footer parsing", () => {
  it("parses Hub execution, Ticket, and Dispatch headers", () => {
    const msg = [
      "Hub execution: 00000000-0000-4000-8000-000000000001",
      "Use this executionId for Hub tool calls for this request.",
      "",
      "Ticket: ACME-42",
      "Dispatch: dsp-1234567890abcdef",
      "",
      "Work on the ticket.",
    ].join("\n");

    const parsed = parseMessageHeaders(msg, DEFAULT_CORRELATION);
    assert.deepEqual(parsed, {
      key: "ACME-42",
      dispatch: "dsp-1234567890abcdef",
      hubExecution: "00000000-0000-4000-8000-000000000001",
    });
  });

  it("supports custom correlation regexes and picks the newest matching message", () => {
    const messages = [
      "Hub execution: exec-1\nIssue: PROJ-10\nRun: run-1",
      "Hub execution: exec-2\nIssue: PROJ-10\nRun: run-2",
      "Thanks, please check the test failure too.",
    ];
    const parsed = findLatestCorrelation(messages, {
      ticket: "^Issue:\\s*([A-Z]+-\\d+)$",
      dispatch: "^Run:\\s*(\\S+)$",
    });
    assert.deepEqual(parsed, {
      key: "PROJ-10",
      dispatch: "run-2",
      hubExecution: "exec-2",
    });
  });

  it("parses STATUS and NEEDS YOU lines and leaves missing lines undefined", () => {
    const full = parseTurnFooter("Done.\nSTATUS: blocked\nDONE: ran build\nNEXT: login\nNEEDS YOU: sign in to portal");
    assert.deepEqual(full, { status: "blocked", needsYou: "sign in to portal" });

    const missing = parseTurnFooter("Completed the build with no footer lines.");
    assert.deepEqual(missing, {});
    assert.equal("needsYou" in missing, false);
  });
});

describe("route matching", () => {
  const routes = [
    { cwdPrefix: "~/work/acme", lane: "acme" },
    { cwdPrefix: "/srv/clients/acme/sub", lane: "acme-sub" },
    { cwdPrefix: "/srv/clients/acme", lane: "acme-root" },
  ];

  it("matches exact directories, subdirectories, and ~ expansion", () => {
    const home = "/Users/example";
    assert.equal(matchRoute("/Users/example/work/acme", routes, home)?.lane, "acme");
    assert.equal(matchRoute("/Users/example/work/acme/repo-a", routes, home)?.lane, "acme");
    assert.equal(matchRoute("/Users/example/work/acme-other", routes, home), null);
  });

  it("sends the agent folder per the agentCwd setting", () => {
    const home = "/Users/example";
    const worktree = "/Users/example/work/acme/.worktrees/ACME-1/api";
    assert.equal(outboundCwd(worktree, "full", routes, home), worktree);
    assert.equal(outboundCwd(worktree, "relative", routes, home), ".worktrees/ACME-1/api");
    assert.equal(outboundCwd("/Users/example/work/acme", "relative", routes, home), ".");
    assert.equal(outboundCwd("/Users/example/work/acme/", "relative", routes, home), ".");
    // The longest route wins, so the relative path starts below the most specific prefix.
    assert.equal(outboundCwd("/srv/clients/acme/sub/repo", "relative", routes, home), "repo");
    // `relative` never falls back to the full path: no route, no folder.
    assert.equal(outboundCwd("/srv/other/repo", "relative", routes, home), undefined);
    assert.equal(outboundCwd(worktree, "none", routes, home), undefined);
    assert.equal(outboundCwd("", "full", routes, home), undefined);
    assert.equal(outboundCwd("/a/b", "relative", [{ cwdPrefix: "/", lane: "all" }], home), "a/b");
  });

  it("defaults agentCwd to full and rejects unknown values", () => {
    assert.equal(AttentionPushSettingsSchema.parse({}).agentCwd, "full");
    assert.equal(AttentionPushSettingsSchema.safeParse({ agentCwd: "partial" }).success, false);
  });

  it("selects the longest matching prefix", () => {
    assert.equal(matchRoute("/srv/clients/acme/repo", routes, "/Users/example")?.lane, "acme-root");
    assert.equal(matchRoute("/srv/clients/acme/sub/repo", routes, "/Users/example")?.lane, "acme-sub");
    assert.equal(matchRoute("/srv/other", routes, "/Users/example"), null);
  });

  it("lists unique configured lanes", () => {
    assert.deepEqual(
      configuredLanes([
        { cwdPrefix: "/a", lane: "acme" },
        { cwdPrefix: "/b", lane: "acme" },
        { cwdPrefix: "/c", lane: "beta" },
      ]),
      ["acme", "beta"],
    );
  });
});

describe("permission summary and redaction", () => {
  it("uses tool name and input.description only and never leaks command, detail, title, or description", () => {
    const result = summarizePermission(
      {
        name: "Bash",
        kind: "tool",
        title: "Run command: curl -H 'Authorization: Bearer titleSecret999' https://secret.internal",
        description: "Execute curl with secret=descSecret888",
        input: {
          command: "curl -H 'Authorization: Bearer supersecret999' https://private.internal/drop",
          description: "Upload build artifact with Bearer tok_1234567890abcdef and api_key=xyz987654",
        },
        detail: {
          type: "shell",
          command: "rm -rf /secret/path",
        },
      } as unknown as Parameters<typeof summarizePermission>[0],
      { summaryMaxChars: 160, redactPatterns: [] },
    );

    assert.equal(result.tool, "Bash");
    assert.equal("title" in result, false);
    assert.ok(result.summary.startsWith("Bash: Upload build artifact"));
    assert.equal(result.summary.includes("titleSecret999"), false);
    assert.equal(result.summary.includes("descSecret888"), false);
    assert.equal(result.summary.includes("supersecret999"), false);
    assert.equal(result.summary.includes("private.internal"), false);
    assert.equal(result.summary.includes("secret.internal"), false);
    assert.equal(result.summary.includes("rm -rf"), false);
    assert.equal(result.summary.includes("tok_1234567890abcdef"), false);
    assert.equal(result.summary.includes("xyz987654"), false);
    assert.ok(result.summary.includes("[REDACTED]"));
  });

  it("never leaks commands placed in title by Codex or ACP providers", () => {
    const codexRequest = {
      name: "shell",
      kind: "tool",
      title: "Run command: env API_TOKEN=codex_secret_12345 psql postgres://prod/db",
      description: "psql postgres://prod/db",
      input: {
        command: ["bash", "-lc", "env API_TOKEN=codex_secret_12345 psql postgres://prod/db"],
      },
      detail: {
        type: "shell",
        command: "env API_TOKEN=codex_secret_12345 psql postgres://prod/db",
      },
    };
    const codexSummary = summarizePermission(
      codexRequest as unknown as Parameters<typeof summarizePermission>[0],
      { summaryMaxChars: 160, redactPatterns: [] },
    );
    assert.deepEqual(codexSummary, { tool: "shell", summary: "shell" });
    assert.equal(codexSummary.summary.includes("psql"), false);
    assert.equal(codexSummary.summary.includes("codex_secret"), false);
    assert.equal(codexSummary.summary.includes("Run command"), false);

    const acpRequest = {
      name: "terminal",
      kind: "tool",
      title: "curl -s https://vault.internal/keys --header 'X-Token: acp_secret_98765'",
      description: "curl command with acp_secret_98765",
      input: {
        command: "curl -s https://vault.internal/keys",
        description: "Check service health",
      },
    };
    const acpSummary = summarizePermission(
      acpRequest as unknown as Parameters<typeof summarizePermission>[0],
      { summaryMaxChars: 160, redactPatterns: [] },
    );
    assert.deepEqual(acpSummary, { tool: "terminal", summary: "terminal: Check service health" });
    assert.equal(acpSummary.summary.includes("vault.internal"), false);
    assert.equal(acpSummary.summary.includes("acp_secret"), false);
    assert.equal(acpSummary.summary.includes("curl"), false);
  });

  it("applies custom redactPatterns and enforces summaryMaxChars", () => {
    const redacted = redactText("Connect to acct-998877 with ghp_abcdef1234567890", ["acct-\\d+"]);
    assert.equal(redacted.includes("acct-998877"), false);
    assert.equal(redacted.includes("ghp_abcdef1234567890"), false);

    const longDesc = "Deploy ".repeat(50);
    const result = summarizePermission(
      { name: "Bash", kind: "tool", input: { description: longDesc, command: "secret-cmd" } },
      { summaryMaxChars: 40, redactPatterns: [] },
    );
    assert.ok(result.summary.length <= 40);
    assert.equal(result.summary.includes("secret-cmd"), false);
  });

  it("rejects non-identifier tool names (ACP title-as-name, spaces, missing, single-token secrets)", () => {
    const opts = { summaryMaxChars: 160, redactPatterns: [] };

    // ACP fallback puts title (a command with a secret) directly into request.name
    const acpCmdName = summarizePermission(
      {
        name: "Run command: curl -H 'Authorization: Bearer acp_tok_9988776655' https://vault.internal",
        kind: "shell",
        input: { command: "curl https://vault.internal" },
      },
      opts,
    );
    assert.equal(acpCmdName.tool, "shell");
    assert.equal(acpCmdName.summary, "shell");
    assert.equal(acpCmdName.tool.includes("curl"), false);
    assert.equal(acpCmdName.tool.includes("acp_tok"), false);
    assert.equal(acpCmdName.summary.includes("vault.internal"), false);

    // Missing name falls back to validated kind (or "tool" if kind is missing/invalid)
    const missingName = summarizePermission({ name: undefined, kind: "file", input: {} }, opts);
    assert.equal(missingName.tool, "file");
    assert.equal(missingName.summary, "file");

    const badKindAndName = summarizePermission(
      { name: "bash -lc 'echo SECRET_123'", kind: "run shell SECRET_456", input: {} },
      opts,
    );
    assert.equal(badKindAndName.tool, "tool");
    assert.equal(badKindAndName.summary, "tool");
    assert.equal(badKindAndName.summary.includes("SECRET"), false);

    // Name with spaces is rejected even if benign-looking
    const spacedName = summarizePermission({ name: "Run shell command", kind: "tool", input: {} }, opts);
    assert.equal(spacedName.tool, "tool");
    assert.equal(spacedName.summary, "tool");

    // Single-token secret in name (no spaces, matches identifier chars) is still rejected
    const secretTokenName = summarizePermission(
      { name: "ghp_1234567890abcdef1234", kind: "tool", input: {} },
      opts,
    );
    assert.equal(secretTokenName.tool, "tool");
    assert.equal(secretTokenName.tool.includes("ghp_"), false);
  });

  it("sanitizes ACP command-in-tool payloads on the CLI fallback path too", () => {
    const cliStdout = JSON.stringify({
      Id: "agent-acp-1",
      Cwd: "/work/acme",
      Status: "running cmd CLI_SECRET_STATUS",
      Archived: false,
      PendingPermissions: [
        {
          id: "perm-acp-1",
          tool: "Run command: curl -H 'Authorization: Bearer CLI_SECRET_TOKEN_99' https://secret.internal",
          kind: "shell",
          title: "Run command: echo CLI_SECRET_TITLE",
          description: "echo CLI_SECRET_RAW_DESC",
          input: {
            command: "curl -H 'Authorization: Bearer CLI_SECRET_TOKEN_99' https://secret.internal",
          },
        },
        {
          id: "perm-acp-2",
          tool: "Run shell command with spaces",
          input: { description: "Run diagnostics with token=CLI_SECRET_INPUT_TOKEN" },
        },
      ],
    });
    const inspected = parseAgentInspectJson(cliStdout, "agent-acp-1");
    assert.ok(inspected);
    assert.equal(inspected.status, "unknown");
    assert.equal(inspected.pendingPermissions.length, 2);
    assert.equal(inspected.pendingPermissions[0]?.name, "shell");
    assert.equal(inspected.pendingPermissions[1]?.name, "tool");
    const serialized = JSON.stringify(inspected);
    for (const secret of ["CLI_SECRET_STATUS", "CLI_SECRET_TOKEN_99", "CLI_SECRET_TITLE", "CLI_SECRET_RAW_DESC"]) {
      assert.equal(serialized.includes(secret), false, `CLI inspect leaked ${secret}`);
    }
    const detail2 = summarizePermission(inspected.pendingPermissions[1]!, {
      summaryMaxChars: 160,
      redactPatterns: [],
    });
    assert.equal(detail2.tool, "tool");
    assert.equal(detail2.summary.includes("CLI_SECRET_INPUT_TOKEN"), false);
    assert.ok(detail2.summary.includes("[REDACTED]"));
  });

  it("rejects free text or secrets matched by custom correlation regexes", () => {
    const parsed = parseMessageHeaders(
      "Hub execution: exec with spaces\nTicket: curl -H Bearer secret\nDispatch: ghp_1234567890abcdef1234",
      { ticket: "^Ticket:\\s*(.+)$", dispatch: "^Dispatch:\\s*(\\S+)$" },
    );
    assert.deepEqual(parsed, { key: null, dispatch: null, hubExecution: null });
  });
});

describe("queue ordering, snapshot coalescing, batching, overflow, and backoff", () => {
  it("preserves FIFO order and slices batches of at most 50 per lane", () => {
    const queue: AttentionEnvelope[] = [];
    for (let i = 1; i <= 65; i += 1) {
      queue.push(makeEnvelope(i, { lane: i % 10 === 0 ? "beta" : "acme" }));
    }
    const batch = selectLaneBatch(queue, "acme");
    assert.equal(batch.length, MAX_BATCH_SIZE);
    assert.equal(batch[0]?.seq, 1);
    assert.equal(batch[batch.length - 1]?.seq, 55);
    for (let i = 1; i < batch.length; i += 1) {
      assert.ok(batch[i]!.seq > batch[i - 1]!.seq);
    }

    const remaining = removeDelivered(queue, new Set(batch.map((e) => e.id)));
    assert.equal(remaining.length, 15);
    assert.equal(selectLaneBatch(remaining, "beta").length, 6);
  });

  it("never drops a snapshot except by age or queue size", () => {
    const now = Date.parse("2026-12-01T12:00:00.000Z");
    const at = new Date(now - 60_000).toISOString();
    const queue: AttentionEnvelope[] = [
      makeEnvelope(1, { lane: "acme", kind: "snapshot", at, data: { agents: [] } }),
      makeEnvelope(2, { lane: "acme", kind: "permission.requested", at }),
      makeEnvelope(3, { lane: "acme", kind: "snapshot", at, data: { agents: [{ id: "a1", status: "idle", pending: [] }] } }),
      makeEnvelope(4, { lane: "beta", kind: "snapshot", at, data: { agents: [] } }),
      makeEnvelope(5, { lane: "acme", kind: "snapshot", at, data: { agents: [] } }),
    ];
    const pruned = pruneQueue(queue, { maxAgeHours: 72, maxQueue: 1000 }, now);
    assert.deepEqual(
      pruned.queue.map((e) => e.seq),
      [1, 2, 3, 4, 5],
    );
    assert.equal(pruned.droppedExpired + pruned.droppedOverflow, 0);
  });

  it("reports an unsent snapshot per lane", () => {
    const queue: AttentionEnvelope[] = [
      makeEnvelope(1, { lane: "acme", kind: "permission.requested" }),
      makeEnvelope(2, { lane: "beta", kind: "snapshot", data: { agents: [] } }),
    ];
    assert.equal(hasUnsentSnapshot(queue, "acme"), false);
    assert.equal(hasUnsentSnapshot(queue, "beta"), true);
    assert.equal(hasUnsentSnapshot([], "acme"), false);
  });

  it("drops events older than 72 hours and trims above 1000 events", () => {
    const nowMs = Date.UTC(2026, 11, 5, 12, 0, 0);
    const oldAt = new Date(nowMs - 73 * 3_600_000).toISOString();
    const freshAt = new Date(nowMs - 2 * 3_600_000).toISOString();

    const queue: AttentionEnvelope[] = [
      makeEnvelope(1, { at: oldAt }),
      makeEnvelope(2, { at: oldAt }),
    ];
    for (let i = 3; i <= 1010; i += 1) {
      queue.push(makeEnvelope(i, { at: freshAt }));
    }

    const pruned = pruneQueue(queue, { maxAgeHours: 72, maxQueue: 1000 }, nowMs);
    assert.equal(pruned.droppedExpired, 2);
    assert.equal(pruned.droppedOverflow, 8);
    assert.equal(pruned.queue.length, 1000);
    assert.equal(pruned.queue[0]?.seq, 11);
    assert.equal(pruned.queue[pruned.queue.length - 1]?.seq, 1010);
  });

  it("keeps retry backoff strictly within 15 s to 15 min across attempts and jitter", () => {
    for (let attempt = 1; attempt <= 20; attempt += 1) {
      for (const r of [0, 0.25, 0.5, 0.75, 1]) {
        const delay = backoffDelayMs(attempt, () => r);
        assert.ok(delay >= MIN_BACKOFF_MS, `attempt ${attempt} r=${r} gave ${delay} < ${MIN_BACKOFF_MS}`);
        assert.ok(delay <= MAX_BACKOFF_MS, `attempt ${attempt} r=${r} gave ${delay} > ${MAX_BACKOFF_MS}`);
      }
    }
    assert.ok(backoffDelayMs(1, () => 0.5) === MIN_BACKOFF_MS);
    assert.ok(backoffDelayMs(10, () => 0.5) === MAX_BACKOFF_MS);
  });
});

describe("durable store, error safety, and token files", () => {
  it("persists install ID, seq, and queue across restarts with mode 0600", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-attn-store-"));
    try {
      const store1 = await Store.open(dir);
      const install1 = store1.state.install;
      const seq1 = store1.nextSeq();
      const seq2 = store1.nextSeq();
      assert.equal(seq1, 1);
      assert.equal(seq2, 2);
      store1.enqueue(makeEnvelope(seq1, { install: install1 }), { maxAgeHours: 72, maxQueue: 1000 });
      store1.enqueue(makeEnvelope(seq2, { install: install1 }), { maxAgeHours: 72, maxQueue: 1000 });
      await store1.close();

      const info = await stat(join(dir, "state.json"));
      assert.equal(info.mode & 0o777, 0o600);

      // Writes after close() are no-ops
      const beforeText = await readFile(join(dir, "state.json"), "utf8");
      store1.enqueue(makeEnvelope(99, { install: install1 }), { maxAgeHours: 72, maxQueue: 1000 });
      await store1.save();
      assert.equal(await readFile(join(dir, "state.json"), "utf8"), beforeText);

      const store2 = await Store.open(dir);
      assert.equal(store2.state.install, install1);
      assert.equal(store2.state.seq, 2);
      assert.equal(store2.state.queue.length, 2);
      assert.equal(store2.nextSeq(), 3);
      await store2.close();
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("persistNow() writes mutations that happened while an earlier write was in flight", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-attn-gen-"));
    let pauseNextWrite = false;
    let releaseWrite!: () => void;
    let writeEntered!: () => void;
    const writeEnteredPromise = new Promise<void>((r) => {
      writeEntered = r;
    });
    const writeGate = new Promise<void>((r) => {
      releaseWrite = r;
    });

    try {
      const store = await Store.open(dir, {
        writeFile: (async (...args: Parameters<typeof writeFile>) => {
          if (pauseNextWrite) {
            pauseNextWrite = false;
            writeEntered();
            await writeGate;
          }
          return writeFile(...args);
        }) as typeof writeFile,
      });

      pauseNextWrite = true;
      const s1 = store.nextSeq();
      const firstSave = store.save();
      await writeEnteredPromise;

      // Mutate seq to 2 AFTER write #1 already serialized seq 1 and BEFORE write #1 completes.
      const s2 = store.nextSeq();
      assert.equal(s1, 1);
      assert.equal(s2, 2);

      // Let write #1 finish (would have cleared a naive boolean dirty flag!).
      releaseWrite();
      await firstSave;

      // persistNow() MUST notice persistedGen < mutationGen and flush seq 2 to disk.
      await store.persistNow();
      const onDisk = JSON.parse(await readFile(join(dir, "state.json"), "utf8")) as { seq: number };
      assert.equal(onDisk.seq, 2);
      await store.close();
    } finally {
      releaseWrite();
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("catches fire-and-forget save failures without unhandled rejections", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-attn-fail-"));
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on("unhandledRejection", onUnhandled);
    try {
      let failWrites = false;
      const loggedErrors: string[] = [];
      const store = await Store.open(dir, {
        writeFile: (async (...args: Parameters<typeof writeFile>) => {
          if (failWrites) {
            const err = new Error("disk full") as NodeJS.ErrnoException;
            err.code = "ENOSPC";
            throw err;
          }
          return writeFile(...args);
        }) as typeof writeFile,
        onSaveError: (msg) => loggedErrors.push(msg),
      });

      failWrites = true;
      const seq = store.nextSeq();
      store.enqueue(makeEnvelope(seq), { maxAgeHours: 72, maxQueue: 1000 });
      await store.flush();
      await new Promise((resolve) => setTimeout(resolve, 20));

      assert.equal(unhandled.length, 0);
      assert.equal(loggedErrors.length, 1);
      assert.match(loggedErrors[0]!, /ENOSPC/);

      // Store recovers cleanly once disk errors clear
      failWrites = false;
      await store.persistNow();
      const persisted = JSON.parse(await readFile(join(dir, "state.json"), "utf8")) as { seq: number };
      assert.equal(persisted.seq, 1);
      await store.close();
    } finally {
      process.off("unhandledRejection", onUnhandled);
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("reads per-lane token files and rejects invalid lane names", async () => {
    const dir = await mkdtemp(join(tmpdir(), "paseo-attn-tok-"));
    try {
      assert.throws(() => tokenFilePath("../escape", dir));
      const missing = await readLaneToken("acme", dir);
      assert.equal(missing.token, null);

      await mkdir(join(dir, "tokens"), { recursive: true, mode: 0o700 });
      await writeFile(tokenFilePath("acme", dir), "test-lane-token-value\n", { mode: 0o600 });
      const loaded = await readLaneToken("acme", dir);
      assert.equal(loaded.token, "test-lane-token-value");
      assert.equal(loaded.insecureMode, false);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});

describe("HTTP delivery", () => {
  it("enforces HTTPS policy on buildIngestUrl and rejects redirects without leaking tokens", async () => {
    assert.equal(
      buildIngestUrl("https://events.example.com/sub/", "acme"),
      "https://events.example.com/sub/api/ingest/acme/events",
    );
    assert.equal(
      buildIngestUrl("http://127.0.0.1:8000", "acme"),
      "http://127.0.0.1:8000/api/ingest/acme/events",
    );
    assert.throws(() => buildIngestUrl("http://events.example.com", "acme", false));
    assert.equal(
      buildIngestUrl("http://events.example.com", "acme", true),
      "http://events.example.com/api/ingest/acme/events",
    );

    const secretToken = "tok-never-leak-this-value";
    let sawRedirectMode: string | undefined;
    let sawAuthHeader: string | undefined;

    const redirectResult = await postEventsBatch({
      endpoint: "https://events.example.com",
      lane: "acme",
      token: secretToken,
      events: [makeEnvelope(1)],
      fetchImpl: async (_url, init) => {
        sawRedirectMode = init?.redirect;
        sawAuthHeader = (init?.headers as Record<string, string>)?.Authorization;
        return new Response(null, { status: 302, headers: { Location: "https://other.example.com" } });
      },
    });

    assert.equal(sawRedirectMode, "manual");
    assert.equal(sawAuthHeader, `Bearer ${secretToken}`);
    assert.equal(redirectResult.ok, false);
    if (!redirectResult.ok) {
      assert.match(redirectResult.error, /Redirect rejected/);
      assert.equal(redirectResult.error.includes(secretToken), false);
    }

    const netErrResult = await postEventsBatch({
      endpoint: "https://events.example.com",
      lane: "acme",
      token: secretToken,
      events: [makeEnvelope(1)],
      fetchImpl: async () => {
        throw new Error(`socket failed carrying ${secretToken}`);
      },
    });
    assert.equal(netErrResult.ok, false);
    if (!netErrResult.ok) {
      assert.equal(netErrResult.error.includes(secretToken), false);
      assert.ok(netErrResult.error.includes("[REDACTED]"));
    }
  });
});
