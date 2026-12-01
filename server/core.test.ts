import assert from "node:assert/strict";
import { mkdtemp, rm, stat, writeFile, mkdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import { AttentionPushSettingsSchema, DEFAULT_CORRELATION } from "../shared/settings.ts";
import { findLatestCorrelation, parseMessageHeaders, parseTurnFooter } from "./correlation.ts";
import { buildIngestUrl, postEventsBatch } from "./http.ts";
import {
  backoffDelayMs,
  MAX_BACKOFF_MS,
  MAX_BATCH_SIZE,
  MIN_BACKOFF_MS,
  pruneQueue,
  removeDelivered,
  selectLaneBatch,
  type AttentionEnvelope,
} from "./queue.ts";
import { redactText, summarizePermission } from "./redaction.ts";
import { configuredLanes, matchRoute } from "./routes.ts";
import { readLaneToken, Store, tokenFilePath } from "./store.ts";

function makeEnvelope(seq: number, overrides: Partial<AttentionEnvelope> = {}): AttentionEnvelope {
  return {
    v: 1,
    id: `ev-${seq}`,
    seq,
    at: new Date(Date.UTC(2026, 11, 1, 8, 0, seq % 60)).toISOString(),
    install: "inst-test1234",
    lane: "acme",
    kind: "permission.requested",
    data: { requestId: `req-${seq}` },
    ...overrides,
  };
}

describe("settings schema", () => {
  it("produces complete defaults from an empty object", () => {
    const parsed = AttentionPushSettingsSchema.parse({});
    assert.equal(parsed.enabled, false);
    assert.equal(parsed.endpoint, "");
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

  it("rejects endpoints with embedded credentials or bad schemes", () => {
    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "ftp://example.com" }).success, false);
    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "https://user:pass@example.com" }).success, false);
    assert.equal(AttentionPushSettingsSchema.safeParse({ endpoint: "https://events.example.com" }).success, true);
  });
});

describe("header and turn footer parsing", () => {
  it("parses Hub execution, Ticket, and Dispatch headers", () => {
    const msg = [
      "Hub execution: ec50d9a2-45c7-5b81-adeb-43dc1e868b8e",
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
      hubExecution: "ec50d9a2-45c7-5b81-adeb-43dc1e868b8e",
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
  it("uses tool name and input.description and never leaks command or detail", () => {
    const result = summarizePermission(
      {
        name: "Bash",
        kind: "tool",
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
    assert.ok(result.summary.startsWith("Bash: Upload build artifact"));
    assert.equal(result.summary.includes("supersecret999"), false);
    assert.equal(result.summary.includes("private.internal"), false);
    assert.equal(result.summary.includes("rm -rf"), false);
    assert.equal(result.summary.includes("tok_1234567890abcdef"), false);
    assert.equal(result.summary.includes("xyz987654"), false);
    assert.ok(result.summary.includes("[REDACTED]"));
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
});

describe("queue ordering, batching, overflow, and backoff", () => {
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

describe("durable store and token files", () => {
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
      await store1.flush();

      const info = await stat(join(dir, "state.json"));
      assert.equal(info.mode & 0o777, 0o600);

      const store2 = await Store.open(dir);
      assert.equal(store2.state.install, install1);
      assert.equal(store2.state.seq, 2);
      assert.equal(store2.state.queue.length, 2);
      assert.equal(store2.nextSeq(), 3);
      await store2.flush();
    } finally {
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
  it("builds exact ingest URL and rejects redirects without leaking tokens", async () => {
    assert.equal(
      buildIngestUrl("https://events.example.com/sub/", "acme"),
      "https://events.example.com/sub/api/ingest/acme/events",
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
