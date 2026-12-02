# Paseo Attention Push

Paseo Attention Push sends agent attention events from a Paseo daemon to an HTTP endpoint. It sends permission prompts, permission resolutions, turn starts, turn results, archives, and periodic snapshots.

## What it does

- Observes agent lifecycle hooks on the daemon for configured folder routes.
- Extracts ticket and dispatch correlation headers from the latest user message with configurable regexes.
- Builds redacted, length-limited permission summaries from only the tool name and `input.description`.
- Never sends permission `title`, permission `description`, shell commands, tool `detail` blocks, or raw tool `input` payloads.
- Stores an install ID, sequence counter, and event queue on disk with mode `0600`.
- Posts batches of at most 50 events to `<endpoint>/api/ingest/<lane>/events`.
- Requires `https://` for non-loopback endpoints unless `allowInsecureHttp` is `true`.
- Rejects HTTP redirects so lane bearer tokens go only to the configured endpoint.
- Retries failed deliveries with jitter from 15 seconds to 15 minutes.
- Sends `turn.started` when a turn starts. The event tells what sent the message that started the turn: a Hub run, a person, another agent, or `unknown`. For a Hub run, it also carries the Dispatch line of that message. It never sends the message text.
- Keeps a list of the agents that it reported with a pending permission request. At each snapshot, it looks up each listed agent that is not live. If that agent is archived or gone, the plugin sends the `agent.archived` event that the endpoint did not get. For example, a daemon crash or a disabled plugin can lose that event.
- Sends a snapshot at start, on a schedule, and after reconnect.
- Makes no periodic snapshot for a lane that is offline and holds an unsent snapshot. The queue drops a snapshot only for age or queue size.

This plugin is push-only in v1. It does not answer permissions, cancel turns, archive agents, or write agent metadata.

## How it reads daemon state

The Paseo app calls the plugin RPC `attention_push.attach` at load to share a live `PaseoApi` handle with the plugin. Hooks also attach that handle when they fire.

When no live `PaseoApi` handle is ready, or when a cached handle fails, the plugin runs the `paseo` CLI as a fallback. It runs `paseo agent ls` and `paseo agent inspect` to build snapshots. For this fallback, `paseo` must exist on the daemon `PATH` or at the `PASEO_CLI` environment variable path.

## Requirements

- Paseo 0.18.0 or newer with plugins enabled on the daemon.
- `paseo` on the daemon `PATH` (or set `PASEO_CLI`) for CLI snapshot fallback.
- One HTTP endpoint that accepts `POST /api/ingest/<lane>/events` with `Authorization: Bearer <token>`.

## Install

Install from a local clone of this repository:

```sh
paseo plugin install /absolute/path/to/paseo-attention-push
```

Check that the plugin reaches the `running` state:

```sh
paseo plugin ls paseo-attention-push
```

No runtime packages need installation. Paseo provides `@getpaseo/plugin` and `zod`.

## Configure

1. Create the token directory with mode `0700`:

   ```sh
   mkdir -p -m 700 ~/.paseo/plugin-data/paseo-attention-push/tokens
   ```

2. Write one token file per lane with mode `0600`, for example `acme`:

   ```sh
   umask 077 && printf '%s\n' '<lane-token>' > ~/.paseo/plugin-data/paseo-attention-push/tokens/acme.token
   ```

3. Open Settings, Plugins, Attention Push in Paseo.
4. Enter the base `endpoint` URL, for example `https://events.example.com`.
5. Add a route in `routes`, for example `lane: acme` and `cwdPrefix: /path/to/acme`.
6. Enable `enabled` and save.

## Settings reference

| Field | Default | Description |
| --- | --- | --- |
| `enabled` | `false` | Enables event collection and HTTP delivery. |
| `endpoint` | `""` | Base `https://` URL without credentials. Loopback hosts also accept `http://`. |
| `allowInsecureHttp` | `false` | Permits plain `http://` endpoints on non-loopback hosts. Keep `false` outside trusted private networks. |
| `routes` | `[]` | List of `{ cwdPrefix, lane }` route entries. |
| `hubAgentsOnly` | `true` | Requires both a Hub execution header and a ticket header match. |
| `includeBackground` | `false` | Includes background helper agents inside matched routes. |
| `agentCwd` | `full` | Sets the agent folder in each event: `full` (the full path), `relative` (the path inside the matched route, for example `.worktrees/ACME-42/api`), or `none` (no folder). |
| `correlation.ticket` | `^Ticket: (\S+)$` | Multiline regex with capture group 1 for `key`. |
| `correlation.dispatch` | `^Dispatch: (\S+)$` | Multiline regex with capture group 1 for `dispatch`. |
| `events` | all `true` | Enables or disables each of the 7 event kinds. |
| `summaryMaxChars` | `160` | Maximum summary length in characters (20 to 1000). |
| `redactPatterns` | `[]` | Extra regexes replaced with `[REDACTED]`. |
| `retry.maxAgeHours` | `72` | Drops queued events older than this age in hours. |
| `retry.maxQueue` | `1000` | Maximum queued events before oldest events drop. |
| `snapshotEverySec` | `300` | Periodic snapshot interval in seconds (`0` disables timer). |

## Event envelope v1

Every request sends `{ "events": [ ... ] }` with at most 50 envelopes per batch:

```json
{
  "v": 1,
  "id": "uuid",
  "seq": 12,
  "at": "2026-12-01T08:00:00.000Z",
  "install": "inst-0123456789abcdef",
  "lane": "acme",
  "kind": "permission.requested",
  "key": "ACME-42",
  "dispatch": "dsp-0123456789abcdef",
  "hubExecution": "00000000-0000-4000-8000-000000000001",
  "agent": {
    "id": "agent-id",
    "workspaceId": "wks_id",
    "cwd": "/path/to/acme"
  },
  "data": {
    "requestId": "permission-id",
    "kind": "tool",
    "tool": "Bash",
    "summary": "Bash: Create marker file"
  }
}
```

Supported event kinds:

- `permission.requested`: `{ requestId, kind, tool, summary }`
- `permission.resolved`: `{ requestId, behavior }`
- `turn.started`: `{ turnId, startedBy, dispatch? }`. `startedBy` is `hub`, `user`, `agent`, or `unknown`. `dispatch` is the Dispatch line of the message that started the turn, only for a Hub run.
- `turn.finished`: `{ turnId, outcome, status?, needsYou? }`
- `agent.archived`: `{ archivedAt }`. An archive that the plugin finds late (see above) uses the archive time as `at` when it knows that time and it is less than 48 hours old.
- `workspace.archived`: `{ workspaceId, archivedAt }`
- `snapshot`: `{ agents: [{ id, workspaceId?, key?, dispatch?, status, pending, pendingDetails? }] }`

## Security

- Store lane tokens only in `~/.paseo/plugin-data/paseo-attention-push/tokens/<lane>.token` with mode `0600`.
- Never place tokens in plugin settings, because paired clients can read host settings.
- Use `https://` for remote endpoints. Plain `http://` works on loopback (`localhost`, `127.0.0.0/8`, `::1`) or when `allowInsecureHttp` is `true`.
- The plugin rejects `3xx` redirects and never logs bearer tokens.
- Permission summaries use only a validated tool identifier (else `kind` or `tool`) and redacted `input.description`. The plugin never sends `title` or `description`.

## Develop

Run typecheck and unit tests from the plugin directory:

```sh
npm install
npm run typecheck
npm test
paseo plugin reload paseo-attention-push
```

## License

MIT. See [LICENSE](LICENSE).
