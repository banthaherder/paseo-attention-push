# Paseo Attention Push

Paseo Attention Push sends agent attention events from a Paseo daemon to an HTTP endpoint. It sends permission prompts, permission resolutions, turn results, archives, and periodic snapshots.

## What it does

- Observes agent lifecycle hooks on the daemon for configured folder routes.
- Extracts ticket and dispatch correlation headers from the latest user message with configurable regexes.
- Builds redacted, length-limited summaries for permission prompts.
- Never sends shell commands, tool `detail` blocks, or raw tool `input` payloads.
- Stores an install ID, sequence counter, and event queue on disk with mode `0600`.
- Posts batches of at most 50 events to `<endpoint>/api/ingest/<lane>/events`.
- Rejects HTTP redirects so lane bearer tokens go only to the configured endpoint.
- Retries failed deliveries with jitter from 15 seconds to 15 minutes.
- Sends a snapshot at start, on a schedule, and after reconnect.

This plugin is push-only in v1. It does not answer permissions, cancel turns, archive agents, or write agent metadata.

## Requirements

- Paseo 0.18.0 or newer with plugins enabled on the daemon.
- One HTTP endpoint that accepts `POST /api/ingest/<lane>/events` with `Authorization: Bearer <token>`.

## Install

Install from a local clone of this repository:

```sh
paseo plugin install /absolute/path/to/paseo-attention-push
```

Verify that the plugin reaches the `running` state:

```sh
paseo plugin ls paseo-attention-push
```

No runtime dependencies need installation. Paseo provides `@getpaseo/plugin` and `zod`.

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
| `endpoint` | `""` | Base `http://` or `https://` URL without credentials. |
| `routes` | `[]` | List of `{ cwdPrefix, lane }` route entries. |
| `hubAgentsOnly` | `true` | Requires both a Hub execution header and a ticket header match. |
| `includeBackground` | `false` | Includes background helper agents inside matched routes. |
| `correlation.ticket` | `^Ticket: (\S+)$` | Multiline regex with capture group 1 for `key`. |
| `correlation.dispatch` | `^Dispatch: (\S+)$` | Multiline regex with capture group 1 for `dispatch`. |
| `events` | all `true` | Enables or disables each of the 6 event kinds. |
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
  "hubExecution": "ec50d9a2-45c7-5b81-adeb-43dc1e868b8e",
  "agent": {
    "id": "agent-id",
    "workspaceId": "wks_id",
    "cwd": "/path/to/acme"
  },
  "data": {
    "requestId": "permission-id",
    "kind": "tool",
    "tool": "Bash",
    "title": "",
    "summary": "Bash: Create marker file"
  }
}
```

Supported event kinds:

- `permission.requested`: `{ requestId, kind, tool, title, summary }`
- `permission.resolved`: `{ requestId, behavior }`
- `turn.finished`: `{ turnId, outcome, status?, needsYou? }`
- `agent.archived`: `{ archivedAt }`
- `workspace.archived`: `{ workspaceId, archivedAt }`
- `snapshot`: `{ agents: [{ id, workspaceId?, key?, dispatch?, status, pending, pendingDetails? }] }`

## Security

- Store lane tokens only in `~/.paseo/plugin-data/paseo-attention-push/tokens/<lane>.token` with mode `0600`.
- Never place tokens in plugin settings, because paired clients can read host settings.
- The plugin rejects `3xx` redirects and never logs bearer tokens.
- Permission summaries use only tool name, title, description, and `input.description`.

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
