# Attention Push

Attention Push sends Paseo agent attention events from one host to an HTTP endpoint. It sends permission prompts, permission resolutions, turn starts, turn results, archive events, and periodic snapshots.

## How it works

The plugin observes agent and workspace lifecycle hooks on the local daemon. It matches each agent directory against configured folder prefixes. Each route maps one directory prefix to one lane name.

The Paseo app calls the plugin RPC `attention_push.attach` at load to attach a live `PaseoApi` handle. When no live handle exists, or when a cached handle fails, the plugin runs the `paseo` CLI (`agent ls` and `agent inspect`) as a fallback. That fallback requires `paseo` on the daemon `PATH` or at `PASEO_CLI`.

The plugin reads the latest user message to extract optional ticket and dispatch headers. By default, it observes only agents that carry both a Hub execution line and a ticket header. It writes queued events to a local disk queue with mode `0600`. It posts batches of at most 50 events to `<endpoint>/api/ingest/<lane>/events` with a per-lane bearer token.

When a turn starts, the plugin reads the message that started that turn. It sends what sent the message (a Hub run, a person, or another agent) and, for a Hub run, the Dispatch line of that message. It never sends the message text.

The plugin keeps a list of the agents that it reported with a pending permission request. At each snapshot, it looks up each listed agent that is not live. If that agent is archived or gone, the plugin sends the `agent.archived` event that the endpoint did not get. The plugin removes an agent from the list when the endpoint accepts an event that ends all of its requests.

When a delivery fails, the plugin retries with exponential backoff and jitter from 15 seconds to 15 minutes. After a reconnect, it drains queued batches and sends a fresh snapshot for that lane. It also sends a snapshot at start and at each configured interval. While a lane is offline and holds an unsent snapshot, the plugin does not make a new periodic snapshot for that lane. The queue never drops a snapshot for any other reason than age or queue size.

## Setup

Configure the plugin in Paseo under Settings, Plugins, Attention Push:

1. Enter the base `https://` URL in `endpoint`. Loopback hosts (`localhost`, `127.0.0.0/8`, `::1`) also accept `http://`.
2. Keep `allowInsecureHttp` disabled unless the endpoint runs over `http://` on a trusted private network.
3. Add one or more `routes` entries with `cwdPrefix` and `lane`, for example `/path/to/acme` and `acme`.
4. Create one token file per lane at `~/.paseo/plugin-data/paseo-attention-push/tokens/<lane>.token` with mode `0600`.
5. Enable `enabled` in the plugin settings.

This plugin requires Paseo 0.18.0 or newer. It runs on macOS and Linux.

## Capabilities, data, and limits

This plugin is push-only. It does not cancel agents, answer permissions, archive workspaces, or write agent metadata.

The plugin reads these fields from matched agents:

- Agent ID, workspace ID, directory path, status, and active permission request IDs.
- Header lines in the latest user message that match `correlation.ticket`, `correlation.dispatch`, and `Hub execution:`.
- Header lines of the message that started a turn, and the kind of that message.
- `STATUS:` and `NEEDS YOU:` lines in the last assistant message of a turn.
- Tool name and `input.description` of a permission request.

The `agentCwd` setting controls the folder in each event. The default `full` sends the full path, which can show the local user name and folder names. Set `relative` to send only the path inside the matched route, or `none` to send no folder.

The plugin accepts `tool` only when it matches a strict identifier shape (otherwise it falls back to `kind` or `tool`). It never sends permission `title`, permission `description`, shell commands, tool `detail` blocks, or raw tool `input` objects. It applies built-in secret redaction and all `redactPatterns` regexes before it truncates summaries to `summaryMaxChars` (default 160).

The plugin stores its durable sequence counter, install ID, event queue, and the list of agents with a reported request in `~/.paseo/plugin-data/paseo-attention-push/state.json` with mode `0600`. It flushes sequence numbers to disk before it sends a batch. It never stores tokens in plugin settings, logs, or error messages. It requires `https://` for non-loopback hosts unless `allowInsecureHttp` is `true`, and it rejects HTTP redirects. The queue drops events older than `retry.maxAgeHours` (default 72) and oldest events above `retry.maxQueue` (default 1000).
