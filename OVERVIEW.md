# Attention Push

Attention Push sends Paseo agent attention events from one host to an HTTP endpoint. It sends permission prompts, permission resolutions, turn results, archive events, and periodic snapshots.

## How it works

The plugin observes agent and workspace lifecycle hooks on the local daemon. It matches each agent directory against configured folder prefixes. Each route maps one directory prefix to one lane name.

The plugin reads the latest user message to extract optional ticket and dispatch headers. By default, it observes only agents that carry both a Hub execution line and a ticket header. It writes queued events to a local disk queue with mode `0600`. It posts batches of at most 50 events to `<endpoint>/api/ingest/<lane>/events` with a per-lane bearer token.

When a delivery fails, the plugin retries with exponential backoff and jitter from 15 seconds to 15 minutes. After a reconnect, it sends a fresh snapshot for that lane. It also sends a snapshot at start and at each configured interval.

## Setup

Configure the plugin in Paseo under Settings, Plugins, Attention Push:

1. Enter the base `http://` or `https://` URL in `endpoint`.
2. Add one or more `routes` entries with `cwdPrefix` and `lane`, for example `/path/to/acme` and `acme`.
3. Create one token file per lane at `~/.paseo/plugin-data/paseo-attention-push/tokens/<lane>.token` with mode `0600`.
4. Enable `enabled` in the plugin settings.

This plugin requires Paseo 0.18.0 or newer. It runs on macOS and Linux.

## Capabilities, data, and limits

This plugin is push-only. It does not cancel agents, answer permissions, archive workspaces, or write agent metadata.

The plugin reads these fields from matched agents:

- Agent ID, workspace ID, directory path, status, and active permission request IDs.
- Header lines in the latest user message that match `correlation.ticket`, `correlation.dispatch`, and `Hub execution:`.
- `STATUS:` and `NEEDS YOU:` lines in the last assistant message of a turn.
- Tool name, title, description, or `input.description` of a permission request.

The plugin never sends shell commands, tool `detail` blocks, or raw tool `input` objects. It applies built-in secret redaction and all `redactPatterns` regexes before it truncates summaries to `summaryMaxChars` (default 160).

The plugin stores its durable sequence counter, install ID, and event queue in `~/.paseo/plugin-data/paseo-attention-push/state.json` with mode `0600`. It never stores tokens in plugin settings, logs, or error messages. It rejects HTTP redirects so bearer tokens never go to another host. The queue drops events older than `retry.maxAgeHours` (default 72) and oldest events above `retry.maxQueue` (default 1000).
