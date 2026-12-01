import { LANE_PATTERN, validateEndpointUrl } from "../shared/settings.ts";
import type { AttentionEnvelope } from "./queue.ts";

export interface PostBatchInput {
  endpoint: string;
  allowInsecureHttp?: boolean;
  lane: string;
  token: string;
  events: readonly AttentionEnvelope[];
  timeoutMs?: number;
  signal?: AbortSignal;
  fetchImpl?: typeof fetch;
}

export type PostBatchResult =
  | { ok: true; accepted: number; duplicate: number }
  | { ok: false; retryable: boolean; splitBatch?: boolean; status: number | null; error: string };

export function buildIngestUrl(endpoint: string, lane: string, allowInsecureHttp = false): string {
  if (!LANE_PATTERN.test(lane)) {
    throw new Error(`Invalid lane name: ${lane}`);
  }
  const err = validateEndpointUrl(endpoint, allowInsecureHttp);
  if (err) {
    throw new Error(err);
  }
  const trimmed = endpoint.trim();
  if (!trimmed) {
    throw new Error("Endpoint is empty");
  }
  const parsed = new URL(trimmed);
  const basePath = parsed.pathname.replace(/\/+$/, "");
  parsed.pathname = `${basePath}/api/ingest/${lane}/events`;
  parsed.search = "";
  parsed.hash = "";
  return parsed.toString();
}

function scrubToken(message: string, token: string): string {
  if (!token) return message;
  return message.split(token).join("[REDACTED]");
}

export async function postEventsBatch(input: PostBatchInput): Promise<PostBatchResult> {
  let url: string;
  try {
    url = buildIngestUrl(input.endpoint, input.lane, Boolean(input.allowInsecureHttp));
  } catch (error) {
    return {
      ok: false,
      retryable: false,
      status: null,
      error: error instanceof Error ? error.message : "Invalid endpoint",
    };
  }

  const fetchFn = input.fetchImpl ?? fetch;
  const timeoutMs = input.timeoutMs ?? 15_000;
  const controller = new AbortController();
  const onParentAbort = () => controller.abort();
  if (input.signal) {
    if (input.signal.aborted) controller.abort();
    else input.signal.addEventListener("abort", onParentAbort, { once: true });
  }
  const timer = setTimeout(() => controller.abort(), timeoutMs);

  try {
    const response = await fetchFn(url, {
      method: "POST",
      // Reject redirects so the lane bearer token is never forwarded to another host.
      redirect: "manual",
      headers: {
        Authorization: `Bearer ${input.token}`,
        "Content-Type": "application/json",
        Accept: "application/json",
      },
      body: JSON.stringify({ events: input.events }),
      signal: controller.signal,
    });

    if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400)) {
      return {
        ok: false,
        retryable: true,
        status: response.status,
        error: `Redirect rejected (HTTP ${response.status})`,
      };
    }

    if (response.status >= 200 && response.status < 300) {
      let accepted = input.events.length;
      let duplicate = 0;
      try {
        const body = (await response.json()) as { accepted?: unknown; duplicate?: unknown };
        if (typeof body.accepted === "number") accepted = body.accepted;
        if (typeof body.duplicate === "number") duplicate = body.duplicate;
      } catch {
        // Accept plain 2xx even if response body is not JSON.
      }
      return { ok: true, accepted, duplicate };
    }

    if (response.status === 401 || response.status === 403) {
      return {
        ok: false,
        retryable: true,
        status: response.status,
        error: `Authentication rejected (HTTP ${response.status})`,
      };
    }

    if (response.status === 413) {
      return {
        ok: false,
        retryable: true,
        splitBatch: true,
        status: response.status,
        error: "Batch too large (HTTP 413)",
      };
    }

    if (response.status === 400 || response.status === 422) {
      return {
        ok: false,
        retryable: false,
        status: response.status,
        error: `Endpoint rejected payload (HTTP ${response.status})`,
      };
    }

    return {
      ok: false,
      retryable: true,
      status: response.status,
      error: `Endpoint returned HTTP ${response.status}`,
    };
  } catch (error) {
    const raw = error instanceof Error ? error.message : String(error);
    return {
      ok: false,
      retryable: true,
      status: null,
      error: scrubToken(raw, input.token),
    };
  } finally {
    clearTimeout(timer);
    if (input.signal) input.signal.removeEventListener("abort", onParentAbort);
  }
}
