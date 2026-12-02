import { existsSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { execCommand } from "@getpaseo/plugin/server";
import {
  sanitizeAgentStatus,
  sanitizeIdentifier,
  sanitizeRequestId,
  type PermissionSummaryInput,
} from "./redaction.ts";
import { expandHome } from "./routes.ts";

export interface CliAgentListItem {
  id: string;
  cwd: string;
  status: string;
  background: boolean;
  workspaceId: string | null;
}

export interface CliPendingPermission extends PermissionSummaryInput {
  id: string;
}

export interface CliAgentInspect {
  id: string;
  cwd: string;
  status: string;
  archived: boolean;
  archivedAt: string | null;
  pendingPermissions: CliPendingPermission[];
}

function findPaseoBinary(): string {
  const candidates = [
    process.env.PASEO_CLI,
    join(homedir(), ".local", "bin", "paseo"),
    "/Applications/Paseo.app/Contents/Resources/bin/paseo",
  ].filter((value): value is string => Boolean(value));
  for (const candidate of candidates) {
    if (existsSync(candidate)) return candidate;
  }
  return "paseo";
}

function homeArgs(): string[] {
  return process.env.PASEO_HOME ? ["--home", process.env.PASEO_HOME] : [];
}

function strField(obj: Record<string, unknown>, ...keys: string[]): string {
  for (const key of keys) {
    const value = obj[key];
    if (typeof value === "string") return value;
  }
  return "";
}

/**
 * Fallback reader used only before PaseoApi arrives via a hook or RPC handler
 * (for example, right after a plugin reload or headless daemon restart during a permission wait).
 */
export async function listAgentsViaCli(
  includeBackground: boolean,
  signal?: AbortSignal,
): Promise<CliAgentListItem[]> {
  const args = ["agent", "ls", "--global", "--json", ...homeArgs()];
  if (includeBackground) args.push("--background");
  const { stdout } = await execCommand(findPaseoBinary(), args, { timeout: 10_000, signal });
  const parsed = JSON.parse(stdout) as unknown;
  if (!Array.isArray(parsed)) return [];
  const items: CliAgentListItem[] = [];
  for (const raw of parsed) {
    if (!raw || typeof raw !== "object") continue;
    const rec = raw as Record<string, unknown>;
    const id = strField(rec, "id", "Id");
    const rawCwd = strField(rec, "cwd", "Cwd");
    if (!id || !rawCwd) continue;
    items.push({
      id,
      cwd: expandHome(rawCwd),
      status: sanitizeAgentStatus(strField(rec, "status", "Status")),
      background: Boolean(rec.background ?? rec.Background),
      workspaceId: strField(rec, "workspaceId", "WorkspaceId") || null,
    });
  }
  return items;
}

export function parseAgentInspectJson(
  stdout: string,
  fallbackAgentId: string,
): CliAgentInspect | null {
  const parsed = JSON.parse(stdout) as Record<string, unknown> | null;
  if (!parsed || typeof parsed !== "object") return null;
  const id = strField(parsed, "Id", "id") || fallbackAgentId;
  const rawCwd = strField(parsed, "Cwd", "cwd");
  const status = sanitizeAgentStatus(strField(parsed, "Status", "status"));
  const archived = Boolean(parsed.Archived ?? parsed.archived ?? parsed.ArchivedAt ?? parsed.archivedAt);
  const archivedAt = strField(parsed, "ArchivedAt", "archivedAt") || null;
  const rawPending = (parsed.PendingPermissions ?? parsed.pendingPermissions) as unknown;
  const pendingPermissions: CliPendingPermission[] = [];
  if (Array.isArray(rawPending)) {
    for (const item of rawPending) {
      if (!item || typeof item !== "object") continue;
      const p = item as Record<string, unknown>;
      const rawReqId = strField(p, "id", "Id", "requestId", "RequestId");
      if (!rawReqId) continue;
      const reqId = sanitizeRequestId(rawReqId);
      if (!reqId) continue;
      const rawInput = (p.input ?? p.Input) as Record<string, unknown> | null | undefined;
      // Copy only input.description; never copy title, description, command, or detail.
      const safeInput =
        rawInput && typeof rawInput === "object" && typeof rawInput.description === "string"
          ? { description: rawInput.description }
          : null;
      const safeKind = sanitizeIdentifier(strField(p, "kind", "Kind"), "tool");
      const safeName = sanitizeIdentifier(strField(p, "name", "Name", "tool", "Tool"), safeKind);
      pendingPermissions.push({
        id: reqId,
        name: safeName,
        kind: safeKind,
        input: safeInput,
      });
    }
  }
  return {
    id,
    cwd: rawCwd ? expandHome(rawCwd) : "",
    status,
    archived,
    archivedAt,
    pendingPermissions,
  };
}

/**
 * True when `paseo agent inspect` failed because the agent does not exist: the CLI exits non-zero and prints
 * `{"error": {"code": "AGENT_NOT_FOUND", ...}}`. Any other failure (a timeout, no daemon) is not proof that it is gone.
 */
export function isAgentNotFoundError(error: unknown): boolean {
  if (!error || typeof error !== "object") return false;
  const failed = error as { stdout?: unknown; stderr?: unknown };
  for (const stream of [failed.stdout, failed.stderr]) {
    if (typeof stream !== "string" || !stream.trim()) continue;
    try {
      const parsed = JSON.parse(stream) as { error?: { code?: unknown } } | null;
      if (parsed?.error?.code === "AGENT_NOT_FOUND") return true;
    } catch {
      // not JSON: not the CLI's error object
    }
  }
  return false;
}

export async function inspectAgentViaCli(
  agentId: string,
  signal?: AbortSignal,
): Promise<CliAgentInspect | null> {
  const args = ["agent", "inspect", agentId, "--json", ...homeArgs()];
  const { stdout } = await execCommand(findPaseoBinary(), args, { timeout: 10_000, signal });
  return parseAgentInspectJson(stdout, agentId);
}
