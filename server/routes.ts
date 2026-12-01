import { homedir } from "node:os";
import { join, normalize } from "node:path";
import type { AgentCwdMode, PushRoute } from "../shared/settings.ts";

export function expandHome(inputPath: string, home = homedir()): string {
  const trimmed = inputPath.trim();
  if (trimmed === "~") return home;
  if (trimmed.startsWith("~/")) return join(home, trimmed.slice(2));
  return trimmed;
}

export function normalizePrefix(inputPath: string, home = homedir()): string {
  const expanded = expandHome(inputPath, home);
  const normalized = normalize(expanded);
  if (normalized === "/") return "/";
  return normalized.replace(/\/+$/, "");
}

/**
 * Matches an agent or workspace cwd to the most specific (longest) configured route prefix.
 * Enforces a path segment boundary so `/tmp/acme` does not match `/tmp/acme-two`.
 */
export function matchRoute(
  cwd: string | null | undefined,
  routes: readonly PushRoute[],
  home = homedir(),
): PushRoute | null {
  if (!cwd || typeof cwd !== "string") return null;
  const target = normalizePrefix(cwd, home);
  let best: { route: PushRoute; prefixLen: number } | null = null;
  for (const route of routes) {
    const prefix = normalizePrefix(route.cwdPrefix, home);
    const matched =
      prefix === "/"
        ? target.startsWith("/")
        : target === prefix || target.startsWith(`${prefix}/`);
    if (matched && (!best || prefix.length > best.prefixLen)) {
      best = { route, prefixLen: prefix.length };
    }
  }
  return best ? best.route : null;
}

/**
 * The folder an event carries, per the `agentCwd` setting: `full` = the agent's path; `relative` = the path inside
 * its matched route (`.` for the route folder itself), so no user name or parent folder leaves the host; `none` =
 * nothing. With no matching route, `relative` sends nothing rather than the full path.
 */
export function outboundCwd(
  cwd: string | null | undefined,
  mode: AgentCwdMode,
  routes: readonly PushRoute[],
  home = homedir(),
): string | undefined {
  if (!cwd || mode === "none") return undefined;
  if (mode === "full") return cwd;
  const route = matchRoute(cwd, routes, home);
  if (!route) return undefined;
  const prefix = normalizePrefix(route.cwdPrefix, home);
  const target = normalizePrefix(cwd, home);
  if (target === prefix) return ".";
  return prefix === "/" ? target.slice(1) : target.slice(prefix.length + 1);
}

export function configuredLanes(routes: readonly PushRoute[]): string[] {
  const seen = new Set<string>();
  const lanes: string[] = [];
  for (const route of routes) {
    if (!seen.has(route.lane)) {
      seen.add(route.lane);
      lanes.push(route.lane);
    }
  }
  return lanes;
}
