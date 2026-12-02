import type { PluginHandlerContext, PluginServerContext } from "@getpaseo/plugin/server";
import { attachClientRpc, getStatusRpc, sendSnapshotRpc } from "./shared/contracts.ts";
import { ATTENTION_PUSH_SETTINGS } from "./shared/settings.ts";
import { AttentionPushService } from "./server/service.ts";
import { Store } from "./server/store.ts";
import { trustSystemCertificates } from "./server/tls.ts";

type PaseoApi = PluginHandlerContext["paseo"];

export default function contribute(server: PluginServerContext) {
  const addedCerts = trustSystemCertificates();
  if (addedCerts > 0) {
    console.log(`[paseo-attention-push] added ${addedCerts} system CA certificate(s)`);
  }

  const settingsHandle = server.registerSettings(ATTENTION_PUSH_SETTINGS);
  let stopped = false;

  const ready: Promise<AttentionPushService> = Store.open().then((store) => {
    const service = new AttentionPushService(store, settingsHandle);
    if (!stopped) service.start();
    return service;
  });
  ready.catch((error) => console.error("[paseo-attention-push] failed to start", error));

  async function svc(paseo: PaseoApi): Promise<AttentionPushService> {
    const service = await ready;
    service.attach(paseo);
    return service;
  }

  server.handle(getStatusRpc, async (_input, { paseo }) => (await svc(paseo)).getStatus());

  server.handle(attachClientRpc, async (_input, { paseo }) => {
    await svc(paseo);
    return { ok: true as const };
  });

  server.handle(sendSnapshotRpc, async (_input, { paseo }) => {
    const service = await svc(paseo);
    const queued = await service.takeSnapshot("manual");
    return { ok: true as const, queued };
  });

  server.addHook("agent.turn.before", async ({ agent, turnId }, { paseo }) => {
    await (await svc(paseo)).onTurnBefore(agent, turnId, paseo);
  });

  server.addHook("agent.permission.before", async ({ agent, request }, { paseo }) => {
    await (await svc(paseo)).onPermissionBefore(agent, request, paseo);
  });

  server.addHook("agent.permission.after", async ({ agent, requestId, resolution }, { paseo }) => {
    await (await svc(paseo)).onPermissionAfter(agent, requestId, resolution.behavior, paseo);
  });

  server.addHook("agent.turn.after", async ({ agent, turnId, outcome }, { paseo }) => {
    await (await svc(paseo)).onTurnAfter(agent, turnId, outcome, paseo);
  });

  server.addHook("agent.archive.after", async ({ agent, archivedAt }, { paseo }) => {
    await (await svc(paseo)).onAgentArchiveAfter(agent, archivedAt, paseo);
  });

  server.addHook("workspace.archive.after", async ({ workspace }, { paseo }) => {
    await (await svc(paseo)).onWorkspaceArchiveAfter(workspace, paseo);
  });

  return async () => {
    stopped = true;
    const service = await ready.catch(() => null);
    if (service) await service.stop();
  };
}
