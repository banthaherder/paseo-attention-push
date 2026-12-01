import type { PluginClientContext } from "@getpaseo/plugin/client";
import { AttentionPushSettingsScreen } from "./client/SettingsScreen.tsx";
import { attachClientRpc } from "./shared/contracts.ts";

export default function contribute(client: PluginClientContext) {
  // Attach PaseoApi to the server subprocess immediately when an app client connects.
  void client.rpc(attachClientRpc, {}).catch(() => undefined);

  return client.addSettingsScreen({
    id: "config",
    title: "Attention push",
    icon: "BellRing",
    Component: AttentionPushSettingsScreen,
  });
}
