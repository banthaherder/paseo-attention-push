import { useCallback, useEffect, useState } from "react";
import { useRpc, useSettings } from "@getpaseo/plugin/client";
import {
  Modal,
  SettingsAction,
  SettingsCard,
  SettingsInput,
  SettingsRow,
  SettingsSection,
  SettingsSelect,
  SettingsSwitch,
  useToast,
} from "@getpaseo/plugin/client/ui";
import { getStatusRpc, sendSnapshotRpc, type PluginStatus } from "../shared/contracts.ts";
import {
  AGENT_CWD_MODES,
  ATTENTION_PUSH_SETTINGS,
  EVENT_KINDS,
  RouteSchema,
  type AgentCwdMode,
  type AttentionEventKind,
  type AttentionPushSettings,
  type PushRoute,
} from "../shared/settings.ts";

const AGENT_CWD_LABELS: Record<AgentCwdMode, string> = {
  full: "Full path",
  relative: "Path inside the route",
  none: "No folder",
};

const EVENT_LABELS: Record<AttentionEventKind, string> = {
  "permission.requested": "Permission requested",
  "permission.resolved": "Permission resolved",
  "turn.started": "Turn started",
  "turn.finished": "Turn finished",
  "agent.archived": "Agent archived",
  "workspace.archived": "Workspace archived",
  snapshot: "Periodic snapshot",
};

interface RouteDraft {
  cwdPrefix: string;
  lane: string;
}

export function AttentionPushSettingsScreen() {
  const settings = useSettings(ATTENTION_PUSH_SETTINGS);
  const fetchStatus = useRpc(getStatusRpc);
  const sendSnapshot = useRpc(sendSnapshotRpc);
  const toast = useToast();

  const [status, setStatus] = useState<PluginStatus | null>(null);
  const [statusError, setStatusError] = useState<string | null>(null);
  const [endpointDraft, setEndpointDraft] = useState<string | null>(null);
  const [ticketRegexDraft, setTicketRegexDraft] = useState<string | null>(null);
  const [dispatchRegexDraft, setDispatchRegexDraft] = useState<string | null>(null);
  const [summaryMaxDraft, setSummaryMaxDraft] = useState<string | null>(null);
  const [snapshotSecDraft, setSnapshotSecDraft] = useState<string | null>(null);
  const [maxQueueDraft, setMaxQueueDraft] = useState<string | null>(null);
  const [maxAgeDraft, setMaxAgeDraft] = useState<string | null>(null);
  const [redactDraft, setRedactDraft] = useState<string | null>(null);
  const [editingRoute, setEditingRoute] = useState<{ index: number | null; draft: RouteDraft; key: number } | null>(null);
  const [routeError, setRouteError] = useState<string | null>(null);

  const revision = settings.status === "ready" ? settings.revision : null;

  const refreshStatus = useCallback(() => {
    fetchStatus({})
      .then((res) => {
        setStatus(res);
        setStatusError(null);
      })
      .catch((error: unknown) => {
        setStatusError(error instanceof Error ? error.message : String(error));
      });
  }, [fetchStatus]);

  useEffect(() => {
    const timer = setTimeout(refreshStatus, 250);
    return () => clearTimeout(timer);
  }, [revision, refreshStatus]);

  if (settings.status === "loading") return null;

  if (settings.status === "error" || settings.status === "invalid") {
    return (
      <SettingsSection title="Attention push">
        <SettingsCard>
          <SettingsRow label="Settings" error={settings.error} />
          <SettingsAction label="Reload settings" actionLabel="Reload" onPress={settings.reload} />
          {settings.status === "invalid" ? (
            <SettingsAction label="Restore defaults" actionLabel="Reset" onPress={settings.reset} />
          ) : null}
        </SettingsCard>
      </SettingsSection>
    );
  }

  const { values, saving, saveError, save } = settings;

  const saveNext = async (next: AttentionPushSettings, okMessage: string) => {
    const saved = await save(next, settings.revision);
    if (saved) {
      toast.show(okMessage, { variant: "success" });
      setTimeout(refreshStatus, 300);
    } else {
      toast.error("Could not save settings. Check the values and try again.");
    }
    return saved;
  };

  const openRouteEditor = (index: number | null) => {
    setRouteError(null);
    const current = index === null ? undefined : values.routes[index];
    setEditingRoute({
      index,
      draft: { cwdPrefix: current?.cwdPrefix ?? "", lane: current?.lane ?? "" },
      key: Date.now(),
    });
  };

  const saveRoute = async () => {
    if (!editingRoute) return;
    const parsed = RouteSchema.safeParse(editingRoute.draft);
    if (!parsed.success) {
      setRouteError(parsed.error.issues[0]?.message ?? "Invalid route");
      return;
    }
    const nextRoutes: PushRoute[] = [...values.routes];
    if (editingRoute.index === null) nextRoutes.push(parsed.data);
    else nextRoutes[editingRoute.index] = parsed.data;
    if (await saveNext({ ...values, routes: nextRoutes }, `Saved route for lane ${parsed.data.lane}`)) {
      setEditingRoute(null);
    }
  };

  const removeRoute = async () => {
    if (!editingRoute || editingRoute.index === null) return;
    const nextRoutes = values.routes.filter((_, i) => i !== editingRoute.index);
    if (await saveNext({ ...values, routes: nextRoutes }, "Removed route")) {
      setEditingRoute(null);
    }
  };

  const endpointValue = (endpointDraft ?? values.endpoint).trim();
  const endpointDirty = endpointValue !== values.endpoint;

  const ticketValue = ticketRegexDraft ?? values.correlation.ticket;
  const dispatchValue = dispatchRegexDraft ?? values.correlation.dispatch;
  const correlationDirty =
    ticketValue !== values.correlation.ticket || dispatchValue !== values.correlation.dispatch;

  const summaryMaxStr = summaryMaxDraft ?? String(values.summaryMaxChars);
  const snapshotSecStr = snapshotSecDraft ?? String(values.snapshotEverySec);
  const maxQueueStr = maxQueueDraft ?? String(values.retry.maxQueue);
  const maxAgeStr = maxAgeDraft ?? String(values.retry.maxAgeHours);
  const redactStr = redactDraft ?? values.redactPatterns.join("\n");
  const deliveryDirty =
    summaryMaxStr !== String(values.summaryMaxChars) ||
    snapshotSecStr !== String(values.snapshotEverySec) ||
    maxQueueStr !== String(values.retry.maxQueue) ||
    maxAgeStr !== String(values.retry.maxAgeHours) ||
    redactStr !== values.redactPatterns.join("\n");

  return (
    <>
      <SettingsSection title="Push target">
        <SettingsCard>
          <SettingsSwitch
            label="Enabled"
            hint="Push events for matched routes to the endpoint below."
            value={values.enabled}
            disabled={saving}
            onValueChange={(enabled) => void saveNext({ ...values, enabled }, enabled ? "Push enabled" : "Push disabled")}
          />
          <SettingsInput
            label="Endpoint URL"
            hint="Base https:// URL (http:// allowed for loopback unless insecure HTTP is enabled)."
            error={saveError}
            initialValue={values.endpoint}
            placeholder="https://events.example.com"
            disabled={saving}
            onChangeText={setEndpointDraft}
          />
          <SettingsSwitch
            label="Allow insecure HTTP"
            hint="Permit http:// endpoints on non-loopback hosts (tokens travel in clear text)."
            value={values.allowInsecureHttp}
            disabled={saving}
            onValueChange={(allowInsecureHttp) =>
              void saveNext({ ...values, allowInsecureHttp }, "Updated HTTP policy")
            }
          />
          <SettingsAction
            label={endpointDirty ? "Unsaved endpoint change" : "Endpoint saved"}
            actionLabel={saving ? "Saving…" : "Save"}
            disabled={!endpointDirty || saving}
            onPress={() => {
              void saveNext({ ...values, endpoint: endpointValue }, "Saved endpoint").then((ok) => {
                if (ok) setEndpointDraft(null);
              });
            }}
          />
        </SettingsCard>
      </SettingsSection>

      <SettingsSection title="Routes">
        <SettingsCard>
          {values.routes.map((route, index) => (
            <SettingsAction
              key={`${route.lane}-${route.cwdPrefix}-${index}`}
              label={route.lane}
              hint={route.cwdPrefix}
              actionLabel="Edit"
              disabled={saving}
              onPress={() => openRouteEditor(index)}
            />
          ))}
          {values.routes.length === 0 ? (
            <SettingsRow label="No routes configured" hint="Add a folder prefix and lane name." />
          ) : null}
          <SettingsAction
            label="Add route"
            actionLabel="Add"
            disabled={saving}
            onPress={() => openRouteEditor(null)}
          />
        </SettingsCard>
      </SettingsSection>

      <SettingsSection title="Filtering and correlation">
        <SettingsCard>
          <SettingsSwitch
            label="Hub agents only"
            hint="Require both a Hub execution line and a ticket header match."
            value={values.hubAgentsOnly}
            disabled={saving}
            onValueChange={(hubAgentsOnly) =>
              void saveNext({ ...values, hubAgentsOnly }, "Updated agent filter")
            }
          />
          <SettingsSwitch
            label="Include background agents"
            hint="Include background helper agents in matched routes."
            value={values.includeBackground}
            disabled={saving}
            onValueChange={(includeBackground) =>
              void saveNext({ ...values, includeBackground }, "Updated background filter")
            }
          />
          <SettingsSelect<AgentCwdMode>
            label="Agent folder in events"
            hint="Full path, the path inside the matched route, or no folder."
            value={values.agentCwd}
            options={AGENT_CWD_MODES.map((mode) => ({ label: AGENT_CWD_LABELS[mode], value: mode }))}
            disabled={saving}
            onValueChange={(agentCwd) => void saveNext({ ...values, agentCwd }, "Updated agent folder setting")}
          />
          <SettingsInput
            label="Ticket header regex"
            hint="Multiline regex with capture group 1 for the ticket key."
            initialValue={values.correlation.ticket}
            disabled={saving}
            onChangeText={setTicketRegexDraft}
          />
          <SettingsInput
            label="Dispatch header regex"
            hint="Multiline regex with capture group 1 for the dispatch ID."
            initialValue={values.correlation.dispatch}
            disabled={saving}
            onChangeText={setDispatchRegexDraft}
          />
          <SettingsAction
            label={correlationDirty ? "Unsaved regex changes" : "Correlation regexes saved"}
            actionLabel={saving ? "Saving…" : "Save"}
            disabled={!correlationDirty || saving}
            onPress={() => {
              void saveNext(
                { ...values, correlation: { ticket: ticketValue, dispatch: dispatchValue } },
                "Saved correlation patterns",
              ).then((ok) => {
                if (ok) {
                  setTicketRegexDraft(null);
                  setDispatchRegexDraft(null);
                }
              });
            }}
          />
        </SettingsCard>
      </SettingsSection>

      <SettingsSection title="Events">
        <SettingsCard>
          {EVENT_KINDS.map((kind) => (
            <SettingsSwitch
              key={kind}
              label={EVENT_LABELS[kind]}
              value={values.events[kind]}
              disabled={saving}
              onValueChange={(checked) =>
                void saveNext(
                  { ...values, events: { ...values.events, [kind]: checked } },
                  `Updated ${EVENT_LABELS[kind]}`,
                )
              }
            />
          ))}
        </SettingsCard>
      </SettingsSection>

      <SettingsSection title="Redaction, queue, and snapshots">
        <SettingsCard>
          <SettingsInput
            label="Summary max chars"
            hint="20 to 1000 characters (default 160)."
            initialValue={String(values.summaryMaxChars)}
            disabled={saving}
            onChangeText={setSummaryMaxDraft}
          />
          <SettingsInput
            label="Snapshot interval (seconds)"
            hint="0 disables periodic snapshots (default 300)."
            initialValue={String(values.snapshotEverySec)}
            disabled={saving}
            onChangeText={setSnapshotSecDraft}
          />
          <SettingsInput
            label="Max queued events"
            hint="Oldest events drop above this limit (default 1000)."
            initialValue={String(values.retry.maxQueue)}
            disabled={saving}
            onChangeText={setMaxQueueDraft}
          />
          <SettingsInput
            label="Max queue age (hours)"
            hint="Events older than this age drop (default 72)."
            initialValue={String(values.retry.maxAgeHours)}
            disabled={saving}
            onChangeText={setMaxAgeDraft}
          />
          <SettingsInput
            label="Extra redact regexes"
            hint="One JavaScript regex per line. Matched text becomes [REDACTED]."
            initialValue={values.redactPatterns.join("\n")}
            disabled={saving}
            onChangeText={setRedactDraft}
          />
          <SettingsAction
            label={deliveryDirty ? "Unsaved delivery settings" : "Delivery settings saved"}
            actionLabel={saving ? "Saving…" : "Save"}
            disabled={!deliveryDirty || saving}
            onPress={() => {
              const summaryMaxChars = Number.parseInt(summaryMaxStr, 10);
              const snapshotEverySec = Number.parseInt(snapshotSecStr, 10);
              const maxQueue = Number.parseInt(maxQueueStr, 10);
              const maxAgeHours = Number.parseFloat(maxAgeStr);
              const redactPatterns = redactStr
                .split(/\r?\n/)
                .map((line) => line.trim())
                .filter(Boolean);
              void saveNext(
                {
                  ...values,
                  summaryMaxChars,
                  snapshotEverySec,
                  retry: { maxAgeHours, maxQueue },
                  redactPatterns,
                },
                "Saved delivery settings",
              ).then((ok) => {
                if (ok) {
                  setSummaryMaxDraft(null);
                  setSnapshotSecDraft(null);
                  setMaxQueueDraft(null);
                  setMaxAgeDraft(null);
                  setRedactDraft(null);
                }
              });
            }}
          />
        </SettingsCard>
      </SettingsSection>

      <SettingsSection title="Status and tokens">
        <SettingsCard>
          <SettingsRow
            label="Install"
            hint={
              status
                ? `${status.install} · seq ${status.seq} · queue ${status.queueLength}`
                : "Loading…"
            }
            error={statusError}
          />
          {status?.lanes.map((lane) => (
            <SettingsRow
              key={lane.lane}
              label={`Lane ${lane.lane}`}
              hint={
                `${lane.hasToken ? "Token file present" : `Missing token at ${lane.tokenPath}`}` +
                ` · queued ${lane.queued}` +
                (lane.lastDeliveryAt ? ` · last ok ${lane.lastDeliveryAt}` : "")
              }
              error={lane.lastError}
            />
          ))}
          <SettingsAction
            label="Snapshot now"
            hint="Send a fresh snapshot for all configured lanes."
            actionLabel="Send"
            disabled={!values.enabled || !values.endpoint}
            onPress={() => {
              void sendSnapshot({})
                .then((res) => {
                  toast.show(`Queued ${res.queued} snapshot(s)`, { variant: "success" });
                  setTimeout(refreshStatus, 400);
                })
                .catch((error: unknown) => {
                  toast.error(error instanceof Error ? error.message : String(error));
                });
            }}
          />
        </SettingsCard>
      </SettingsSection>

      <Modal
        title={editingRoute?.index === null ? "Add route" : "Edit route"}
        open={editingRoute !== null}
        onOpenChange={(open) => {
          if (!open) setEditingRoute(null);
        }}
      >
        <Modal.Content>
          {editingRoute ? (
            <SettingsSection title="Route" key={editingRoute.key}>
              <SettingsCard>
                <SettingsInput
                  label="Lane"
                  hint="Lowercase letters, digits, or hyphens, for example acme."
                  initialValue={editingRoute.draft.lane}
                  placeholder="acme"
                  disabled={saving}
                  onChangeText={(lane) =>
                    setEditingRoute((cur) => (cur ? { ...cur, draft: { ...cur.draft, lane } } : cur))
                  }
                />
                <SettingsInput
                  label="Folder prefix"
                  hint="Absolute path or ~/... prefix."
                  initialValue={editingRoute.draft.cwdPrefix}
                  placeholder="/path/to/acme"
                  disabled={saving}
                  onChangeText={(cwdPrefix) =>
                    setEditingRoute((cur) => (cur ? { ...cur, draft: { ...cur.draft, cwdPrefix } } : cur))
                  }
                />
                {routeError ? <SettingsRow label="Validation error" error={routeError} /> : null}
                <SettingsAction
                  label="Save route"
                  actionLabel={saving ? "Saving…" : "Save"}
                  disabled={saving}
                  onPress={() => void saveRoute()}
                />
                {editingRoute.index !== null ? (
                  <SettingsAction
                    label="Remove route"
                    actionLabel="Remove"
                    disabled={saving}
                    onPress={() => void removeRoute()}
                  />
                ) : null}
              </SettingsCard>
            </SettingsSection>
          ) : null}
        </Modal.Content>
      </Modal>
    </>
  );
}
