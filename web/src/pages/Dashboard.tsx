import { useState } from "react";
import {
  Activity,
  AlertTriangle,
  HardDrive,
  Pause,
  Play,
  ShieldAlert,
  ShieldCheck,
  Users,
} from "lucide-react";
import {
  apiFetch,
  formatBytes,
  NetworkResponse,
  NodeInfo,
  StatusResponse,
} from "../api";

interface Props {
  info: NodeInfo;
  status: StatusResponse | null;
  network: NetworkResponse | null;
  onRefresh: () => void;
  onNavigate: (tab: string) => void;
}

export function Dashboard({ info, status, network, onRefresh, onNavigate }: Props) {
  const [netLabel, setNetLabel] = useState("");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<string | null>(null);

  const progress = status?.progress;
  const isUntrusted =
    info.mode === "peer" && network?.current.state === "untrusted_paused";

  const handleTrustNetwork = async () => {
    setBusy(true);
    setErr(null);
    try {
      await apiFetch("/api/network/trust", {
        method: "POST",
        body: JSON.stringify({ label: netLabel.trim() || null }),
      });
      setNetLabel("");
      onRefresh();
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  const handleTogglePause = async () => {
    if (!progress) return;
    setBusy(true);
    try {
      await apiFetch("/api/settings", {
        method: "PUT",
        body: JSON.stringify({ paused_by_user: !progress.paused_by_user }),
      });
      onRefresh();
    } finally {
      setBusy(false);
    }
  };

  const localPct =
    status && status.reserved_quota_bytes > 0 && status.reserved_quota_bytes < 1e17
      ? Math.min(100, Math.round((status.reserved_used_bytes / status.reserved_quota_bytes) * 100))
      : 0;

  const clusterPct =
    status && status.cluster_quota_bytes > 0
      ? Math.min(100, Math.round((status.cluster_used_bytes / status.cluster_quota_bytes) * 100))
      : 0;

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="text-2xl font-bold text-slate-100">Dashboard</h1>
          <p className="text-sm text-slate-400">
            Cluster <span className="font-mono text-slate-200">{info.cluster_name}</span> · Node{" "}
            <span className="font-medium text-slate-200">{info.name}</span>
          </p>
        </div>

        <button
          onClick={() => void handleTogglePause()}
          disabled={busy || !progress}
          className="inline-flex items-center gap-2 rounded-lg border border-slate-700 bg-slate-800 px-4 py-2 text-sm font-medium text-slate-100 hover:bg-slate-700 disabled:opacity-50"
        >
          {progress?.paused_by_user ? (
            <>
              <Play className="h-4 w-4 text-emerald-400" /> Resume Sync
            </>
          ) : (
            <>
              <Pause className="h-4 w-4 text-amber-400" /> Pause Sync
            </>
          )}
        </button>
      </div>

      {/* Untrusted Network Gate Banner */}
      {isUntrusted && network?.current.state === "untrusted_paused" && (
        <div className="rounded-xl border border-amber-500/40 bg-amber-950/40 p-5">
          <div className="flex flex-wrap items-start justify-between gap-4">
            <div className="flex gap-3">
              <ShieldAlert className="mt-0.5 h-6 w-6 shrink-0 text-amber-400" />
              <div>
                <h2 className="text-base font-semibold text-amber-200">
                  Sync Paused — Untrusted Network Detected
                </h2>
                <p className="mt-1 text-sm text-amber-100/80">
                  HomeDrive automatically stopped P2P discovery and transfers because this machine
                  switched to an unrecognized network.
                </p>
                <div className="mt-2 flex flex-wrap gap-3 font-mono text-xs text-amber-200/90">
                  {network.current.network.ssid && (
                    <span>SSID: {network.current.network.ssid}</span>
                  )}
                  <span>Subnet: {network.current.network.subnet_cidr}</span>
                  <span>Gateway MAC: {network.current.network.gateway_mac}</span>
                </div>
              </div>
            </div>

            <div className="flex flex-wrap items-center gap-2">
              <input
                type="text"
                value={netLabel}
                onChange={(e) => setNetLabel(e.target.value)}
                placeholder="Label (e.g. Home Wi-Fi)"
                className="rounded-lg border border-amber-500/40 bg-slate-950/80 px-3 py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:border-amber-400 focus:outline-none"
              />
              <button
                onClick={() => void handleTrustNetwork()}
                disabled={busy}
                className="inline-flex items-center gap-2 rounded-lg bg-amber-500 px-4 py-2 text-sm font-semibold text-slate-950 hover:bg-amber-400 disabled:opacity-50"
              >
                <ShieldCheck className="h-4 w-4" /> Trust This Network
              </button>
            </div>
          </div>
          {err && <p className="mt-2 text-xs text-red-300">{err}</p>}
        </div>
      )}

      {/* Pending Conflicts Banner */}
      {progress && progress.pending_conflicts > 0 && (
        <div className="flex flex-wrap items-center justify-between gap-4 rounded-xl border border-red-500/40 bg-red-950/40 p-4">
          <div className="flex items-center gap-3">
            <AlertTriangle className="h-5 w-5 text-red-400" />
            <div>
              <p className="text-sm font-semibold text-red-200">
                {progress.pending_conflicts} file conflict
                {progress.pending_conflicts === 1 ? "" : "s"} waiting for your decision
              </p>
              <p className="text-xs text-red-200/75">
                Local files were left untouched. Review diffs and choose how to resolve them.
              </p>
            </div>
          </div>
          <button
            onClick={() => onNavigate("conflicts")}
            className="rounded-lg bg-red-600 px-3.5 py-2 text-sm font-medium text-white hover:bg-red-500"
          >
            Resolve Conflicts
          </button>
        </div>
      )}

      {/* Storage Full Alert Banner */}
      {progress?.storage_full_alert && (
        <div className="flex items-center gap-3 rounded-xl border border-orange-500/40 bg-orange-950/40 p-4 text-sm text-orange-200">
          <AlertTriangle className="h-5 w-5 shrink-0 text-orange-400" />
          <span>
            Cluster reserved storage is full. Increase a peer&apos;s reserved space quota or empty
            Trash to restore full redundancy.
          </span>
        </div>
      )}

      {/* Top Metrics Grid */}
      <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Network Trust</span>
            <ShieldCheck
              className={`h-4 w-4 ${progress?.network_trusted ? "text-emerald-400" : "text-amber-400"}`}
            />
          </div>
          <p className="mt-2 text-lg font-semibold text-slate-100">
            {progress?.network_trusted ? "Trusted LAN" : "Paused"}
          </p>
          <p className="mt-0.5 truncate text-xs text-slate-400">
            {progress?.current_network_name ?? "No active network"}
          </p>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Connected Peers</span>
            <Users className="h-4 w-4 text-blue-400" />
          </div>
          <p className="mt-2 text-lg font-semibold text-slate-100">
            {progress?.connected_peers ?? 0} online
          </p>
          <p className="mt-0.5 text-xs text-slate-400">QUIC UDP :{info.quic_port}</p>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Live Sync Activity</span>
            <Activity className="h-4 w-4 text-sky-400" />
          </div>
          <p className="mt-2 text-lg font-semibold text-slate-100">
            {progress && progress.active_transfers > 0
              ? `Syncing ${progress.progress_pct}%`
              : "Up to date"}
          </p>
          <p className="mt-0.5 text-xs text-slate-400">
            {progress && progress.speed_bps > 0
              ? `${formatBytes(progress.speed_bps)}/s · ${progress.active_transfers} active`
              : "Idle"}
          </p>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Local Reserved Space</span>
            <HardDrive className="h-4 w-4 text-indigo-400" />
          </div>
          <p className="mt-2 text-lg font-semibold text-slate-100">
            {status ? formatBytes(status.reserved_used_bytes) : "—"}
          </p>
          <p className="mt-0.5 text-xs text-slate-400">
            of {status ? formatBytes(status.reserved_quota_bytes) : "—"} cap
          </p>
        </div>
      </div>

      {/* Live Transfer Progress & Storage Pool */}
      <div className="grid gap-4 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <h3 className="text-sm font-semibold text-slate-200">Sync & Transfer Progress</h3>
          <div className="mt-4">
            <div className="flex justify-between text-xs text-slate-400">
              <span>
                {progress && progress.active_transfers > 0
                  ? `${formatBytes(progress.bytes_transferred)} / ${formatBytes(progress.bytes_total)}`
                  : "All transfers complete"}
              </span>
              <span className="font-mono text-slate-200">{progress?.progress_pct ?? 100}%</span>
            </div>
            <div className="mt-2 h-2.5 w-full overflow-hidden rounded-full bg-slate-800">
              <div
                className={`h-full transition-all duration-300 ${
                  progress?.active_transfers ? "bg-blue-500" : "bg-emerald-500"
                }`}
                style={{ width: `${progress?.progress_pct ?? 100}%` }}
              />
            </div>
            {progress && progress.draining_bytes_remaining > 0 && (
              <p className="mt-3 text-xs text-amber-300">
                Draining reserved space: {formatBytes(progress.draining_bytes_remaining)} remaining
                to migrate to other peers.
              </p>
            )}
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          <h3 className="text-sm font-semibold text-slate-200">Storage Pool Utilization</h3>
          <div className="mt-4 space-y-4">
            <div>
              <div className="flex justify-between text-xs text-slate-400">
                <span>This Node Reserved Space</span>
                <span className="font-mono text-slate-300">
                  {status
                    ? `${formatBytes(status.reserved_used_bytes)} / ${formatBytes(status.reserved_quota_bytes)}`
                    : "—"}
                </span>
              </div>
              <div className="mt-1.5 h-2 w-full overflow-hidden rounded-full bg-slate-800">
                <div
                  className="h-full bg-indigo-500 transition-all"
                  style={{ width: `${localPct}%` }}
                />
              </div>
            </div>

            <div>
              <div className="flex justify-between text-xs text-slate-400">
                <span>Cluster Total Reserved Pool</span>
                <span className="font-mono text-slate-300">
                  {status
                    ? `${formatBytes(status.cluster_used_bytes)} / ${
                        status.cluster_quota_bytes > 0
                          ? formatBytes(status.cluster_quota_bytes)
                          : "Unlimited"
                      }`
                    : "—"}
                </span>
              </div>
              <div className="mt-1.5 h-2 w-full overflow-hidden rounded-full bg-slate-800">
                <div
                  className="h-full bg-sky-500 transition-all"
                  style={{ width: `${clusterPct}%` }}
                />
              </div>
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
