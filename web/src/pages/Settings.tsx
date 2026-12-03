import { useEffect, useState } from "react";
import { Save, ShieldOff } from "lucide-react";
import {
  apiFetch,
  formatBytes,
  formatDateTime,
  NetworkResponse,
  NodeInfo,
  SettingsResponse,
} from "../api";
import { FolderPickerModal } from "../components/FolderPickerModal";

interface Props {
  info: NodeInfo;
  network: NetworkResponse | null;
  onRefreshGlobal: () => void;
}

const GIB = 1024 * 1024 * 1024;

export function Settings({ info, network, onRefreshGlobal }: Props) {
  const [settings, setSettings] = useState<SettingsResponse | null>(null);
  const [reservedDir, setReservedDir] = useState("");
  const [quotaGb, setQuotaGb] = useState("10");
  const [clusterName, setClusterName] = useState("");
  const [seedsText, setSeedsText] = useState("");
  const [autostart, setAutostart] = useState(false);
  const [showPicker, setShowPicker] = useState(false);
  const [saving, setSaving] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    try {
      const s = await apiFetch<SettingsResponse>("/api/settings");
      setSettings(s);
      setReservedDir(s.reserved_dir);
      setQuotaGb(
        s.reserved_quota_bytes > 1e17
          ? "0"
          : (s.reserved_quota_bytes / GIB).toFixed(2).replace(/\.00$/, "")
      );
      setClusterName(s.cluster_name);
      setSeedsText(s.static_seeds.join("\n"));
      setAutostart(s.autostart_enabled);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  useEffect(() => {
    void load();
  }, []);

  const handleSave = async () => {
    setSaving(true);
    setError(null);
    setNotice(null);
    try {
      const parsedGb = parseFloat(quotaGb);
      const quotaBytes =
        !Number.isFinite(parsedGb) || parsedGb <= 0
          ? info.mode === "server"
            ? Number.MAX_SAFE_INTEGER
            : 0
          : Math.round(parsedGb * GIB);

      const static_seeds = seedsText
        .split(/[\n,]/)
        .map((s) => s.trim())
        .filter(Boolean);

      const body: Record<string, unknown> = {
        reserved_quota_bytes: quotaBytes,
        cluster_name: clusterName.trim(),
        static_seeds,
      };
      if (info.mode === "peer") {
        body.reserved_dir = reservedDir.trim();
        body.autostart_enabled = autostart;
      }

      await apiFetch("/api/settings", {
        method: "PUT",
        body: JSON.stringify(body),
      });
      setNotice("Settings saved. If you shrank reserved space, excess blobs will drain safely.");
      await load();
      onRefreshGlobal();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  const handleUntrust = async (fp: string) => {
    try {
      await apiFetch(`/api/network/trusted/${encodeURIComponent(fp)}`, {
        method: "DELETE",
      });
      onRefreshGlobal();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-slate-100">Settings</h1>
        <p className="text-sm text-slate-400">
          Configure reserved space for other machines&apos; backups, cluster membership, and trusted
          networks.
        </p>
      </div>

      {error && (
        <div className="rounded-lg border border-red-500/40 bg-red-950/50 px-4 py-3 text-sm text-red-200">
          {error}
        </div>
      )}
      {notice && (
        <div className="rounded-lg border border-emerald-500/40 bg-emerald-950/40 px-4 py-3 text-sm text-emerald-200">
          {notice}
        </div>
      )}

      {/* Storage & Cluster Config */}
      <div className="space-y-5 rounded-xl border border-slate-800 bg-slate-900/70 p-6">
        <h2 className="text-base font-semibold text-slate-100">Reserved Backup Space & Cluster</h2>

        {info.mode === "peer" && (
          <div>
            <label className="block text-xs font-medium text-slate-400">
              Reserved Space Directory (stores other machines&apos; backup chunks)
            </label>
            <div className="mt-1.5 flex gap-2">
              <input
                type="text"
                value={reservedDir}
                onChange={(e) => setReservedDir(e.target.value)}
                className="flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-sm text-slate-100"
              />
              <button
                onClick={() => setShowPicker(true)}
                className="rounded-lg border border-slate-700 bg-slate-800 px-3.5 py-2 text-xs font-medium text-slate-200 hover:bg-slate-700"
              >
                Browse
              </button>
            </div>
          </div>
        )}

        <div className="grid gap-4 sm:grid-cols-2">
          <div>
            <label className="block text-xs font-medium text-slate-400">
              Reserved Space Limit (GiB{info.mode === "server" ? ", 0 = unlimited" : ""})
            </label>
            <input
              type="number"
              min={0}
              step="0.5"
              value={quotaGb}
              onChange={(e) => setQuotaGb(e.target.value)}
              className="mt-1.5 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100"
            />
            {settings && (
              <p className="mt-1 text-xs text-slate-500">
                Currently used: {formatBytes(settings.reserved_used_bytes)}
              </p>
            )}
          </div>

          <div>
            <label className="block text-xs font-medium text-slate-400">
              Cluster Name (peers on trusted LAN auto-join matching cluster)
            </label>
            <input
              type="text"
              value={clusterName}
              onChange={(e) => setClusterName(e.target.value)}
              className="mt-1.5 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100"
            />
          </div>
        </div>

        <div>
          <label className="block text-xs font-medium text-slate-400">
            Static Peer / Server Seed Addresses (optional, one <code>ip:port</code> per line for
            Docker bridge or VLANs)
          </label>
          <textarea
            rows={3}
            value={seedsText}
            onChange={(e) => setSeedsText(e.target.value)}
            placeholder="192.168.1.50:22000"
            className="mt-1.5 w-full rounded-lg border border-slate-700 bg-slate-950 p-3 font-mono text-xs text-slate-100"
          />
        </div>

        {info.mode === "peer" && (
          <label className="flex items-center gap-2.5 text-sm text-slate-200">
            <input
              type="checkbox"
              checked={autostart}
              onChange={(e) => setAutostart(e.target.checked)}
            />
            Start HomeDrive automatically on login (Linux systemd user service / Windows startup)
          </label>
        )}

        <div className="flex justify-end">
          <button
            disabled={saving}
            onClick={() => void handleSave()}
            className="inline-flex items-center gap-2 rounded-lg bg-blue-600 px-4 py-2 text-sm font-semibold text-white hover:bg-blue-500 disabled:opacity-50"
          >
            <Save className="h-4 w-4" /> Save Settings
          </button>
        </div>
      </div>

      {/* Trusted Networks (Peer only) */}
      {info.mode === "peer" && network && (
        <div className="space-y-4 rounded-xl border border-slate-800 bg-slate-900/70 p-6">
          <h2 className="text-base font-semibold text-slate-100">Trusted Networks</h2>
          <p className="text-xs text-slate-400">
            HomeDrive only discovers peers and syncs on networks explicitly approved here.
          </p>
          {network.trusted_networks.length === 0 ? (
            <p className="text-sm text-slate-500">No trusted networks saved yet.</p>
          ) : (
            <div className="divide-y divide-slate-800 rounded-lg border border-slate-800 bg-slate-950/60">
              {network.trusted_networks.map((tn) => (
                <div
                  key={tn.fingerprint}
                  className="flex flex-wrap items-center justify-between gap-3 p-3.5 text-xs"
                >
                  <div>
                    <p className="font-semibold text-slate-200">{tn.label}</p>
                    <p className="mt-0.5 font-mono text-slate-400">
                      {tn.ssid ? `SSID: ${tn.ssid} · ` : ""}
                      {tn.subnet_cidr} · GW {tn.gateway_mac}
                    </p>
                    <p className="text-[11px] text-slate-500">
                      Trusted {formatDateTime(tn.trusted_at_ms)}
                    </p>
                  </div>
                  <button
                    onClick={() => void handleUntrust(tn.fingerprint)}
                    className="inline-flex items-center gap-1 rounded-lg border border-red-900/60 bg-red-950/40 px-2.5 py-1.5 text-xs text-red-300 hover:bg-red-900/50"
                  >
                    <ShieldOff className="h-3.5 w-3.5" /> Revoke
                  </button>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {showPicker && (
        <FolderPickerModal
          title="Select Reserved Space Directory"
          initialPath={reservedDir}
          onSelect={(p) => {
            setReservedDir(p);
            setShowPicker(false);
          }}
          onClose={() => setShowPicker(false)}
        />
      )}
    </div>
  );
}
