import { useEffect, useState } from "react";
import { Laptop, Server, Skull, Wifi, WifiOff } from "lucide-react";
import { apiFetch, formatBytes, formatDateTime, PeerView, shortId } from "../api";

interface Props {
  refreshTrigger: number;
  onRefreshGlobal: () => void;
}

export function Peers({ refreshTrigger, onRefreshGlobal }: Props) {
  const [peers, setPeers] = useState<PeerView[]>([]);
  const [confirmEvict, setConfirmEvict] = useState<PeerView | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const load = async () => {
    try {
      const list = await apiFetch<PeerView[]>("/api/peers");
      setPeers(list);
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  useEffect(() => {
    void load();
  }, [refreshTrigger]);

  const handleEvict = async () => {
    if (!confirmEvict) return;
    setBusy(true);
    setError(null);
    try {
      await apiFetch(`/api/peers/${confirmEvict.peer_id}/evict`, { method: "POST" });
      setConfirmEvict(null);
      await load();
      onRefreshGlobal();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-slate-100">Peers & Server Nodes</h1>
        <p className="text-sm text-slate-400">
          Temporary disconnects never trigger unnecessary re-replication. Evict a machine permanently
          only if it will never come back online, which triggers immediate healing onto surviving nodes.
        </p>
      </div>

      {error && (
        <div className="rounded-lg border border-red-500/40 bg-red-950/50 px-4 py-3 text-sm text-red-200">
          {error}
        </div>
      )}

      <div className="grid gap-4 md:grid-cols-2">
        {peers.map((p) => {
          const pct =
            p.reserved_quota_bytes > 0 && p.reserved_quota_bytes < 1e17
              ? Math.min(100, Math.round((p.reserved_used_bytes / p.reserved_quota_bytes) * 100))
              : 0;
          return (
            <div
              key={p.peer_id}
              className={`rounded-xl border p-5 ${
                p.evicted
                  ? "border-slate-800/60 bg-slate-900/30 opacity-60"
                  : "border-slate-800 bg-slate-900/70"
              }`}
            >
              <div className="flex items-start justify-between gap-3">
                <div className="flex items-center gap-3">
                  <div className="rounded-lg bg-slate-800 p-2.5 text-blue-400">
                    {p.role === "server" ? (
                      <Server className="h-5 w-5" />
                    ) : (
                      <Laptop className="h-5 w-5" />
                    )}
                  </div>
                  <div>
                    <div className="flex items-center gap-2">
                      <h3 className="font-semibold text-slate-100">{p.name}</h3>
                      {p.is_self && (
                        <span className="rounded bg-blue-500/20 px-1.5 py-0.5 text-[10px] font-semibold uppercase text-blue-300">
                          This Node
                        </span>
                      )}
                      <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] uppercase text-slate-300">
                        {p.role}
                      </span>
                    </div>
                    <p className="font-mono text-xs text-slate-500">
                      {shortId(p.peer_id)} {p.last_addr ? `· ${p.last_addr}` : ""}
                    </p>
                  </div>
                </div>

                {p.evicted ? (
                  <span className="inline-flex items-center gap-1 rounded-full bg-red-950/60 px-2.5 py-1 text-xs font-medium text-red-300">
                    <Skull className="h-3.5 w-3.5" /> Evicted
                  </span>
                ) : p.online ? (
                  <span className="inline-flex items-center gap-1 rounded-full bg-emerald-500/15 px-2.5 py-1 text-xs font-medium text-emerald-300">
                    <Wifi className="h-3.5 w-3.5" /> Online
                  </span>
                ) : (
                  <span className="inline-flex items-center gap-1 rounded-full bg-slate-800 px-2.5 py-1 text-xs font-medium text-slate-400">
                    <WifiOff className="h-3.5 w-3.5" /> Offline
                  </span>
                )}
              </div>

              <div className="mt-4">
                <div className="flex justify-between text-xs text-slate-400">
                  <span>Reserved Space Contribution</span>
                  <span className="font-mono text-slate-300">
                    {formatBytes(p.reserved_used_bytes)} / {formatBytes(p.reserved_quota_bytes)}
                  </span>
                </div>
                <div className="mt-1.5 h-2 w-full overflow-hidden rounded-full bg-slate-800">
                  <div className="h-full bg-blue-500" style={{ width: `${pct}%` }} />
                </div>
              </div>

              <div className="mt-4 flex items-center justify-between text-xs text-slate-500">
                <span>Last seen: {formatDateTime(p.last_seen_ms)}</span>
                {!p.is_self && !p.evicted && (
                  <button
                    onClick={() => setConfirmEvict(p)}
                    className="rounded-lg border border-red-900/60 bg-red-950/40 px-2.5 py-1 text-xs font-medium text-red-300 hover:bg-red-900/50"
                  >
                    Evict Permanently
                  </button>
                )}
              </div>
            </div>
          );
        })}
      </div>

      {confirmEvict && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 p-4 backdrop-blur-sm">
          <div className="w-full max-w-md rounded-xl border border-red-700/50 bg-slate-900 p-6 shadow-2xl">
            <h3 className="text-lg font-semibold text-red-200">
              Evict &ldquo;{confirmEvict.name}&rdquo; Permanently?
            </h3>
            <p className="mt-2 text-sm text-slate-300">
              Only confirm this if this machine is dead, wiped, or retired and will never come back
              online. Its chunk holdings will be removed from the catalog and surviving nodes will
              immediately replicate under-replicated data to restore redundancy.
            </p>
            <div className="mt-6 flex justify-end gap-2">
              <button
                onClick={() => setConfirmEvict(null)}
                className="rounded-lg px-4 py-2 text-sm text-slate-300 hover:bg-slate-800"
              >
                Cancel
              </button>
              <button
                disabled={busy}
                onClick={() => void handleEvict()}
                className="rounded-lg bg-red-600 px-4 py-2 text-sm font-semibold text-white hover:bg-red-500 disabled:opacity-50"
              >
                Evict & Heal Now
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
