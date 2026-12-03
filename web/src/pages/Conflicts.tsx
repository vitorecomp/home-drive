import { useEffect, useState } from "react";
import { AlertTriangle, CheckCircle2, FileDiff } from "lucide-react";
import {
  apiFetch,
  ConflictDiff,
  ConflictRecord,
  formatBytes,
  formatDateTime,
  shortId,
} from "../api";

interface Props {
  refreshTrigger: number;
  onResolved: () => void;
}

const KIND_LABELS: Record<ConflictRecord["kind"], string> = {
  concurrent_edit: "Concurrent Edit",
  preexisting_mismatch: "Pre-existing File Mismatch",
  edit_vs_delete: "Edit vs Delete",
  case_collision: "Cross-OS Case Collision",
};

export function Conflicts({ refreshTrigger, onResolved }: Props) {
  const [conflicts, setConflicts] = useState<ConflictRecord[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [diff, setDiff] = useState<ConflictDiff | null>(null);
  const [loadingDiff, setLoadingDiff] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    try {
      const list = await apiFetch<ConflictRecord[]>("/api/conflicts");
      setConflicts(list);
      if (list.length > 0 && !list.some((c) => c.id === selectedId)) {
        setSelectedId(list[0].id);
      } else if (list.length === 0) {
        setSelectedId(null);
        setDiff(null);
      }
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  useEffect(() => {
    void load();
  }, [refreshTrigger]);

  useEffect(() => {
    if (!selectedId) {
      setDiff(null);
      return;
    }
    setLoadingDiff(true);
    apiFetch<ConflictDiff>(`/api/conflicts/${selectedId}/diff`)
      .then((d) => {
        setDiff(d);
        setError(null);
      })
      .catch((e) => setError(e instanceof Error ? e.message : String(e)))
      .finally(() => setLoadingDiff(false));
  }, [selectedId]);

  const handleResolve = async (
    id: string,
    resolution: "keep_local" | "take_remote" | "keep_both"
  ) => {
    setBusy(true);
    setError(null);
    try {
      await apiFetch(`/api/conflicts/${id}/resolve`, {
        method: "POST",
        body: JSON.stringify({ resolution }),
      });
      await load();
      onResolved();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  const active = conflicts.find((c) => c.id === selectedId) ?? null;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-slate-100">Conflicts</h1>
        <p className="text-sm text-slate-400">
          HomeDrive never overwrites conflicting files. Review each staged conflict below and choose
          which version to keep.
        </p>
      </div>

      {error && (
        <div className="rounded-lg border border-red-500/40 bg-red-950/50 px-4 py-3 text-sm text-red-200">
          {error}
        </div>
      )}

      {conflicts.length === 0 ? (
        <div className="flex flex-col items-center justify-center rounded-xl border border-slate-800 bg-slate-900/50 p-12 text-center">
          <CheckCircle2 className="h-10 w-10 text-emerald-400" />
          <p className="mt-3 text-base font-medium text-slate-200">No pending conflicts</p>
          <p className="mt-1 text-sm text-slate-400">All synced files are cleanly reconciled.</p>
        </div>
      ) : (
        <div className="grid gap-4 lg:grid-cols-3">
          {/* Left queue */}
          <div className="space-y-2">
            {conflicts.map((c) => (
              <button
                key={c.id}
                onClick={() => setSelectedId(c.id)}
                className={`w-full rounded-xl border p-3.5 text-left transition ${
                  c.id === selectedId
                    ? "border-blue-500 bg-blue-950/30"
                    : "border-slate-800 bg-slate-900/70 hover:border-slate-700"
                }`}
              >
                <div className="flex items-center gap-2">
                  <AlertTriangle className="h-4 w-4 shrink-0 text-amber-400" />
                  <span className="truncate font-mono text-xs font-semibold text-slate-100">
                    {c.rel_path}
                  </span>
                </div>
                <div className="mt-2 flex flex-wrap items-center gap-2 text-[11px] text-slate-400">
                  <span className="rounded bg-amber-500/15 px-1.5 py-0.5 text-amber-300">
                    {KIND_LABELS[c.kind]}
                  </span>
                  <span>Peer {shortId(c.remote_peer_id)}</span>
                </div>
              </button>
            ))}
          </div>

          {/* Right detail + diff */}
          {active && (
            <div className="space-y-4 rounded-xl border border-slate-800 bg-slate-900/70 p-5 lg:col-span-2">
              <div className="flex flex-wrap items-start justify-between gap-4 border-b border-slate-800 pb-4">
                <div>
                  <h2 className="font-mono text-base font-semibold text-slate-100">
                    {active.rel_path}
                  </h2>
                  <p className="mt-1 text-xs text-slate-400">
                    Detected {formatDateTime(active.created_at_ms)} · {KIND_LABELS[active.kind]}
                  </p>
                </div>

                <div className="flex flex-wrap gap-2">
                  <button
                    disabled={busy}
                    onClick={() => void handleResolve(active.id, "keep_local")}
                    className="rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-semibold text-slate-100 hover:bg-slate-700 disabled:opacity-50"
                  >
                    Keep Local
                  </button>
                  <button
                    disabled={busy}
                    onClick={() => void handleResolve(active.id, "take_remote")}
                    className="rounded-lg bg-blue-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-blue-500 disabled:opacity-50"
                  >
                    Take Remote
                  </button>
                  <button
                    disabled={busy}
                    onClick={() => void handleResolve(active.id, "keep_both")}
                    className="rounded-lg bg-emerald-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-emerald-500 disabled:opacity-50"
                  >
                    Keep Both
                  </button>
                </div>
              </div>

              <div className="grid gap-3 sm:grid-cols-2">
                <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3 text-xs">
                  <p className="font-semibold text-slate-200">Local Version (On Disk)</p>
                  <p className="mt-1 text-slate-400">Size: {formatBytes(active.local_size)}</p>
                  <p className="text-slate-400">Modified: {formatDateTime(active.local_mtime_ms)}</p>
                  <p className="font-mono text-slate-500">
                    Hash: {active.local_hash.slice(0, 16)}
                  </p>
                </div>
                <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3 text-xs">
                  <p className="font-semibold text-slate-200">
                    Remote Version (Peer {shortId(active.remote_peer_id)})
                  </p>
                  <p className="mt-1 text-slate-400">
                    {active.remote_deleted
                      ? "Remote deleted this file"
                      : `Size: ${formatBytes(active.remote_size)}`}
                  </p>
                  <p className="text-slate-400">
                    Modified: {formatDateTime(active.remote_mtime_ms)}
                  </p>
                  <p className="font-mono text-slate-500">
                    Hash: {active.remote_hash.slice(0, 16)}
                  </p>
                </div>
              </div>

              <div>
                <div className="mb-2 flex items-center gap-2 text-xs font-medium text-slate-400">
                  <FileDiff className="h-4 w-4" /> Inline Diff (Local → Remote)
                </div>
                {loadingDiff ? (
                  <p className="text-xs text-slate-400">Loading diff...</p>
                ) : diff?.is_binary ? (
                  <p className="rounded-lg border border-slate-800 bg-slate-950 p-4 text-xs text-slate-400">
                    Binary or large file (&gt;2 MiB) — text diff preview unavailable. Compare
                    metadata above or choose &ldquo;Keep Both&rdquo; to inspect side by side.
                  </p>
                ) : diff ? (
                  <div className="max-h-96 overflow-auto rounded-lg border border-slate-800 bg-slate-950 font-mono text-xs">
                    {diff.lines.map((line, idx) => (
                      <div
                        key={idx}
                        className={`flex whitespace-pre px-2 py-0.5 ${
                          line.tag === "insert"
                            ? "bg-emerald-950/60 text-emerald-200"
                            : line.tag === "delete"
                              ? "bg-red-950/60 text-red-200"
                              : "text-slate-400"
                        }`}
                      >
                        <span className="w-10 shrink-0 select-none text-right text-slate-600">
                          {line.old_line ?? ""}
                        </span>
                        <span className="w-10 shrink-0 select-none pr-2 text-right text-slate-600">
                          {line.new_line ?? ""}
                        </span>
                        <span className="w-4 shrink-0 select-none">
                          {line.tag === "insert" ? "+" : line.tag === "delete" ? "-" : " "}
                        </span>
                        <span>{line.content}</span>
                      </div>
                    ))}
                  </div>
                ) : null}
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
