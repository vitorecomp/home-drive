import { useEffect, useState } from "react";
import { History, RotateCcw, Trash2 } from "lucide-react";
import {
  apiFetch,
  FileVersionEntry,
  formatBytes,
  formatDateTime,
  NodeInfo,
} from "../api";
import { FolderPickerModal } from "../components/FolderPickerModal";

interface Props {
  info: NodeInfo;
  refreshTrigger: number;
}

export function TrashAndVersions({ info, refreshTrigger }: Props) {
  const [tab, setTab] = useState<"trash" | "versions">("trash");
  const [trash, setTrash] = useState<FileVersionEntry[]>([]);
  const [versions, setVersions] = useState<FileVersionEntry[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [restoreToCustom, setRestoreToCustom] = useState<FileVersionEntry | null>(null);

  const load = async () => {
    try {
      const [t, v] = await Promise.all([
        apiFetch<FileVersionEntry[]>("/api/trash"),
        apiFetch<FileVersionEntry[]>("/api/versions"),
      ]);
      setTrash(t);
      setVersions(v);
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  useEffect(() => {
    void load();
  }, [refreshTrigger]);

  const handleRestore = async (entry: FileVersionEntry, customDir?: string) => {
    setError(null);
    try {
      const fileName = entry.rel_path.split("/").pop() || "restored-file";
      const dest_path = customDir ? `${customDir.replace(/[/\\]+$/, "")}/${fileName}` : null;
      await apiFetch(`/api/trash/${entry.id}/restore`, {
        method: "POST",
        body: JSON.stringify({ dest_path }),
      });
      setNotice(
        dest_path
          ? `Restored "${entry.rel_path}" to ${dest_path}.`
          : `Restored "${entry.rel_path}" to its original folder.`
      );
      void load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const handleEmptyTrash = async () => {
    try {
      const res = await apiFetch<{ removed: number }>("/api/trash", { method: "DELETE" });
      setNotice(`Emptied Trash (${res.removed} item(s) marked for garbage collection).`);
      void load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const items = tab === "trash" ? trash : versions;

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="text-2xl font-bold text-slate-100">Trash & Version History</h1>
          <p className="text-sm text-slate-400">
            Recover soft-deleted files or roll back to earlier file versions before retention expires.
          </p>
        </div>
        {trash.length > 0 && (
          <button
            onClick={() => void handleEmptyTrash()}
            className="inline-flex items-center gap-2 rounded-lg border border-red-800/60 bg-red-950/50 px-3.5 py-2 text-xs font-semibold text-red-200 hover:bg-red-900/50"
          >
            <Trash2 className="h-4 w-4" /> Empty Trash ({trash.length})
          </button>
        )}
      </div>

      <div className="flex gap-2 border-b border-slate-800 pb-2">
        <button
          onClick={() => setTab("trash")}
          className={`inline-flex items-center gap-2 rounded-lg px-3.5 py-1.5 text-sm font-medium ${
            tab === "trash"
              ? "bg-slate-800 text-white"
              : "text-slate-400 hover:text-slate-200"
          }`}
        >
          <Trash2 className="h-4 w-4" /> Trash ({trash.length})
        </button>
        <button
          onClick={() => setTab("versions")}
          className={`inline-flex items-center gap-2 rounded-lg px-3.5 py-1.5 text-sm font-medium ${
            tab === "versions"
              ? "bg-slate-800 text-white"
              : "text-slate-400 hover:text-slate-200"
          }`}
        >
          <History className="h-4 w-4" /> All Versions ({versions.length})
        </button>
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

      {items.length === 0 ? (
        <div className="rounded-xl border border-slate-800 bg-slate-900/50 p-10 text-center text-sm text-slate-400">
          {tab === "trash" ? "Trash is empty." : "No previous file versions recorded yet."}
        </div>
      ) : (
        <div className="overflow-hidden rounded-xl border border-slate-800 bg-slate-900/70">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-slate-800 bg-slate-950/50 text-slate-400">
              <tr>
                <th className="px-4 py-3 font-medium">File Path</th>
                <th className="px-4 py-3 font-medium">Reason</th>
                <th className="px-4 py-3 font-medium">Size</th>
                <th className="px-4 py-3 font-medium">Archived At</th>
                {info.mode === "peer" && <th className="px-4 py-3 text-right font-medium">Actions</th>}
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {items.map((item) => (
                <tr key={item.id} className="hover:bg-slate-800/30">
                  <td className="px-4 py-3 font-mono text-slate-200">{item.rel_path}</td>
                  <td className="px-4 py-3">
                    <span className="rounded-full bg-slate-800 px-2 py-0.5 text-[11px] capitalize text-slate-300">
                      {item.reason.replace("_", " ")}
                    </span>
                  </td>
                  <td className="px-4 py-3 text-slate-300">{formatBytes(item.size)}</td>
                  <td className="px-4 py-3 text-slate-400">{formatDateTime(item.replaced_at_ms)}</td>
                  {info.mode === "peer" && (
                    <td className="px-4 py-3 text-right">
                      <div className="inline-flex gap-2">
                        <button
                          onClick={() => void handleRestore(item)}
                          className="inline-flex items-center gap-1 rounded-lg bg-blue-600 px-2.5 py-1 text-xs font-medium text-white hover:bg-blue-500"
                        >
                          <RotateCcw className="h-3 w-3" /> Restore
                        </button>
                        <button
                          onClick={() => setRestoreToCustom(item)}
                          className="rounded-lg border border-slate-700 bg-slate-800 px-2.5 py-1 text-xs text-slate-200 hover:bg-slate-700"
                        >
                          Restore To...
                        </button>
                      </div>
                    </td>
                  )}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {restoreToCustom && (
        <FolderPickerModal
          title={`Restore "${restoreToCustom.rel_path}" into directory`}
          onSelect={(dir) => {
            const target = restoreToCustom;
            setRestoreToCustom(null);
            void handleRestore(target, dir);
          }}
          onClose={() => setRestoreToCustom(null)}
        />
      )}
    </div>
  );
}
