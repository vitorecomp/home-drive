import { useEffect, useState } from "react";
import { ArrowUp, Folder, X } from "lucide-react";
import { apiFetch, BrowseFsResponse } from "../api";

interface Props {
  title: string;
  initialPath?: string;
  onSelect: (path: string) => void;
  onClose: () => void;
}

export function FolderPickerModal({ title, initialPath, onSelect, onClose }: Props) {
  const [data, setData] = useState<BrowseFsResponse | null>(null);
  const [manualPath, setManualPath] = useState(initialPath ?? "");
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const loadDir = async (target?: string) => {
    setLoading(true);
    setError(null);
    try {
      const qs = target ? `?path=${encodeURIComponent(target)}` : "";
      const res = await apiFetch<BrowseFsResponse>(`/api/fs/browse${qs}`);
      setData(res);
      setManualPath(res.current);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void loadDir(initialPath);
  }, [initialPath]);

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 p-4 backdrop-blur-sm">
      <div className="flex max-h-[80vh] w-full max-w-xl flex-col rounded-xl border border-slate-700 bg-slate-900 shadow-2xl">
        <div className="flex items-center justify-between border-b border-slate-800 px-5 py-4">
          <h3 className="text-base font-semibold text-slate-100">{title}</h3>
          <button
            onClick={onClose}
            className="rounded-lg p-1 text-slate-400 hover:bg-slate-800 hover:text-slate-200"
          >
            <X className="h-5 w-5" />
          </button>
        </div>

        <div className="border-b border-slate-800 p-4">
          <div className="flex gap-2">
            <input
              type="text"
              value={manualPath}
              onChange={(e) => setManualPath(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") void loadDir(manualPath);
              }}
              placeholder="/path/to/folder"
              className="flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 focus:border-blue-500 focus:outline-none"
            />
            <button
              onClick={() => void loadDir(manualPath)}
              className="rounded-lg border border-slate-700 bg-slate-800 px-3 py-2 text-sm font-medium text-slate-200 hover:bg-slate-700"
            >
              Go
            </button>
            {data?.parent && (
              <button
                onClick={() => void loadDir(data.parent!)}
                title="Parent directory"
                className="rounded-lg border border-slate-700 bg-slate-800 px-3 py-2 text-slate-200 hover:bg-slate-700"
              >
                <ArrowUp className="h-4 w-4" />
              </button>
            )}
          </div>
          {error && <p className="mt-2 text-xs text-red-400">{error}</p>}
        </div>

        <div className="flex-1 overflow-y-auto p-2">
          {loading ? (
            <p className="p-4 text-sm text-slate-400">Loading directories...</p>
          ) : data && data.entries.length > 0 ? (
            <ul className="space-y-0.5">
              {data.entries.map((entry) => (
                <li key={entry.path}>
                  <button
                    onClick={() => void loadDir(entry.path)}
                    className="flex w-full items-center gap-2.5 rounded-lg px-3 py-2 text-left text-sm text-slate-200 hover:bg-slate-800"
                  >
                    <Folder className="h-4 w-4 shrink-0 text-blue-400" />
                    <span className="truncate">{entry.name}</span>
                  </button>
                </li>
              ))}
            </ul>
          ) : (
            <p className="p-4 text-sm text-slate-500">No subdirectories found.</p>
          )}
        </div>

        <div className="flex items-center justify-end gap-2 border-t border-slate-800 px-5 py-3">
          <button
            onClick={onClose}
            className="rounded-lg px-4 py-2 text-sm text-slate-300 hover:bg-slate-800"
          >
            Cancel
          </button>
          <button
            onClick={() => onSelect(manualPath)}
            disabled={!manualPath.trim()}
            className="rounded-lg bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-500 disabled:opacity-50"
          >
            Select This Path
          </button>
        </div>
      </div>
    </div>
  );
}
