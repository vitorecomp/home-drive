import { useEffect, useState } from "react";
import {
  ChevronDown,
  ChevronRight,
  Download,
  FileText,
  FolderOpen,
  FolderPlus,
  RefreshCw,
  Server,
  Settings2,
  SlidersHorizontal,
  Trash2,
  X,
} from "lucide-react";
import {
  apiFetch,
  FileTreeItem,
  FolderPolicy,
  FolderSummary,
  formatBytes,
  formatDateTime,
  NodeInfo,
  shortId,
} from "../api";
import { FolderPickerModal } from "../components/FolderPickerModal";

interface Props {
  info: NodeInfo;
  refreshTrigger: number;
  onRefreshGlobal: () => void;
}

export function Folders({ info, refreshTrigger, onRefreshGlobal }: Props) {
  const [folders, setFolders] = useState<FolderSummary[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  // Expanded file tree state
  const [expandedId, setExpandedId] = useState<string | null>(null);
  const [treeFiles, setTreeFiles] = useState<FileTreeItem[]>([]);
  const [treeLoading, setTreeLoading] = useState(false);

  // Add Folder modal (peer)
  const [showAdd, setShowAdd] = useState(false);
  const [newName, setNewName] = useState("");
  const [newPath, setNewPath] = useState("");
  const [newRepFactor, setNewRepFactor] = useState(2);
  const [newPinServer, setNewPinServer] = useState(false);

  // Folder picker modal target
  const [pickerTarget, setPickerTarget] = useState<
    | null
    | { kind: "create" }
    | { kind: "attach"; folder: FolderSummary; mode: "two_way_sync" | "read_only_mirror" }
    | { kind: "download"; folder: FolderSummary }
  >(null);

  // Policy & .homedriveignore modals
  const [policyFolder, setPolicyFolder] = useState<FolderSummary | null>(null);
  const [policyDraft, setPolicyDraft] = useState<FolderPolicy | null>(null);
  const [ignoreFolder, setIgnoreFolder] = useState<FolderSummary | null>(null);
  const [ignoreText, setIgnoreText] = useState("");

  const load = async () => {
    setLoading(true);
    try {
      const list = await apiFetch<FolderSummary[]>("/api/folders");
      setFolders(list);
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load();
  }, [refreshTrigger]);

  const toggleTree = async (folderId: string) => {
    if (expandedId === folderId) {
      setExpandedId(null);
      return;
    }
    setExpandedId(folderId);
    setTreeLoading(true);
    try {
      const items = await apiFetch<FileTreeItem[]>(`/api/folders/${folderId}/tree`);
      setTreeFiles(items);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setTreeLoading(false);
    }
  };

  const handleCreateFolder = async () => {
    if (!newName.trim() || !newPath.trim()) return;
    setError(null);
    try {
      await apiFetch("/api/folders", {
        method: "POST",
        body: JSON.stringify({
          name: newName.trim(),
          local_path: newPath.trim(),
          policy: {
            replication_factor: newRepFactor,
            pin_on_server: newPinServer,
            trash_retention_days: 30,
            max_versions: 10,
            version_retention_days: 30,
          },
        }),
      });
      setShowAdd(false);
      setNewName("");
      setNewPath("");
      setNotice("Folder added and initial backup scan started.");
      void load();
      onRefreshGlobal();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const handlePickerSelect = async (selectedPath: string) => {
    const target = pickerTarget;
    setPickerTarget(null);
    if (!target) return;

    if (target.kind === "create") {
      setNewPath(selectedPath);
      if (!newName.trim()) {
        const parts = selectedPath.replace(/[/\\]+$/, "").split(/[/\\]/);
        setNewName(parts[parts.length - 1] || "Backup Folder");
      }
      return;
    }

    setError(null);
    try {
      if (target.kind === "attach") {
        await apiFetch(`/api/folders/${target.folder.folder_id}/attach`, {
          method: "POST",
          body: JSON.stringify({ local_path: selectedPath, mode: target.mode }),
        });
        setNotice(
          `Attached "${target.folder.name}" as ${
            target.mode === "two_way_sync" ? "Two-Way Sync" : "Read-Only Mirror"
          } at ${selectedPath}.`
        );
        void load();
        onRefreshGlobal();
      } else if (target.kind === "download") {
        const res = await apiFetch<{ downloaded_files: number }>(
          `/api/folders/${target.folder.folder_id}/download`,
          {
            method: "POST",
            body: JSON.stringify({ dest_path: selectedPath }),
          }
        );
        setNotice(
          `Downloaded ${res.downloaded_files} file(s) from "${target.folder.name}" to ${selectedPath}.`
        );
      }
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const handleModeChange = async (
    f: FolderSummary,
    mode: "two_way_sync" | "read_only_mirror",
    paused: boolean
  ) => {
    try {
      await apiFetch(`/api/folders/${f.folder_id}/attach`, {
        method: "PATCH",
        body: JSON.stringify({ mode, paused }),
      });
      void load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const handleDetach = async (f: FolderSummary) => {
    try {
      await apiFetch(`/api/folders/${f.folder_id}/attach`, { method: "DELETE" });
      setNotice(`Detached "${f.name}" from this machine (local files were kept untouched).`);
      void load();
      onRefreshGlobal();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const handleScanNow = async (f: FolderSummary) => {
    try {
      await apiFetch(`/api/folders/${f.folder_id}/scan`, { method: "POST" });
      setNotice(`Scanned "${f.name}".`);
      void load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const handleSavePolicy = async () => {
    if (!policyFolder || !policyDraft) return;
    try {
      await apiFetch(`/api/folders/${policyFolder.folder_id}/policy`, {
        method: "PATCH",
        body: JSON.stringify(policyDraft),
      });
      setPolicyFolder(null);
      setPolicyDraft(null);
      setNotice("Replication & retention policy updated.");
      void load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const handleSaveIgnore = async () => {
    if (!ignoreFolder) return;
    try {
      await apiFetch(`/api/folders/${ignoreFolder.folder_id}/ignore`, {
        method: "PUT",
        body: JSON.stringify({ content: ignoreText }),
      });
      setIgnoreFolder(null);
      setNotice("Updated .homedriveignore rules.");
      void load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const attachedFolders = folders.filter((f) => f.local_attachment !== null);

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="text-2xl font-bold text-slate-100">Folders & Catalog</h1>
          <p className="text-sm text-slate-400">
            Configure local backup/sync folders or browse and attach any folder in the cluster catalog.
          </p>
        </div>

        {info.mode === "peer" && (
          <button
            onClick={() => setShowAdd(true)}
            className="inline-flex items-center gap-2 rounded-lg bg-blue-600 px-4 py-2 text-sm font-semibold text-white hover:bg-blue-500"
          >
            <FolderPlus className="h-4 w-4" /> Add Folder to Backup
          </button>
        )}
      </div>

      {error && (
        <div className="rounded-lg border border-red-500/40 bg-red-950/50 px-4 py-3 text-sm text-red-200">
          {error}
        </div>
      )}
      {notice && (
        <div className="flex items-center justify-between rounded-lg border border-emerald-500/40 bg-emerald-950/40 px-4 py-3 text-sm text-emerald-200">
          <span>{notice}</span>
          <button onClick={() => setNotice(null)} className="text-emerald-300 hover:text-white">
            <X className="h-4 w-4" />
          </button>
        </div>
      )}

      {/* Local Attached Folders (Peer only) */}
      {info.mode === "peer" && (
        <section className="space-y-3">
          <h2 className="text-sm font-semibold uppercase tracking-wider text-slate-400">
            My Folders on This Machine ({attachedFolders.length})
          </h2>
          {attachedFolders.length === 0 ? (
            <div className="rounded-xl border border-dashed border-slate-800 bg-slate-900/40 p-6 text-center text-sm text-slate-400">
              No folders attached yet. Click &ldquo;Add Folder to Backup&rdquo; or attach a folder
              from the Cluster Catalog below.
            </div>
          ) : (
            <div className="space-y-3">
              {attachedFolders.map((f) => {
                const att = f.local_attachment!;
                return (
                  <div
                    key={f.folder_id}
                    className="rounded-xl border border-slate-800 bg-slate-900/70 p-4"
                  >
                    <div className="flex flex-wrap items-start justify-between gap-4">
                      <div>
                        <div className="flex flex-wrap items-center gap-2">
                          <FolderOpen className="h-5 w-5 text-blue-400" />
                          <h3 className="text-base font-semibold text-slate-100">{f.name}</h3>
                          <span className="rounded-full bg-slate-800 px-2.5 py-0.5 text-xs text-slate-300">
                            {f.file_count} files · {formatBytes(f.total_bytes)}
                          </span>
                          <span
                            className={`rounded-full px-2.5 py-0.5 text-xs font-medium ${
                              f.min_replicas >= f.policy.replication_factor
                                ? "bg-emerald-500/15 text-emerald-300"
                                : "bg-amber-500/15 text-amber-300"
                            }`}
                          >
                            Replicas: {f.min_replicas}/{f.policy.replication_factor}
                          </span>
                          {f.policy.pin_on_server && (
                            <span className="inline-flex items-center gap-1 rounded-full bg-indigo-500/15 px-2.5 py-0.5 text-xs text-indigo-300">
                              <Server className="h-3 w-3" /> Pinned on Server
                            </span>
                          )}
                        </div>
                        <p className="mt-1 font-mono text-xs text-slate-400">{att.local_path}</p>
                      </div>

                      <div className="flex flex-wrap items-center gap-2">
                        <select
                          value={att.mode}
                          onChange={(e) =>
                            void handleModeChange(
                              f,
                              e.target.value as "two_way_sync" | "read_only_mirror",
                              att.paused
                            )
                          }
                          className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-200"
                        >
                          <option value="two_way_sync">Two-Way Sync</option>
                          <option value="read_only_mirror">Read-Only Mirror</option>
                        </select>

                        <button
                          onClick={() => void handleScanNow(f)}
                          title="Scan folder now"
                          className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-2.5 py-1.5 text-xs text-slate-200 hover:bg-slate-700"
                        >
                          <RefreshCw className="h-3.5 w-3.5" /> Scan
                        </button>

                        <button
                          onClick={() => {
                            setPolicyFolder(f);
                            setPolicyDraft({ ...f.policy });
                          }}
                          className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-2.5 py-1.5 text-xs text-slate-200 hover:bg-slate-700"
                        >
                          <SlidersHorizontal className="h-3.5 w-3.5" /> Policy
                        </button>

                        <button
                          onClick={() => {
                            setIgnoreFolder(f);
                            setIgnoreText(f.homedriveignore);
                          }}
                          className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-2.5 py-1.5 text-xs text-slate-200 hover:bg-slate-700"
                        >
                          <Settings2 className="h-3.5 w-3.5" /> .homedriveignore
                        </button>

                        <button
                          onClick={() => void handleDetach(f)}
                          title="Detach folder from this machine"
                          className="inline-flex items-center gap-1 rounded-lg border border-red-900/60 bg-red-950/40 px-2.5 py-1.5 text-xs text-red-300 hover:bg-red-900/50"
                        >
                          <Trash2 className="h-3.5 w-3.5" /> Detach
                        </button>
                      </div>
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </section>
      )}

      {/* Cluster Folder Catalog */}
      <section className="space-y-3">
        <h2 className="text-sm font-semibold uppercase tracking-wider text-slate-400">
          Cluster Folder Catalog ({folders.length})
        </h2>
        {loading ? (
          <p className="text-sm text-slate-400">Loading catalog...</p>
        ) : folders.length === 0 ? (
          <div className="rounded-xl border border-slate-800 bg-slate-900/50 p-6 text-center text-sm text-slate-400">
            No folders in the cluster catalog yet.
          </div>
        ) : (
          <div className="space-y-3">
            {folders.map((f) => {
              const isExpanded = expandedId === f.folder_id;
              return (
                <div
                  key={f.folder_id}
                  className="overflow-hidden rounded-xl border border-slate-800 bg-slate-900/70"
                >
                  <div className="flex flex-wrap items-center justify-between gap-4 p-4">
                    <button
                      onClick={() => void toggleTree(f.folder_id)}
                      className="flex items-center gap-2.5 text-left"
                    >
                      {isExpanded ? (
                        <ChevronDown className="h-4 w-4 text-slate-400" />
                      ) : (
                        <ChevronRight className="h-4 w-4 text-slate-400" />
                      )}
                      <div>
                        <div className="flex flex-wrap items-center gap-2">
                          <span className="font-semibold text-slate-100">{f.name}</span>
                          <span className="rounded-full bg-slate-800 px-2 py-0.5 text-xs text-slate-300">
                            {f.file_count} files · {formatBytes(f.total_bytes)}
                          </span>
                          <span className="rounded-full bg-slate-800 px-2 py-0.5 text-xs text-slate-300">
                            Target R={f.policy.replication_factor}
                            {f.policy.pin_on_server ? " · Server Pinned" : ""}
                          </span>
                        </div>
                        <p className="mt-0.5 text-xs text-slate-500">
                          Created by {shortId(f.created_by)} · Updated{" "}
                          {formatDateTime(f.updated_at_ms)}
                        </p>
                      </div>
                    </button>

                    <div className="flex flex-wrap items-center gap-2">
                      {info.mode === "server" && (
                        <button
                          onClick={() => {
                            setPolicyFolder(f);
                            setPolicyDraft({ ...f.policy });
                          }}
                          className="rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs text-slate-200 hover:bg-slate-700"
                        >
                          Edit Policy
                        </button>
                      )}
                      {info.mode === "peer" && (
                        <>
                          <button
                            onClick={() => setPickerTarget({ kind: "download", folder: f })}
                            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
                          >
                            <Download className="h-3.5 w-3.5" /> One-Time Download
                          </button>
                          {!f.local_attachment && (
                            <>
                              <button
                                onClick={() =>
                                  setPickerTarget({
                                    kind: "attach",
                                    folder: f,
                                    mode: "read_only_mirror",
                                  })
                                }
                                className="rounded-lg border border-sky-700/60 bg-sky-950/50 px-3 py-1.5 text-xs font-medium text-sky-200 hover:bg-sky-900/50"
                              >
                                Attach Mirror
                              </button>
                              <button
                                onClick={() =>
                                  setPickerTarget({
                                    kind: "attach",
                                    folder: f,
                                    mode: "two_way_sync",
                                  })
                                }
                                className="rounded-lg bg-blue-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-blue-500"
                              >
                                Attach 2-Way Sync
                              </button>
                            </>
                          )}
                        </>
                      )}
                    </div>
                  </div>

                  {isExpanded && (
                    <div className="border-t border-slate-800 bg-slate-950/60 p-4">
                      {treeLoading ? (
                        <p className="text-xs text-slate-400">Loading file catalog...</p>
                      ) : treeFiles.length === 0 ? (
                        <p className="text-xs text-slate-500">Folder is empty.</p>
                      ) : (
                        <div className="max-h-72 overflow-y-auto">
                          <table className="w-full text-left text-xs">
                            <thead className="text-slate-400">
                              <tr className="border-b border-slate-800">
                                <th className="pb-2 font-medium">Path</th>
                                <th className="pb-2 font-medium">Size</th>
                                <th className="pb-2 font-medium">Chunks</th>
                                <th className="pb-2 font-medium">Replicas</th>
                                <th className="pb-2 font-medium">BLAKE3</th>
                              </tr>
                            </thead>
                            <tbody className="divide-y divide-slate-800/60 font-mono text-slate-300">
                              {treeFiles.map((item) => (
                                <tr key={item.rel_path}>
                                  <td className="py-1.5 pr-3 font-sans">
                                    <span className="inline-flex items-center gap-1.5">
                                      <FileText className="h-3.5 w-3.5 text-slate-500" />
                                      {item.rel_path}
                                    </span>
                                  </td>
                                  <td className="py-1.5 pr-3">{formatBytes(item.size)}</td>
                                  <td className="py-1.5 pr-3">{item.chunk_count}</td>
                                  <td className="py-1.5 pr-3">
                                    <span
                                      className={
                                        item.replicas >= f.policy.replication_factor
                                          ? "text-emerald-400"
                                          : "text-amber-400"
                                      }
                                    >
                                      {item.replicas}/{f.policy.replication_factor}
                                    </span>
                                  </td>
                                  <td className="py-1.5 text-slate-500">
                                    {item.content_hash.slice(0, 12)}
                                  </td>
                                </tr>
                              ))}
                            </tbody>
                          </table>
                        </div>
                      )}
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        )}
      </section>

      {/* Add Folder Modal */}
      {showAdd && (
        <div className="fixed inset-0 z-40 flex items-center justify-center bg-black/70 p-4 backdrop-blur-sm">
          <div className="w-full max-w-md rounded-xl border border-slate-700 bg-slate-900 p-6 shadow-2xl">
            <h3 className="text-lg font-semibold text-slate-100">Add Folder to Backup</h3>
            <div className="mt-4 space-y-4">
              <div>
                <label className="block text-xs font-medium text-slate-400">Local Folder Path</label>
                <div className="mt-1 flex gap-2">
                  <input
                    type="text"
                    value={newPath}
                    onChange={(e) => setNewPath(e.target.value)}
                    placeholder="/home/user/projects"
                    className="flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100"
                  />
                  <button
                    onClick={() => setPickerTarget({ kind: "create" })}
                    className="rounded-lg border border-slate-700 bg-slate-800 px-3 py-2 text-xs font-medium text-slate-200 hover:bg-slate-700"
                  >
                    Browse
                  </button>
                </div>
              </div>
              <div>
                <label className="block text-xs font-medium text-slate-400">Display Name</label>
                <input
                  type="text"
                  value={newName}
                  onChange={(e) => setNewName(e.target.value)}
                  placeholder="My Projects"
                  className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100"
                />
              </div>
              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="block text-xs font-medium text-slate-400">
                    Replication Copies (R)
                  </label>
                  <input
                    type="number"
                    min={1}
                    max={5}
                    value={newRepFactor}
                    onChange={(e) => setNewRepFactor(Math.max(1, Number(e.target.value) || 2))}
                    className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100"
                  />
                </div>
                <label className="mt-5 flex items-center gap-2 text-sm text-slate-200">
                  <input
                    type="checkbox"
                    checked={newPinServer}
                    onChange={(e) => setNewPinServer(e.target.checked)}
                    className="rounded border-slate-600"
                  />
                  Pin copy on Server
                </label>
              </div>
            </div>

            <div className="mt-6 flex justify-end gap-2">
              <button
                onClick={() => setShowAdd(false)}
                className="rounded-lg px-4 py-2 text-sm text-slate-300 hover:bg-slate-800"
              >
                Cancel
              </button>
              <button
                onClick={() => void handleCreateFolder()}
                disabled={!newName.trim() || !newPath.trim()}
                className="rounded-lg bg-blue-600 px-4 py-2 text-sm font-semibold text-white hover:bg-blue-500 disabled:opacity-50"
              >
                Start Backup
              </button>
            </div>
          </div>
        </div>
      )}

      {/* Policy Modal */}
      {policyFolder && policyDraft && (
        <div className="fixed inset-0 z-40 flex items-center justify-center bg-black/70 p-4 backdrop-blur-sm">
          <div className="w-full max-w-md rounded-xl border border-slate-700 bg-slate-900 p-6 shadow-2xl">
            <h3 className="text-lg font-semibold text-slate-100">
              Folder Policy — {policyFolder.name}
            </h3>
            <div className="mt-4 space-y-3 text-sm">
              <label className="block">
                <span className="text-xs text-slate-400">Replication Factor (copies across distinct machines)</span>
                <input
                  type="number"
                  min={1}
                  max={5}
                  value={policyDraft.replication_factor}
                  onChange={(e) =>
                    setPolicyDraft({
                      ...policyDraft,
                      replication_factor: Math.max(1, Number(e.target.value) || 2),
                    })
                  }
                  className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-slate-100"
                />
              </label>
              <label className="flex items-center gap-2 text-slate-200">
                <input
                  type="checkbox"
                  checked={policyDraft.pin_on_server}
                  onChange={(e) =>
                    setPolicyDraft({ ...policyDraft, pin_on_server: e.target.checked })
                  }
                />
                Always keep a copy on the Server (even when ≥ R peers hold live copies)
              </label>
              <div className="grid grid-cols-2 gap-3">
                <label className="block">
                  <span className="text-xs text-slate-400">Trash Retention (days)</span>
                  <input
                    type="number"
                    min={0}
                    value={policyDraft.trash_retention_days}
                    onChange={(e) =>
                      setPolicyDraft({
                        ...policyDraft,
                        trash_retention_days: Math.max(0, Number(e.target.value) || 0),
                      })
                    }
                    className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-slate-100"
                  />
                </label>
                <label className="block">
                  <span className="text-xs text-slate-400">Max Previous Versions</span>
                  <input
                    type="number"
                    min={0}
                    value={policyDraft.max_versions}
                    onChange={(e) =>
                      setPolicyDraft({
                        ...policyDraft,
                        max_versions: Math.max(0, Number(e.target.value) || 0),
                      })
                    }
                    className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-slate-100"
                  />
                </label>
              </div>
            </div>
            <div className="mt-6 flex justify-end gap-2">
              <button
                onClick={() => setPolicyFolder(null)}
                className="rounded-lg px-4 py-2 text-sm text-slate-300 hover:bg-slate-800"
              >
                Cancel
              </button>
              <button
                onClick={() => void handleSavePolicy()}
                className="rounded-lg bg-blue-600 px-4 py-2 text-sm font-semibold text-white hover:bg-blue-500"
              >
                Save Policy
              </button>
            </div>
          </div>
        </div>
      )}

      {/* .homedriveignore Modal */}
      {ignoreFolder && (
        <div className="fixed inset-0 z-40 flex items-center justify-center bg-black/70 p-4 backdrop-blur-sm">
          <div className="w-full max-w-lg rounded-xl border border-slate-700 bg-slate-900 p-6 shadow-2xl">
            <h3 className="text-lg font-semibold text-slate-100">
              .homedriveignore — {ignoreFolder.name}
            </h3>
            <p className="mt-1 text-xs text-slate-400">
              <code>.gitignore</code> is respected automatically. Rules here take higher precedence:
              prefix a pattern with <code className="text-emerald-300">!</code> (e.g.{" "}
              <code className="text-emerald-300">!.env</code>) to force-sync gitignored files.
            </p>
            <textarea
              rows={8}
              value={ignoreText}
              onChange={(e) => setIgnoreText(e.target.value)}
              placeholder={"# Force-sync gitignored secrets:\n!.env\n!.env.local\n\n# Extra ignores:\n*.iso\n"}
              className="mt-3 w-full rounded-lg border border-slate-700 bg-slate-950 p-3 font-mono text-xs text-slate-100 focus:border-blue-500 focus:outline-none"
            />
            <div className="mt-4 flex justify-end gap-2">
              <button
                onClick={() => setIgnoreFolder(null)}
                className="rounded-lg px-4 py-2 text-sm text-slate-300 hover:bg-slate-800"
              >
                Cancel
              </button>
              <button
                onClick={() => void handleSaveIgnore()}
                className="rounded-lg bg-blue-600 px-4 py-2 text-sm font-semibold text-white hover:bg-blue-500"
              >
                Save & Rescan
              </button>
            </div>
          </div>
        </div>
      )}

      {/* Directory Browser Modal */}
      {pickerTarget && (
        <FolderPickerModal
          title={
            pickerTarget.kind === "create"
              ? "Choose Folder to Back Up"
              : pickerTarget.kind === "download"
                ? `One-Time Download Destination for "${pickerTarget.folder.name}"`
                : `Choose Local Directory for "${pickerTarget.folder.name}"`
          }
          onSelect={(p) => void handlePickerSelect(p)}
          onClose={() => setPickerTarget(null)}
        />
      )}
    </div>
  );
}
