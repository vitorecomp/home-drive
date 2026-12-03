import { useCallback, useEffect, useState } from "react";
import {
  AlertTriangle,
  FolderSync,
  HardDrive,
  LayoutDashboard,
  Lock,
  Settings as SettingsIcon,
  Trash2,
  Users,
} from "lucide-react";
import {
  apiFetch,
  getAuthToken,
  NetworkResponse,
  NodeInfo,
  setAuthToken,
  StatusResponse,
  UnauthorizedError,
} from "./api";
import { Dashboard } from "./pages/Dashboard";
import { Folders } from "./pages/Folders";
import { Conflicts } from "./pages/Conflicts";
import { TrashAndVersions } from "./pages/TrashAndVersions";
import { Peers } from "./pages/Peers";
import { Settings } from "./pages/Settings";

export function App() {
  const [info, setInfo] = useState<NodeInfo | null>(null);
  const [status, setStatus] = useState<StatusResponse | null>(null);
  const [network, setNetwork] = useState<NetworkResponse | null>(null);
  const [tab, setTab] = useState("dashboard");
  const [refreshTick, setRefreshTick] = useState(0);
  const [needsLogin, setNeedsLogin] = useState(false);
  const [password, setPassword] = useState("");
  const [loginErr, setLoginErr] = useState<string | null>(null);

  const loadGlobal = useCallback(async (nodeInfo?: NodeInfo) => {
    const activeInfo = nodeInfo ?? info;
    if (!activeInfo) return;
    try {
      const st = await apiFetch<StatusResponse>("/api/status");
      setStatus(st);
      setNeedsLogin(false);
      if (activeInfo.mode === "peer") {
        const net = await apiFetch<NetworkResponse>("/api/network");
        setNetwork(net);
      }
    } catch (e) {
      if (e instanceof UnauthorizedError) {
        setNeedsLogin(true);
      }
    }
  }, [info]);

  useEffect(() => {
    apiFetch<NodeInfo>("/api/info")
      .then((i) => {
        setInfo(i);
        void loadGlobal(i);
      })
      .catch(() => {});
  }, []);

  // Live WebSocket subscription for instant progress, conflict, and network state updates
  useEffect(() => {
    if (!info || needsLogin) return;
    let ws: WebSocket | null = null;
    let closed = false;
    let retryTimer: number | undefined;

    const connect = () => {
      if (closed) return;
      const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
      const tok = getAuthToken();
      const qs = tok ? `?token=${encodeURIComponent(tok)}` : "";
      ws = new WebSocket(`${proto}//${window.location.host}/api/events${qs}`);
      ws.onmessage = (ev) => {
        try {
          const msg = JSON.parse(ev.data);
          if (msg.type === "progress") {
            setStatus((prev) =>
              prev ? { ...prev, progress: { ...prev.progress, ...msg } } : prev
            );
          } else {
            setRefreshTick((t) => t + 1);
            void loadGlobal(info);
          }
        } catch {
          // ignore malformed frames
        }
      };
      ws.onclose = () => {
        if (!closed) {
          retryTimer = window.setTimeout(connect, 2500);
        }
      };
    };

    connect();
    return () => {
      closed = true;
      if (retryTimer) window.clearTimeout(retryTimer);
      ws?.close();
    };
  }, [info, needsLogin, loadGlobal]);

  const handleLogin = async (e: React.FormEvent) => {
    e.preventDefault();
    setLoginErr(null);
    try {
      const res = await apiFetch<{ token: string }>("/api/auth/login", {
        method: "POST",
        body: JSON.stringify({ password }),
      });
      setAuthToken(res.token);
      setPassword("");
      setNeedsLogin(false);
      if (info) void loadGlobal(info);
    } catch (err) {
      setLoginErr(err instanceof Error ? err.message : "Login failed");
    }
  };

  if (!info) {
    return (
      <div className="flex min-h-screen items-center justify-center bg-slate-950 text-slate-400">
        Connecting to HomeDrive...
      </div>
    );
  }

  if (needsLogin) {
    return (
      <div className="flex min-h-screen items-center justify-center bg-slate-950 p-4">
        <form
          onSubmit={(e) => void handleLogin(e)}
          className="w-full max-w-sm rounded-2xl border border-slate-800 bg-slate-900 p-6 shadow-2xl"
        >
          <div className="flex items-center gap-3">
            <div className="rounded-xl bg-blue-600/20 p-2.5 text-blue-400">
              <Lock className="h-5 w-5" />
            </div>
            <div>
              <h1 className="text-lg font-bold text-slate-100">HomeDrive Server</h1>
              <p className="text-xs text-slate-400">{info.name} · Authentication required</p>
            </div>
          </div>
          <input
            type="password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
            placeholder="Server UI Password"
            className="mt-5 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 focus:border-blue-500 focus:outline-none"
          />
          {loginErr && <p className="mt-2 text-xs text-red-400">{loginErr}</p>}
          <button
            type="submit"
            className="mt-4 w-full rounded-lg bg-blue-600 py-2 text-sm font-semibold text-white hover:bg-blue-500"
          >
            Sign In
          </button>
        </form>
      </div>
    );
  }

  const conflictCount = status?.progress.pending_conflicts ?? 0;

  const navItems = [
    { id: "dashboard", label: "Dashboard", icon: LayoutDashboard },
    { id: "folders", label: "Folders & Catalog", icon: FolderSync },
    ...(info.mode === "peer"
      ? [{ id: "conflicts", label: "Conflicts", icon: AlertTriangle, badge: conflictCount }]
      : []),
    { id: "trash", label: "Trash & Versions", icon: Trash2 },
    { id: "peers", label: "Peers", icon: Users },
    { id: "settings", label: "Settings", icon: SettingsIcon },
  ];

  const triggerRefresh = () => {
    setRefreshTick((t) => t + 1);
    void loadGlobal(info);
  };

  return (
    <div className="flex min-h-screen bg-slate-950 text-slate-100">
      {/* Sidebar */}
      <aside className="flex w-64 shrink-0 flex-col border-r border-slate-800/80 bg-slate-900/60">
        <div className="flex items-center gap-3 border-b border-slate-800 px-5 py-4">
          <div className="rounded-xl bg-blue-600/20 p-2 text-blue-400">
            <HardDrive className="h-5 w-5" />
          </div>
          <div className="min-w-0">
            <div className="flex items-center gap-2">
              <span className="font-bold tracking-tight text-slate-100">HomeDrive</span>
              <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] font-semibold uppercase text-blue-300">
                {info.mode}
              </span>
            </div>
            <p className="truncate text-xs text-slate-400">{info.name}</p>
          </div>
        </div>

        <nav className="flex-1 space-y-1 p-3">
          {navItems.map((item) => {
            const Icon = item.icon;
            const active = tab === item.id;
            return (
              <button
                key={item.id}
                onClick={() => setTab(item.id)}
                className={`flex w-full items-center justify-between rounded-lg px-3 py-2 text-sm font-medium transition ${
                  active
                    ? "bg-blue-600/15 text-blue-300"
                    : "text-slate-400 hover:bg-slate-800/70 hover:text-slate-200"
                }`}
              >
                <span className="flex items-center gap-2.5">
                  <Icon className="h-4 w-4" />
                  {item.label}
                </span>
                {"badge" in item && (item.badge ?? 0) > 0 && (
                  <span className="rounded-full bg-red-600 px-2 py-0.5 text-[11px] font-bold text-white">
                    {item.badge}
                  </span>
                )}
              </button>
            );
          })}
        </nav>

        <div className="border-t border-slate-800 px-4 py-3 text-xs text-slate-500">
          <div className="flex items-center gap-2">
            <span
              className={`h-2 w-2 rounded-full ${
                status?.progress.network_trusted ? "bg-emerald-400" : "bg-amber-400"
              }`}
            />
            <span className="truncate">
              {status?.progress.network_trusted ? "LAN Active" : "Paused (Untrusted)"}
            </span>
          </div>
        </div>
      </aside>

      {/* Main Content */}
      <main className="flex-1 overflow-y-auto p-6 lg:p-8">
        <div className="mx-auto max-w-6xl">
          {tab === "dashboard" && (
            <Dashboard
              info={info}
              status={status}
              network={network}
              onRefresh={triggerRefresh}
              onNavigate={setTab}
            />
          )}
          {tab === "folders" && (
            <Folders
              info={info}
              refreshTrigger={refreshTick}
              onRefreshGlobal={triggerRefresh}
            />
          )}
          {tab === "conflicts" && (
            <Conflicts refreshTrigger={refreshTick} onResolved={triggerRefresh} />
          )}
          {tab === "trash" && (
            <TrashAndVersions info={info} refreshTrigger={refreshTick} />
          )}
          {tab === "peers" && (
            <Peers refreshTrigger={refreshTick} onRefreshGlobal={triggerRefresh} />
          )}
          {tab === "settings" && (
            <Settings
              info={info}
              network={network}
              onRefreshGlobal={triggerRefresh}
            />
          )}
        </div>
      </main>
    </div>
  );
}
