export interface NodeInfo {
  mode: "peer" | "server";
  role: "peer" | "server";
  peer_id: string;
  name: string;
  cluster_name: string;
  quic_port: number;
  ui_port: number;
  auth_required: boolean;
  autostart_enabled: boolean;
}

export interface SyncProgress {
  active_transfers: number;
  bytes_transferred: number;
  bytes_total: number;
  speed_bps: number;
  progress_pct: number;
  pending_conflicts: number;
  storage_full_alert: boolean;
  paused_by_user: boolean;
  network_trusted: boolean;
  current_network_name: string | null;
  draining_bytes_remaining: number;
  connected_peers: number;
}

export interface StatusResponse {
  progress: SyncProgress;
  reserved_dir: string;
  reserved_quota_bytes: number;
  reserved_used_bytes: number;
  cluster_quota_bytes: number;
  cluster_used_bytes: number;
}

export interface NetworkInfo {
  fingerprint: string;
  ssid: string | null;
  gateway_mac: string;
  subnet_cidr: string;
  interface_name: string;
}

export type NetworkGuardState =
  | { state: "trusted"; network: NetworkInfo; label: string }
  | { state: "untrusted_paused"; network: NetworkInfo }
  | { state: "offline" };

export interface TrustedNetworkRecord {
  fingerprint: string;
  label: string;
  ssid: string | null;
  gateway_mac: string;
  subnet_cidr: string;
  trusted_at_ms: number;
}

export interface NetworkResponse {
  current: NetworkGuardState;
  trusted_networks: TrustedNetworkRecord[];
}

export interface FolderPolicy {
  replication_factor: number;
  pin_on_server: boolean;
  trash_retention_days: number;
  max_versions: number;
  version_retention_days: number;
}

export interface LocalAttachment {
  folder_id: string;
  local_path: string;
  mode: "two_way_sync" | "read_only_mirror";
  paused: boolean;
  last_scan_ms: number;
}

export interface FolderSummary {
  folder_id: string;
  name: string;
  created_by: string;
  policy: FolderPolicy;
  homedriveignore: string;
  updated_at_ms: number;
  local_attachment: LocalAttachment | null;
  file_count: number;
  total_bytes: number;
  min_replicas: number;
  unresolved_conflicts: number;
}

export interface FileTreeItem {
  rel_path: string;
  size: number;
  mtime_ms: number;
  content_hash: string;
  chunk_count: number;
  replicas: number;
  updated_by: string;
}

export interface ConflictRecord {
  id: string;
  folder_id: string;
  rel_path: string;
  local_hash: string;
  local_size: number;
  local_mtime_ms: number;
  remote_hash: string;
  remote_size: number;
  remote_mtime_ms: number;
  remote_peer_id: string;
  remote_deleted: boolean;
  kind: "concurrent_edit" | "preexisting_mismatch" | "edit_vs_delete" | "case_collision";
  created_at_ms: number;
  resolved: boolean;
}

export interface DiffLine {
  tag: "equal" | "insert" | "delete";
  old_line: number | null;
  new_line: number | null;
  content: string;
}

export interface ConflictDiff {
  conflict_id: string;
  rel_path: string;
  is_binary: boolean;
  local_size: number;
  remote_size: number;
  lines: DiffLine[];
}

export interface FileVersionEntry {
  id: number;
  folder_id: string;
  rel_path: string;
  content_hash: string;
  size: number;
  replaced_at_ms: number;
  reason: "edit" | "delete" | "conflict_replaced";
}

export interface PeerView {
  peer_id: string;
  name: string;
  role: "peer" | "server";
  last_addr: string | null;
  last_seen_ms: number;
  reserved_quota_bytes: number;
  reserved_used_bytes: number;
  evicted: boolean;
  evicted_at_ms: number | null;
  online: boolean;
  is_self: boolean;
}

export interface SettingsResponse {
  reserved_dir: string;
  reserved_quota_bytes: number;
  reserved_used_bytes: number;
  cluster_name: string;
  static_seeds: string[];
  paused_by_user: boolean;
  autostart_enabled: boolean;
}

export interface BrowseFsResponse {
  current: string;
  parent: string | null;
  entries: { name: string; path: string; is_dir: boolean }[];
}

const TOKEN_KEY = "homedrive_auth_token";

export function getAuthToken(): string | null {
  return localStorage.getItem(TOKEN_KEY);
}

export function setAuthToken(token: string | null) {
  if (token) {
    localStorage.setItem(TOKEN_KEY, token);
  } else {
    localStorage.removeItem(TOKEN_KEY);
  }
}

export class UnauthorizedError extends Error {
  constructor() {
    super("Authentication required");
  }
}

export async function apiFetch<T>(path: string, init?: RequestInit): Promise<T> {
  const headers = new Headers(init?.headers);
  if (!headers.has("Content-Type") && init?.body) {
    headers.set("Content-Type", "application/json");
  }
  const token = getAuthToken();
  if (token) {
    headers.set("Authorization", `Bearer ${token}`);
  }
  const res = await fetch(path, { ...init, headers });
  if (res.status === 401) {
    throw new UnauthorizedError();
  }
  if (!res.ok) {
    let msg = `HTTP ${res.status}`;
    try {
      const body = await res.json();
      if (body?.error) msg = body.error;
    } catch {
      // ignore
    }
    throw new Error(msg);
  }
  if (res.status === 204) {
    return undefined as T;
  }
  return res.json() as Promise<T>;
}

export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
  if (bytes > 1e17) return "Unlimited";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  const idx = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  const val = bytes / Math.pow(1024, idx);
  return `${val >= 10 || idx === 0 ? val.toFixed(0) : val.toFixed(1)} ${units[idx]}`;
}

export function formatDateTime(ms: number): string {
  if (!ms) return "Never";
  return new Date(ms).toLocaleString();
}

export function shortId(hex: string): string {
  return hex.slice(0, 8);
}
