# home-drive

Self-hosted, peer-to-peer home and small-business file backup and repository sync system written in Rust with an embedded React/TypeScript Web UI.

Works **with or without a central server**: every machine contributes a configurable reserved disk quota to back up other machines' data, while strict content-addressed deduplication avoids unnecessary duplication across the network.

---

## Key Features

- **Optional Server + Full Serverless P2P Mode**
  - Configurable per-folder replication factor (default `R = 2`) plus an optional **`pin_on_server`** flag for critical folders.
  - **Strict deduplication by default**: if ≥ `R` peers already hold a file in their live folders, neither reserved spaces nor the server store redundant payload copies (redundant backup blobs are garbage-collected automatically once live copies meet `R`).
  - **Always-available catalog**: even when raw bytes aren't stored on the server, the server (and peers in serverless mode) retains the folder tree and content hashes so you can browse, download, or mirror a folder even while its original owner is offline.
  - **Server-first placement & quota draining**: Copy #2 goes to the server first (up to its optional cap), then to peers with the most free reserved space. Shrinking a peer's reserved quota evicts Trash/old versions first, then safely migrates active blobs to other peers before reclaiming space.
  - **Explicit machine eviction**: temporary disconnects never cause re-replication churn. Permanently retiring a dead machine from the **Peers** page triggers immediate healing onto surviving nodes.
- **Hybrid Chunking (BLAKE3 + FastCDC)**
  - Files ≤ 4 MiB are stored as a single BLAKE3 blob (minimal metadata for code repos).
  - Files > 4 MiB use FastCDC content-defined chunking (~1 MiB avg chunks) with optional transparent zstd compression.
- **Trusted-Network Gating & LAN Auto-Join**
  - Peers discover each other automatically over mDNS (`_homedrive._udp.local.`) matching your cluster name and transfer directly machine-to-machine over QUIC.
  - **Trusted-network protection**: switching Wi-Fi/LAN networks immediately drops P2P connections and pauses discovery until you explicitly trust the new network in the Web UI or tray menu.
- **Unified Folder Catalog & 3 Attachment Modes**
  - Attach any folder from the cluster catalog as **One-Time Download** (detached copy), **Read-Only Mirror**, or **Two-Way Sync**.
- **Repo-Friendly Ignores (`.gitignore` + `.homedriveignore`)**
  - Respects `.gitignore` automatically (plus built-in safety ignores like `.git/*.lock`, `.DS_Store`, `Thumbs.db`).
  - Per-folder `.homedriveignore` takes higher precedence and supports `!` negation rules (e.g. `!.env`) to force-sync gitignored secrets/configs.
- **Never-Overwrite Conflict Queue + Trash & Version History**
  - Conflicting edits, pre-existing file mismatches, edit-vs-delete races, and cross-OS case collisions never overwrite files on disk.
  - Conflicts stay staged in the Web UI with inline text diffs and **Keep Local**, **Take Remote**, or **Keep Both** actions.
  - Soft-delete Trash (30-day default) and per-file version history allow easy recovery.

---

## Quickstart

### 1. Run the Optional Server (Docker / Podman)

```bash
docker compose up -d
# or with Podman:
podman compose up -d
```

Open the Server Web UI at **`http://<server-ip>:8385`**.

Environment variables (see [compose.yaml](compose.yaml)):
| Variable | Default | Description |
|---|---|---|
| `HOMEDRIVE_DATA_DIR` | `/data` | Persistent volume for catalog DB and backup blobs |
| `HOMEDRIVE_NODE_NAME` | `homedrive-server` | Display name in the cluster |
| `HOMEDRIVE_CLUSTER` | `home-drive` | Cluster name peers auto-join on trusted LANs |
| `HOMEDRIVE_MAX_STORAGE_GB` | unlimited | Optional server storage cap in GiB |
| `HOMEDRIVE_UI_PORT` | `8385` | Web UI port (`0.0.0.0`) |
| `HOMEDRIVE_QUIC_PORT` | `22000` | QUIC P2P UDP port |
| `HOMEDRIVE_UI_PASSWORD` | *(unset)* | Optional password protecting the Server Web UI |
| `HOMEDRIVE_SEEDS` | *(unset)* | Comma-separated static `ip:port` peers for bridge/VLAN setups |

### 2. Run a Peer (Linux & Windows)

Build the Web UI and Rust binaries:

```bash
cd web && npm install && npm run build && cd ..
cargo build --release --workspace
```

Run the peer:

```bash
./target/release/homedrive-peer
```

- Opens a local Web UI at **`http://127.0.0.1:8384`** (localhost-only).
- On Windows and Linux desktop sessions, displays a **system tray / taskbar icon** showing live sync progress, untrusted-network pause state, and conflict alerts.
- On first run on your home LAN, click **Trust This Network** on the Dashboard (or in the tray menu) to start P2P discovery and sync.

#### Linux Background Service (`systemd --user`)

```bash
# Desktop autostart (with tray icon):
./target/release/homedrive-peer install-service

# Headless Linux machine (no tray):
./target/release/homedrive-peer --headless install-service

# Remove service:
./target/release/homedrive-peer uninstall-service
```

#### Windows Taskbar App

Run `homedrive-peer.exe` (or enable **Start HomeDrive automatically on login** in Settings, or run `homedrive-peer.exe install-service` to register under `HKCU\...\Run`).

---

## `.homedriveignore` Example

`.gitignore` is respected automatically in every folder. Create a `.homedriveignore` file (or edit it directly in the Web UI) to override `.gitignore`:

```gitignore
# Force-sync gitignored local secrets and environment files:
!.env
!.env.local

# Exclude large local VM images even if not in .gitignore:
*.iso
*.qcow2
```

---

## Architecture

```
crates/
├── core/    # Shared engine: hybrid BLAKE3/FastCDC chunker, layered ignore engine,
│            # content-addressed blob store, SQLite CRDT catalog, reconciler & safe applier,
│            # trusted-network guard, mDNS discovery, QUIC transport, replication planner & eviction
├── peer/    # Desktop/headless peer binary: localhost Web UI API, cross-platform progress tray, service installer
└── server/  # Dockerized server binary: LAN Web UI API with optional password auth
web/         # Shared React 19 + TypeScript + Vite + Tailwind CSS SPA embedded into both binaries
```

---

## Development & Testing

```bash
# Frontend typecheck & build
cd web && npm install && npm run typecheck && npm run build && cd ..

# Run all unit, API, and multi-node P2P integration tests
cargo test --workspace

# Build release binaries (embeds web/dist)
cargo build --release --workspace
```
