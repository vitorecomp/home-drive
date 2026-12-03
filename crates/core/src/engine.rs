use crate::model::{
    now_ms, AttachmentMode, ChunkHash, ConflictRecord, ConflictResolution, CrdtOp,
    CrdtOpPayload, EngineEvent, FileManifest, FolderId, FolderPolicy, FolderRecord,
    LocalAttachment, LocalFileState, NetworkGuardState, NodeRole, PeerId, PeerRecord, StorageKind,
    SyncProgressSnapshot, TrustedNetworkRecord,
};
use crate::net::transport::ClusterChunkSource;
use crate::net::{
    DiscoveredPeer, DiscoveryService, NetworkGuard, NetworkProbe, NodeIdentity, PeerEvent,
    QuicTransport, SystemNetworkProbe,
};
use crate::replication::{
    compute_replication_plan, evict_peer as do_evict_peer, PeerCapacity, PlannerInput,
};
use crate::store::catalog_db::LocalBlobRecord;
use crate::store::{BlobStore, CatalogDb};
use crate::sync::applier::{apply_remote_file, download_folder_snapshot, LocalChunkSource};
use crate::sync::reconciler::{ApplyAction, ConflictDiff, Reconciler};
use crate::sync::scanner::{hash_file_quick, scan_folder, FolderWatcher};
use crate::{HomeDriveError, Result};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct EngineConfig {
    pub data_dir: PathBuf,
    pub reserved_dir: PathBuf,
    pub reserved_quota_bytes: u64,
    pub node_name: String,
    pub role: NodeRole,
    pub cluster_name: String,
    pub bind_addr: SocketAddr,
    pub static_seeds: Vec<SocketAddr>,
    pub enable_mdns: bool,
    pub gc_grace_ms: i64,
    pub planner_interval: Duration,
    pub network_poll_interval: Duration,
}

impl EngineConfig {
    pub fn default_peer(data_dir: PathBuf, node_name: String) -> Self {
        let reserved_dir = data_dir.join("reserved");
        Self {
            data_dir,
            reserved_dir,
            reserved_quota_bytes: 10 * 1024 * 1024 * 1024, // 10 GiB default
            node_name,
            role: NodeRole::Peer,
            cluster_name: "home-drive".to_string(),
            bind_addr: "0.0.0.0:0".parse().unwrap(),
            static_seeds: Vec::new(),
            enable_mdns: true,
            gc_grace_ms: 60_000,
            planner_interval: Duration::from_secs(5),
            network_poll_interval: Duration::from_secs(3),
        }
    }

    pub fn default_server(data_dir: PathBuf, node_name: String) -> Self {
        let reserved_dir = data_dir.join("blobs");
        Self {
            data_dir,
            reserved_dir,
            reserved_quota_bytes: u64::MAX / 2,
            node_name,
            role: NodeRole::Server,
            cluster_name: "home-drive".to_string(),
            bind_addr: "0.0.0.0:22000".parse().unwrap(),
            static_seeds: Vec::new(),
            enable_mdns: true,
            gc_grace_ms: 60_000,
            planner_interval: Duration::from_secs(5),
            network_poll_interval: Duration::from_secs(3),
        }
    }
}

pub struct HomeDriveEngine {
    identity: NodeIdentity,
    role: NodeRole,
    node_name: String,
    cluster_name: RwLock<String>,
    static_seeds: RwLock<Vec<SocketAddr>>,
    gc_grace_ms: i64,
    db: CatalogDb,
    blobs: Arc<BlobStore>,
    network_guard: NetworkGuard,
    discovery: Arc<DiscoveryService>,
    transport: Arc<QuicTransport>,
    reconciler: Reconciler,
    watchers: Mutex<HashMap<FolderId, FolderWatcher>>,
    scan_tx: mpsc::UnboundedSender<FolderId>,
    event_tx: broadcast::Sender<EngineEvent>,
    progress_tx: watch::Sender<SyncProgressSnapshot>,
    progress_rx: watch::Receiver<SyncProgressSnapshot>,
    paused_by_user: AtomicBool,
    storage_full_alert: AtomicBool,
    draining_bytes: AtomicU64,
    shutdown_tx: watch::Sender<bool>,
}

impl HomeDriveEngine {
    pub async fn start(
        config: EngineConfig,
        probe_override: Option<Arc<dyn NetworkProbe>>,
    ) -> Result<Arc<Self>> {
        std::fs::create_dir_all(&config.data_dir)?;
        std::fs::create_dir_all(&config.reserved_dir)?;

        let identity = NodeIdentity::load_or_generate(&config.data_dir)?;
        let db = CatalogDb::open(&config.data_dir.join("catalog.db"))?;

        // Load persisted overrides for cluster name, reserved dir, and quota if present
        let cluster_name = db
            .get_setting("cluster_name")?
            .unwrap_or_else(|| config.cluster_name.clone());
        let reserved_dir = db
            .get_setting("reserved_dir")?
            .map(PathBuf::from)
            .unwrap_or_else(|| config.reserved_dir.clone());
        let reserved_quota = db
            .get_setting("reserved_quota_bytes")?
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(config.reserved_quota_bytes);
        let static_seeds = db
            .get_setting("static_seeds")?
            .and_then(|s| serde_json::from_str::<Vec<SocketAddr>>(&s).ok())
            .unwrap_or_else(|| config.static_seeds.clone());

        let blobs = Arc::new(BlobStore::open(reserved_dir, reserved_quota)?);

        // Register self in peers table
        db.upsert_peer(&PeerRecord {
            peer_id: identity.peer_id,
            name: config.node_name.clone(),
            role: config.role,
            last_addr: None,
            last_seen_ms: now_ms(),
            reserved_quota_bytes: blobs.quota_bytes(),
            reserved_used_bytes: blobs.used_bytes(),
            evicted: false,
            evicted_at_ms: None,
        })?;

        // Reconcile disk blobs into local_blobs table
        for hash in blobs.list_hashes() {
            if let Ok(meta) = std::fs::metadata(blobs.blob_path(&hash)) {
                let _ = db.upsert_local_blob(&LocalBlobRecord {
                    chunk_hash: hash,
                    raw_size: meta.len(),
                    stored_size: meta.len(),
                    compressed: false,
                    last_accessed_ms: now_ms(),
                    pinned_for_conflict: false,
                });
            }
        }

        let probe: Arc<dyn NetworkProbe> =
            probe_override.unwrap_or_else(|| Arc::new(SystemNetworkProbe));
        let always_trusted = config.role == NodeRole::Server;
        let network_guard = NetworkGuard::new(db.clone(), probe, always_trusted);
        let _net_monitor = network_guard.spawn_monitor(config.network_poll_interval);

        let (peer_event_tx, peer_event_rx) = mpsc::unbounded_channel();
        let transport = QuicTransport::bind(
            config.bind_addr,
            identity.clone(),
            config.node_name.clone(),
            config.role,
            cluster_name.clone(),
            db.clone(),
            blobs.clone(),
            network_guard.subscribe(),
            peer_event_tx,
        )?;

        let discovery = Arc::new(DiscoveryService::new(
            identity.peer_id,
            config.node_name.clone(),
            config.role,
            cluster_name.clone(),
            transport.local_addr().port(),
            static_seeds.clone(),
            config.enable_mdns,
        ));
        let (disc_tx, disc_rx) = mpsc::unbounded_channel();
        let _disc_task = discovery.clone().spawn(network_guard.subscribe(), disc_tx);

        let (scan_tx, scan_rx) = mpsc::unbounded_channel();
        let (event_tx, _) = broadcast::channel(256);
        let initial_progress = SyncProgressSnapshot {
            network_trusted: network_guard.is_trusted(),
            ..Default::default()
        };
        let (progress_tx, progress_rx) = watch::channel(initial_progress);
        let (shutdown_tx, _) = watch::channel(false);

        let reconciler = Reconciler::new(identity.peer_id, db.clone(), blobs.clone());

        let engine = Arc::new(Self {
            identity,
            role: config.role,
            node_name: config.node_name,
            cluster_name: RwLock::new(cluster_name),
            static_seeds: RwLock::new(static_seeds),
            gc_grace_ms: config.gc_grace_ms,
            db,
            blobs,
            network_guard,
            discovery,
            transport,
            reconciler,
            watchers: Mutex::new(HashMap::new()),
            scan_tx,
            event_tx,
            progress_tx,
            progress_rx,
            paused_by_user: AtomicBool::new(false),
            storage_full_alert: AtomicBool::new(false),
            draining_bytes: AtomicU64::new(0),
            shutdown_tx,
        });

        // Start filesystem watchers for all persisted attachments
        for att in engine.db.list_attachments()? {
            let _ = engine.start_watcher(att.folder_id, PathBuf::from(&att.local_path));
        }

        // Spawn background coordinator loops
        engine.clone().spawn_peer_event_loop(peer_event_rx);
        engine.clone().spawn_discovery_dial_loop(disc_rx);
        engine.clone().spawn_scan_loop(scan_rx);
        engine.clone().spawn_planner_loop(config.planner_interval);
        engine.clone().spawn_network_event_forwarder();

        // Trigger initial scan of attached folders
        for att in engine.db.list_attachments()? {
            let _ = engine.scan_tx.send(att.folder_id);
        }

        Ok(engine)
    }

    pub fn peer_id(&self) -> PeerId {
        self.identity.peer_id
    }

    pub fn role(&self) -> NodeRole {
        self.role
    }

    pub fn node_name(&self) -> &str {
        &self.node_name
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.transport.local_addr()
    }

    pub fn cluster_name(&self) -> String {
        self.cluster_name.read().unwrap().clone()
    }

    pub fn static_seeds(&self) -> Vec<SocketAddr> {
        self.static_seeds.read().unwrap().clone()
    }

    pub fn db(&self) -> &CatalogDb {
        &self.db
    }

    pub fn blobs(&self) -> &Arc<BlobStore> {
        &self.blobs
    }

    pub fn network_guard(&self) -> &NetworkGuard {
        &self.network_guard
    }

    pub fn transport(&self) -> &Arc<QuicTransport> {
        &self.transport
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<EngineEvent> {
        self.event_tx.subscribe()
    }

    pub fn progress_rx(&self) -> watch::Receiver<SyncProgressSnapshot> {
        self.progress_rx.clone()
    }

    pub fn current_progress(&self) -> SyncProgressSnapshot {
        self.progress_rx.borrow().clone()
    }

    pub fn is_paused_by_user(&self) -> bool {
        self.paused_by_user.load(Ordering::Relaxed)
    }

    pub fn set_paused_by_user(&self, paused: bool) {
        self.paused_by_user.store(paused, Ordering::Relaxed);
        self.publish_progress();
    }

    pub fn trust_current_network(&self, label: Option<String>) -> Result<TrustedNetworkRecord> {
        let rec = self.network_guard.trust_current_network(label)?;
        self.publish_progress();
        Ok(rec)
    }

    pub fn untrust_network(&self, fingerprint: &str) -> Result<()> {
        self.network_guard.untrust_network(fingerprint)?;
        self.publish_progress();
        Ok(())
    }

    pub async fn connect_to(&self, addr: SocketAddr) -> Result<PeerId> {
        self.transport.connect(addr).await
    }

    pub fn chunk_source(&self) -> ClusterChunkSource {
        ClusterChunkSource {
            local: LocalChunkSource::new(self.db.clone(), self.blobs.clone()),
            db: self.db.clone(),
            transport: self.transport.clone(),
        }
    }

    /// Create a brand-new folder backed up from `local_path`, attach it as Two-Way Sync,
    /// scan it immediately, and broadcast catalog ops + chunk holdings.
    pub async fn create_folder(
        self: &Arc<Self>,
        name: String,
        local_path: PathBuf,
        policy: Option<FolderPolicy>,
    ) -> Result<FolderRecord> {
        if !local_path.is_dir() {
            return Err(HomeDriveError::NotFound(format!(
                "directory not found: {}",
                local_path.display()
            )));
        }

        let folder_id = Uuid::new_v4();
        let hd_ignore_path = local_path.join(".homedriveignore");
        let hd_ignore = if hd_ignore_path.is_file() {
            std::fs::read_to_string(&hd_ignore_path).unwrap_or_default()
        } else {
            String::new()
        };

        let folder = FolderRecord {
            folder_id,
            name,
            created_by: self.peer_id(),
            policy: policy.unwrap_or_default(),
            homedriveignore: hd_ignore,
            deleted: false,
            updated_at_ms: now_ms(),
        };

        self.db.upsert_folder(&folder)?;
        let op = self
            .reconciler
            .emit_op(CrdtOpPayload::FolderUpsert(folder.clone()))?;
        self.transport.broadcast_crdt_ops(vec![op]);

        self.db.upsert_attachment(&LocalAttachment {
            folder_id,
            local_path: local_path.to_string_lossy().into_owned(),
            mode: AttachmentMode::TwoWaySync,
            paused: false,
            last_scan_ms: 0,
        })?;
        let _ = self.start_watcher(folder_id, local_path);
        self.scan_folder_now(folder_id).await?;
        let _ = self.event_tx.send(EngineEvent::FolderUpdated { folder_id });
        Ok(folder)
    }

    /// Attach an existing catalog folder to a local directory as `TwoWaySync` or `ReadOnlyMirror`.
    pub async fn attach_folder(
        self: &Arc<Self>,
        folder_id: FolderId,
        local_path: PathBuf,
        mode: AttachmentMode,
    ) -> Result<()> {
        let folder = self
            .db
            .get_folder(folder_id)?
            .ok_or_else(|| HomeDriveError::NotFound(format!("folder {folder_id}")))?;
        std::fs::create_dir_all(&local_path)?;

        // Write catalog .homedriveignore if local doesn't have one yet
        if !folder.homedriveignore.is_empty() && !local_path.join(".homedriveignore").exists() {
            let _ = std::fs::write(local_path.join(".homedriveignore"), &folder.homedriveignore);
        }

        self.db.upsert_attachment(&LocalAttachment {
            folder_id,
            local_path: local_path.to_string_lossy().into_owned(),
            mode,
            paused: false,
            last_scan_ms: 0,
        })?;
        let _ = self.start_watcher(folder_id, local_path.clone());

        // 1. Scan any pre-existing local files first (detects PreexistingMismatch conflicts cleanly!)
        self.scan_folder_now(folder_id).await?;

        // 2. Materialize all catalog files that aren't locally present yet (never overwriting conflicts)
        let files = self.db.list_files_in_folder(folder_id, false)?;
        let unresolved: HashSet<String> = self
            .db
            .list_unresolved_conflicts()?
            .into_iter()
            .filter(|c| c.folder_id == folder_id)
            .map(|c| c.rel_path)
            .collect();

        let src = self.chunk_source();
        for manifest in files {
            if unresolved.contains(&manifest.rel_path) {
                continue;
            }
            let local_state = self.db.get_local_file_state(folder_id, &manifest.rel_path)?;
            if local_state
                .as_ref()
                .map(|ls| ls.local_hash == manifest.content_hash)
                .unwrap_or(false)
            {
                continue;
            }
            let target = local_path.join(&manifest.rel_path);
            if target.is_file() {
                // Already checked during scan; if differing it was staged as a conflict
                continue;
            }

            if apply_remote_file(&local_path, &manifest, None, &src)
                .await
                .is_ok()
            {
                if let Ok((d_hash, d_size, d_mtime)) = hash_file_quick(&target) {
                    let _ = self.db.upsert_local_file_state(&LocalFileState {
                        folder_id,
                        rel_path: manifest.rel_path.clone(),
                        synced_version: manifest.version.clone(),
                        local_hash: d_hash,
                        local_mtime_ms: d_mtime,
                        local_size: d_size,
                    });
                }
                let _ = self.event_tx.send(EngineEvent::TransferCompleted {
                    folder_id,
                    rel_path: manifest.rel_path.clone(),
                });
            }
        }

        self.reconciler.refresh_all_live_holdings()?;
        let _ = self.transport.broadcast_full_holdings();
        let _ = self.event_tx.send(EngineEvent::FolderUpdated { folder_id });
        Ok(())
    }

    pub fn detach_folder(&self, folder_id: FolderId) -> Result<()> {
        self.watchers.lock().unwrap().remove(&folder_id);
        self.db.remove_attachment(folder_id)?;
        self.reconciler.refresh_all_live_holdings()?;
        let _ = self.transport.broadcast_full_holdings();
        let _ = self.event_tx.send(EngineEvent::FolderUpdated { folder_id });
        Ok(())
    }

    pub fn set_attachment_mode(&self, folder_id: FolderId, mode: AttachmentMode, paused: bool) -> Result<()> {
        let mut att = self
            .db
            .get_attachment(folder_id)?
            .ok_or_else(|| HomeDriveError::NotFound(format!("attachment {folder_id}")))?;
        att.mode = mode;
        att.paused = paused;
        self.db.upsert_attachment(&att)?;
        let _ = self.event_tx.send(EngineEvent::FolderUpdated { folder_id });
        Ok(())
    }

    pub fn update_folder_policy(&self, folder_id: FolderId, policy: FolderPolicy) -> Result<FolderRecord> {
        let mut folder = self
            .db
            .get_folder(folder_id)?
            .ok_or_else(|| HomeDriveError::NotFound(format!("folder {folder_id}")))?;
        folder.policy = policy;
        folder.updated_at_ms = now_ms();
        self.db.upsert_folder(&folder)?;
        let op = self
            .reconciler
            .emit_op(CrdtOpPayload::FolderUpsert(folder.clone()))?;
        self.transport.broadcast_crdt_ops(vec![op]);
        let _ = self.event_tx.send(EngineEvent::FolderUpdated { folder_id });
        Ok(folder)
    }

    pub async fn update_folder_ignore(
        self: &Arc<Self>,
        folder_id: FolderId,
        content: String,
    ) -> Result<FolderRecord> {
        let mut folder = self
            .db
            .get_folder(folder_id)?
            .ok_or_else(|| HomeDriveError::NotFound(format!("folder {folder_id}")))?;
        folder.homedriveignore = content.clone();
        folder.updated_at_ms = now_ms();
        self.db.upsert_folder(&folder)?;

        if let Some(att) = self.db.get_attachment(folder_id)? {
            let _ = std::fs::write(Path::new(&att.local_path).join(".homedriveignore"), &content);
        }

        let op = self
            .reconciler
            .emit_op(CrdtOpPayload::FolderUpsert(folder.clone()))?;
        self.transport.broadcast_crdt_ops(vec![op]);
        let _ = self.scan_folder_now(folder_id).await;
        Ok(folder)
    }

    /// Detached One-time Download of a folder from the cluster into `dest_dir`.
    pub async fn download_folder_once(&self, folder_id: FolderId, dest_dir: &Path) -> Result<usize> {
        let src = self.chunk_source();
        download_folder_snapshot(&self.db, folder_id, dest_dir, &src).await
    }

    /// Scan an attached folder now, reconcile local changes, and broadcast resulting ops & holdings.
    pub async fn scan_folder_now(self: &Arc<Self>, folder_id: FolderId) -> Result<()> {
        if self.is_paused_by_user() {
            return Ok(());
        }
        let Some(att) = self.db.get_attachment(folder_id)? else {
            return Ok(());
        };
        if att.paused {
            return Ok(());
        }
        let folder = self.db.get_folder(folder_id)?;
        let catalog_ignore = folder.as_ref().map(|f| f.homedriveignore.as_str());

        let scan = scan_folder(Path::new(&att.local_path), folder_id, &self.db, catalog_ignore)?;
        let outcome = self.reconciler.reconcile_local_scan(scan)?;

        if !outcome.emitted_ops.is_empty() {
            self.transport.broadcast_crdt_ops(outcome.emitted_ops);
        }
        for c in &outcome.new_conflicts {
            self.cache_conflict_chunks(c).await;
            let _ = self.event_tx.send(EngineEvent::ConflictDetected {
                conflict_id: c.id,
                folder_id: c.folder_id,
                rel_path: c.rel_path.clone(),
            });
        }
        let _ = self.transport.broadcast_full_holdings();
        self.publish_progress();
        Ok(())
    }

    pub async fn resolve_conflict(
        self: &Arc<Self>,
        conflict_id: Uuid,
        resolution: ConflictResolution,
    ) -> Result<()> {
        let src = self.chunk_source();
        let ops = self
            .reconciler
            .resolve_conflict(conflict_id, resolution, &src)
            .await?;
        self.transport.broadcast_crdt_ops(ops);
        let _ = self.transport.broadcast_full_holdings();
        let _ = self
            .event_tx
            .send(EngineEvent::ConflictResolved { conflict_id });
        self.publish_progress();
        Ok(())
    }

    pub async fn conflict_diff(&self, conflict_id: Uuid) -> Result<ConflictDiff> {
        let src = self.chunk_source();
        self.reconciler.compute_conflict_diff(conflict_id, &src).await
    }

    pub async fn restore_version(
        self: &Arc<Self>,
        version_id: i64,
        dest_path: Option<&Path>,
    ) -> Result<()> {
        let src = self.chunk_source();
        if let Some(op) = self
            .reconciler
            .restore_version(version_id, dest_path, &src)
            .await?
        {
            self.transport.broadcast_crdt_ops(vec![op]);
            let _ = self.transport.broadcast_full_holdings();
        }
        Ok(())
    }

    pub fn empty_trash(&self) -> Result<usize> {
        self.db.delete_all_trash()
    }

    pub async fn evict_peer(self: &Arc<Self>, target_peer_id: PeerId) -> Result<()> {
        let _op = do_evict_peer(self.peer_id(), target_peer_id, &self.db, &self.transport)?;
        let _ = self.event_tx.send(EngineEvent::PeerEvicted {
            peer_id: target_peer_id,
        });
        // Immediately trigger a healing pass!
        self.run_replication_pass().await?;
        Ok(())
    }

    pub async fn update_reserved_storage(
        self: &Arc<Self>,
        new_dir: Option<PathBuf>,
        new_quota_bytes: u64,
    ) -> Result<()> {
        if let Some(dir) = new_dir {
            self.blobs.relocate(dir.clone())?;
            self.db
                .set_setting("reserved_dir", &dir.to_string_lossy())?;
        }
        self.blobs.set_quota_bytes(new_quota_bytes);
        self.db
            .set_setting("reserved_quota_bytes", &new_quota_bytes.to_string())?;
        self.db.upsert_peer(&PeerRecord {
            peer_id: self.peer_id(),
            name: self.node_name.clone(),
            role: self.role,
            last_addr: None,
            last_seen_ms: now_ms(),
            reserved_quota_bytes: self.blobs.quota_bytes(),
            reserved_used_bytes: self.blobs.used_bytes(),
            evicted: false,
            evicted_at_ms: None,
        })?;
        self.transport.broadcast_capacity_heartbeat();
        self.run_replication_pass().await?;
        Ok(())
    }

    pub fn update_cluster_settings(
        &self,
        cluster_name: Option<String>,
        static_seeds: Option<Vec<SocketAddr>>,
    ) -> Result<()> {
        if let Some(name) = cluster_name {
            *self.cluster_name.write().unwrap() = name.clone();
            self.db.set_setting("cluster_name", &name)?;
            self.discovery.set_cluster_name(name.clone());
            self.transport.set_cluster_name(name);
        }
        if let Some(seeds) = static_seeds {
            *self.static_seeds.write().unwrap() = seeds.clone();
            self.db
                .set_setting("static_seeds", &serde_json::to_string(&seeds)?)?;
            self.discovery.set_static_seeds(seeds);
        }
        Ok(())
    }

    /// Execute one deterministic pass of replication, over-replication GC, and quota-shrink draining.
    pub async fn run_replication_pass(self: &Arc<Self>) -> Result<()> {
        if self.is_paused_by_user() || !self.network_guard.is_trusted() {
            return Ok(());
        }

        // Purge expired Trash/Version History metadata first
        let _ = self.reconciler.purge_expired_versions();

        // Build online peer capacity snapshot (including self!)
        let connected: HashSet<PeerId> = self.transport.connected_peers().into_iter().collect();
        let all_peers = self.db.list_peers()?;
        let mut online_caps: Vec<PeerCapacity> = Vec::new();

        online_caps.push(PeerCapacity {
            peer_id: self.peer_id(),
            role: self.role,
            quota_bytes: self.blobs.quota_bytes(),
            used_bytes: self.blobs.used_bytes(),
        });
        for p in all_peers {
            if !p.evicted && p.peer_id != self.peer_id() && connected.contains(&p.peer_id) {
                online_caps.push(PeerCapacity {
                    peer_id: p.peer_id,
                    role: p.role,
                    quota_bytes: p.reserved_quota_bytes,
                    used_bytes: p.reserved_used_bytes,
                });
            }
        }

        let folders = self.db.list_folders()?;
        let active_files = self.db.list_all_active_files()?;
        let versions = self.db.list_file_versions(None, None)?;
        let holdings = self.db.list_all_holdings()?;
        let local_blobs = self.db.list_local_blobs()?;
        let conflict_pinned = self.db.conflict_referenced_chunks()?;

        let plan = compute_replication_plan(&PlannerInput {
            local_peer_id: self.peer_id(),
            local_role: self.role,
            local_quota_bytes: self.blobs.quota_bytes(),
            local_used_bytes: self.blobs.used_bytes(),
            online_peers: &online_caps,
            folders: &folders,
            active_files: &active_files,
            versions: &versions,
            holdings: &holdings,
            local_blobs: &local_blobs,
            conflict_pinned: &conflict_pinned,
            now_ms: now_ms(),
            gc_grace_ms: self.gc_grace_ms,
        });

        self.storage_full_alert
            .store(plan.cluster_storage_full, Ordering::Relaxed);
        self.draining_bytes
            .store(plan.draining_bytes_remaining, Ordering::Relaxed);
        if plan.cluster_storage_full {
            let _ = self.event_tx.send(EngineEvent::StorageAlert {
                message: "Cluster reserved storage is full; some chunks cannot be replicated or drained.".into(),
            });
        }

        // 1. Execute under-replication pushes
        let local_src = LocalChunkSource::new(self.db.clone(), self.blobs.clone());
        let planned_bytes: u64 = plan.pushes.iter().map(|p| p.size as u64).sum();
        if planned_bytes > 0 {
            self.transport.add_planned_bytes(planned_bytes);
        }
        for push in plan.pushes {
            if let Ok(raw) = local_src.get_local(push.chunk_hash) {
                if let Err(e) = self
                    .transport
                    .push_backup_chunk(push.target_peer_id, push.chunk_hash, &raw, false)
                    .await
                {
                    tracing::debug!(
                        chunk = %push.chunk_hash.short_hex(),
                        target = %push.target_peer_id.short_hex(),
                        error = %e,
                        "backup push failed"
                    );
                }
            }
        }

        // 2. Execute over-replication / unreferenced local GC & Trash eviction under quota pressure
        let mut removed_hashes = Vec::new();
        for hash in plan
            .gc_local_blobs
            .into_iter()
            .chain(plan.evict_version_blobs.into_iter())
        {
            if self.blobs.delete(&hash).is_ok() {
                let _ = self.db.delete_local_blob(&hash);
                let _ = self
                    .db
                    .remove_chunk_holding(&hash, &self.peer_id(), StorageKind::Backup);
                removed_hashes.push(hash);
            }
        }

        // 3. Execute quota-shrink active drains (push FIRST, delete locally ONLY AFTER verified PushAck!)
        for drain in plan.drains {
            if let Ok(raw) = self.blobs.get(&drain.chunk_hash) {
                match self
                    .transport
                    .push_backup_chunk(drain.target_peer_id, drain.chunk_hash, &raw, true)
                    .await
                {
                    Ok(()) => {
                        if self.blobs.delete(&drain.chunk_hash).is_ok() {
                            let _ = self.db.delete_local_blob(&drain.chunk_hash);
                            let _ = self.db.remove_chunk_holding(
                                &drain.chunk_hash,
                                &self.peer_id(),
                                StorageKind::Backup,
                            );
                            removed_hashes.push(drain.chunk_hash);
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            chunk = %drain.chunk_hash.short_hex(),
                            error = %e,
                            "drain push failed; keeping local blob safe"
                        );
                    }
                }
            }
        }

        if !removed_hashes.is_empty() {
            self.transport
                .broadcast_control(crate::net::ControlMsg::HoldingsSync {
                    peer_id: self.peer_id(),
                    full_replace: false,
                    storage_kind: StorageKind::Backup,
                    added: Vec::new(),
                    removed: removed_hashes,
                });
            self.transport.broadcast_capacity_heartbeat();
        }

        // Refresh our own peer record's used_bytes
        let _ = self.db.upsert_peer(&PeerRecord {
            peer_id: self.peer_id(),
            name: self.node_name.clone(),
            role: self.role,
            last_addr: None,
            last_seen_ms: now_ms(),
            reserved_quota_bytes: self.blobs.quota_bytes(),
            reserved_used_bytes: self.blobs.used_bytes(),
            evicted: false,
            evicted_at_ms: None,
        });

        self.transport.reset_progress_if_idle();
        self.publish_progress();
        Ok(())
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        self.watchers.lock().unwrap().clear();
        self.transport.shutdown();
    }

    // ---- Internal coordination loops ----

    fn start_watcher(&self, folder_id: FolderId, root: PathBuf) -> Result<()> {
        if !root.is_dir() {
            return Ok(());
        }
        let watcher = FolderWatcher::start(folder_id, root, self.scan_tx.clone())?;
        self.watchers.lock().unwrap().insert(folder_id, watcher);
        Ok(())
    }

    fn spawn_peer_event_loop(self: Arc<Self>, mut rx: mpsc::UnboundedReceiver<PeerEvent>) {
        let mut shutdown = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    maybe = rx.recv() => {
                        let Some(ev) = maybe else { break; };
                        self.handle_peer_event(ev).await;
                    }
                }
            }
        });
    }

    async fn handle_peer_event(self: &Arc<Self>, ev: PeerEvent) {
        match ev {
            PeerEvent::Connected { peer_id, name, .. } => {
                let _ = self
                    .event_tx
                    .send(EngineEvent::PeerConnected { peer_id, name });
                self.publish_progress();
            }
            PeerEvent::Disconnected { peer_id } => {
                let _ = self.event_tx.send(EngineEvent::PeerDisconnected { peer_id });
                self.publish_progress();
            }
            PeerEvent::CrdtOpsReceived { from: _, ops } => {
                let mut newly_applied = Vec::new();
                for op in ops {
                    if self.db.record_crdt_op(&op).unwrap_or(false) {
                        newly_applied.push(op);
                    }
                }
                if newly_applied.is_empty() {
                    return;
                }

                // Forward newly learned ops to other peers (gossip propagation in serverless mode!)
                self.transport.broadcast_crdt_ops(newly_applied.clone());

                for op in newly_applied {
                    self.apply_crdt_op(op).await;
                }
                self.publish_progress();
            }
            PeerEvent::HoldingsUpdated { .. } => {
                // Retry any pending files whose chunks might now be available!
                self.sync_pending_attached_files().await;
            }
            PeerEvent::BackupChunkStored { .. } => {
                self.transport.broadcast_capacity_heartbeat();
            }
            PeerEvent::ReplicateHint { .. } => {
                let _ = self.run_replication_pass().await;
            }
        }
    }

    async fn apply_crdt_op(self: &Arc<Self>, op: CrdtOp) {
        match op.payload {
            CrdtOpPayload::FolderUpsert(folder) => {
                let fid = folder.folder_id;
                let _ = self.db.upsert_folder(&folder);
                let _ = self.event_tx.send(EngineEvent::FolderUpdated { folder_id: fid });
            }
            CrdtOpPayload::PeerEvicted {
                peer_id,
                evicted_at_ms,
            } => {
                let _ = self.db.mark_peer_evicted(&peer_id, evicted_at_ms);
                self.transport.disconnect_peer(&peer_id, "evicted");
                let _ = self.event_tx.send(EngineEvent::PeerEvicted { peer_id });
                let _ = self.run_replication_pass().await;
            }
            CrdtOpPayload::FilePut(manifest) => {
                let Ok(outcome) = self.reconciler.reconcile_remote_file(&manifest) else {
                    return;
                };
                for c in &outcome.new_conflicts {
                    self.cache_conflict_chunks(c).await;
                    let _ = self.event_tx.send(EngineEvent::ConflictDetected {
                        conflict_id: c.id,
                        folder_id: c.folder_id,
                        rel_path: c.rel_path.clone(),
                    });
                }
                for action in outcome.apply_actions {
                    let ApplyAction::Apply {
                        manifest: m,
                        expected_local_hash,
                    } = action;
                    self.execute_apply(m, expected_local_hash).await;
                }
            }
        }
    }

    async fn execute_apply(
        self: &Arc<Self>,
        manifest: FileManifest,
        expected_local_hash: Option<ChunkHash>,
    ) {
        let Ok(Some(att)) = self.db.get_attachment(manifest.folder_id) else {
            return;
        };
        if att.paused || self.is_paused_by_user() {
            return;
        }
        let root = PathBuf::from(&att.local_path);
        let src = self.chunk_source();
        self.transport.add_planned_bytes(manifest.size);

        match apply_remote_file(&root, &manifest, expected_local_hash, &src).await {
            Ok(()) => {
                if manifest.deleted {
                    let _ = self
                        .db
                        .delete_local_file_state(manifest.folder_id, &manifest.rel_path);
                } else {
                    let target = root.join(&manifest.rel_path);
                    if let Ok((d_hash, d_size, d_mtime)) = hash_file_quick(&target) {
                        let _ = self.db.upsert_local_file_state(&LocalFileState {
                            folder_id: manifest.folder_id,
                            rel_path: manifest.rel_path.clone(),
                            synced_version: manifest.version.clone(),
                            local_hash: d_hash,
                            local_mtime_ms: d_mtime,
                            local_size: d_size,
                        });
                    }
                }
                let _ = self.reconciler.refresh_all_live_holdings();
                let _ = self.transport.broadcast_full_holdings();
                let _ = self.event_tx.send(EngineEvent::TransferCompleted {
                    folder_id: manifest.folder_id,
                    rel_path: manifest.rel_path,
                });
            }
            Err(HomeDriveError::Conflict(_)) => {
                // Local disk mutated right before rename -> re-reconcile to stage conflict safely!
                if let Ok(outcome) = self.reconciler.reconcile_remote_file(&manifest) {
                    for c in &outcome.new_conflicts {
                        self.cache_conflict_chunks(c).await;
                        let _ = self.event_tx.send(EngineEvent::ConflictDetected {
                            conflict_id: c.id,
                            folder_id: c.folder_id,
                            rel_path: c.rel_path.clone(),
                        });
                    }
                }
            }
            Err(e) => {
                tracing::debug!(
                    rel_path = %manifest.rel_path,
                    error = %e,
                    "deferred remote file apply (chunks may still be syncing)"
                );
            }
        }
    }

    async fn sync_pending_attached_files(self: &Arc<Self>) {
        let Ok(attachments) = self.db.list_attachments() else {
            return;
        };
        let unresolved: HashSet<(FolderId, String)> = self
            .db
            .list_unresolved_conflicts()
            .unwrap_or_default()
            .into_iter()
            .map(|c| (c.folder_id, c.rel_path))
            .collect();

        for att in attachments {
            if att.paused {
                continue;
            }
            let Ok(files) = self.db.list_files_in_folder(att.folder_id, false) else {
                continue;
            };
            for m in files {
                if unresolved.contains(&(m.folder_id, m.rel_path.clone())) {
                    continue;
                }
                let ls = self
                    .db
                    .get_local_file_state(m.folder_id, &m.rel_path)
                    .ok()
                    .flatten();
                let needs_apply = match &ls {
                    None => !Path::new(&att.local_path).join(&m.rel_path).exists(),
                    Some(st) => {
                        st.local_hash != m.content_hash
                            && st.synced_version.compare(&m.version)
                                == crate::model::CausalOrder::RemoteAhead
                    }
                };
                if needs_apply {
                    self.execute_apply(m, ls.map(|s| s.local_hash)).await;
                }
            }
        }
    }

    /// Cache remote chunks of a staged conflict into the local blob store so diffing & resolution
    /// still work even if the remote peer goes offline later.
    async fn cache_conflict_chunks(&self, conflict: &ConflictRecord) {
        if conflict.remote_deleted {
            return;
        }
        let src = self.chunk_source();
        for ch in &conflict.remote_chunks {
            if !self.blobs.contains(&ch.hash) {
                if let Ok(raw) = crate::sync::applier::ChunkSource::fetch_chunk(&src, ch.hash).await
                {
                    if let Ok(meta) = self.blobs.put(ch.hash, &raw, false) {
                        let _ = self.db.upsert_local_blob(&LocalBlobRecord {
                            chunk_hash: ch.hash,
                            raw_size: meta.raw_size,
                            stored_size: meta.stored_size,
                            compressed: meta.compressed,
                            last_accessed_ms: now_ms(),
                            pinned_for_conflict: true,
                        });
                    }
                }
            } else {
                let _ = self.db.set_blob_conflict_pin(&ch.hash, true);
            }
        }
    }

    fn spawn_discovery_dial_loop(self: Arc<Self>, mut rx: mpsc::UnboundedReceiver<DiscoveredPeer>) {
        let mut shutdown = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    maybe = rx.recv() => {
                        let Some(dp) = maybe else { break; };
                        if !self.network_guard.is_trusted() {
                            continue;
                        }
                        if let Some(pid) = dp.peer_id {
                            if pid == self.peer_id() || self.transport.is_peer_connected(&pid) {
                                continue;
                            }
                            if self.db.is_peer_evicted(&pid).unwrap_or(false) {
                                continue;
                            }
                        }
                        if dp.addr == self.local_addr() {
                            continue;
                        }
                        let t = self.transport.clone();
                        tokio::spawn(async move {
                            let _ = t.connect(dp.addr).await;
                        });
                    }
                }
            }
        });
    }

    fn spawn_scan_loop(self: Arc<Self>, mut rx: mpsc::UnboundedReceiver<FolderId>) {
        let mut shutdown = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    maybe = rx.recv() => {
                        let Some(fid) = maybe else { break; };
                        let _ = self.scan_folder_now(fid).await;
                    }
                }
            }
        });
    }

    fn spawn_planner_loop(self: Arc<Self>, interval: Duration) {
        let mut shutdown = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        self.transport.broadcast_capacity_heartbeat();
                        let _ = self.run_replication_pass().await;
                        self.sync_pending_attached_files().await;
                        self.publish_progress();
                    }
                }
            }
        });
    }

    fn spawn_network_event_forwarder(self: Arc<Self>) {
        let mut net_rx = self.network_guard.subscribe();
        let mut shutdown = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    res = net_rx.changed() => {
                        if res.is_err() {
                            break;
                        }
                        let state = net_rx.borrow().clone();
                        let _ = self.event_tx.send(EngineEvent::NetworkChanged(state));
                        self.publish_progress();
                    }
                }
            }
        });
    }

    fn publish_progress(&self) {
        let stats = self.transport.stats();
        let pending_conflicts = self
            .db
            .list_unresolved_conflicts()
            .map(|v| v.len() as u32)
            .unwrap_or(0);
        let net_state = self.network_guard.current_state();
        let (network_trusted, current_network_name) = match net_state {
            NetworkGuardState::Trusted { label, .. } => (true, Some(label)),
            NetworkGuardState::UntrustedPaused { network } => (
                false,
                network.ssid.or(Some(network.subnet_cidr)),
            ),
            NetworkGuardState::Offline => (false, None),
        };
        let progress_pct = if stats.bytes_total > 0 {
            ((stats.bytes_transferred.min(stats.bytes_total) * 100) / stats.bytes_total) as u8
        } else if stats.active_transfers > 0 {
            50
        } else {
            100
        };

        let snap = SyncProgressSnapshot {
            active_transfers: stats.active_transfers,
            bytes_transferred: stats.bytes_transferred,
            bytes_total: stats.bytes_total,
            speed_bps: stats.speed_bps,
            progress_pct,
            pending_conflicts,
            storage_full_alert: self.storage_full_alert.load(Ordering::Relaxed),
            paused_by_user: self.paused_by_user.load(Ordering::Relaxed),
            network_trusted,
            current_network_name,
            draining_bytes_remaining: self.draining_bytes.load(Ordering::Relaxed),
            connected_peers: self.transport.connected_peers().len() as u32,
        };
        let _ = self.progress_tx.send(snap.clone());
        let _ = self.event_tx.send(EngineEvent::Progress(snap));
    }
}
