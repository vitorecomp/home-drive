use crate::model::{
    ChunkHash, ChunkHolding, FileManifest, FileVersionEntry, FolderId, FolderRecord, NodeRole,
    PeerId, StorageKind,
};
use crate::store::catalog_db::LocalBlobRecord;
use std::collections::{HashMap, HashSet};

#[derive(Clone, Debug)]
pub struct PeerCapacity {
    pub peer_id: PeerId,
    pub role: NodeRole,
    pub quota_bytes: u64,
    pub used_bytes: u64,
}

impl PeerCapacity {
    pub fn free_bytes(&self) -> u64 {
        self.quota_bytes.saturating_sub(self.used_bytes)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushTask {
    pub chunk_hash: ChunkHash,
    pub size: u32,
    pub target_peer_id: PeerId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DrainTask {
    pub chunk_hash: ChunkHash,
    pub size: u32,
    pub target_peer_id: PeerId,
}

#[derive(Clone, Debug, Default)]
pub struct ReplicationPlan {
    pub pushes: Vec<PushTask>,
    pub gc_local_blobs: Vec<ChunkHash>,
    pub evict_version_blobs: Vec<ChunkHash>,
    pub drains: Vec<DrainTask>,
    pub cluster_storage_full: bool,
    pub draining_bytes_remaining: u64,
}

pub struct PlannerInput<'a> {
    pub local_peer_id: PeerId,
    pub local_role: NodeRole,
    pub local_quota_bytes: u64,
    pub local_used_bytes: u64,
    pub online_peers: &'a [PeerCapacity],
    pub folders: &'a [FolderRecord],
    pub active_files: &'a [FileManifest],
    pub versions: &'a [FileVersionEntry],
    pub holdings: &'a [ChunkHolding],
    pub local_blobs: &'a [LocalBlobRecord],
    pub conflict_pinned: &'a HashSet<ChunkHash>,
    pub now_ms: i64,
    pub gc_grace_ms: i64,
}

#[derive(Clone, Debug, Default)]
struct ChunkRequirements {
    size: u32,
    active_req_copies: u8,
    version_referenced: bool,
    must_pin_on_server: bool,
}

impl ChunkRequirements {
    fn required_copies(&self) -> usize {
        if self.active_req_copies > 0 {
            self.active_req_copies as usize
        } else if self.version_referenced {
            1
        } else {
            0
        }
    }
}

/// Pure, deterministic replication, over-replication GC, and quota-shrink drain planner.
pub fn compute_replication_plan(input: &PlannerInput<'_>) -> ReplicationPlan {
    let mut plan = ReplicationPlan::default();

    let folder_map: HashMap<FolderId, &FolderRecord> =
        input.folders.iter().map(|f| (f.folder_id, f)).collect();

    // 1. Aggregate per-chunk replication requirements across all active files and versions
    let mut reqs: HashMap<ChunkHash, ChunkRequirements> = HashMap::new();
    for file in input.active_files {
        if file.deleted {
            continue;
        }
        let policy = folder_map
            .get(&file.folder_id)
            .map(|f| &f.policy)
            .cloned()
            .unwrap_or_default();
        for c in &file.chunks {
            let entry = reqs.entry(c.hash).or_default();
            entry.size = entry.size.max(c.length);
            entry.active_req_copies = entry.active_req_copies.max(policy.replication_factor.max(1));
            entry.must_pin_on_server |= policy.pin_on_server;
        }
    }
    for ver in input.versions {
        for c in &ver.chunks {
            let entry = reqs.entry(c.hash).or_default();
            entry.size = entry.size.max(c.length);
            entry.version_referenced = true;
        }
    }

    // 2. Group holdings by chunk hash
    let mut live_holders: HashMap<ChunkHash, HashSet<PeerId>> = HashMap::new();
    let mut backup_holders: HashMap<ChunkHash, HashSet<PeerId>> = HashMap::new();
    let mut newest_holding_ts: HashMap<ChunkHash, i64> = HashMap::new();
    for h in input.holdings {
        match h.storage_kind {
            StorageKind::Live => {
                live_holders.entry(h.chunk_hash).or_default().insert(h.peer_id);
            }
            StorageKind::Backup => {
                backup_holders.entry(h.chunk_hash).or_default().insert(h.peer_id);
            }
        }
        let ts = newest_holding_ts.entry(h.chunk_hash).or_insert(0);
        *ts = (*ts).max(h.updated_at_ms);
    }

    // Projected free bytes across online peers for this planning round
    let mut online_map: HashMap<PeerId, PeerCapacity> = input
        .online_peers
        .iter()
        .map(|p| (p.peer_id, p.clone()))
        .collect();
    let online_server_id: Option<PeerId> = input
        .online_peers
        .iter()
        .find(|p| p.role == NodeRole::Server)
        .map(|p| p.peer_id);

    // 3. Under-replication planning (deterministic initiator prevents duplicate concurrent pushes)
    let mut sorted_chunks: Vec<ChunkHash> = reqs.keys().copied().collect();
    sorted_chunks.sort();

    for hash in &sorted_chunks {
        let req = &reqs[hash];
        let required = req.required_copies();
        if required == 0 {
            continue;
        }

        let live = live_holders.get(hash);
        let backup = backup_holders.get(hash);
        let mut total_holders: HashSet<PeerId> = HashSet::new();
        if let Some(l) = live {
            total_holders.extend(l.iter().copied());
        }
        if let Some(b) = backup {
            total_holders.extend(b.iter().copied());
        }

        // Determine deterministic initiator among online holders
        let initiator = choose_initiator(&total_holders, &online_map, online_server_id);
        if initiator != Some(input.local_peer_id) {
            continue;
        }

        let chunk_size = req.size as u64;
        let mut planned_holders = total_holders.clone();

        // 3a. Enforce `pin_on_server` first if server is online and doesn't hold this chunk
        if req.must_pin_on_server {
            if let Some(srv_id) = online_server_id {
                if !planned_holders.contains(&srv_id) {
                    if let Some(cap) = online_map.get_mut(&srv_id) {
                        if cap.free_bytes() >= chunk_size {
                            cap.used_bytes = cap.used_bytes.saturating_add(chunk_size);
                            planned_holders.insert(srv_id);
                            plan.pushes.push(PushTask {
                                chunk_hash: *hash,
                                size: req.size,
                                target_peer_id: srv_id,
                            });
                        } else {
                            plan.cluster_storage_full = true;
                        }
                    }
                }
            }
        }

        // 3b. Replicate until `planned_holders.len() >= required`
        while planned_holders.len() < required {
            let target = pick_best_target(*hash, chunk_size, &planned_holders, &online_map);
            match target {
                Some(t_id) => {
                    if let Some(cap) = online_map.get_mut(&t_id) {
                        cap.used_bytes = cap.used_bytes.saturating_add(chunk_size);
                    }
                    planned_holders.insert(t_id);
                    plan.pushes.push(PushTask {
                        chunk_hash: *hash,
                        size: req.size,
                        target_peer_id: t_id,
                    });
                }
                None => {
                    plan.cluster_storage_full = true;
                    break;
                }
            }
        }
    }

    // 4. Over-replication & unreferenced GC for local backup blobs
    let mut scheduled_gc: HashSet<ChunkHash> = HashSet::new();
    let mut gc_freed_bytes: u64 = 0;

    for blob in input.local_blobs {
        if blob.pinned_for_conflict || input.conflict_pinned.contains(&blob.chunk_hash) {
            continue;
        }
        let req = reqs.get(&blob.chunk_hash);
        let required = req.map(|r| r.required_copies()).unwrap_or(0);

        // Unreferenced by any active file or Trash/Version entry -> GC immediately
        if required == 0 {
            scheduled_gc.insert(blob.chunk_hash);
            gc_freed_bytes += blob.stored_size;
            plan.gc_local_blobs.push(blob.chunk_hash);
            continue;
        }

        let must_pin = req.map(|r| r.must_pin_on_server).unwrap_or(false);
        if input.local_role == NodeRole::Server && must_pin {
            continue;
        }

        let live = live_holders.get(&blob.chunk_hash);
        let backup = backup_holders.get(&blob.chunk_hash);
        let local_is_live = live
            .map(|s| s.contains(&input.local_peer_id))
            .unwrap_or(false);

        // If local peer already holds a live copy, its backup blob copy is redundant immediately
        if local_is_live {
            scheduled_gc.insert(blob.chunk_hash);
            gc_freed_bytes += blob.stored_size;
            plan.gc_local_blobs.push(blob.chunk_hash);
            continue;
        }

        let mut total: HashSet<PeerId> = HashSet::new();
        if let Some(l) = live {
            total.extend(l.iter().copied());
        }
        if let Some(b) = backup {
            total.extend(b.iter().copied());
        }

        let live_count = live.map(|s| s.len()).unwrap_or(0);
        let excess = total.len().saturating_sub(required);
        let grace_elapsed = input
            .now_ms
            .saturating_sub(newest_holding_ts.get(&blob.chunk_hash).copied().unwrap_or(0))
            >= input.gc_grace_ms;

        if grace_elapsed && (live_count >= required || excess > 0) {
            // Rank backup-only holders so only the exact `excess` lowest-priority backup holders GC
            let mut backup_only: Vec<PeerId> = backup
                .map(|b| {
                    b.iter()
                        .copied()
                        .filter(|p| !live.map(|l| l.contains(p)).unwrap_or(false))
                        .collect()
                })
                .unwrap_or_default();

            // Evict non-server backup holders BEFORE server, then lowest free_bytes first, then highest PeerId
            backup_only.sort_by(|a, b| {
                let a_srv = online_map
                    .get(a)
                    .map(|c| c.role == NodeRole::Server)
                    .unwrap_or(false);
                let b_srv = online_map
                    .get(b)
                    .map(|c| c.role == NodeRole::Server)
                    .unwrap_or(false);
                a_srv
                    .cmp(&b_srv)
                    .then_with(|| {
                        let fa = online_map.get(a).map(|c| c.free_bytes()).unwrap_or(0);
                        let fb = online_map.get(b).map(|c| c.free_bytes()).unwrap_or(0);
                        fa.cmp(&fb)
                    })
                    .then_with(|| b.cmp(a))
            });

            let drop_count = if live_count >= required {
                backup_only.len()
            } else {
                excess.min(backup_only.len())
            };

            if backup_only.iter().take(drop_count).any(|p| *p == input.local_peer_id) {
                scheduled_gc.insert(blob.chunk_hash);
                gc_freed_bytes += blob.stored_size;
                plan.gc_local_blobs.push(blob.chunk_hash);
            }
        }
    }

    // 5. Quota shrink / over-quota drain (Trash & old versions first, then migrate active blobs)
    let projected_used = input.local_used_bytes.saturating_sub(gc_freed_bytes);
    if projected_used > input.local_quota_bytes {
        let mut to_free = projected_used - input.local_quota_bytes;

        // Sort local blobs oldest-accessed first
        let mut blobs_oldest: Vec<&LocalBlobRecord> = input
            .local_blobs
            .iter()
            .filter(|b| {
                !scheduled_gc.contains(&b.chunk_hash)
                    && !b.pinned_for_conflict
                    && !input.conflict_pinned.contains(&b.chunk_hash)
            })
            .collect();
        blobs_oldest.sort_by_key(|b| b.last_accessed_ms);

        // 5a. Evict Trash / old-version-only blobs first
        for b in &blobs_oldest {
            if to_free == 0 {
                break;
            }
            let is_version_only = reqs
                .get(&b.chunk_hash)
                .map(|r| r.active_req_copies == 0 && r.version_referenced)
                .unwrap_or(false);
            if is_version_only {
                plan.evict_version_blobs.push(b.chunk_hash);
                scheduled_gc.insert(b.chunk_hash);
                to_free = to_free.saturating_sub(b.stored_size);
            }
        }

        // 5b. Migrate remaining active backup blobs to other peers with capacity before deleting locally
        if to_free > 0 {
            for b in &blobs_oldest {
                if to_free == 0 {
                    break;
                }
                if scheduled_gc.contains(&b.chunk_hash) {
                    continue;
                }
                let mut holders: HashSet<PeerId> = HashSet::new();
                if let Some(l) = live_holders.get(&b.chunk_hash) {
                    holders.extend(l.iter().copied());
                }
                if let Some(bk) = backup_holders.get(&b.chunk_hash) {
                    holders.extend(bk.iter().copied());
                }
                holders.insert(input.local_peer_id);

                if let Some(target) =
                    pick_best_target(b.chunk_hash, b.raw_size, &holders, &online_map)
                {
                    if let Some(cap) = online_map.get_mut(&target) {
                        cap.used_bytes = cap.used_bytes.saturating_add(b.raw_size);
                    }
                    plan.drains.push(DrainTask {
                        chunk_hash: b.chunk_hash,
                        size: b.raw_size as u32,
                        target_peer_id: target,
                    });
                    to_free = to_free.saturating_sub(b.stored_size);
                } else {
                    // Cluster cannot absorb this active blob: keep it safe and alert!
                    plan.cluster_storage_full = true;
                }
            }
        }

        plan.draining_bytes_remaining = to_free
            + plan
                .drains
                .iter()
                .map(|d| d.size as u64)
                .sum::<u64>();
    }

    plan
}

fn choose_initiator(
    holders: &HashSet<PeerId>,
    online_map: &HashMap<PeerId, PeerCapacity>,
    online_server_id: Option<PeerId>,
) -> Option<PeerId> {
    if let Some(srv) = online_server_id {
        if holders.contains(&srv) {
            return Some(srv);
        }
    }
    holders
        .iter()
        .copied()
        .filter(|p| online_map.contains_key(p))
        .min()
}

fn pick_best_target(
    chunk_hash: ChunkHash,
    chunk_size: u64,
    exclude: &HashSet<PeerId>,
    online_map: &HashMap<PeerId, PeerCapacity>,
) -> Option<PeerId> {
    let mut candidates: Vec<&PeerCapacity> = online_map
        .values()
        .filter(|c| !exclude.contains(&c.peer_id) && c.free_bytes() >= chunk_size)
        .collect();

    if candidates.is_empty() {
        return None;
    }

    candidates.sort_by(|a, b| {
        let a_srv = a.role == NodeRole::Server;
        let b_srv = b.role == NodeRole::Server;
        // 1. Server first
        b_srv
            .cmp(&a_srv)
            // 2. Most free reserved space
            .then_with(|| b.free_bytes().cmp(&a.free_bytes()))
            // 3. Deterministic tie-break by BLAKE3(chunk_hash || peer_id)
            .then_with(|| tie_break(chunk_hash, a.peer_id).cmp(&tie_break(chunk_hash, b.peer_id)))
    });

    Some(candidates[0].peer_id)
}

fn tie_break(chunk_hash: ChunkHash, peer_id: PeerId) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(chunk_hash.as_bytes());
    h.update(peer_id.as_bytes());
    *h.finalize().as_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ChunkRef, FolderPolicy, VersionReason, VersionVector};
    use uuid::Uuid;

    fn peer(n: u8) -> PeerId {
        let mut b = [0u8; 32];
        b[0] = n;
        PeerId(b)
    }

    fn hash(n: u8) -> ChunkHash {
        let mut b = [0u8; 32];
        b[0] = n;
        ChunkHash(b)
    }

    fn sample_folder(fid: FolderId, r: u8, pin_on_server: bool) -> FolderRecord {
        FolderRecord {
            folder_id: fid,
            name: "f".into(),
            created_by: peer(1),
            policy: FolderPolicy {
                replication_factor: r,
                pin_on_server,
                ..Default::default()
            },
            homedriveignore: String::new(),
            deleted: false,
            updated_at_ms: 1000,
        }
    }

    fn sample_file(fid: FolderId, ch: ChunkHash, size: u32) -> FileManifest {
        FileManifest {
            folder_id: fid,
            rel_path: "a.bin".into(),
            version: VersionVector::new(),
            content_hash: ch,
            size: size as u64,
            chunks: vec![ChunkRef {
                hash: ch,
                offset: 0,
                length: size,
            }],
            mtime_ms: 1000,
            executable: false,
            deleted: false,
            updated_by: peer(1),
            updated_at_ms: 1000,
        }
    }

    #[test]
    fn server_first_placement_and_strict_dedup_skips_server_when_two_peers_hold_live() {
        let fid = Uuid::new_v4();
        let ch = hash(1);
        let p_a = peer(1);
        let p_b = peer(2);
        let srv = peer(99);

        let online = vec![
            PeerCapacity { peer_id: p_a, role: NodeRole::Peer, quota_bytes: 10_000, used_bytes: 0 },
            PeerCapacity { peer_id: p_b, role: NodeRole::Peer, quota_bytes: 20_000, used_bytes: 0 },
            PeerCapacity { peer_id: srv, role: NodeRole::Server, quota_bytes: 5_000, used_bytes: 0 },
        ];

        // Case 1: Only Peer A has ch -> Server MUST be chosen first even though Peer B has more free space!
        let folders = vec![sample_folder(fid, 2, false)];
        let files = vec![sample_file(fid, ch, 1000)];
        let holdings_solo = vec![ChunkHolding {
            chunk_hash: ch,
            peer_id: p_a,
            storage_kind: StorageKind::Live,
            size: 1000,
            updated_at_ms: 1000,
        }];

        let plan = compute_replication_plan(&PlannerInput {
            local_peer_id: p_a,
            local_role: NodeRole::Peer,
            local_quota_bytes: 10_000,
            local_used_bytes: 0,
            online_peers: &online,
            folders: &folders,
            active_files: &files,
            versions: &[],
            holdings: &holdings_solo,
            local_blobs: &[],
            conflict_pinned: &HashSet::new(),
            now_ms: 2000,
            gc_grace_ms: 0,
        });
        assert_eq!(plan.pushes.len(), 1);
        assert_eq!(plan.pushes[0].target_peer_id, srv);

        // Case 2: Both Peer A & Peer B hold live copies (R=2 met) -> Server skips storing AND GCs existing backup!
        let holdings_two_live_plus_srv = vec![
            ChunkHolding { chunk_hash: ch, peer_id: p_a, storage_kind: StorageKind::Live, size: 1000, updated_at_ms: 1000 },
            ChunkHolding { chunk_hash: ch, peer_id: p_b, storage_kind: StorageKind::Live, size: 1000, updated_at_ms: 1500 },
            ChunkHolding { chunk_hash: ch, peer_id: srv, storage_kind: StorageKind::Backup, size: 1000, updated_at_ms: 1200 },
        ];
        let srv_blobs = vec![LocalBlobRecord {
            chunk_hash: ch,
            raw_size: 1000,
            stored_size: 1000,
            compressed: false,
            last_accessed_ms: 1200,
            pinned_for_conflict: false,
        }];
        let plan_srv_gc = compute_replication_plan(&PlannerInput {
            local_peer_id: srv,
            local_role: NodeRole::Server,
            local_quota_bytes: 5_000,
            local_used_bytes: 1_000,
            online_peers: &online,
            folders: &folders,
            active_files: &files,
            versions: &[],
            holdings: &holdings_two_live_plus_srv,
            local_blobs: &srv_blobs,
            conflict_pinned: &HashSet::new(),
            now_ms: 100_000,
            gc_grace_ms: 60_000,
        });
        assert!(plan_srv_gc.pushes.is_empty());
        assert_eq!(plan_srv_gc.gc_local_blobs, vec![ch]);

        // Case 3: With `pin_on_server = true`, Server MUST NOT GC even with 2 live peers!
        let folders_pinned = vec![sample_folder(fid, 2, true)];
        let plan_pinned = compute_replication_plan(&PlannerInput {
            local_peer_id: srv,
            local_role: NodeRole::Server,
            local_quota_bytes: 5_000,
            local_used_bytes: 1_000,
            online_peers: &online,
            folders: &folders_pinned,
            active_files: &files,
            versions: &[],
            holdings: &holdings_two_live_plus_srv,
            local_blobs: &srv_blobs,
            conflict_pinned: &HashSet::new(),
            now_ms: 100_000,
            gc_grace_ms: 60_000,
        });
        assert!(plan_pinned.gc_local_blobs.is_empty());
    }

    #[test]
    fn quota_shrink_evicts_trash_first_then_drains_active_blobs() {
        let fid = Uuid::new_v4();
        let ch_active = hash(1);
        let ch_trash = hash(2);
        let p_a = peer(1);
        let p_b = peer(2);
        let p_c = peer(3);

        let online = vec![
            PeerCapacity { peer_id: p_a, role: NodeRole::Peer, quota_bytes: 1000, used_bytes: 1000 },
            PeerCapacity { peer_id: p_b, role: NodeRole::Peer, quota_bytes: 500, used_bytes: 2000 }, // shrunk to 500!
            PeerCapacity { peer_id: p_c, role: NodeRole::Peer, quota_bytes: 5000, used_bytes: 0 },
        ];
        let folders = vec![sample_folder(fid, 2, false)];
        let files = vec![sample_file(fid, ch_active, 1000)];
        let versions = vec![FileVersionEntry {
            id: 1,
            folder_id: fid,
            rel_path: "old.bin".into(),
            content_hash: ch_trash,
            size: 1000,
            chunks: vec![ChunkRef { hash: ch_trash, offset: 0, length: 1000 }],
            replaced_at_ms: 500,
            reason: VersionReason::Delete,
        }];
        let holdings = vec![
            ChunkHolding { chunk_hash: ch_active, peer_id: p_a, storage_kind: StorageKind::Live, size: 1000, updated_at_ms: 1000 },
            ChunkHolding { chunk_hash: ch_active, peer_id: p_b, storage_kind: StorageKind::Backup, size: 1000, updated_at_ms: 1000 },
            ChunkHolding { chunk_hash: ch_trash, peer_id: p_b, storage_kind: StorageKind::Backup, size: 1000, updated_at_ms: 500 },
        ];
        let local_blobs = vec![
            LocalBlobRecord { chunk_hash: ch_trash, raw_size: 1000, stored_size: 1000, compressed: false, last_accessed_ms: 500, pinned_for_conflict: false },
            LocalBlobRecord { chunk_hash: ch_active, raw_size: 1000, stored_size: 1000, compressed: false, last_accessed_ms: 1000, pinned_for_conflict: false },
        ];

        let plan = compute_replication_plan(&PlannerInput {
            local_peer_id: p_b,
            local_role: NodeRole::Peer,
            local_quota_bytes: 500,
            local_used_bytes: 2000,
            online_peers: &online,
            folders: &folders,
            active_files: &files,
            versions: &versions,
            holdings: &holdings,
            local_blobs: &local_blobs,
            conflict_pinned: &HashSet::new(),
            now_ms: 5000,
            gc_grace_ms: 60_000,
        });

        assert_eq!(plan.evict_version_blobs, vec![ch_trash]);
        assert_eq!(plan.drains.len(), 1);
        assert_eq!(plan.drains[0].chunk_hash, ch_active);
        assert_eq!(plan.drains[0].target_peer_id, p_c);
    }
}
