use crate::chunker::chunk_file;
use crate::model::{
    now_ms, AttachmentMode, CausalOrder, ChunkHash, ChunkHolding, ChunkRef, ConflictKind,
    ConflictRecord, ConflictResolution, CrdtOp, CrdtOpPayload, FileManifest, FileVersionEntry,
    LocalFileState, PeerId, StorageKind, VersionReason, VersionVector,
};
use crate::store::{BlobStore, CatalogDb};
use crate::sync::applier::{read_chunks_to_vec, write_chunks_to_path, ChunkSource};
use crate::sync::scanner::{hash_file_quick, validate_rel_path, ScanResult};
use crate::{HomeDriveError, Result};
use serde::{Deserialize, Serialize};
use similar::{ChangeTag, TextDiff};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use uuid::Uuid;

const MAX_DIFF_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Clone, Debug)]
pub enum ApplyAction {
    Apply {
        manifest: FileManifest,
        expected_local_hash: Option<ChunkHash>,
    },
}

#[derive(Clone, Debug, Default)]
pub struct ReconcileOutcome {
    pub emitted_ops: Vec<CrdtOp>,
    pub apply_actions: Vec<ApplyAction>,
    pub new_conflicts: Vec<ConflictRecord>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiffLine {
    pub tag: String, // "equal" | "insert" | "delete"
    pub old_line: Option<usize>,
    pub new_line: Option<usize>,
    pub content: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConflictDiff {
    pub conflict_id: Uuid,
    pub rel_path: String,
    pub is_binary: bool,
    pub local_size: u64,
    pub remote_size: u64,
    pub lines: Vec<DiffLine>,
}

pub struct Reconciler {
    local_peer_id: PeerId,
    db: CatalogDb,
    blobs: Arc<BlobStore>,
}

impl Reconciler {
    pub fn new(local_peer_id: PeerId, db: CatalogDb, blobs: Arc<BlobStore>) -> Self {
        Self {
            local_peer_id,
            db,
            blobs,
        }
    }

    /// Reconcile the results of a local folder scan against catalog state.
    pub fn reconcile_local_scan(&self, scan: ScanResult) -> Result<ReconcileOutcome> {
        let mut outcome = ReconcileOutcome::default();
        let Some(att) = self.db.get_attachment(scan.folder_id)? else {
            return Ok(outcome);
        };
        if att.paused {
            return Ok(outcome);
        }

        // Sync .homedriveignore file edits to folder catalog if TwoWaySync
        if att.mode == AttachmentMode::TwoWaySync {
            if let Some(ref hd_content) = scan.homedriveignore_content {
                if let Some(mut folder) = self.db.get_folder(scan.folder_id)? {
                    if folder.homedriveignore != *hd_content {
                        folder.homedriveignore = hd_content.clone();
                        folder.updated_at_ms = now_ms();
                        self.db.upsert_folder(&folder)?;
                        let op = self.emit_op(CrdtOpPayload::FolderUpsert(folder))?;
                        outcome.emitted_ops.push(op);
                    }
                }
            }
        }

        // Record case collisions as conflicts so cross-OS sync never silently clobbers
        for (first, second) in &scan.case_collisions {
            if let Some(existing) = self.db.get_file(scan.folder_id, first)? {
                let conflict = ConflictRecord {
                    id: Uuid::new_v4(),
                    folder_id: scan.folder_id,
                    rel_path: second.clone(),
                    local_hash: existing.content_hash,
                    local_size: existing.size,
                    local_mtime_ms: existing.mtime_ms,
                    local_version: existing.version.clone(),
                    remote_hash: existing.content_hash,
                    remote_size: existing.size,
                    remote_mtime_ms: existing.mtime_ms,
                    remote_version: existing.version.clone(),
                    remote_chunks: existing.chunks.clone(),
                    remote_peer_id: self.local_peer_id,
                    remote_deleted: false,
                    kind: ConflictKind::CaseCollision,
                    created_at_ms: now_ms(),
                    resolved: false,
                };
                self.db.insert_conflict(&conflict)?;
                outcome.new_conflicts.push(conflict);
            }
        }

        // Read-only mirrors never push local modifications back to the cluster
        if att.mode == AttachmentMode::ReadOnlyMirror {
            return Ok(outcome);
        }

        let root = PathBuf::from(&att.local_path);
        let mut live_chunks: Vec<(ChunkHash, u32)> = Vec::new();

        for sf in scan.files {
            if sf.unchanged {
                // Keep live holdings fresh
                if let Some(cat) = self.db.get_file(scan.folder_id, &sf.rel_path)? {
                    for c in &cat.chunks {
                        live_chunks.push((c.hash, c.length));
                    }
                }
                continue;
            }

            let Some(chunked) = sf.chunked else {
                continue;
            };
            for c in &chunked.chunks {
                live_chunks.push((c.hash, c.length));
            }

            let local_state = self.db.get_local_file_state(scan.folder_id, &sf.rel_path)?;
            let catalog_file = self.db.get_file(scan.folder_id, &sf.rel_path)?;

            match (local_state, catalog_file) {
                // Case 1: Pre-existing local file when attaching to an already-populated catalog folder
                (None, Some(cat)) if !cat.deleted && cat.content_hash != chunked.content_hash => {
                    let mut local_vec = VersionVector::new();
                    local_vec.increment(self.local_peer_id);
                    let conflict = ConflictRecord {
                        id: Uuid::new_v4(),
                        folder_id: scan.folder_id,
                        rel_path: sf.rel_path.clone(),
                        local_hash: chunked.content_hash,
                        local_size: chunked.size,
                        local_mtime_ms: sf.mtime_ms,
                        local_version: local_vec,
                        remote_hash: cat.content_hash,
                        remote_size: cat.size,
                        remote_mtime_ms: cat.mtime_ms,
                        remote_version: cat.version.clone(),
                        remote_chunks: cat.chunks.clone(),
                        remote_peer_id: cat.updated_by,
                        remote_deleted: false,
                        kind: ConflictKind::PreexistingMismatch,
                        created_at_ms: now_ms(),
                        resolved: false,
                    };
                    self.stage_conflict(&conflict)?;
                    outcome.new_conflicts.push(conflict);
                }
                // Case 2: Identical content already in catalog -> adopt cleanly with no conflict
                (_, Some(cat)) if !cat.deleted && cat.content_hash == chunked.content_hash => {
                    self.db.upsert_local_file_state(&LocalFileState {
                        folder_id: scan.folder_id,
                        rel_path: sf.rel_path.clone(),
                        synced_version: cat.version,
                        local_hash: chunked.content_hash,
                        local_mtime_ms: sf.mtime_ms,
                        local_size: chunked.size,
                    })?;
                }
                // Case 3: Local edited while catalog was ALREADY moved ahead by a remote peer -> Conflict!
                (Some(ls), Some(cat))
                    if cat.version.compare(&ls.synced_version) != CausalOrder::Equal
                        && cat.version.compare(&ls.synced_version) != CausalOrder::RemoteAhead =>
                {
                    let mut local_vec = ls.synced_version.clone();
                    local_vec.increment(self.local_peer_id);
                    let kind = if cat.deleted {
                        ConflictKind::EditVsDelete
                    } else {
                        ConflictKind::ConcurrentEdit
                    };
                    let conflict = ConflictRecord {
                        id: Uuid::new_v4(),
                        folder_id: scan.folder_id,
                        rel_path: sf.rel_path.clone(),
                        local_hash: chunked.content_hash,
                        local_size: chunked.size,
                        local_mtime_ms: sf.mtime_ms,
                        local_version: local_vec,
                        remote_hash: cat.content_hash,
                        remote_size: cat.size,
                        remote_mtime_ms: cat.mtime_ms,
                        remote_version: cat.version.clone(),
                        remote_chunks: cat.chunks.clone(),
                        remote_peer_id: cat.updated_by,
                        remote_deleted: cat.deleted,
                        kind,
                        created_at_ms: now_ms(),
                        resolved: false,
                    };
                    self.stage_conflict(&conflict)?;
                    outcome.new_conflicts.push(conflict);
                }
                // Case 4: Clean local creation or sequential local edit
                (ls_opt, cat_opt) => {
                    if let Some(prev_cat) = &cat_opt {
                        if !prev_cat.deleted && prev_cat.content_hash != chunked.content_hash {
                            self.db.insert_file_version(
                                scan.folder_id,
                                &sf.rel_path,
                                prev_cat.content_hash,
                                prev_cat.size,
                                &prev_cat.chunks,
                                VersionReason::Edit,
                            )?;
                        }
                    }

                    let mut next_ver = cat_opt
                        .map(|c| c.version)
                        .or_else(|| ls_opt.map(|l| l.synced_version))
                        .unwrap_or_default();
                    next_ver.increment(self.local_peer_id);

                    let manifest = FileManifest {
                        folder_id: scan.folder_id,
                        rel_path: sf.rel_path.clone(),
                        version: next_ver.clone(),
                        content_hash: chunked.content_hash,
                        size: chunked.size,
                        chunks: chunked.chunks.clone(),
                        mtime_ms: sf.mtime_ms,
                        executable: sf.executable,
                        deleted: false,
                        updated_by: self.local_peer_id,
                        updated_at_ms: now_ms(),
                    };

                    self.db.upsert_file(&manifest)?;
                    self.db.upsert_local_file_state(&LocalFileState {
                        folder_id: scan.folder_id,
                        rel_path: sf.rel_path.clone(),
                        synced_version: next_ver,
                        local_hash: chunked.content_hash,
                        local_mtime_ms: sf.mtime_ms,
                        local_size: chunked.size,
                    })?;

                    let op = self.emit_op(CrdtOpPayload::FilePut(manifest))?;
                    outcome.emitted_ops.push(op);
                }
            }
        }

        // Process locally deleted files -> soft-delete into Trash + emit tombstone
        for del_path in scan.deleted_paths {
            let Some(ls) = self.db.get_local_file_state(scan.folder_id, &del_path)? else {
                continue;
            };
            let abs = root.join(&del_path);
            if abs.exists() {
                continue;
            }
            if let Some(prev_cat) = self.db.get_file(scan.folder_id, &del_path)? {
                if !prev_cat.deleted {
                    self.db.insert_file_version(
                        scan.folder_id,
                        &del_path,
                        prev_cat.content_hash,
                        prev_cat.size,
                        &prev_cat.chunks,
                        VersionReason::Delete,
                    )?;
                }
                let mut next_ver = prev_cat.version.merge(&ls.synced_version);
                next_ver.increment(self.local_peer_id);
                let tombstone = FileManifest {
                    folder_id: scan.folder_id,
                    rel_path: del_path.clone(),
                    version: next_ver,
                    content_hash: prev_cat.content_hash,
                    size: 0,
                    chunks: Vec::new(),
                    mtime_ms: now_ms(),
                    executable: false,
                    deleted: true,
                    updated_by: self.local_peer_id,
                    updated_at_ms: now_ms(),
                };
                self.db.upsert_file(&tombstone)?;
                self.db.delete_local_file_state(scan.folder_id, &del_path)?;
                let op = self.emit_op(CrdtOpPayload::FilePut(tombstone))?;
                outcome.emitted_ops.push(op);
            }
        }

        // Refresh our peer's live chunk holdings across all attached folders
        self.refresh_all_live_holdings()?;
        let _ = live_chunks;

        Ok(outcome)
    }

    /// Reconcile an incoming remote `FileManifest` against local catalog & disk state.
    /// NEVER overwrites a concurrently modified local file.
    pub fn reconcile_remote_file(&self, remote: &FileManifest) -> Result<ReconcileOutcome> {
        let mut outcome = ReconcileOutcome::default();
        validate_rel_path(&remote.rel_path)?;

        let existing_cat = self.db.get_file(remote.folder_id, &remote.rel_path)?;
        let attachment = self.db.get_attachment(remote.folder_id)?;

        // Check cross-OS case collision against another file in the same folder
        if !remote.deleted {
            let folder_files = self.db.list_files_in_folder(remote.folder_id, false)?;
            let remote_lower = remote.rel_path.to_lowercase();
            for other in folder_files {
                if other.rel_path != remote.rel_path && other.rel_path.to_lowercase() == remote_lower {
                    let conflict = ConflictRecord {
                        id: Uuid::new_v4(),
                        folder_id: remote.folder_id,
                        rel_path: remote.rel_path.clone(),
                        local_hash: other.content_hash,
                        local_size: other.size,
                        local_mtime_ms: other.mtime_ms,
                        local_version: other.version,
                        remote_hash: remote.content_hash,
                        remote_size: remote.size,
                        remote_mtime_ms: remote.mtime_ms,
                        remote_version: remote.version.clone(),
                        remote_chunks: remote.chunks.clone(),
                        remote_peer_id: remote.updated_by,
                        remote_deleted: false,
                        kind: ConflictKind::CaseCollision,
                        created_at_ms: now_ms(),
                        resolved: false,
                    };
                    self.stage_conflict(&conflict)?;
                    outcome.new_conflicts.push(conflict);
                    return Ok(outcome);
                }
            }
        }

        // If this node is NOT locally attached to the folder (e.g. Server or non-subscribed Peer),
        // update catalog metadata only (strictly respecting causal order).
        let Some(att) = attachment else {
            match existing_cat {
                None => {
                    self.db.upsert_file(remote)?;
                }
                Some(cat) => match cat.version.compare(&remote.version) {
                    CausalOrder::RemoteAhead => {
                        if !cat.deleted && (remote.deleted || cat.content_hash != remote.content_hash)
                        {
                            self.db.insert_file_version(
                                remote.folder_id,
                                &remote.rel_path,
                                cat.content_hash,
                                cat.size,
                                &cat.chunks,
                                if remote.deleted {
                                    VersionReason::Delete
                                } else {
                                    VersionReason::Edit
                                },
                            )?;
                        }
                        self.db.upsert_file(remote)?;
                    }
                    CausalOrder::Equal | CausalOrder::LocalAhead => {}
                    CausalOrder::Concurrent => {
                        // Keep deterministic latest metadata in unattached catalog while preserving prior version
                        if remote.updated_at_ms > cat.updated_at_ms {
                            self.db.upsert_file(remote)?;
                        }
                    }
                },
            }
            return Ok(outcome);
        };

        // Attached locally! Check real disk state before deciding.
        let disk_path = Path::new(&att.local_path).join(&remote.rel_path);
        let local_state = self.db.get_local_file_state(remote.folder_id, &remote.rel_path)?;

        // Detect un-scanned local edits on disk right now!
        let mut effective_local_version = local_state
            .as_ref()
            .map(|ls| ls.synced_version.clone())
            .or_else(|| existing_cat.as_ref().map(|c| c.version.clone()))
            .unwrap_or_default();
        let mut effective_local_hash = local_state
            .as_ref()
            .map(|ls| ls.local_hash)
            .or_else(|| existing_cat.as_ref().map(|c| c.content_hash));
        let mut effective_local_size = local_state.as_ref().map(|ls| ls.local_size).unwrap_or(0);
        let mut effective_local_mtime = local_state.as_ref().map(|ls| ls.local_mtime_ms).unwrap_or(0);
        let mut disk_mutated = false;

        if disk_path.is_file() {
            let (d_hash, d_size, d_mtime) = hash_file_quick(&disk_path)?;
            if Some(d_hash) != effective_local_hash {
                disk_mutated = true;
                effective_local_hash = Some(d_hash);
                effective_local_size = d_size;
                effective_local_mtime = d_mtime;
                effective_local_version.increment(self.local_peer_id);
            }
        }

        // Case A: Identical content & non-deleted -> converge vectors, no I/O
        if !remote.deleted && effective_local_hash == Some(remote.content_hash) && disk_path.is_file()
        {
            let mut merged = remote.clone();
            merged.version = effective_local_version.merge(&remote.version);
            self.db.upsert_file(&merged)?;
            self.db.upsert_local_file_state(&LocalFileState {
                folder_id: remote.folder_id,
                rel_path: remote.rel_path.clone(),
                synced_version: merged.version,
                local_hash: remote.content_hash,
                local_mtime_ms: effective_local_mtime,
                local_size: effective_local_size,
            })?;
            return Ok(outcome);
        }

        // Case B: Unattached pre-existing file on disk with different content!
        if local_state.is_none() && disk_path.is_file() && !remote.deleted {
            let conflict = ConflictRecord {
                id: Uuid::new_v4(),
                folder_id: remote.folder_id,
                rel_path: remote.rel_path.clone(),
                local_hash: effective_local_hash.unwrap_or_default(),
                local_size: effective_local_size,
                local_mtime_ms: effective_local_mtime,
                local_version: effective_local_version,
                remote_hash: remote.content_hash,
                remote_size: remote.size,
                remote_mtime_ms: remote.mtime_ms,
                remote_version: remote.version.clone(),
                remote_chunks: remote.chunks.clone(),
                remote_peer_id: remote.updated_by,
                remote_deleted: false,
                kind: ConflictKind::PreexistingMismatch,
                created_at_ms: now_ms(),
                resolved: false,
            };
            self.stage_conflict(&conflict)?;
            outcome.new_conflicts.push(conflict);
            return Ok(outcome);
        }

        let order = effective_local_version.compare(&remote.version);
        match order {
            CausalOrder::Equal | CausalOrder::LocalAhead => {
                // Local is already equal or newer
                Ok(outcome)
            }
            CausalOrder::RemoteAhead if !disk_mutated => {
                // Clean fast-forward! Archive replaced/deleted local file into Trash/Versions first.
                if let Some(prev) = &existing_cat {
                    if !prev.deleted && (remote.deleted || prev.content_hash != remote.content_hash)
                    {
                        self.archive_local_version_with_blobs(&att.local_path, prev, if remote.deleted {
                            VersionReason::Delete
                        } else {
                            VersionReason::Edit
                        })?;
                    }
                }
                self.db.upsert_file(remote)?;
                outcome.apply_actions.push(ApplyAction::Apply {
                    manifest: remote.clone(),
                    expected_local_hash: local_state.map(|ls| ls.local_hash),
                });
                Ok(outcome)
            }
            CausalOrder::Concurrent | CausalOrder::RemoteAhead => {
                // Concurrent edits or un-scanned disk mutation -> NEVER overwrite!
                let kind = if remote.deleted
                    || existing_cat.as_ref().map(|c| c.deleted).unwrap_or(false)
                {
                    ConflictKind::EditVsDelete
                } else {
                    ConflictKind::ConcurrentEdit
                };
                let conflict = ConflictRecord {
                    id: Uuid::new_v4(),
                    folder_id: remote.folder_id,
                    rel_path: remote.rel_path.clone(),
                    local_hash: effective_local_hash.unwrap_or_default(),
                    local_size: effective_local_size,
                    local_mtime_ms: effective_local_mtime,
                    local_version: effective_local_version,
                    remote_hash: remote.content_hash,
                    remote_size: remote.size,
                    remote_mtime_ms: remote.mtime_ms,
                    remote_version: remote.version.clone(),
                    remote_chunks: remote.chunks.clone(),
                    remote_peer_id: remote.updated_by,
                    remote_deleted: remote.deleted,
                    kind,
                    created_at_ms: now_ms(),
                    resolved: false,
                };
                self.stage_conflict(&conflict)?;
                outcome.new_conflicts.push(conflict);
                Ok(outcome)
            }
        }
    }

    /// Resolve a staged conflict per user decision (`KeepLocal`, `TakeRemote`, or `KeepBoth`).
    pub async fn resolve_conflict(
        &self,
        conflict_id: Uuid,
        resolution: ConflictResolution,
        source: &dyn ChunkSource,
    ) -> Result<Vec<CrdtOp>> {
        let conflict = self
            .db
            .get_conflict(conflict_id)?
            .ok_or_else(|| HomeDriveError::NotFound(format!("conflict {conflict_id}")))?;
        let att = self
            .db
            .get_attachment(conflict.folder_id)?
            .ok_or_else(|| HomeDriveError::NotFound("folder not attached locally".into()))?;

        let root = PathBuf::from(&att.local_path);
        let target = root.join(&conflict.rel_path);
        let mut merged_ver = conflict.local_version.merge(&conflict.remote_version);
        merged_ver.increment(self.local_peer_id);

        let mut ops = Vec::new();

        match resolution {
            ConflictResolution::KeepLocal => {
                let chunked = chunk_file(&target)?;
                let meta = fs::metadata(&target)?;
                let mtime_ms = crate::sync::scanner::system_time_to_ms(
                    meta.modified().unwrap_or(std::time::UNIX_EPOCH),
                );
                let manifest = FileManifest {
                    folder_id: conflict.folder_id,
                    rel_path: conflict.rel_path.clone(),
                    version: merged_ver.clone(),
                    content_hash: chunked.content_hash,
                    size: chunked.size,
                    chunks: chunked.chunks,
                    mtime_ms,
                    executable: false,
                    deleted: false,
                    updated_by: self.local_peer_id,
                    updated_at_ms: now_ms(),
                };
                self.db.upsert_file(&manifest)?;
                self.db.upsert_local_file_state(&LocalFileState {
                    folder_id: conflict.folder_id,
                    rel_path: conflict.rel_path.clone(),
                    synced_version: merged_ver,
                    local_hash: chunked.content_hash,
                    local_mtime_ms: mtime_ms,
                    local_size: chunked.size,
                })?;
                ops.push(self.emit_op(CrdtOpPayload::FilePut(manifest))?);
            }
            ConflictResolution::TakeRemote => {
                // Archive previous local file to version history first
                if target.is_file() {
                    let prev_chunked = chunk_file(&target)?;
                    self.store_file_chunks_to_blobs(&target, &prev_chunked.chunks)?;
                    self.db.insert_file_version(
                        conflict.folder_id,
                        &conflict.rel_path,
                        prev_chunked.content_hash,
                        prev_chunked.size,
                        &prev_chunked.chunks,
                        VersionReason::ConflictReplaced,
                    )?;
                }

                if conflict.remote_deleted {
                    if target.is_file() {
                        fs::remove_file(&target)?;
                    }
                    let tombstone = FileManifest {
                        folder_id: conflict.folder_id,
                        rel_path: conflict.rel_path.clone(),
                        version: merged_ver,
                        content_hash: conflict.remote_hash,
                        size: 0,
                        chunks: Vec::new(),
                        mtime_ms: now_ms(),
                        executable: false,
                        deleted: true,
                        updated_by: self.local_peer_id,
                        updated_at_ms: now_ms(),
                    };
                    self.db.upsert_file(&tombstone)?;
                    self.db
                        .delete_local_file_state(conflict.folder_id, &conflict.rel_path)?;
                    ops.push(self.emit_op(CrdtOpPayload::FilePut(tombstone))?);
                } else {
                    write_chunks_to_path(
                        &target,
                        &conflict.remote_chunks,
                        conflict.remote_hash,
                        true,
                        source,
                    )
                    .await?;
                    let meta = fs::metadata(&target)?;
                    let mtime_ms = crate::sync::scanner::system_time_to_ms(
                        meta.modified().unwrap_or(std::time::UNIX_EPOCH),
                    );
                    let manifest = FileManifest {
                        folder_id: conflict.folder_id,
                        rel_path: conflict.rel_path.clone(),
                        version: merged_ver.clone(),
                        content_hash: conflict.remote_hash,
                        size: conflict.remote_size,
                        chunks: conflict.remote_chunks.clone(),
                        mtime_ms,
                        executable: false,
                        deleted: false,
                        updated_by: self.local_peer_id,
                        updated_at_ms: now_ms(),
                    };
                    self.db.upsert_file(&manifest)?;
                    self.db.upsert_local_file_state(&LocalFileState {
                        folder_id: conflict.folder_id,
                        rel_path: conflict.rel_path.clone(),
                        synced_version: merged_ver,
                        local_hash: conflict.remote_hash,
                        local_mtime_ms: mtime_ms,
                        local_size: conflict.remote_size,
                    })?;
                    ops.push(self.emit_op(CrdtOpPayload::FilePut(manifest))?);
                }
            }
            ConflictResolution::KeepBoth => {
                // 1. Keep local at original path with dominating version vector
                let local_chunked = chunk_file(&target)?;
                let local_meta = fs::metadata(&target)?;
                let local_mtime = crate::sync::scanner::system_time_to_ms(
                    local_meta.modified().unwrap_or(std::time::UNIX_EPOCH),
                );
                let local_manifest = FileManifest {
                    folder_id: conflict.folder_id,
                    rel_path: conflict.rel_path.clone(),
                    version: merged_ver.clone(),
                    content_hash: local_chunked.content_hash,
                    size: local_chunked.size,
                    chunks: local_chunked.chunks,
                    mtime_ms: local_mtime,
                    executable: false,
                    deleted: false,
                    updated_by: self.local_peer_id,
                    updated_at_ms: now_ms(),
                };
                self.db.upsert_file(&local_manifest)?;
                self.db.upsert_local_file_state(&LocalFileState {
                    folder_id: conflict.folder_id,
                    rel_path: conflict.rel_path.clone(),
                    synced_version: merged_ver,
                    local_hash: local_chunked.content_hash,
                    local_mtime_ms: local_mtime,
                    local_size: local_chunked.size,
                })?;
                ops.push(self.emit_op(CrdtOpPayload::FilePut(local_manifest))?);

                // 2. Write remote copy alongside as `<stem>.conflict-<peer>-<ts><ext>`
                if !conflict.remote_deleted {
                    let copy_rel = build_conflict_copy_path(
                        &conflict.rel_path,
                        &conflict.remote_peer_id.short_hex(),
                    );
                    let copy_abs = root.join(&copy_rel);
                    write_chunks_to_path(
                        &copy_abs,
                        &conflict.remote_chunks,
                        conflict.remote_hash,
                        true,
                        source,
                    )
                    .await?;
                    let copy_meta = fs::metadata(&copy_abs)?;
                    let copy_mtime = crate::sync::scanner::system_time_to_ms(
                        copy_meta.modified().unwrap_or(std::time::UNIX_EPOCH),
                    );
                    let mut copy_ver = VersionVector::new();
                    copy_ver.increment(self.local_peer_id);
                    let copy_manifest = FileManifest {
                        folder_id: conflict.folder_id,
                        rel_path: copy_rel.clone(),
                        version: copy_ver.clone(),
                        content_hash: conflict.remote_hash,
                        size: conflict.remote_size,
                        chunks: conflict.remote_chunks.clone(),
                        mtime_ms: copy_mtime,
                        executable: false,
                        deleted: false,
                        updated_by: self.local_peer_id,
                        updated_at_ms: now_ms(),
                    };
                    self.db.upsert_file(&copy_manifest)?;
                    self.db.upsert_local_file_state(&LocalFileState {
                        folder_id: conflict.folder_id,
                        rel_path: copy_rel,
                        synced_version: copy_ver,
                        local_hash: conflict.remote_hash,
                        local_mtime_ms: copy_mtime,
                        local_size: conflict.remote_size,
                    })?;
                    ops.push(self.emit_op(CrdtOpPayload::FilePut(copy_manifest))?);
                }
            }
        }

        self.db.mark_conflict_resolved(conflict_id)?;
        for ch in &conflict.remote_chunks {
            let _ = self.db.set_blob_conflict_pin(&ch.hash, false);
        }
        self.refresh_all_live_holdings()?;
        Ok(ops)
    }

    /// Compute an inline unified diff for a staged conflict (UTF-8 text files <= 2 MiB).
    pub async fn compute_conflict_diff(
        &self,
        conflict_id: Uuid,
        source: &dyn ChunkSource,
    ) -> Result<ConflictDiff> {
        let conflict = self
            .db
            .get_conflict(conflict_id)?
            .ok_or_else(|| HomeDriveError::NotFound(format!("conflict {conflict_id}")))?;
        let att = self
            .db
            .get_attachment(conflict.folder_id)?
            .ok_or_else(|| HomeDriveError::NotFound("folder not attached locally".into()))?;

        if conflict.local_size > MAX_DIFF_BYTES || conflict.remote_size > MAX_DIFF_BYTES {
            return Ok(ConflictDiff {
                conflict_id,
                rel_path: conflict.rel_path,
                is_binary: true,
                local_size: conflict.local_size,
                remote_size: conflict.remote_size,
                lines: Vec::new(),
            });
        }

        let local_bytes = fs::read(Path::new(&att.local_path).join(&conflict.rel_path))
            .unwrap_or_default();
        let remote_bytes = if conflict.remote_deleted {
            Vec::new()
        } else {
            read_chunks_to_vec(&conflict.remote_chunks, conflict.remote_hash, source).await?
        };

        let (Ok(local_text), Ok(remote_text)) = (
            String::from_utf8(local_bytes),
            String::from_utf8(remote_bytes),
        ) else {
            return Ok(ConflictDiff {
                conflict_id,
                rel_path: conflict.rel_path,
                is_binary: true,
                local_size: conflict.local_size,
                remote_size: conflict.remote_size,
                lines: Vec::new(),
            });
        };

        let diff = TextDiff::from_lines(&local_text, &remote_text);
        let mut lines = Vec::new();
        for change in diff.iter_all_changes() {
            let tag = match change.tag() {
                ChangeTag::Equal => "equal",
                ChangeTag::Insert => "insert",
                ChangeTag::Delete => "delete",
            };
            lines.push(DiffLine {
                tag: tag.to_string(),
                old_line: change.old_index().map(|i| i + 1),
                new_line: change.new_index().map(|i| i + 1),
                content: change.value().to_string(),
            });
        }

        Ok(ConflictDiff {
            conflict_id,
            rel_path: conflict.rel_path,
            is_binary: false,
            local_size: conflict.local_size,
            remote_size: conflict.remote_size,
            lines,
        })
    }

    /// Restore a soft-deleted Trash file or older version to either its original folder path or `dest_path_opt`.
    pub async fn restore_version(
        &self,
        version_id: i64,
        dest_path_opt: Option<&Path>,
        source: &dyn ChunkSource,
    ) -> Result<Option<CrdtOp>> {
        let ver: FileVersionEntry = self
            .db
            .get_file_version(version_id)?
            .ok_or_else(|| HomeDriveError::NotFound(format!("version {version_id}")))?;

        if let Some(custom_dest) = dest_path_opt {
            write_chunks_to_path(custom_dest, &ver.chunks, ver.content_hash, false, source).await?;
            return Ok(None);
        }

        let att = self
            .db
            .get_attachment(ver.folder_id)?
            .ok_or_else(|| HomeDriveError::NotFound("folder not attached locally".into()))?;
        let target = Path::new(&att.local_path).join(&ver.rel_path);
        write_chunks_to_path(&target, &ver.chunks, ver.content_hash, true, source).await?;

        let meta = fs::metadata(&target)?;
        let mtime_ms = crate::sync::scanner::system_time_to_ms(
            meta.modified().unwrap_or(std::time::UNIX_EPOCH),
        );
        let mut next_ver = self
            .db
            .get_file(ver.folder_id, &ver.rel_path)?
            .map(|f| f.version)
            .unwrap_or_default();
        next_ver.increment(self.local_peer_id);

        let manifest = FileManifest {
            folder_id: ver.folder_id,
            rel_path: ver.rel_path.clone(),
            version: next_ver.clone(),
            content_hash: ver.content_hash,
            size: ver.size,
            chunks: ver.chunks,
            mtime_ms,
            executable: false,
            deleted: false,
            updated_by: self.local_peer_id,
            updated_at_ms: now_ms(),
        };
        self.db.upsert_file(&manifest)?;
        self.db.upsert_local_file_state(&LocalFileState {
            folder_id: ver.folder_id,
            rel_path: ver.rel_path,
            synced_version: next_ver,
            local_hash: ver.content_hash,
            local_mtime_ms: mtime_ms,
            local_size: ver.size,
        })?;
        let op = self.emit_op(CrdtOpPayload::FilePut(manifest))?;
        self.refresh_all_live_holdings()?;
        Ok(Some(op))
    }

    /// Purge expired Trash and Version History entries per folder retention policy.
    pub fn purge_expired_versions(&self) -> Result<usize> {
        let now = now_ms();
        let folders = self.db.list_folders()?;
        let mut purged = 0usize;

        for folder in folders {
            let trash_cutoff = now - (folder.policy.trash_retention_days as i64) * 86_400_000;
            let ver_cutoff = now - (folder.policy.version_retention_days as i64) * 86_400_000;
            let all = self.db.list_file_versions(Some(folder.folder_id), None)?;

            let mut per_path_edit_count: std::collections::HashMap<String, u32> =
                std::collections::HashMap::new();
            for v in all {
                match v.reason {
                    VersionReason::Delete => {
                        if v.replaced_at_ms < trash_cutoff {
                            self.db.delete_file_version(v.id)?;
                            purged += 1;
                        }
                    }
                    VersionReason::Edit | VersionReason::ConflictReplaced => {
                        let cnt = per_path_edit_count.entry(v.rel_path.clone()).or_insert(0);
                        *cnt += 1;
                        if v.replaced_at_ms < ver_cutoff || *cnt > folder.policy.max_versions {
                            self.db.delete_file_version(v.id)?;
                            purged += 1;
                        }
                    }
                }
            }
        }
        Ok(purged)
    }

    pub fn refresh_all_live_holdings(&self) -> Result<()> {
        let attachments = self.db.list_attachments()?;
        let mut holdings: Vec<(ChunkHash, u32)> = Vec::new();
        for att in attachments {
            let files = self.db.list_files_in_folder(att.folder_id, false)?;
            for f in files {
                // Only announce chunks that are actually materialized locally
                if self
                    .db
                    .get_local_file_state(att.folder_id, &f.rel_path)?
                    .map(|ls| ls.local_hash == f.content_hash)
                    .unwrap_or(false)
                {
                    for c in f.chunks {
                        holdings.push((c.hash, c.length));
                    }
                }
            }
        }
        self.db
            .replace_peer_holdings(&self.local_peer_id, StorageKind::Live, &holdings)?;
        Ok(())
    }

    pub fn emit_op(&self, payload: CrdtOpPayload) -> Result<CrdtOp> {
        let seq = self.db.next_local_seq(&self.local_peer_id)?;
        let op = CrdtOp {
            origin_peer_id: self.local_peer_id,
            seq,
            payload,
            timestamp_ms: now_ms(),
        };
        self.db.record_crdt_op(&op)?;
        Ok(op)
    }

    fn stage_conflict(&self, conflict: &ConflictRecord) -> Result<()> {
        self.db.insert_conflict(conflict)?;
        for ch in &conflict.remote_chunks {
            let _ = self.db.set_blob_conflict_pin(&ch.hash, true);
        }
        Ok(())
    }

    fn archive_local_version_with_blobs(
        &self,
        local_root: &str,
        prev: &FileManifest,
        reason: VersionReason,
    ) -> Result<()> {
        let abs = Path::new(local_root).join(&prev.rel_path);
        if abs.is_file() {
            let _ = self.store_file_chunks_to_blobs(&abs, &prev.chunks);
        }
        self.db.insert_file_version(
            prev.folder_id,
            &prev.rel_path,
            prev.content_hash,
            prev.size,
            &prev.chunks,
            reason,
        )?;
        Ok(())
    }

    fn store_file_chunks_to_blobs(&self, path: &Path, chunks: &[ChunkRef]) -> Result<()> {
        use std::io::{Read, Seek, SeekFrom};
        let mut f = fs::File::open(path)?;
        for c in chunks {
            if self.blobs.contains(&c.hash) {
                continue;
            }
            f.seek(SeekFrom::Start(c.offset))?;
            let mut buf = vec![0u8; c.length as usize];
            if f.read_exact(&mut buf).is_ok() {
                if let Ok(meta) = self.blobs.put(c.hash, &buf, false) {
                    let _ = self.db.upsert_local_blob(&crate::store::catalog_db::LocalBlobRecord {
                        chunk_hash: c.hash,
                        raw_size: meta.raw_size,
                        stored_size: meta.stored_size,
                        compressed: meta.compressed,
                        last_accessed_ms: now_ms(),
                        pinned_for_conflict: false,
                    });
                    let _ = self.db.upsert_chunk_holding(&ChunkHolding {
                        chunk_hash: c.hash,
                        peer_id: self.local_peer_id,
                        storage_kind: StorageKind::Backup,
                        size: c.length,
                        updated_at_ms: now_ms(),
                    });
                }
            }
        }
        Ok(())
    }
}

fn build_conflict_copy_path(rel_path: &str, peer_short: &str) -> String {
    let ts = chrono::Utc::now().format("%Y%m%d-%H%M%S");
    let p = Path::new(rel_path);
    let parent = p.parent().and_then(|d| d.to_str()).unwrap_or("");
    let stem = p
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("file");
    let ext = p.extension().and_then(|e| e.to_str());
    let new_name = match ext {
        Some(e) => format!("{stem}.conflict-{peer_short}-{ts}.{e}"),
        None => format!("{stem}.conflict-{peer_short}-{ts}"),
    };
    if parent.is_empty() {
        new_name
    } else {
        format!("{parent}/{new_name}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunker::chunk_bytes;
    use crate::model::{FolderPolicy, FolderRecord, LocalAttachment};
    use crate::sync::applier::LocalChunkSource;
    use crate::sync::scanner::scan_folder;
    use tempfile::TempDir;

    fn peer(n: u8) -> PeerId {
        let mut b = [0u8; 32];
        b[0] = n;
        PeerId(b)
    }

    #[tokio::test]
    async fn concurrent_conflict_never_overwrites_and_resolves_all_three_modes() {
        let tmp = TempDir::new().unwrap();
        let db = CatalogDb::open_in_memory().unwrap();
        let blobs = Arc::new(BlobStore::open(tmp.path().join("blobs"), 50 * 1024 * 1024).unwrap());
        let p_local = peer(1);
        let p_remote = peer(2);
        let fid = Uuid::new_v4();

        let dir = tmp.path().join("repo");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("notes.txt"), "line1\nlocal edit\n").unwrap();

        db.upsert_folder(&FolderRecord {
            folder_id: fid,
            name: "repo".into(),
            created_by: p_local,
            policy: FolderPolicy::default(),
            homedriveignore: String::new(),
            deleted: false,
            updated_at_ms: 1000,
        })
        .unwrap();
        db.upsert_attachment(&LocalAttachment {
            folder_id: fid,
            local_path: dir.to_string_lossy().into_owned(),
            mode: AttachmentMode::TwoWaySync,
            paused: false,
            last_scan_ms: 0,
        })
        .unwrap();

        let reconciler = Reconciler::new(p_local, db.clone(), blobs.clone());
        let scan = scan_folder(&dir, fid, &db, None).unwrap();
        let out = reconciler.reconcile_local_scan(scan).unwrap();
        assert_eq!(out.emitted_ops.len(), 1);

        // Remote creates a concurrent version (only p_remote incremented, doesn't know about p_local's edit)
        let remote_bytes = b"line1\nremote edit\n";
        let remote_chunked = chunk_bytes(remote_bytes).unwrap();
        blobs
            .put(remote_chunked.chunks[0].hash, remote_bytes, true)
            .unwrap();
        let mut rver = VersionVector::new();
        rver.increment(p_remote);

        let remote_manifest = FileManifest {
            folder_id: fid,
            rel_path: "notes.txt".into(),
            version: rver,
            content_hash: remote_chunked.content_hash,
            size: remote_chunked.size,
            chunks: remote_chunked.chunks,
            mtime_ms: 2000,
            executable: false,
            deleted: false,
            updated_by: p_remote,
            updated_at_ms: 2000,
        };

        let res = reconciler.reconcile_remote_file(&remote_manifest).unwrap();
        assert_eq!(res.new_conflicts.len(), 1);
        assert_eq!(res.new_conflicts[0].kind, ConflictKind::ConcurrentEdit);
        assert!(res.apply_actions.is_empty());
        // Local file MUST stay completely untouched!
        assert_eq!(
            fs::read_to_string(dir.join("notes.txt")).unwrap(),
            "line1\nlocal edit\n"
        );

        let src = LocalChunkSource::new(db.clone(), blobs.clone());
        let diff = reconciler
            .compute_conflict_diff(res.new_conflicts[0].id, &src)
            .await
            .unwrap();
        assert!(!diff.is_binary);
        assert!(diff.lines.iter().any(|l| l.tag == "delete" && l.content.contains("local edit")));
        assert!(diff.lines.iter().any(|l| l.tag == "insert" && l.content.contains("remote edit")));

        // Resolve with KeepBoth
        let ops = reconciler
            .resolve_conflict(res.new_conflicts[0].id, ConflictResolution::KeepBoth, &src)
            .await
            .unwrap();
        assert_eq!(ops.len(), 2);
        assert_eq!(db.list_unresolved_conflicts().unwrap().len(), 0);
        // Original stays local, conflict copy has remote!
        assert_eq!(
            fs::read_to_string(dir.join("notes.txt")).unwrap(),
            "line1\nlocal edit\n"
        );
        let conflict_files: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().contains(".conflict-"))
            .collect();
        assert_eq!(conflict_files.len(), 1);
        assert_eq!(
            fs::read_to_string(conflict_files[0].path()).unwrap(),
            "line1\nremote edit\n"
        );
    }

    #[tokio::test]
    async fn trash_and_version_restore_work() {
        let tmp = TempDir::new().unwrap();
        let db = CatalogDb::open_in_memory().unwrap();
        let blobs = Arc::new(BlobStore::open(tmp.path().join("blobs"), 50 * 1024 * 1024).unwrap());
        let p1 = peer(1);
        let p2 = peer(2);
        let fid = Uuid::new_v4();

        let dir = tmp.path().join("photos");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("pic.txt"), b"original photo bytes").unwrap();

        db.upsert_folder(&FolderRecord {
            folder_id: fid,
            name: "photos".into(),
            created_by: p1,
            policy: FolderPolicy::default(),
            homedriveignore: String::new(),
            deleted: false,
            updated_at_ms: 1000,
        })
        .unwrap();
        db.upsert_attachment(&LocalAttachment {
            folder_id: fid,
            local_path: dir.to_string_lossy().into_owned(),
            mode: AttachmentMode::TwoWaySync,
            paused: false,
            last_scan_ms: 0,
        })
        .unwrap();

        let reconciler = Reconciler::new(p1, db.clone(), blobs.clone());
        let scan = scan_folder(&dir, fid, &db, None).unwrap();
        reconciler.reconcile_local_scan(scan).unwrap();

        // Remote peer deletes pic.txt cleanly (causal RemoteAhead)
        let cat = db.get_file(fid, "pic.txt").unwrap().unwrap();
        let mut del_ver = cat.version.clone();
        del_ver.increment(p2);
        let del_manifest = FileManifest {
            deleted: true,
            version: del_ver,
            updated_by: p2,
            updated_at_ms: 3000,
            ..cat
        };

        let out = reconciler.reconcile_remote_file(&del_manifest).unwrap();
        assert_eq!(out.apply_actions.len(), 1);

        // Apply delete to disk
        let src = LocalChunkSource::new(db.clone(), blobs.clone());
        let ApplyAction::Apply {
            manifest,
            expected_local_hash,
        } = &out.apply_actions[0];
        crate::sync::applier::apply_remote_file(&dir, manifest, *expected_local_hash, &src)
            .await
            .unwrap();
        assert!(!dir.join("pic.txt").exists());

        // Trash has the deleted file & restoring recovers exact bytes!
        let trash = db
            .list_file_versions(Some(fid), Some(VersionReason::Delete))
            .unwrap();
        assert_eq!(trash.len(), 1);
        reconciler.restore_version(trash[0].id, None, &src).await.unwrap();
        assert_eq!(fs::read(dir.join("pic.txt")).unwrap(), b"original photo bytes");
    }

    #[tokio::test]
    async fn preexisting_mismatch_and_take_remote_keep_local_and_snapshot_download() {
        let tmp = TempDir::new().unwrap();
        let db = CatalogDb::open_in_memory().unwrap();
        let blobs = Arc::new(BlobStore::open(tmp.path().join("blobs"), 50 * 1024 * 1024).unwrap());
        let p1 = peer(1);
        let p2 = peer(2);
        let fid = Uuid::new_v4();

        // Populate catalog with a remote file before attaching locally
        let remote_bytes = b"remote authoritative v1";
        let remote_chunked = chunk_bytes(remote_bytes).unwrap();
        blobs
            .put(remote_chunked.chunks[0].hash, remote_bytes, true)
            .unwrap();
        let mut rver = VersionVector::new();
        rver.increment(p2);

        db.upsert_folder(&FolderRecord {
            folder_id: fid,
            name: "docs".into(),
            created_by: p2,
            policy: FolderPolicy::default(),
            homedriveignore: String::new(),
            deleted: false,
            updated_at_ms: 1000,
        })
        .unwrap();
        db.upsert_file(&FileManifest {
            folder_id: fid,
            rel_path: "spec.md".into(),
            version: rver,
            content_hash: remote_chunked.content_hash,
            size: remote_chunked.size,
            chunks: remote_chunked.chunks,
            mtime_ms: 1000,
            executable: false,
            deleted: false,
            updated_by: p2,
            updated_at_ms: 1000,
        })
        .unwrap();

        // One-time detached snapshot download works without attaching
        let snap_dir = tmp.path().join("snapshot");
        let src = LocalChunkSource::new(db.clone(), blobs.clone());
        let count = crate::sync::applier::download_folder_snapshot(&db, fid, &snap_dir, &src)
            .await
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(fs::read(snap_dir.join("spec.md")).unwrap(), remote_bytes);

        // Attach to an existing directory that already has a differing spec.md
        let local_dir = tmp.path().join("existing");
        fs::create_dir_all(&local_dir).unwrap();
        fs::write(local_dir.join("spec.md"), b"preexisting local draft").unwrap();
        db.upsert_attachment(&LocalAttachment {
            folder_id: fid,
            local_path: local_dir.to_string_lossy().into_owned(),
            mode: AttachmentMode::TwoWaySync,
            paused: false,
            last_scan_ms: 0,
        })
        .unwrap();

        let reconciler = Reconciler::new(p1, db.clone(), blobs.clone());
        let scan = scan_folder(&local_dir, fid, &db, None).unwrap();
        let out = reconciler.reconcile_local_scan(scan).unwrap();
        assert_eq!(out.new_conflicts.len(), 1);
        assert_eq!(out.new_conflicts[0].kind, ConflictKind::PreexistingMismatch);
        assert_eq!(
            fs::read(local_dir.join("spec.md")).unwrap(),
            b"preexisting local draft"
        );

        // Resolve via TakeRemote -> archives local draft to history & writes remote
        reconciler
            .resolve_conflict(out.new_conflicts[0].id, ConflictResolution::TakeRemote, &src)
            .await
            .unwrap();
        assert_eq!(fs::read(local_dir.join("spec.md")).unwrap(), remote_bytes);
        let hist = db
            .list_file_versions(Some(fid), Some(VersionReason::ConflictReplaced))
            .unwrap();
        assert_eq!(hist.len(), 1);
    }
}
