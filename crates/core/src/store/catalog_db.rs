use crate::model::{
    now_ms, AttachmentMode, ChunkHash, ChunkHolding, ChunkRef, ConflictKind, ConflictRecord,
    CrdtOp, CrdtOpPayload, FileManifest, FileVersionEntry, FolderId, FolderPolicy, FolderRecord,
    LocalAttachment, LocalFileState, NodeRole, PeerId, PeerRecord, StorageKind,
    TrustedNetworkRecord, VersionReason, VersionVector,
};
use crate::{HomeDriveError, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct LocalBlobRecord {
    pub chunk_hash: ChunkHash,
    pub raw_size: u64,
    pub stored_size: u64,
    pub compressed: bool,
    pub last_accessed_ms: i64,
    pub pinned_for_conflict: bool,
}

#[derive(Clone)]
pub struct CatalogDb {
    conn: Arc<Mutex<Connection>>,
}

impl CatalogDb {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;",
        )?;
        let db = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        db.init_schema()?;
        Ok(db)
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch("PRAGMA foreign_keys = ON;")?;
        let db = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        db.init_schema()?;
        Ok(db)
    }

    fn init_schema(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS local_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS peers (
                peer_id BLOB PRIMARY KEY,
                name TEXT NOT NULL,
                role TEXT NOT NULL,
                last_addr TEXT,
                last_seen_ms INTEGER NOT NULL,
                reserved_quota_bytes INTEGER NOT NULL DEFAULT 0,
                reserved_used_bytes INTEGER NOT NULL DEFAULT 0,
                evicted INTEGER NOT NULL DEFAULT 0,
                evicted_at_ms INTEGER
            );

            CREATE TABLE IF NOT EXISTS crdt_ops (
                origin_peer_id BLOB NOT NULL,
                seq INTEGER NOT NULL,
                op_type TEXT NOT NULL,
                payload BLOB NOT NULL,
                timestamp_ms INTEGER NOT NULL,
                received_at_ms INTEGER NOT NULL,
                PRIMARY KEY (origin_peer_id, seq)
            );

            CREATE TABLE IF NOT EXISTS peer_watermarks (
                origin_peer_id BLOB PRIMARY KEY,
                max_seq INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS folders (
                folder_id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                created_by BLOB NOT NULL,
                policy_json TEXT NOT NULL,
                homedriveignore TEXT NOT NULL DEFAULT '',
                deleted INTEGER NOT NULL DEFAULT 0,
                updated_at_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS local_attachments (
                folder_id TEXT PRIMARY KEY,
                local_path TEXT NOT NULL,
                mode TEXT NOT NULL,
                paused INTEGER NOT NULL DEFAULT 0,
                last_scan_ms INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS files (
                folder_id TEXT NOT NULL,
                rel_path TEXT NOT NULL,
                version_json TEXT NOT NULL,
                content_hash BLOB NOT NULL,
                size INTEGER NOT NULL,
                chunks_json TEXT NOT NULL,
                mtime_ms INTEGER NOT NULL,
                executable INTEGER NOT NULL DEFAULT 0,
                deleted INTEGER NOT NULL DEFAULT 0,
                updated_by BLOB NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                PRIMARY KEY (folder_id, rel_path)
            );

            CREATE INDEX IF NOT EXISTS idx_files_folder ON files(folder_id);
            CREATE INDEX IF NOT EXISTS idx_files_hash ON files(content_hash);

            CREATE TABLE IF NOT EXISTS local_file_state (
                folder_id TEXT NOT NULL,
                rel_path TEXT NOT NULL,
                synced_version_json TEXT NOT NULL,
                local_hash BLOB NOT NULL,
                local_mtime_ms INTEGER NOT NULL,
                local_size INTEGER NOT NULL,
                PRIMARY KEY (folder_id, rel_path)
            );

            CREATE TABLE IF NOT EXISTS file_versions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                folder_id TEXT NOT NULL,
                rel_path TEXT NOT NULL,
                content_hash BLOB NOT NULL,
                size INTEGER NOT NULL,
                chunks_json TEXT NOT NULL,
                replaced_at_ms INTEGER NOT NULL,
                reason TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_versions_folder_path ON file_versions(folder_id, rel_path);

            CREATE TABLE IF NOT EXISTS conflicts (
                id TEXT PRIMARY KEY,
                folder_id TEXT NOT NULL,
                rel_path TEXT NOT NULL,
                local_hash BLOB NOT NULL,
                local_size INTEGER NOT NULL,
                local_mtime_ms INTEGER NOT NULL,
                local_version_json TEXT NOT NULL,
                remote_hash BLOB NOT NULL,
                remote_size INTEGER NOT NULL,
                remote_mtime_ms INTEGER NOT NULL,
                remote_version_json TEXT NOT NULL,
                remote_chunks_json TEXT NOT NULL,
                remote_peer_id BLOB NOT NULL,
                remote_deleted INTEGER NOT NULL DEFAULT 0,
                kind TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                resolved INTEGER NOT NULL DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS idx_conflicts_unresolved ON conflicts(resolved, folder_id);

            CREATE TABLE IF NOT EXISTS chunk_holders (
                chunk_hash BLOB NOT NULL,
                peer_id BLOB NOT NULL,
                storage_kind TEXT NOT NULL,
                size INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                PRIMARY KEY (chunk_hash, peer_id, storage_kind)
            );

            CREATE INDEX IF NOT EXISTS idx_chunk_holders_peer ON chunk_holders(peer_id);

            CREATE TABLE IF NOT EXISTS local_blobs (
                chunk_hash BLOB PRIMARY KEY,
                raw_size INTEGER NOT NULL,
                stored_size INTEGER NOT NULL,
                compressed INTEGER NOT NULL,
                last_accessed_ms INTEGER NOT NULL,
                pinned_for_conflict INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS trusted_networks (
                fingerprint TEXT PRIMARY KEY,
                label TEXT NOT NULL,
                ssid TEXT,
                gateway_mac TEXT NOT NULL,
                subnet_cidr TEXT NOT NULL,
                trusted_at_ms INTEGER NOT NULL
            );
            ",
        )?;
        Ok(())
    }

    // ---- Settings ----

    pub fn get_setting(&self, key: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap();
        let val = conn
            .query_row(
                "SELECT value FROM local_settings WHERE key = ?1",
                params![key],
                |r| r.get(0),
            )
            .optional()?;
        Ok(val)
    }

    pub fn set_setting(&self, key: &str, value: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO local_settings (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    // ---- Peers ----

    pub fn upsert_peer(&self, peer: &PeerRecord) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO peers (peer_id, name, role, last_addr, last_seen_ms, reserved_quota_bytes, reserved_used_bytes, evicted, evicted_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(peer_id) DO UPDATE SET
                name = excluded.name,
                role = excluded.role,
                last_addr = COALESCE(excluded.last_addr, peers.last_addr),
                last_seen_ms = MAX(peers.last_seen_ms, excluded.last_seen_ms),
                reserved_quota_bytes = excluded.reserved_quota_bytes,
                reserved_used_bytes = excluded.reserved_used_bytes,
                evicted = MAX(peers.evicted, excluded.evicted),
                evicted_at_ms = COALESCE(peers.evicted_at_ms, excluded.evicted_at_ms)",
            params![
                peer.peer_id.as_bytes().as_slice(),
                peer.name,
                peer.role.as_str(),
                peer.last_addr,
                peer.last_seen_ms,
                peer.reserved_quota_bytes as i64,
                peer.reserved_used_bytes as i64,
                peer.evicted as i32,
                peer.evicted_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn get_peer(&self, peer_id: &PeerId) -> Result<Option<PeerRecord>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT peer_id, name, role, last_addr, last_seen_ms, reserved_quota_bytes, reserved_used_bytes, evicted, evicted_at_ms
             FROM peers WHERE peer_id = ?1",
            params![peer_id.as_bytes().as_slice()],
            row_to_peer,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_peers(&self) -> Result<Vec<PeerRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT peer_id, name, role, last_addr, last_seen_ms, reserved_quota_bytes, reserved_used_bytes, evicted, evicted_at_ms
             FROM peers ORDER BY role DESC, name ASC",
        )?;
        let rows = stmt.query_map([], row_to_peer)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn is_peer_evicted(&self, peer_id: &PeerId) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let ev: Option<i32> = conn
            .query_row(
                "SELECT evicted FROM peers WHERE peer_id = ?1",
                params![peer_id.as_bytes().as_slice()],
                |r| r.get(0),
            )
            .optional()?;
        Ok(ev.unwrap_or(0) != 0)
    }

    pub fn mark_peer_evicted(&self, peer_id: &PeerId, evicted_at_ms: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO peers (peer_id, name, role, last_addr, last_seen_ms, reserved_quota_bytes, reserved_used_bytes, evicted, evicted_at_ms)
             VALUES (?1, ?2, 'peer', NULL, ?3, 0, 0, 1, ?3)
             ON CONFLICT(peer_id) DO UPDATE SET evicted = 1, evicted_at_ms = COALESCE(peers.evicted_at_ms, ?3)",
            params![peer_id.as_bytes().as_slice(), peer_id.short_hex(), evicted_at_ms],
        )?;
        conn.execute(
            "DELETE FROM chunk_holders WHERE peer_id = ?1",
            params![peer_id.as_bytes().as_slice()],
        )?;
        Ok(())
    }

    // ---- CRDT Ops & Watermarks ----

    pub fn next_local_seq(&self, origin: &PeerId) -> Result<u64> {
        let conn = self.conn.lock().unwrap();
        let cur: Option<i64> = conn
            .query_row(
                "SELECT max_seq FROM peer_watermarks WHERE origin_peer_id = ?1",
                params![origin.as_bytes().as_slice()],
                |r| r.get(0),
            )
            .optional()?;
        Ok((cur.unwrap_or(0) as u64) + 1)
    }

    /// Record a CRDT op idempotently. Returns `true` if newly inserted.
    pub fn record_crdt_op(&self, op: &CrdtOp) -> Result<bool> {
        let payload_bytes = postcard::to_allocvec(&op.payload)?;
        let op_type = match &op.payload {
            CrdtOpPayload::FolderUpsert(_) => "folder_upsert",
            CrdtOpPayload::FilePut(_) => "file_put",
            CrdtOpPayload::PeerEvicted { .. } => "peer_evicted",
        };
        let conn = self.conn.lock().unwrap();
        let inserted = conn.execute(
            "INSERT OR IGNORE INTO crdt_ops (origin_peer_id, seq, op_type, payload, timestamp_ms, received_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                op.origin_peer_id.as_bytes().as_slice(),
                op.seq as i64,
                op_type,
                payload_bytes,
                op.timestamp_ms,
                now_ms(),
            ],
        )?;
        conn.execute(
            "INSERT INTO peer_watermarks (origin_peer_id, max_seq) VALUES (?1, ?2)
             ON CONFLICT(origin_peer_id) DO UPDATE SET max_seq = MAX(peer_watermarks.max_seq, excluded.max_seq)",
            params![op.origin_peer_id.as_bytes().as_slice(), op.seq as i64],
        )?;
        Ok(inserted > 0)
    }

    pub fn get_watermarks(&self) -> Result<BTreeMap<PeerId, u64>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT origin_peer_id, max_seq FROM peer_watermarks")?;
        let rows = stmt.query_map([], |r| {
            let pid_bytes: Vec<u8> = r.get(0)?;
            let seq: i64 = r.get(1)?;
            Ok((pid_bytes, seq as u64))
        })?;
        let mut map = BTreeMap::new();
        for row in rows {
            let (bytes, seq) = row?;
            if let Some(pid) = PeerId::from_slice(&bytes) {
                map.insert(pid, seq);
            }
        }
        Ok(map)
    }

    /// Return all CRDT ops that `remote_watermarks` has not seen yet.
    pub fn ops_since_watermarks(&self, remote_watermarks: &BTreeMap<PeerId, u64>) -> Result<Vec<CrdtOp>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT origin_peer_id, seq, payload, timestamp_ms FROM crdt_ops ORDER BY timestamp_ms ASC, seq ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            let pid_bytes: Vec<u8> = r.get(0)?;
            let seq: i64 = r.get(1)?;
            let payload: Vec<u8> = r.get(2)?;
            let ts: i64 = r.get(3)?;
            Ok((pid_bytes, seq as u64, payload, ts))
        })?;
        let mut ops = Vec::new();
        for row in rows {
            let (pid_bytes, seq, payload_bytes, timestamp_ms) = row?;
            let Some(origin_peer_id) = PeerId::from_slice(&pid_bytes) else {
                continue;
            };
            let remote_seq = remote_watermarks.get(&origin_peer_id).copied().unwrap_or(0);
            if seq > remote_seq {
                let payload: CrdtOpPayload = postcard::from_bytes(&payload_bytes)?;
                ops.push(CrdtOp {
                    origin_peer_id,
                    seq,
                    payload,
                    timestamp_ms,
                });
            }
        }
        Ok(ops)
    }

    // ---- Folders & Attachments ----

    pub fn upsert_folder(&self, folder: &FolderRecord) -> Result<()> {
        let policy_json = serde_json::to_string(&folder.policy)?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO folders (folder_id, name, created_by, policy_json, homedriveignore, deleted, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(folder_id) DO UPDATE SET
                name = CASE WHEN excluded.updated_at_ms >= folders.updated_at_ms THEN excluded.name ELSE folders.name END,
                policy_json = CASE WHEN excluded.updated_at_ms >= folders.updated_at_ms THEN excluded.policy_json ELSE folders.policy_json END,
                homedriveignore = CASE WHEN excluded.updated_at_ms >= folders.updated_at_ms THEN excluded.homedriveignore ELSE folders.homedriveignore END,
                deleted = CASE WHEN excluded.updated_at_ms >= folders.updated_at_ms THEN excluded.deleted ELSE folders.deleted END,
                updated_at_ms = MAX(folders.updated_at_ms, excluded.updated_at_ms)",
            params![
                folder.folder_id.to_string(),
                folder.name,
                folder.created_by.as_bytes().as_slice(),
                policy_json,
                folder.homedriveignore,
                folder.deleted as i32,
                folder.updated_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn get_folder(&self, folder_id: FolderId) -> Result<Option<FolderRecord>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT folder_id, name, created_by, policy_json, homedriveignore, deleted, updated_at_ms
             FROM folders WHERE folder_id = ?1",
            params![folder_id.to_string()],
            row_to_folder,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_folders(&self) -> Result<Vec<FolderRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT folder_id, name, created_by, policy_json, homedriveignore, deleted, updated_at_ms
             FROM folders WHERE deleted = 0 ORDER BY name ASC",
        )?;
        let rows = stmt.query_map([], row_to_folder)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn upsert_attachment(&self, att: &LocalAttachment) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO local_attachments (folder_id, local_path, mode, paused, last_scan_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(folder_id) DO UPDATE SET
                local_path = excluded.local_path,
                mode = excluded.mode,
                paused = excluded.paused,
                last_scan_ms = excluded.last_scan_ms",
            params![
                att.folder_id.to_string(),
                att.local_path,
                att.mode.as_str(),
                att.paused as i32,
                att.last_scan_ms,
            ],
        )?;
        Ok(())
    }

    pub fn remove_attachment(&self, folder_id: FolderId) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM local_attachments WHERE folder_id = ?1",
            params![folder_id.to_string()],
        )?;
        conn.execute(
            "DELETE FROM local_file_state WHERE folder_id = ?1",
            params![folder_id.to_string()],
        )?;
        Ok(())
    }

    pub fn get_attachment(&self, folder_id: FolderId) -> Result<Option<LocalAttachment>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT folder_id, local_path, mode, paused, last_scan_ms FROM local_attachments WHERE folder_id = ?1",
            params![folder_id.to_string()],
            row_to_attachment,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_attachments(&self) -> Result<Vec<LocalAttachment>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT folder_id, local_path, mode, paused, last_scan_ms FROM local_attachments",
        )?;
        let rows = stmt.query_map([], row_to_attachment)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    // ---- Files & Local File State ----

    pub fn upsert_file(&self, file: &FileManifest) -> Result<()> {
        let version_json = serde_json::to_string(&file.version)?;
        let chunks_json = serde_json::to_string(&file.chunks)?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO files (folder_id, rel_path, version_json, content_hash, size, chunks_json, mtime_ms, executable, deleted, updated_by, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(folder_id, rel_path) DO UPDATE SET
                version_json = excluded.version_json,
                content_hash = excluded.content_hash,
                size = excluded.size,
                chunks_json = excluded.chunks_json,
                mtime_ms = excluded.mtime_ms,
                executable = excluded.executable,
                deleted = excluded.deleted,
                updated_by = excluded.updated_by,
                updated_at_ms = excluded.updated_at_ms",
            params![
                file.folder_id.to_string(),
                file.rel_path,
                version_json,
                file.content_hash.as_bytes().as_slice(),
                file.size as i64,
                chunks_json,
                file.mtime_ms,
                file.executable as i32,
                file.deleted as i32,
                file.updated_by.as_bytes().as_slice(),
                file.updated_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn get_file(&self, folder_id: FolderId, rel_path: &str) -> Result<Option<FileManifest>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT folder_id, rel_path, version_json, content_hash, size, chunks_json, mtime_ms, executable, deleted, updated_by, updated_at_ms
             FROM files WHERE folder_id = ?1 AND rel_path = ?2",
            params![folder_id.to_string(), rel_path],
            row_to_file,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_files_in_folder(&self, folder_id: FolderId, include_deleted: bool) -> Result<Vec<FileManifest>> {
        let conn = self.conn.lock().unwrap();
        let sql = if include_deleted {
            "SELECT folder_id, rel_path, version_json, content_hash, size, chunks_json, mtime_ms, executable, deleted, updated_by, updated_at_ms
             FROM files WHERE folder_id = ?1 ORDER BY rel_path ASC"
        } else {
            "SELECT folder_id, rel_path, version_json, content_hash, size, chunks_json, mtime_ms, executable, deleted, updated_by, updated_at_ms
             FROM files WHERE folder_id = ?1 AND deleted = 0 ORDER BY rel_path ASC"
        };
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map(params![folder_id.to_string()], row_to_file)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn list_all_active_files(&self) -> Result<Vec<FileManifest>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT folder_id, rel_path, version_json, content_hash, size, chunks_json, mtime_ms, executable, deleted, updated_by, updated_at_ms
             FROM files WHERE deleted = 0",
        )?;
        let rows = stmt.query_map([], row_to_file)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn upsert_local_file_state(&self, st: &LocalFileState) -> Result<()> {
        let synced_version_json = serde_json::to_string(&st.synced_version)?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO local_file_state (folder_id, rel_path, synced_version_json, local_hash, local_mtime_ms, local_size)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(folder_id, rel_path) DO UPDATE SET
                synced_version_json = excluded.synced_version_json,
                local_hash = excluded.local_hash,
                local_mtime_ms = excluded.local_mtime_ms,
                local_size = excluded.local_size",
            params![
                st.folder_id.to_string(),
                st.rel_path,
                synced_version_json,
                st.local_hash.as_bytes().as_slice(),
                st.local_mtime_ms,
                st.local_size as i64,
            ],
        )?;
        Ok(())
    }

    pub fn delete_local_file_state(&self, folder_id: FolderId, rel_path: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM local_file_state WHERE folder_id = ?1 AND rel_path = ?2",
            params![folder_id.to_string(), rel_path],
        )?;
        Ok(())
    }

    pub fn get_local_file_state(&self, folder_id: FolderId, rel_path: &str) -> Result<Option<LocalFileState>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT folder_id, rel_path, synced_version_json, local_hash, local_mtime_ms, local_size
             FROM local_file_state WHERE folder_id = ?1 AND rel_path = ?2",
            params![folder_id.to_string(), rel_path],
            row_to_local_file_state,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_local_file_states(&self, folder_id: FolderId) -> Result<Vec<LocalFileState>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT folder_id, rel_path, synced_version_json, local_hash, local_mtime_ms, local_size
             FROM local_file_state WHERE folder_id = ?1",
        )?;
        let rows = stmt.query_map(params![folder_id.to_string()], row_to_local_file_state)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    // ---- File Versions & Trash ----

    pub fn insert_file_version(
        &self,
        folder_id: FolderId,
        rel_path: &str,
        content_hash: ChunkHash,
        size: u64,
        chunks: &[ChunkRef],
        reason: VersionReason,
    ) -> Result<i64> {
        let chunks_json = serde_json::to_string(chunks)?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO file_versions (folder_id, rel_path, content_hash, size, chunks_json, replaced_at_ms, reason)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                folder_id.to_string(),
                rel_path,
                content_hash.as_bytes().as_slice(),
                size as i64,
                chunks_json,
                now_ms(),
                reason.as_str(),
            ],
        )?;
        Ok(conn.last_insert_rowid())
    }

    pub fn get_file_version(&self, id: i64) -> Result<Option<FileVersionEntry>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT id, folder_id, rel_path, content_hash, size, chunks_json, replaced_at_ms, reason
             FROM file_versions WHERE id = ?1",
            params![id],
            row_to_file_version,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_file_versions(
        &self,
        folder_id: Option<FolderId>,
        reason_filter: Option<VersionReason>,
    ) -> Result<Vec<FileVersionEntry>> {
        let conn = self.conn.lock().unwrap();
        let mut sql = String::from(
            "SELECT id, folder_id, rel_path, content_hash, size, chunks_json, replaced_at_ms, reason FROM file_versions WHERE 1=1",
        );
        let mut args: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(fid) = folder_id {
            sql.push_str(" AND folder_id = ?");
            args.push(rusqlite::types::Value::Text(fid.to_string()));
        }
        if let Some(reason) = reason_filter {
            sql.push_str(" AND reason = ?");
            args.push(rusqlite::types::Value::Text(reason.as_str().to_string()));
        }
        sql.push_str(" ORDER BY replaced_at_ms DESC");

        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args), row_to_file_version)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn delete_file_version(&self, id: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute("DELETE FROM file_versions WHERE id = ?1", params![id])?;
        Ok(())
    }

    pub fn delete_all_trash(&self) -> Result<usize> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute("DELETE FROM file_versions WHERE reason = 'delete'", [])?;
        Ok(n)
    }

    // ---- Conflicts ----

    pub fn insert_conflict(&self, c: &ConflictRecord) -> Result<()> {
        let local_v = serde_json::to_string(&c.local_version)?;
        let remote_v = serde_json::to_string(&c.remote_version)?;
        let remote_chunks = serde_json::to_string(&c.remote_chunks)?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO conflicts (
                id, folder_id, rel_path, local_hash, local_size, local_mtime_ms, local_version_json,
                remote_hash, remote_size, remote_mtime_ms, remote_version_json, remote_chunks_json,
                remote_peer_id, remote_deleted, kind, created_at_ms, resolved
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
            params![
                c.id.to_string(),
                c.folder_id.to_string(),
                c.rel_path,
                c.local_hash.as_bytes().as_slice(),
                c.local_size as i64,
                c.local_mtime_ms,
                local_v,
                c.remote_hash.as_bytes().as_slice(),
                c.remote_size as i64,
                c.remote_mtime_ms,
                remote_v,
                remote_chunks,
                c.remote_peer_id.as_bytes().as_slice(),
                c.remote_deleted as i32,
                c.kind.as_str(),
                c.created_at_ms,
                c.resolved as i32,
            ],
        )?;
        Ok(())
    }

    pub fn get_conflict(&self, id: Uuid) -> Result<Option<ConflictRecord>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT id, folder_id, rel_path, local_hash, local_size, local_mtime_ms, local_version_json,
                    remote_hash, remote_size, remote_mtime_ms, remote_version_json, remote_chunks_json,
                    remote_peer_id, remote_deleted, kind, created_at_ms, resolved
             FROM conflicts WHERE id = ?1",
            params![id.to_string()],
            row_to_conflict,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_unresolved_conflicts(&self) -> Result<Vec<ConflictRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, folder_id, rel_path, local_hash, local_size, local_mtime_ms, local_version_json,
                    remote_hash, remote_size, remote_mtime_ms, remote_version_json, remote_chunks_json,
                    remote_peer_id, remote_deleted, kind, created_at_ms, resolved
             FROM conflicts WHERE resolved = 0 ORDER BY created_at_ms DESC",
        )?;
        let rows = stmt.query_map([], row_to_conflict)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn mark_conflict_resolved(&self, id: Uuid) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE conflicts SET resolved = 1 WHERE id = ?1",
            params![id.to_string()],
        )?;
        Ok(())
    }

    // ---- Chunk Holders & Local Blobs ----

    pub fn upsert_chunk_holding(&self, h: &ChunkHolding) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO chunk_holders (chunk_hash, peer_id, storage_kind, size, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(chunk_hash, peer_id, storage_kind) DO UPDATE SET
                size = excluded.size,
                updated_at_ms = MAX(chunk_holders.updated_at_ms, excluded.updated_at_ms)",
            params![
                h.chunk_hash.as_bytes().as_slice(),
                h.peer_id.as_bytes().as_slice(),
                h.storage_kind.as_str(),
                h.size as i64,
                h.updated_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn remove_chunk_holding(
        &self,
        chunk_hash: &ChunkHash,
        peer_id: &PeerId,
        storage_kind: StorageKind,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM chunk_holders WHERE chunk_hash = ?1 AND peer_id = ?2 AND storage_kind = ?3",
            params![
                chunk_hash.as_bytes().as_slice(),
                peer_id.as_bytes().as_slice(),
                storage_kind.as_str(),
            ],
        )?;
        Ok(())
    }

    pub fn replace_peer_holdings(
        &self,
        peer_id: &PeerId,
        storage_kind: StorageKind,
        holdings: &[(ChunkHash, u32)],
    ) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM chunk_holders WHERE peer_id = ?1 AND storage_kind = ?2",
            params![peer_id.as_bytes().as_slice(), storage_kind.as_str()],
        )?;
        let ts = now_ms();
        {
            let mut stmt = tx.prepare(
                "INSERT OR REPLACE INTO chunk_holders (chunk_hash, peer_id, storage_kind, size, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for (hash, size) in holdings {
                stmt.execute(params![
                    hash.as_bytes().as_slice(),
                    peer_id.as_bytes().as_slice(),
                    storage_kind.as_str(),
                    *size as i64,
                    ts,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_holders_for_chunk(&self, chunk_hash: &ChunkHash) -> Result<Vec<ChunkHolding>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT ch.chunk_hash, ch.peer_id, ch.storage_kind, ch.size, ch.updated_at_ms
             FROM chunk_holders ch
             LEFT JOIN peers p ON p.peer_id = ch.peer_id
             WHERE ch.chunk_hash = ?1 AND COALESCE(p.evicted, 0) = 0",
        )?;
        let rows = stmt.query_map(params![chunk_hash.as_bytes().as_slice()], row_to_holding)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn list_all_holdings(&self) -> Result<Vec<ChunkHolding>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT ch.chunk_hash, ch.peer_id, ch.storage_kind, ch.size, ch.updated_at_ms
             FROM chunk_holders ch
             LEFT JOIN peers p ON p.peer_id = ch.peer_id
             WHERE COALESCE(p.evicted, 0) = 0",
        )?;
        let rows = stmt.query_map([], row_to_holding)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn list_peer_holdings(&self, peer_id: &PeerId) -> Result<Vec<ChunkHolding>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT chunk_hash, peer_id, storage_kind, size, updated_at_ms
             FROM chunk_holders WHERE peer_id = ?1",
        )?;
        let rows = stmt.query_map(params![peer_id.as_bytes().as_slice()], row_to_holding)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn upsert_local_blob(&self, rec: &LocalBlobRecord) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO local_blobs (chunk_hash, raw_size, stored_size, compressed, last_accessed_ms, pinned_for_conflict)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(chunk_hash) DO UPDATE SET
                raw_size = excluded.raw_size,
                stored_size = excluded.stored_size,
                compressed = excluded.compressed,
                last_accessed_ms = MAX(local_blobs.last_accessed_ms, excluded.last_accessed_ms),
                pinned_for_conflict = MAX(local_blobs.pinned_for_conflict, excluded.pinned_for_conflict)",
            params![
                rec.chunk_hash.as_bytes().as_slice(),
                rec.raw_size as i64,
                rec.stored_size as i64,
                rec.compressed as i32,
                rec.last_accessed_ms,
                rec.pinned_for_conflict as i32,
            ],
        )?;
        Ok(())
    }

    pub fn set_blob_conflict_pin(&self, chunk_hash: &ChunkHash, pinned: bool) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE local_blobs SET pinned_for_conflict = ?2 WHERE chunk_hash = ?1",
            params![chunk_hash.as_bytes().as_slice(), pinned as i32],
        )?;
        Ok(())
    }

    pub fn delete_local_blob(&self, chunk_hash: &ChunkHash) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM local_blobs WHERE chunk_hash = ?1",
            params![chunk_hash.as_bytes().as_slice()],
        )?;
        Ok(())
    }

    pub fn list_local_blobs(&self) -> Result<Vec<LocalBlobRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT chunk_hash, raw_size, stored_size, compressed, last_accessed_ms, pinned_for_conflict
             FROM local_blobs ORDER BY last_accessed_ms ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            let h: Vec<u8> = r.get(0)?;
            Ok(LocalBlobRecord {
                chunk_hash: ChunkHash::from_slice(&h).unwrap_or_default(),
                raw_size: r.get::<_, i64>(1)? as u64,
                stored_size: r.get::<_, i64>(2)? as u64,
                compressed: r.get::<_, i32>(3)? != 0,
                last_accessed_ms: r.get(4)?,
                pinned_for_conflict: r.get::<_, i32>(5)? != 0,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Find a local live file containing `chunk_hash` so origin peers serve chunks directly from disk without double-storage.
    pub fn find_local_live_chunk_source(
        &self,
        chunk_hash: &ChunkHash,
    ) -> Result<Option<(String, String, u64, u32)>> {
        let attachments = self.list_attachments()?;
        for att in attachments {
            let files = self.list_files_in_folder(att.folder_id, false)?;
            for f in files {
                for cref in &f.chunks {
                    if cref.hash == *chunk_hash {
                        return Ok(Some((att.local_path.clone(), f.rel_path.clone(), cref.offset, cref.length)));
                    }
                }
            }
        }
        Ok(None)
    }

    /// Collect all chunk hashes referenced by unresolved conflicts.
    pub fn conflict_referenced_chunks(&self) -> Result<HashSet<ChunkHash>> {
        let conflicts = self.list_unresolved_conflicts()?;
        let mut set = HashSet::new();
        for c in conflicts {
            for ch in c.remote_chunks {
                set.insert(ch.hash);
            }
        }
        Ok(set)
    }

    // ---- Trusted Networks ----

    pub fn trust_network(&self, net: &TrustedNetworkRecord) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO trusted_networks (fingerprint, label, ssid, gateway_mac, subnet_cidr, trusted_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(fingerprint) DO UPDATE SET
                label = excluded.label,
                ssid = excluded.ssid,
                gateway_mac = excluded.gateway_mac,
                subnet_cidr = excluded.subnet_cidr",
            params![
                net.fingerprint,
                net.label,
                net.ssid,
                net.gateway_mac,
                net.subnet_cidr,
                net.trusted_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn untrust_network(&self, fingerprint: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM trusted_networks WHERE fingerprint = ?1",
            params![fingerprint],
        )?;
        Ok(())
    }

    pub fn get_trusted_network(&self, fingerprint: &str) -> Result<Option<TrustedNetworkRecord>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT fingerprint, label, ssid, gateway_mac, subnet_cidr, trusted_at_ms
             FROM trusted_networks WHERE fingerprint = ?1",
            params![fingerprint],
            row_to_trusted_network,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_trusted_networks(&self) -> Result<Vec<TrustedNetworkRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT fingerprint, label, ssid, gateway_mac, subnet_cidr, trusted_at_ms
             FROM trusted_networks ORDER BY trusted_at_ms DESC",
        )?;
        let rows = stmt.query_map([], row_to_trusted_network)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }
}

fn row_to_peer(r: &rusqlite::Row<'_>) -> rusqlite::Result<PeerRecord> {
    let pid: Vec<u8> = r.get(0)?;
    let role_s: String = r.get(2)?;
    Ok(PeerRecord {
        peer_id: PeerId::from_slice(&pid).unwrap_or_default(),
        name: r.get(1)?,
        role: NodeRole::parse(&role_s).unwrap_or(NodeRole::Peer),
        last_addr: r.get(3)?,
        last_seen_ms: r.get(4)?,
        reserved_quota_bytes: r.get::<_, i64>(5)? as u64,
        reserved_used_bytes: r.get::<_, i64>(6)? as u64,
        evicted: r.get::<_, i32>(7)? != 0,
        evicted_at_ms: r.get(8)?,
    })
}

fn row_to_folder(r: &rusqlite::Row<'_>) -> rusqlite::Result<FolderRecord> {
    let id_s: String = r.get(0)?;
    let created_by: Vec<u8> = r.get(2)?;
    let policy_s: String = r.get(3)?;
    Ok(FolderRecord {
        folder_id: Uuid::parse_str(&id_s).unwrap_or_else(|_| Uuid::nil()),
        name: r.get(1)?,
        created_by: PeerId::from_slice(&created_by).unwrap_or_default(),
        policy: serde_json::from_str::<FolderPolicy>(&policy_s).unwrap_or_default(),
        homedriveignore: r.get(4)?,
        deleted: r.get::<_, i32>(5)? != 0,
        updated_at_ms: r.get(6)?,
    })
}

fn row_to_attachment(r: &rusqlite::Row<'_>) -> rusqlite::Result<LocalAttachment> {
    let id_s: String = r.get(0)?;
    let mode_s: String = r.get(2)?;
    Ok(LocalAttachment {
        folder_id: Uuid::parse_str(&id_s).unwrap_or_else(|_| Uuid::nil()),
        local_path: r.get(1)?,
        mode: AttachmentMode::parse(&mode_s).unwrap_or(AttachmentMode::TwoWaySync),
        paused: r.get::<_, i32>(3)? != 0,
        last_scan_ms: r.get(4)?,
    })
}

fn row_to_file(r: &rusqlite::Row<'_>) -> rusqlite::Result<FileManifest> {
    let id_s: String = r.get(0)?;
    let ver_s: String = r.get(2)?;
    let hash_b: Vec<u8> = r.get(3)?;
    let chunks_s: String = r.get(5)?;
    let updated_by: Vec<u8> = r.get(9)?;
    Ok(FileManifest {
        folder_id: Uuid::parse_str(&id_s).unwrap_or_else(|_| Uuid::nil()),
        rel_path: r.get(1)?,
        version: serde_json::from_str::<VersionVector>(&ver_s).unwrap_or_default(),
        content_hash: ChunkHash::from_slice(&hash_b).unwrap_or_default(),
        size: r.get::<_, i64>(4)? as u64,
        chunks: serde_json::from_str::<Vec<ChunkRef>>(&chunks_s).unwrap_or_default(),
        mtime_ms: r.get(6)?,
        executable: r.get::<_, i32>(7)? != 0,
        deleted: r.get::<_, i32>(8)? != 0,
        updated_by: PeerId::from_slice(&updated_by).unwrap_or_default(),
        updated_at_ms: r.get(10)?,
    })
}

fn row_to_local_file_state(r: &rusqlite::Row<'_>) -> rusqlite::Result<LocalFileState> {
    let id_s: String = r.get(0)?;
    let ver_s: String = r.get(2)?;
    let hash_b: Vec<u8> = r.get(3)?;
    Ok(LocalFileState {
        folder_id: Uuid::parse_str(&id_s).unwrap_or_else(|_| Uuid::nil()),
        rel_path: r.get(1)?,
        synced_version: serde_json::from_str::<VersionVector>(&ver_s).unwrap_or_default(),
        local_hash: ChunkHash::from_slice(&hash_b).unwrap_or_default(),
        local_mtime_ms: r.get(4)?,
        local_size: r.get::<_, i64>(5)? as u64,
    })
}

fn row_to_file_version(r: &rusqlite::Row<'_>) -> rusqlite::Result<FileVersionEntry> {
    let id_s: String = r.get(1)?;
    let hash_b: Vec<u8> = r.get(3)?;
    let chunks_s: String = r.get(5)?;
    let reason_s: String = r.get(7)?;
    Ok(FileVersionEntry {
        id: r.get(0)?,
        folder_id: Uuid::parse_str(&id_s).unwrap_or_else(|_| Uuid::nil()),
        rel_path: r.get(2)?,
        content_hash: ChunkHash::from_slice(&hash_b).unwrap_or_default(),
        size: r.get::<_, i64>(4)? as u64,
        chunks: serde_json::from_str::<Vec<ChunkRef>>(&chunks_s).unwrap_or_default(),
        replaced_at_ms: r.get(6)?,
        reason: VersionReason::parse(&reason_s).unwrap_or(VersionReason::Edit),
    })
}

fn row_to_conflict(r: &rusqlite::Row<'_>) -> rusqlite::Result<ConflictRecord> {
    let id_s: String = r.get(0)?;
    let fid_s: String = r.get(1)?;
    let lhash: Vec<u8> = r.get(3)?;
    let lver: String = r.get(6)?;
    let rhash: Vec<u8> = r.get(7)?;
    let rver: String = r.get(10)?;
    let rchunks: String = r.get(11)?;
    let rpeer: Vec<u8> = r.get(12)?;
    let kind_s: String = r.get(14)?;
    Ok(ConflictRecord {
        id: Uuid::parse_str(&id_s).unwrap_or_else(|_| Uuid::nil()),
        folder_id: Uuid::parse_str(&fid_s).unwrap_or_else(|_| Uuid::nil()),
        rel_path: r.get(2)?,
        local_hash: ChunkHash::from_slice(&lhash).unwrap_or_default(),
        local_size: r.get::<_, i64>(4)? as u64,
        local_mtime_ms: r.get(5)?,
        local_version: serde_json::from_str(&lver).unwrap_or_default(),
        remote_hash: ChunkHash::from_slice(&rhash).unwrap_or_default(),
        remote_size: r.get::<_, i64>(8)? as u64,
        remote_mtime_ms: r.get(9)?,
        remote_version: serde_json::from_str(&rver).unwrap_or_default(),
        remote_chunks: serde_json::from_str(&rchunks).unwrap_or_default(),
        remote_peer_id: PeerId::from_slice(&rpeer).unwrap_or_default(),
        remote_deleted: r.get::<_, i32>(13)? != 0,
        kind: ConflictKind::parse(&kind_s).unwrap_or(ConflictKind::ConcurrentEdit),
        created_at_ms: r.get(15)?,
        resolved: r.get::<_, i32>(16)? != 0,
    })
}

fn row_to_holding(r: &rusqlite::Row<'_>) -> rusqlite::Result<ChunkHolding> {
    let ch: Vec<u8> = r.get(0)?;
    let pid: Vec<u8> = r.get(1)?;
    let kind_s: String = r.get(2)?;
    Ok(ChunkHolding {
        chunk_hash: ChunkHash::from_slice(&ch).unwrap_or_default(),
        peer_id: PeerId::from_slice(&pid).unwrap_or_default(),
        storage_kind: StorageKind::parse(&kind_s).unwrap_or(StorageKind::Backup),
        size: r.get::<_, i64>(3)? as u32,
        updated_at_ms: r.get(4)?,
    })
}

fn row_to_trusted_network(r: &rusqlite::Row<'_>) -> rusqlite::Result<TrustedNetworkRecord> {
    Ok(TrustedNetworkRecord {
        fingerprint: r.get(0)?,
        label: r.get(1)?,
        ssid: r.get(2)?,
        gateway_mac: r.get(3)?,
        subnet_cidr: r.get(4)?,
        trusted_at_ms: r.get(5)?,
    })
}

#[allow(dead_code)]
fn _ensure_error_import(_: HomeDriveError) {}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(n: u8) -> PeerId {
        let mut b = [0u8; 32];
        b[0] = n;
        PeerId(b)
    }

    #[test]
    fn catalog_crud_and_crdt_watermarks() {
        let db = CatalogDb::open_in_memory().unwrap();
        let p1 = peer(1);
        let p2 = peer(2);

        db.upsert_peer(&PeerRecord {
            peer_id: p1,
            name: "desktop".into(),
            role: NodeRole::Peer,
            last_addr: Some("192.168.1.10:22000".into()),
            last_seen_ms: 1000,
            reserved_quota_bytes: 10_000,
            reserved_used_bytes: 500,
            evicted: false,
            evicted_at_ms: None,
        })
        .unwrap();

        let fid = Uuid::new_v4();
        let folder = FolderRecord {
            folder_id: fid,
            name: "Photos".into(),
            created_by: p1,
            policy: FolderPolicy::default(),
            homedriveignore: "!.env\n".into(),
            deleted: false,
            updated_at_ms: 1000,
        };
        db.upsert_folder(&folder).unwrap();
        assert_eq!(db.list_folders().unwrap().len(), 1);

        let op1 = CrdtOp {
            origin_peer_id: p1,
            seq: 1,
            payload: CrdtOpPayload::FolderUpsert(folder),
            timestamp_ms: 1000,
        };
        assert!(db.record_crdt_op(&op1).unwrap());
        assert!(!db.record_crdt_op(&op1).unwrap()); // idempotent

        let wm = db.get_watermarks().unwrap();
        assert_eq!(wm.get(&p1), Some(&1));

        let delta = db.ops_since_watermarks(&BTreeMap::new()).unwrap();
        assert_eq!(delta.len(), 1);

        // Evicting a peer clears its chunk holdings
        let h = ChunkHash([7u8; 32]);
        db.upsert_chunk_holding(&ChunkHolding {
            chunk_hash: h,
            peer_id: p2,
            storage_kind: StorageKind::Backup,
            size: 1024,
            updated_at_ms: 1000,
        })
        .unwrap();
        assert_eq!(db.list_holders_for_chunk(&h).unwrap().len(), 1);
        db.mark_peer_evicted(&p2, 2000).unwrap();
        assert!(db.is_peer_evicted(&p2).unwrap());
        assert_eq!(db.list_holders_for_chunk(&h).unwrap().len(), 0);
    }
}
