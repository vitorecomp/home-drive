use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use uuid::Uuid;

/// 32-byte Ed25519 public key identifying a node in the cluster.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Default)]
pub struct PeerId(pub [u8; 32]);

/// 32-byte BLAKE3 content hash for a chunk or complete file.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Default)]
pub struct ChunkHash(pub [u8; 32]);

/// Logical folder identifier shared across the cluster catalog.
pub type FolderId = Uuid;

macro_rules! impl_hex_32 {
    ($ty:ident) => {
        impl $ty {
            pub fn as_bytes(&self) -> &[u8; 32] {
                &self.0
            }

            pub fn to_hex(&self) -> String {
                hex::encode(self.0)
            }

            pub fn short_hex(&self) -> String {
                hex::encode(&self.0[..4])
            }

            pub fn from_hex(s: &str) -> Result<Self, hex::FromHexError> {
                let bytes = hex::decode(s)?;
                if bytes.len() != 32 {
                    return Err(hex::FromHexError::InvalidStringLength);
                }
                let mut arr = [0u8; 32];
                arr.copy_from_slice(&bytes);
                Ok(Self(arr))
            }

            pub fn from_slice(slice: &[u8]) -> Option<Self> {
                if slice.len() != 32 {
                    return None;
                }
                let mut arr = [0u8; 32];
                arr.copy_from_slice(slice);
                Some(Self(arr))
            }
        }

        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.to_hex())
            }
        }

        impl fmt::Debug for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", stringify!($ty), self.short_hex())
            }
        }

        impl FromStr for $ty {
            type Err = hex::FromHexError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Self::from_hex(s)
            }
        }

        impl Serialize for $ty {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                if serializer.is_human_readable() {
                    serializer.serialize_str(&self.to_hex())
                } else {
                    serializer.serialize_bytes(&self.0)
                }
            }
        }

        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                if deserializer.is_human_readable() {
                    let s = String::deserialize(deserializer)?;
                    Self::from_hex(&s).map_err(de::Error::custom)
                } else {
                    struct BytesVisitor;
                    impl<'de> de::Visitor<'de> for BytesVisitor {
                        type Value = $ty;
                        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                            f.write_str("32 bytes")
                        }
                        fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                            $ty::from_slice(v).ok_or_else(|| E::invalid_length(v.len(), &self))
                        }
                        fn visit_seq<A: de::SeqAccess<'de>>(
                            self,
                            mut seq: A,
                        ) -> Result<Self::Value, A::Error> {
                            let mut arr = [0u8; 32];
                            for (i, slot) in arr.iter_mut().enumerate() {
                                *slot = seq
                                    .next_element()?
                                    .ok_or_else(|| de::Error::invalid_length(i, &self))?;
                            }
                            Ok($ty(arr))
                        }
                    }
                    deserializer.deserialize_bytes(BytesVisitor)
                }
            }
        }
    };
}

impl_hex_32!(PeerId);
impl_hex_32!(ChunkHash);

#[derive(Copy, Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NodeRole {
    Peer,
    Server,
}

impl NodeRole {
    pub fn as_str(&self) -> &'static str {
        match self {
            NodeRole::Peer => "peer",
            NodeRole::Server => "server",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "peer" => Some(NodeRole::Peer),
            "server" => Some(NodeRole::Server),
            _ => None,
        }
    }
}

#[derive(Copy, Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentMode {
    TwoWaySync,
    ReadOnlyMirror,
}

impl AttachmentMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            AttachmentMode::TwoWaySync => "two_way_sync",
            AttachmentMode::ReadOnlyMirror => "read_only_mirror",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "two_way_sync" => Some(AttachmentMode::TwoWaySync),
            "read_only_mirror" => Some(AttachmentMode::ReadOnlyMirror),
            _ => None,
        }
    }
}

#[derive(Copy, Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StorageKind {
    Live,
    Backup,
}

impl StorageKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            StorageKind::Live => "live",
            StorageKind::Backup => "backup",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "live" => Some(StorageKind::Live),
            "backup" => Some(StorageKind::Backup),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FolderPolicy {
    pub replication_factor: u8,
    pub pin_on_server: bool,
    pub trash_retention_days: u32,
    pub max_versions: u32,
    pub version_retention_days: u32,
}

impl Default for FolderPolicy {
    fn default() -> Self {
        Self {
            replication_factor: 2,
            pin_on_server: false,
            trash_retention_days: 30,
            max_versions: 10,
            version_retention_days: 30,
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CausalOrder {
    Equal,
    LocalAhead,
    RemoteAhead,
    Concurrent,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct VersionVector(pub BTreeMap<PeerId, u64>);

impl VersionVector {
    pub fn new() -> Self {
        Self(BTreeMap::new())
    }

    pub fn get(&self, peer: &PeerId) -> u64 {
        self.0.get(peer).copied().unwrap_or(0)
    }

    pub fn increment(&mut self, peer: PeerId) -> u64 {
        let entry = self.0.entry(peer).or_insert(0);
        *entry += 1;
        *entry
    }

    pub fn merge(&self, other: &VersionVector) -> VersionVector {
        let mut merged = self.0.clone();
        for (&peer, &seq) in &other.0 {
            let slot = merged.entry(peer).or_insert(0);
            if seq > *slot {
                *slot = seq;
            }
        }
        VersionVector(merged)
    }

    pub fn compare(&self, remote: &VersionVector) -> CausalOrder {
        let mut local_gt = false;
        let mut remote_gt = false;

        for (peer, &l_seq) in &self.0 {
            let r_seq = remote.get(peer);
            match l_seq.cmp(&r_seq) {
                Ordering::Greater => local_gt = true,
                Ordering::Less => remote_gt = true,
                Ordering::Equal => {}
            }
        }

        for (peer, &r_seq) in &remote.0 {
            if !self.0.contains_key(peer) && r_seq > 0 {
                remote_gt = true;
            }
        }

        match (local_gt, remote_gt) {
            (false, false) => CausalOrder::Equal,
            (true, false) => CausalOrder::LocalAhead,
            (false, true) => CausalOrder::RemoteAhead,
            (true, true) => CausalOrder::Concurrent,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.0.values().all(|&v| v == 0)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChunkRef {
    pub hash: ChunkHash,
    pub offset: u64,
    pub length: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileManifest {
    pub folder_id: FolderId,
    pub rel_path: String,
    pub version: VersionVector,
    pub content_hash: ChunkHash,
    pub size: u64,
    pub chunks: Vec<ChunkRef>,
    pub mtime_ms: i64,
    pub executable: bool,
    pub deleted: bool,
    pub updated_by: PeerId,
    pub updated_at_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FolderRecord {
    pub folder_id: FolderId,
    pub name: String,
    pub created_by: PeerId,
    pub policy: FolderPolicy,
    pub homedriveignore: String,
    pub deleted: bool,
    pub updated_at_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalAttachment {
    pub folder_id: FolderId,
    pub local_path: String,
    pub mode: AttachmentMode,
    pub paused: bool,
    pub last_scan_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalFileState {
    pub folder_id: FolderId,
    pub rel_path: String,
    pub synced_version: VersionVector,
    pub local_hash: ChunkHash,
    pub local_mtime_ms: i64,
    pub local_size: u64,
}

#[derive(Copy, Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConflictKind {
    ConcurrentEdit,
    PreexistingMismatch,
    EditVsDelete,
    CaseCollision,
}

impl ConflictKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            ConflictKind::ConcurrentEdit => "concurrent_edit",
            ConflictKind::PreexistingMismatch => "preexisting_mismatch",
            ConflictKind::EditVsDelete => "edit_vs_delete",
            ConflictKind::CaseCollision => "case_collision",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "concurrent_edit" => Some(ConflictKind::ConcurrentEdit),
            "preexisting_mismatch" => Some(ConflictKind::PreexistingMismatch),
            "edit_vs_delete" => Some(ConflictKind::EditVsDelete),
            "case_collision" => Some(ConflictKind::CaseCollision),
            _ => None,
        }
    }
}

#[derive(Copy, Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConflictResolution {
    KeepLocal,
    TakeRemote,
    KeepBoth,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConflictRecord {
    pub id: Uuid,
    pub folder_id: FolderId,
    pub rel_path: String,
    pub local_hash: ChunkHash,
    pub local_size: u64,
    pub local_mtime_ms: i64,
    pub local_version: VersionVector,
    pub remote_hash: ChunkHash,
    pub remote_size: u64,
    pub remote_mtime_ms: i64,
    pub remote_version: VersionVector,
    pub remote_chunks: Vec<ChunkRef>,
    pub remote_peer_id: PeerId,
    pub remote_deleted: bool,
    pub kind: ConflictKind,
    pub created_at_ms: i64,
    pub resolved: bool,
}

#[derive(Copy, Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VersionReason {
    Edit,
    Delete,
    ConflictReplaced,
}

impl VersionReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            VersionReason::Edit => "edit",
            VersionReason::Delete => "delete",
            VersionReason::ConflictReplaced => "conflict_replaced",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "edit" => Some(VersionReason::Edit),
            "delete" => Some(VersionReason::Delete),
            "conflict_replaced" => Some(VersionReason::ConflictReplaced),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileVersionEntry {
    pub id: i64,
    pub folder_id: FolderId,
    pub rel_path: String,
    pub content_hash: ChunkHash,
    pub size: u64,
    pub chunks: Vec<ChunkRef>,
    pub replaced_at_ms: i64,
    pub reason: VersionReason,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PeerRecord {
    pub peer_id: PeerId,
    pub name: String,
    pub role: NodeRole,
    pub last_addr: Option<String>,
    pub last_seen_ms: i64,
    pub reserved_quota_bytes: u64,
    pub reserved_used_bytes: u64,
    pub evicted: bool,
    pub evicted_at_ms: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChunkHolding {
    pub chunk_hash: ChunkHash,
    pub peer_id: PeerId,
    pub storage_kind: StorageKind,
    pub size: u32,
    pub updated_at_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct NetworkInfo {
    pub fingerprint: String,
    pub ssid: Option<String>,
    pub gateway_mac: String,
    pub subnet_cidr: String,
    pub interface_name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TrustedNetworkRecord {
    pub fingerprint: String,
    pub label: String,
    pub ssid: Option<String>,
    pub gateway_mac: String,
    pub subnet_cidr: String,
    pub trusted_at_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum NetworkGuardState {
    Trusted { network: NetworkInfo, label: String },
    UntrustedPaused { network: NetworkInfo },
    Offline,
}

/// Replicated CRDT operations exchanged over P2P catalog sync.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum CrdtOpPayload {
    FolderUpsert(FolderRecord),
    FilePut(FileManifest),
    PeerEvicted {
        peer_id: PeerId,
        evicted_at_ms: i64,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CrdtOp {
    pub origin_peer_id: PeerId,
    pub seq: u64,
    pub payload: CrdtOpPayload,
    pub timestamp_ms: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SyncProgressSnapshot {
    pub active_transfers: u32,
    pub bytes_transferred: u64,
    pub bytes_total: u64,
    pub speed_bps: u64,
    pub progress_pct: u8,
    pub pending_conflicts: u32,
    pub storage_full_alert: bool,
    pub paused_by_user: bool,
    pub network_trusted: bool,
    pub current_network_name: Option<String>,
    pub draining_bytes_remaining: u64,
    pub connected_peers: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EngineEvent {
    Progress(SyncProgressSnapshot),
    NetworkChanged(NetworkGuardState),
    PeerConnected { peer_id: PeerId, name: String },
    PeerDisconnected { peer_id: PeerId },
    PeerEvicted { peer_id: PeerId },
    FolderUpdated { folder_id: FolderId },
    ConflictDetected { conflict_id: Uuid, folder_id: FolderId, rel_path: String },
    ConflictResolved { conflict_id: Uuid },
    StorageAlert { message: String },
    TransferCompleted { folder_id: FolderId, rel_path: String },
}

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(n: u8) -> PeerId {
        let mut b = [0u8; 32];
        b[0] = n;
        PeerId(b)
    }

    #[test]
    fn version_vector_causal_ordering() {
        let p1 = peer(1);
        let p2 = peer(2);

        let mut a = VersionVector::new();
        let mut b = VersionVector::new();
        assert_eq!(a.compare(&b), CausalOrder::Equal);

        a.increment(p1);
        assert_eq!(a.compare(&b), CausalOrder::LocalAhead);
        assert_eq!(b.compare(&a), CausalOrder::RemoteAhead);

        b.increment(p2);
        assert_eq!(a.compare(&b), CausalOrder::Concurrent);

        let merged = a.merge(&b);
        assert_eq!(merged.get(&p1), 1);
        assert_eq!(merged.get(&p2), 1);
        assert_eq!(merged.compare(&a), CausalOrder::LocalAhead);
        assert_eq!(merged.compare(&b), CausalOrder::LocalAhead);
    }

    #[test]
    fn peer_id_and_chunk_hash_serde_roundtrip() {
        let pid = peer(42);
        let json = serde_json::to_string(&pid).unwrap();
        assert!(json.starts_with('"'));
        let decoded: PeerId = serde_json::from_str(&json).unwrap();
        assert_eq!(pid, decoded);

        let bin = postcard::to_allocvec(&pid).unwrap();
        let decoded_bin: PeerId = postcard::from_bytes(&bin).unwrap();
        assert_eq!(pid, decoded_bin);
    }
}
