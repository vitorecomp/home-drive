use crate::chunker::blake3_hash;
use crate::model::{
    now_ms, ChunkHash, ChunkHolding, CrdtOp, NetworkGuardState, NodeRole, PeerId, PeerRecord,
    StorageKind,
};
use crate::net::protocol::{
    read_frame, write_frame, ControlMsg, DataMsg, PROTOCOL_VERSION, STREAM_KIND_CONTROL,
    STREAM_KIND_DATA,
};
use crate::store::catalog_db::LocalBlobRecord;
use crate::store::{BlobStore, CatalogDb};
use crate::sync::applier::{ChunkSource, LocalChunkSource};
use crate::{init_crypto_provider, HomeDriveError, Result};
use ed25519_dalek::pkcs8::EncodePrivateKey;
use ed25519_dalek::SigningKey;
use quinn::{ClientConfig, Connection, Endpoint, ServerConfig, TransportConfig};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::DigitallySignedStruct;
use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

const ALPN_HOMEDRIVE: &[u8] = b"homedrive/1";

#[derive(Clone)]
pub struct NodeIdentity {
    pub peer_id: PeerId,
    pub cert_der: CertificateDer<'static>,
    pub key_der: Vec<u8>,
}

impl NodeIdentity {
    /// Load persisted Ed25519 identity from `<data_dir>/identity.key`, or generate a new one.
    pub fn load_or_generate(data_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(data_dir)?;
        let key_path = data_dir.join("identity.key");
        let signing_key = if key_path.is_file() {
            let bytes = std::fs::read(&key_path)?;
            if bytes.len() != 32 {
                return Err(HomeDriveError::Internal("corrupt identity.key".into()));
            }
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&bytes);
            SigningKey::from_bytes(&arr)
        } else {
            let mut rng = rand::rngs::OsRng;
            let key = SigningKey::generate(&mut rng);
            std::fs::write(&key_path, key.to_bytes())?;
            key
        };

        Self::from_signing_key(&signing_key)
    }

    pub fn generate_ephemeral() -> Result<Self> {
        let mut rng = rand::rngs::OsRng;
        let key = SigningKey::generate(&mut rng);
        Self::from_signing_key(&key)
    }

    fn from_signing_key(signing_key: &SigningKey) -> Result<Self> {
        let peer_id = PeerId(signing_key.verifying_key().to_bytes());
        let pkcs8_der = signing_key
            .to_pkcs8_der()
            .map_err(|e| HomeDriveError::Internal(format!("pkcs8 encode: {e}")))?;
        let key_der_typed = PrivateKeyDer::try_from(pkcs8_der.as_bytes().to_vec())
            .map_err(|e| HomeDriveError::Internal(format!("private key der: {e}")))?;
        let key_pair = rcgen::KeyPair::from_der_and_sign_algo(&key_der_typed, &rcgen::PKCS_ED25519)
            .map_err(|e| HomeDriveError::Internal(format!("rcgen keypair: {e}")))?;
        let params = rcgen::CertificateParams::new(vec!["homedrive.local".to_string()])
            .map_err(|e| HomeDriveError::Internal(format!("rcgen params: {e}")))?;
        let cert = params
            .self_signed(&key_pair)
            .map_err(|e| HomeDriveError::Internal(format!("rcgen self_signed: {e}")))?;

        Ok(Self {
            peer_id,
            cert_der: CertificateDer::from(cert.der().to_vec()),
            key_der: key_pair.serialize_der(),
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct TransportStats {
    pub active_transfers: u32,
    pub bytes_transferred: u64,
    pub bytes_total: u64,
    pub speed_bps: u64,
}

#[derive(Clone, Debug)]
pub enum PeerEvent {
    Connected { peer_id: PeerId, name: String, role: NodeRole },
    Disconnected { peer_id: PeerId },
    CrdtOpsReceived { from: PeerId, ops: Vec<CrdtOp> },
    HoldingsUpdated { from: PeerId },
    BackupChunkStored { chunk_hash: ChunkHash, size: u32 },
    ReplicateHint { chunk_hash: ChunkHash, size: u32, source_peer_id: PeerId },
}

#[derive(Clone)]
struct PeerSession {
    conn: Connection,
    ctrl_tx: mpsc::UnboundedSender<ControlMsg>,
    #[allow(dead_code)]
    name: String,
    #[allow(dead_code)]
    role: NodeRole,
}

struct SharedStats {
    active_transfers: AtomicU32,
    bytes_transferred: AtomicU64,
    bytes_total: AtomicU64,
    window_bytes: AtomicU64,
    speed_bps: AtomicU64,
}

impl Default for SharedStats {
    fn default() -> Self {
        Self {
            active_transfers: AtomicU32::new(0),
            bytes_transferred: AtomicU64::new(0),
            bytes_total: AtomicU64::new(0),
            window_bytes: AtomicU64::new(0),
            speed_bps: AtomicU64::new(0),
        }
    }
}

pub struct QuicTransport {
    identity: NodeIdentity,
    local_name: String,
    role: NodeRole,
    cluster_name: Arc<RwLock<String>>,
    endpoint: Endpoint,
    local_addr: SocketAddr,
    db: CatalogDb,
    blobs: Arc<BlobStore>,
    guard_rx: watch::Receiver<NetworkGuardState>,
    sessions: Arc<RwLock<HashMap<PeerId, PeerSession>>>,
    event_tx: mpsc::UnboundedSender<PeerEvent>,
    stats: Arc<SharedStats>,
}

impl QuicTransport {
    #[allow(clippy::too_many_arguments)]
    pub fn bind(
        bind_addr: SocketAddr,
        identity: NodeIdentity,
        local_name: String,
        role: NodeRole,
        cluster_name: String,
        db: CatalogDb,
        blobs: Arc<BlobStore>,
        guard_rx: watch::Receiver<NetworkGuardState>,
        event_tx: mpsc::UnboundedSender<PeerEvent>,
    ) -> Result<Arc<Self>> {
        init_crypto_provider();

        let server_config = build_server_config(&identity)?;
        let client_config = build_client_config(&identity)?;

        let mut endpoint = Endpoint::server(server_config, bind_addr)?;
        endpoint.set_default_client_config(client_config);
        let local_addr = endpoint.local_addr()?;

        let transport = Arc::new(Self {
            identity,
            local_name,
            role,
            cluster_name: Arc::new(RwLock::new(cluster_name)),
            endpoint,
            local_addr,
            db,
            blobs,
            guard_rx,
            sessions: Arc::new(RwLock::new(HashMap::new())),
            event_tx,
            stats: Arc::new(SharedStats::default()),
        });

        // Background accept loop
        let t_accept = transport.clone();
        tokio::spawn(async move {
            t_accept.accept_loop().await;
        });

        // Background network-guard enforcement loop: drop ALL connections immediately on untrusted network!
        let t_guard = transport.clone();
        let mut rx = transport.guard_rx.clone();
        tokio::spawn(async move {
            while rx.changed().await.is_ok() {
                if !matches!(*rx.borrow(), NetworkGuardState::Trusted { .. }) {
                    t_guard.disconnect_all("network untrusted or offline");
                }
            }
        });

        // Background speed estimator (1s sliding window)
        let stats_clone = transport.stats.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            loop {
                ticker.tick().await;
                let wb = stats_clone.window_bytes.swap(0, Ordering::Relaxed);
                stats_clone.speed_bps.store(wb, Ordering::Relaxed);
            }
        });

        Ok(transport)
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn peer_id(&self) -> PeerId {
        self.identity.peer_id
    }

    pub fn set_cluster_name(&self, name: String) {
        *self.cluster_name.write().unwrap() = name;
        self.disconnect_all("cluster name changed");
    }

    pub fn is_network_trusted(&self) -> bool {
        matches!(*self.guard_rx.borrow(), NetworkGuardState::Trusted { .. })
    }

    pub fn connected_peers(&self) -> Vec<PeerId> {
        self.sessions.read().unwrap().keys().copied().collect()
    }

    pub fn is_peer_connected(&self, peer_id: &PeerId) -> bool {
        self.sessions.read().unwrap().contains_key(peer_id)
    }

    pub fn stats(&self) -> TransportStats {
        TransportStats {
            active_transfers: self.stats.active_transfers.load(Ordering::Relaxed),
            bytes_transferred: self.stats.bytes_transferred.load(Ordering::Relaxed),
            bytes_total: self.stats.bytes_total.load(Ordering::Relaxed),
            speed_bps: self.stats.speed_bps.load(Ordering::Relaxed),
        }
    }

    pub fn add_planned_bytes(&self, bytes: u64) {
        self.stats.bytes_total.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn reset_progress_if_idle(&self) {
        if self.stats.active_transfers.load(Ordering::Relaxed) == 0 {
            self.stats.bytes_transferred.store(0, Ordering::Relaxed);
            self.stats.bytes_total.store(0, Ordering::Relaxed);
        }
    }

    pub fn disconnect_peer(&self, peer_id: &PeerId, reason: &str) {
        if let Some(sess) = self.sessions.write().unwrap().remove(peer_id) {
            sess.conn.close(2u32.into(), reason.as_bytes());
            let _ = self.event_tx.send(PeerEvent::Disconnected { peer_id: *peer_id });
        }
    }

    pub fn disconnect_all(&self, reason: &str) {
        let drained: Vec<(PeerId, PeerSession)> =
            self.sessions.write().unwrap().drain().collect();
        for (pid, sess) in drained {
            sess.conn.close(1u32.into(), reason.as_bytes());
            let _ = self.event_tx.send(PeerEvent::Disconnected { peer_id: pid });
        }
    }

    pub fn shutdown(&self) {
        self.disconnect_all("shutdown");
        self.endpoint.close(0u32.into(), b"shutdown");
    }

    /// Initiate an outbound P2P connection to `addr` (gated by `NetworkGuardState::Trusted`).
    pub async fn connect(self: &Arc<Self>, addr: SocketAddr) -> Result<PeerId> {
        if !self.is_network_trusted() {
            return Err(HomeDriveError::NetworkPaused(
                "refusing outbound P2P connection on untrusted network".into(),
            ));
        }

        let connecting = self
            .endpoint
            .connect(addr, "homedrive.local")
            .map_err(|e| HomeDriveError::Protocol(format!("quic connect init: {e}")))?;
        let conn = tokio::time::timeout(Duration::from_secs(5), connecting)
            .await
            .map_err(|_| HomeDriveError::Protocol("quic connect timeout".into()))?
            .map_err(|e| HomeDriveError::Protocol(format!("quic connect: {e}")))?;

        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|e| HomeDriveError::Protocol(format!("open control bi: {e}")))?;
        send.write_all(&[STREAM_KIND_CONTROL])
            .await
            .map_err(|e| HomeDriveError::Protocol(e.to_string()))?;

        let cluster_name = self.cluster_name.read().unwrap().clone();
        write_frame(
            &mut send,
            &ControlMsg::Hello {
                peer_id: self.identity.peer_id,
                name: self.local_name.clone(),
                role: self.role,
                cluster_name,
                proto_ver: PROTOCOL_VERSION,
                reserved_quota_bytes: self.blobs.quota_bytes(),
                reserved_used_bytes: self.blobs.used_bytes(),
                quic_port: self.local_addr.port(),
            },
        )
        .await?;

        let ack: ControlMsg = read_frame(&mut recv).await?;
        let ControlMsg::HelloAck {
            accepted,
            reason,
            peer_id,
            name,
            role,
            reserved_quota_bytes,
            reserved_used_bytes,
        } = ack
        else {
            return Err(HomeDriveError::Protocol("expected HelloAck".into()));
        };

        if !accepted {
            conn.close(3u32.into(), b"rejected");
            return Err(HomeDriveError::Protocol(
                reason.unwrap_or_else(|| "handshake rejected".into()),
            ));
        }
        if peer_id == self.identity.peer_id {
            conn.close(3u32.into(), b"self");
            return Err(HomeDriveError::Protocol("connected to self".into()));
        }
        if self.db.is_peer_evicted(&peer_id)? {
            conn.close(4u32.into(), b"evicted");
            return Err(HomeDriveError::PeerEvicted(peer_id.short_hex()));
        }

        self.register_session(
            peer_id,
            name,
            role,
            Some(addr.to_string()),
            reserved_quota_bytes,
            reserved_used_bytes,
            conn,
            send,
            recv,
        )?;
        Ok(peer_id)
    }

    pub fn broadcast_control(&self, msg: ControlMsg) {
        let sessions: Vec<PeerSession> = self.sessions.read().unwrap().values().cloned().collect();
        for s in sessions {
            let _ = s.ctrl_tx.send(msg.clone());
        }
    }

    pub fn send_control_to(&self, peer_id: &PeerId, msg: ControlMsg) -> bool {
        if let Some(s) = self.sessions.read().unwrap().get(peer_id) {
            s.ctrl_tx.send(msg).is_ok()
        } else {
            false
        }
    }

    pub fn broadcast_crdt_ops(&self, ops: Vec<CrdtOp>) {
        if ops.is_empty() {
            return;
        }
        self.broadcast_control(ControlMsg::CrdtDeltaBatch { ops });
    }

    pub fn broadcast_full_holdings(&self) -> Result<()> {
        let mine = self.db.list_peer_holdings(&self.identity.peer_id)?;
        let live: Vec<ChunkHolding> = mine
            .iter()
            .filter(|h| h.storage_kind == StorageKind::Live)
            .cloned()
            .collect();
        let backup: Vec<ChunkHolding> = mine
            .iter()
            .filter(|h| h.storage_kind == StorageKind::Backup)
            .cloned()
            .collect();
        self.broadcast_control(ControlMsg::HoldingsSync {
            peer_id: self.identity.peer_id,
            full_replace: true,
            storage_kind: StorageKind::Live,
            added: live,
            removed: Vec::new(),
        });
        self.broadcast_control(ControlMsg::HoldingsSync {
            peer_id: self.identity.peer_id,
            full_replace: true,
            storage_kind: StorageKind::Backup,
            added: backup,
            removed: Vec::new(),
        });
        Ok(())
    }

    pub fn broadcast_capacity_heartbeat(&self) {
        self.broadcast_control(ControlMsg::CapacityHeartbeat {
            reserved_quota_bytes: self.blobs.quota_bytes(),
            reserved_used_bytes: self.blobs.used_bytes(),
            active_transfers: self.stats.active_transfers.load(Ordering::Relaxed),
        });
    }

    /// Pull a chunk from a connected peer over a dedicated QUIC data stream and verify BLAKE3.
    pub async fn pull_chunk(&self, peer_id: PeerId, chunk_hash: ChunkHash) -> Result<Vec<u8>> {
        if !self.is_network_trusted() {
            return Err(HomeDriveError::NetworkPaused("network untrusted".into()));
        }
        let conn = {
            let guard = self.sessions.read().unwrap();
            guard
                .get(&peer_id)
                .map(|s| s.conn.clone())
                .ok_or_else(|| HomeDriveError::Protocol(format!("peer {peer_id} not connected")))?
        };

        self.stats.active_transfers.fetch_add(1, Ordering::Relaxed);
        let result = async {
            let (mut send, mut recv) = conn
                .open_bi()
                .await
                .map_err(|e| HomeDriveError::Protocol(format!("open data bi: {e}")))?;
            send.write_all(&[STREAM_KIND_DATA])
                .await
                .map_err(|e| HomeDriveError::Protocol(e.to_string()))?;
            write_frame(&mut send, &DataMsg::PullChunk { chunk_hash }).await?;
            let _ = send.finish();

            let resp: DataMsg = read_frame(&mut recv).await?;
            let DataMsg::ChunkResponse {
                found,
                chunk_hash: resp_hash,
                raw_size,
                compressed,
                payload,
            } = resp
            else {
                return Err(HomeDriveError::Protocol("unexpected data response".into()));
            };

            if !found {
                return Err(HomeDriveError::BlobNotFound(chunk_hash.to_hex()));
            }
            if resp_hash != chunk_hash {
                return Err(HomeDriveError::IntegrityMismatch {
                    expected: chunk_hash.to_hex(),
                    actual: resp_hash.to_hex(),
                });
            }

            let raw = if compressed {
                zstd::bulk::decompress(&payload, (raw_size as usize).max(1024))
                    .map_err(|e| HomeDriveError::Protocol(format!("decompress error: {e}")))?
            } else {
                payload
            };

            let actual = blake3_hash(&raw);
            if actual != chunk_hash {
                return Err(HomeDriveError::IntegrityMismatch {
                    expected: chunk_hash.to_hex(),
                    actual: actual.to_hex(),
                });
            }

            self.stats
                .bytes_transferred
                .fetch_add(raw.len() as u64, Ordering::Relaxed);
            self.stats
                .window_bytes
                .fetch_add(raw.len() as u64, Ordering::Relaxed);
            Ok(raw)
        }
        .await;
        self.stats.active_transfers.fetch_sub(1, Ordering::Relaxed);
        result
    }

    /// Push a backup chunk to a target peer's reserved space (or server) and wait for verified PushAck.
    pub async fn push_backup_chunk(
        &self,
        peer_id: PeerId,
        chunk_hash: ChunkHash,
        raw: &[u8],
        is_drain: bool,
    ) -> Result<()> {
        if !self.is_network_trusted() {
            return Err(HomeDriveError::NetworkPaused("network untrusted".into()));
        }
        let conn = {
            let guard = self.sessions.read().unwrap();
            guard
                .get(&peer_id)
                .map(|s| s.conn.clone())
                .ok_or_else(|| HomeDriveError::Protocol(format!("peer {peer_id} not connected")))?
        };

        self.stats.active_transfers.fetch_add(1, Ordering::Relaxed);
        let result = async {
            let (mut send, mut recv) = conn
                .open_bi()
                .await
                .map_err(|e| HomeDriveError::Protocol(format!("open push bi: {e}")))?;
            send.write_all(&[STREAM_KIND_DATA])
                .await
                .map_err(|e| HomeDriveError::Protocol(e.to_string()))?;

            let (compressed, payload) = if raw.len() >= 128 {
                match zstd::bulk::compress(raw, 3) {
                    Ok(c) if c.len() * 100 < raw.len() * 95 => (true, c),
                    _ => (false, raw.to_vec()),
                }
            } else {
                (false, raw.to_vec())
            };

            write_frame(
                &mut send,
                &DataMsg::PushBackupChunk {
                    chunk_hash,
                    raw_size: raw.len() as u32,
                    compressed,
                    payload,
                    is_drain,
                },
            )
            .await?;
            let _ = send.finish();

            let ack: DataMsg = read_frame(&mut recv).await?;
            match ack {
                DataMsg::PushAck { accepted: true, .. } => {
                    self.stats
                        .bytes_transferred
                        .fetch_add(raw.len() as u64, Ordering::Relaxed);
                    self.stats
                        .window_bytes
                        .fetch_add(raw.len() as u64, Ordering::Relaxed);
                    // Record optimistically in local catalog immediately so planner converges cleanly
                    let _ = self.db.upsert_chunk_holding(&ChunkHolding {
                        chunk_hash,
                        peer_id,
                        storage_kind: StorageKind::Backup,
                        size: raw.len() as u32,
                        updated_at_ms: now_ms(),
                    });
                    Ok(())
                }
                DataMsg::PushAck {
                    accepted: false,
                    reason,
                } => Err(HomeDriveError::Protocol(
                    reason.unwrap_or_else(|| "push rejected".into()),
                )),
                _ => Err(HomeDriveError::Protocol("expected PushAck".into())),
            }
        }
        .await;
        self.stats.active_transfers.fetch_sub(1, Ordering::Relaxed);
        result
    }

    async fn accept_loop(self: Arc<Self>) {
        while let Some(incoming) = self.endpoint.accept().await {
            if !self.is_network_trusted() {
                incoming.refuse();
                continue;
            }
            let this = self.clone();
            tokio::spawn(async move {
                if let Ok(conn) = incoming.await {
                    if let Err(e) = this.handle_incoming_connection(conn).await {
                        tracing::debug!(error = %e, "incoming connection ended");
                    }
                }
            });
        }
    }

    async fn handle_incoming_connection(self: Arc<Self>, conn: Connection) -> Result<()> {
        let remote_addr = conn.remote_address();
        let (mut send, mut recv) = conn
            .accept_bi()
            .await
            .map_err(|e| HomeDriveError::Protocol(format!("accept control bi: {e}")))?;

        let mut kind = [0u8; 1];
        recv.read_exact(&mut kind)
            .await
            .map_err(|e| HomeDriveError::Protocol(e.to_string()))?;
        if kind[0] != STREAM_KIND_CONTROL {
            conn.close(3u32.into(), b"expected control stream");
            return Err(HomeDriveError::Protocol("first stream not control".into()));
        }

        let hello: ControlMsg = read_frame(&mut recv).await?;
        let ControlMsg::Hello {
            peer_id,
            name,
            role,
            cluster_name,
            proto_ver,
            reserved_quota_bytes,
            reserved_used_bytes,
            quic_port,
        } = hello
        else {
            return Err(HomeDriveError::Protocol("expected Hello".into()));
        };

        let my_cluster = self.cluster_name.read().unwrap().clone();
        let reject_reason = if !self.is_network_trusted() {
            Some("network paused".to_string())
        } else if proto_ver != PROTOCOL_VERSION {
            Some(format!("unsupported protocol version {proto_ver}"))
        } else if cluster_name != my_cluster {
            Some("cluster mismatch".to_string())
        } else if peer_id == self.identity.peer_id {
            Some("self connection".to_string())
        } else if self.db.is_peer_evicted(&peer_id)? {
            Some("peer evicted".to_string())
        } else {
            None
        };

        write_frame(
            &mut send,
            &ControlMsg::HelloAck {
                accepted: reject_reason.is_none(),
                reason: reject_reason.clone(),
                peer_id: self.identity.peer_id,
                name: self.local_name.clone(),
                role: self.role,
                reserved_quota_bytes: self.blobs.quota_bytes(),
                reserved_used_bytes: self.blobs.used_bytes(),
            },
        )
        .await?;

        if let Some(reason) = reject_reason {
            conn.close(3u32.into(), reason.as_bytes());
            return Err(HomeDriveError::Protocol(reason));
        }

        let advert_addr = SocketAddr::new(remote_addr.ip(), quic_port);
        self.register_session(
            peer_id,
            name,
            role,
            Some(advert_addr.to_string()),
            reserved_quota_bytes,
            reserved_used_bytes,
            conn,
            send,
            recv,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn register_session(
        self: &Arc<Self>,
        peer_id: PeerId,
        name: String,
        role: NodeRole,
        last_addr: Option<String>,
        reserved_quota_bytes: u64,
        reserved_used_bytes: u64,
        conn: Connection,
        mut send: quinn::SendStream,
        mut recv: quinn::RecvStream,
    ) -> Result<()> {
        self.db.upsert_peer(&PeerRecord {
            peer_id,
            name: name.clone(),
            role,
            last_addr,
            last_seen_ms: now_ms(),
            reserved_quota_bytes,
            reserved_used_bytes,
            evicted: false,
            evicted_at_ms: None,
        })?;

        let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel::<ControlMsg>();

        // Replace any stale session for this peer_id
        {
            let mut map = self.sessions.write().unwrap();
            if let Some(old) = map.insert(
                peer_id,
                PeerSession {
                    conn: conn.clone(),
                    ctrl_tx: ctrl_tx.clone(),
                    name: name.clone(),
                    role,
                },
            ) {
                old.conn.close(0u32.into(), b"replaced");
            }
        }

        let _ = self.event_tx.send(PeerEvent::Connected {
            peer_id,
            name: name.clone(),
            role,
        });

        // Kick off initial WatermarkExchange + HoldingsSync
        if let Ok(wm) = self.db.get_watermarks() {
            let _ = ctrl_tx.send(ControlMsg::WatermarkExchange { watermarks: wm });
        }
        if let Ok(mine) = self.db.list_peer_holdings(&self.identity.peer_id) {
            let live: Vec<_> = mine
                .iter()
                .filter(|h| h.storage_kind == StorageKind::Live)
                .cloned()
                .collect();
            let backup: Vec<_> = mine
                .iter()
                .filter(|h| h.storage_kind == StorageKind::Backup)
                .cloned()
                .collect();
            let _ = ctrl_tx.send(ControlMsg::HoldingsSync {
                peer_id: self.identity.peer_id,
                full_replace: true,
                storage_kind: StorageKind::Live,
                added: live,
                removed: Vec::new(),
            });
            let _ = ctrl_tx.send(ControlMsg::HoldingsSync {
                peer_id: self.identity.peer_id,
                full_replace: true,
                storage_kind: StorageKind::Backup,
                added: backup,
                removed: Vec::new(),
            });
        }

        // Control writer task
        let conn_w = conn.clone();
        tokio::spawn(async move {
            while let Some(msg) = ctrl_rx.recv().await {
                if write_frame(&mut send, &msg).await.is_err() {
                    break;
                }
            }
            let _ = send.finish();
            let _ = conn_w;
        });

        // Control reader task
        let this_r = self.clone();
        let ctrl_tx_r = ctrl_tx.clone();
        let peer_name_r = name.clone();
        let conn_r = conn.clone();
        tokio::spawn(async move {
            loop {
                match read_frame::<_, ControlMsg>(&mut recv).await {
                    Ok(msg) => {
                        this_r.handle_control_msg(peer_id, &peer_name_r, role, msg, &ctrl_tx_r);
                    }
                    Err(_) => break,
                }
            }
            let mut map = this_r.sessions.write().unwrap();
            if map
                .get(&peer_id)
                .map(|s| s.conn.stable_id() == conn_r.stable_id())
                .unwrap_or(false)
            {
                map.remove(&peer_id);
                let _ = this_r
                    .event_tx
                    .send(PeerEvent::Disconnected { peer_id });
            }
        });

        // Incoming data stream acceptor for this peer connection
        let this_d = self.clone();
        let conn_d = conn.clone();
        tokio::spawn(async move {
            while let Ok((d_send, d_recv)) = conn_d.accept_bi().await {
                let t = this_d.clone();
                tokio::spawn(async move {
                    let _ = t.handle_data_stream(peer_id, d_send, d_recv).await;
                });
            }
        });

        Ok(())
    }

    fn handle_control_msg(
        &self,
        from: PeerId,
        from_name: &str,
        from_role: NodeRole,
        msg: ControlMsg,
        reply_tx: &mpsc::UnboundedSender<ControlMsg>,
    ) {
        match msg {
            ControlMsg::WatermarkExchange { watermarks } => {
                if let Ok(ops) = self.db.ops_since_watermarks(&watermarks) {
                    if !ops.is_empty() {
                        let _ = reply_tx.send(ControlMsg::CrdtDeltaBatch { ops });
                    }
                }
            }
            ControlMsg::CrdtDeltaBatch { ops } => {
                if !ops.is_empty() {
                    let _ = self
                        .event_tx
                        .send(PeerEvent::CrdtOpsReceived { from, ops });
                }
            }
            ControlMsg::HoldingsSync {
                peer_id,
                full_replace,
                storage_kind,
                added,
                removed,
            } => {
                if self.db.is_peer_evicted(&peer_id).unwrap_or(false) {
                    return;
                }
                if full_replace {
                    let pairs: Vec<(ChunkHash, u32)> =
                        added.iter().map(|h| (h.chunk_hash, h.size)).collect();
                    let _ = self
                        .db
                        .replace_peer_holdings(&peer_id, storage_kind, &pairs);
                } else {
                    for h in added {
                        let _ = self.db.upsert_chunk_holding(&h);
                    }
                    for r in removed {
                        let _ = self.db.remove_chunk_holding(&r, &peer_id, storage_kind);
                    }
                }
                let _ = self.event_tx.send(PeerEvent::HoldingsUpdated { from });
            }
            ControlMsg::CapacityHeartbeat {
                reserved_quota_bytes,
                reserved_used_bytes,
                ..
            } => {
                let _ = self.db.upsert_peer(&PeerRecord {
                    peer_id: from,
                    name: from_name.to_string(),
                    role: from_role,
                    last_addr: None,
                    last_seen_ms: now_ms(),
                    reserved_quota_bytes,
                    reserved_used_bytes,
                    evicted: false,
                    evicted_at_ms: None,
                });
            }
            ControlMsg::ReplicateHint {
                chunk_hash,
                size,
                source_peer_id,
            } => {
                let _ = self.event_tx.send(PeerEvent::ReplicateHint {
                    chunk_hash,
                    size,
                    source_peer_id,
                });
            }
            ControlMsg::Ping(n) => {
                let _ = reply_tx.send(ControlMsg::Pong(n));
            }
            _ => {}
        }
    }

    async fn handle_data_stream(
        &self,
        _from: PeerId,
        mut send: quinn::SendStream,
        mut recv: quinn::RecvStream,
    ) -> Result<()> {
        let mut kind = [0u8; 1];
        recv.read_exact(&mut kind)
            .await
            .map_err(|e| HomeDriveError::Protocol(e.to_string()))?;
        if kind[0] != STREAM_KIND_DATA {
            return Err(HomeDriveError::Protocol("expected data stream".into()));
        }

        let req: DataMsg = read_frame(&mut recv).await?;
        match req {
            DataMsg::PullChunk { chunk_hash } => {
                let local_src = LocalChunkSource::new(self.db.clone(), self.blobs.clone());
                match local_src.get_local(chunk_hash) {
                    Ok(raw) => {
                        let (compressed, payload) = if raw.len() >= 128 {
                            match zstd::bulk::compress(&raw, 3) {
                                Ok(c) if c.len() * 100 < raw.len() * 95 => (true, c),
                                _ => (false, raw.clone()),
                            }
                        } else {
                            (false, raw.clone())
                        };
                        write_frame(
                            &mut send,
                            &DataMsg::ChunkResponse {
                                found: true,
                                chunk_hash,
                                raw_size: raw.len() as u32,
                                compressed,
                                payload,
                            },
                        )
                        .await?;
                    }
                    Err(_) => {
                        write_frame(
                            &mut send,
                            &DataMsg::ChunkResponse {
                                found: false,
                                chunk_hash,
                                raw_size: 0,
                                compressed: false,
                                payload: Vec::new(),
                            },
                        )
                        .await?;
                    }
                }
                let _ = send.finish();
            }
            DataMsg::PushBackupChunk {
                chunk_hash,
                raw_size,
                compressed,
                payload,
                is_drain: _,
            } => {
                let raw = if compressed {
                    match zstd::bulk::decompress(&payload, (raw_size as usize).max(1024)) {
                        Ok(r) => r,
                        Err(e) => {
                            write_frame(
                                &mut send,
                                &DataMsg::PushAck {
                                    accepted: false,
                                    reason: Some(format!("decompress failed: {e}")),
                                },
                            )
                            .await?;
                            let _ = send.finish();
                            return Ok(());
                        }
                    }
                } else {
                    payload
                };

                match self.blobs.put(chunk_hash, &raw, true) {
                    Ok(meta) => {
                        let _ = self.db.upsert_local_blob(&LocalBlobRecord {
                            chunk_hash,
                            raw_size: meta.raw_size,
                            stored_size: meta.stored_size,
                            compressed: meta.compressed,
                            last_accessed_ms: now_ms(),
                            pinned_for_conflict: false,
                        });
                        let holding = ChunkHolding {
                            chunk_hash,
                            peer_id: self.identity.peer_id,
                            storage_kind: StorageKind::Backup,
                            size: raw.len() as u32,
                            updated_at_ms: now_ms(),
                        };
                        let _ = self.db.upsert_chunk_holding(&holding);
                        self.broadcast_control(ControlMsg::HoldingsSync {
                            peer_id: self.identity.peer_id,
                            full_replace: false,
                            storage_kind: StorageKind::Backup,
                            added: vec![holding],
                            removed: Vec::new(),
                        });
                        let _ = self.event_tx.send(PeerEvent::BackupChunkStored {
                            chunk_hash,
                            size: raw.len() as u32,
                        });
                        write_frame(
                            &mut send,
                            &DataMsg::PushAck {
                                accepted: true,
                                reason: None,
                            },
                        )
                        .await?;
                    }
                    Err(e) => {
                        write_frame(
                            &mut send,
                            &DataMsg::PushAck {
                                accepted: false,
                                reason: Some(e.to_string()),
                            },
                        )
                        .await?;
                    }
                }
                let _ = send.finish();
            }
            _ => {}
        }
        Ok(())
    }
}

/// Combined chunk source: checks local blob store & live folders first, then pulls from online holders over QUIC!
pub struct ClusterChunkSource {
    pub local: LocalChunkSource,
    pub db: CatalogDb,
    pub transport: Arc<QuicTransport>,
}

impl ChunkSource for ClusterChunkSource {
    fn fetch_chunk<'a>(
        &'a self,
        hash: ChunkHash,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>> {
        Box::pin(async move {
            if let Ok(bytes) = self.local.get_local(hash) {
                return Ok(bytes);
            }

            let mut candidates: Vec<PeerId> = self
                .db
                .list_holders_for_chunk(&hash)?
                .into_iter()
                .map(|h| h.peer_id)
                .filter(|p| *p != self.transport.peer_id() && self.transport.is_peer_connected(p))
                .collect();
            candidates.sort();
            candidates.dedup();

            // Fallback: also try any connected peer in case holdings sync is still in flight
            for p in self.transport.connected_peers() {
                if !candidates.contains(&p) {
                    candidates.push(p);
                }
            }

            for peer in candidates {
                if let Ok(bytes) = self.transport.pull_chunk(peer, hash).await {
                    return Ok(bytes);
                }
            }

            Err(HomeDriveError::BlobNotFound(hash.to_hex()))
        })
    }
}

// ---- TLS / QUIC Config Helpers ----

#[derive(Debug)]
struct AcceptHomeDriveCert;

impl ServerCertVerifier for AcceptHomeDriveCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        let provider = rustls::crypto::ring::default_provider();
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        let provider = rustls::crypto::ring::default_provider();
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

fn build_transport_config() -> TransportConfig {
    let mut tc = TransportConfig::default();
    tc.keep_alive_interval(Some(Duration::from_secs(5)));
    if let Ok(idle) = Duration::from_secs(20).try_into() {
        tc.max_idle_timeout(Some(idle));
    }
    tc
}

fn build_server_config(id: &NodeIdentity) -> Result<ServerConfig> {
    let key = PrivateKeyDer::try_from(id.key_der.clone())
        .map_err(|e| HomeDriveError::Internal(format!("private key der: {e}")))?;
    let mut crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![id.cert_der.clone()], key)
        .map_err(|e| HomeDriveError::Internal(format!("rustls server config: {e}")))?;
    crypto.alpn_protocols = vec![ALPN_HOMEDRIVE.to_vec()];

    let quic_cfg = quinn::crypto::rustls::QuicServerConfig::try_from(crypto)
        .map_err(|e| HomeDriveError::Internal(format!("quic server config: {e}")))?;
    let mut server_cfg = ServerConfig::with_crypto(Arc::new(quic_cfg));
    server_cfg.transport_config(Arc::new(build_transport_config()));
    Ok(server_cfg)
}

fn build_client_config(_id: &NodeIdentity) -> Result<ClientConfig> {
    let mut crypto = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptHomeDriveCert))
        .with_no_client_auth();
    crypto.alpn_protocols = vec![ALPN_HOMEDRIVE.to_vec()];

    let quic_cfg = quinn::crypto::rustls::QuicClientConfig::try_from(crypto)
        .map_err(|e| HomeDriveError::Internal(format!("quic client config: {e}")))?;
    let mut client_cfg = ClientConfig::new(Arc::new(quic_cfg));
    client_cfg.transport_config(Arc::new(build_transport_config()));
    Ok(client_cfg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::network_guard::{MockNetworkProbe, NetworkGuard};
    use tempfile::TempDir;

    #[tokio::test]
    async fn loopback_quic_handshake_push_pull_and_untrusted_disconnect() {
        let tmp = TempDir::new().unwrap();
        let home = MockNetworkProbe::sample_home_wifi("Home", "aa:bb:cc:dd:ee:01", "192.168.1.0/24");
        let cafe = MockNetworkProbe::sample_home_wifi("Cafe", "11:22:33:44:55:66", "10.0.0.0/24");

        let db_a = CatalogDb::open_in_memory().unwrap();
        let blobs_a = Arc::new(BlobStore::open(tmp.path().join("a"), 10 * 1024 * 1024).unwrap());
        let probe_a = Arc::new(MockNetworkProbe::new(Some(home.clone())));
        let guard_a = NetworkGuard::new(db_a.clone(), probe_a.clone(), false);
        guard_a.trust_current_network(Some("Home".into())).unwrap();

        let db_b = CatalogDb::open_in_memory().unwrap();
        let blobs_b = Arc::new(BlobStore::open(tmp.path().join("b"), 10 * 1024 * 1024).unwrap());
        let probe_b = Arc::new(MockNetworkProbe::new(Some(home)));
        let guard_b = NetworkGuard::new(db_b.clone(), probe_b.clone(), false);
        guard_b.trust_current_network(Some("Home".into())).unwrap();

        let (tx_a, _rx_a) = mpsc::unbounded_channel();
        let (tx_b, _rx_b) = mpsc::unbounded_channel();

        let ta = QuicTransport::bind(
            "127.0.0.1:0".parse().unwrap(),
            NodeIdentity::generate_ephemeral().unwrap(),
            "peer-a".into(),
            NodeRole::Peer,
            "home-test".into(),
            db_a,
            blobs_a.clone(),
            guard_a.subscribe(),
            tx_a,
        )
        .unwrap();

        let tb = QuicTransport::bind(
            "127.0.0.1:0".parse().unwrap(),
            NodeIdentity::generate_ephemeral().unwrap(),
            "peer-b".into(),
            NodeRole::Peer,
            "home-test".into(),
            db_b,
            blobs_b.clone(),
            guard_b.subscribe(),
            tx_b,
        )
        .unwrap();

        let connected_b = ta.connect(tb.local_addr()).await.unwrap();
        assert_eq!(connected_b, tb.peer_id());

        // Push a backup chunk A -> B and pull it back!
        let payload = b"hello over quic p2p transport!".repeat(50);
        let hash = blake3_hash(&payload);
        ta.push_backup_chunk(tb.peer_id(), hash, &payload, false)
            .await
            .unwrap();
        assert!(blobs_b.contains(&hash));

        let pulled = ta.pull_chunk(tb.peer_id(), hash).await.unwrap();
        assert_eq!(pulled, payload);

        // Flip Peer A to untrusted Cafe Wi-Fi -> connection MUST drop immediately!
        probe_a.set(Some(cafe));
        guard_a.refresh_now();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(ta.connected_peers().is_empty());
        assert!(ta.pull_chunk(tb.peer_id(), hash).await.is_err());

        ta.shutdown();
        tb.shutdown();
    }
}
