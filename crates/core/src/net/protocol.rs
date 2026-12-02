use crate::model::{ChunkHash, ChunkHolding, CrdtOp, NodeRole, PeerId, StorageKind};
use crate::{HomeDriveError, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const PROTOCOL_VERSION: u16 = 1;
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024; // 16 MiB safety cap

/// Stream kind byte sent at the beginning of each QUIC bidirectional stream.
pub const STREAM_KIND_CONTROL: u8 = 1;
pub const STREAM_KIND_DATA: u8 = 2;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum TransferDirection {
    Download,
    Upload,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ControlMsg {
    Hello {
        peer_id: PeerId,
        name: String,
        role: NodeRole,
        cluster_name: String,
        proto_ver: u16,
        reserved_quota_bytes: u64,
        reserved_used_bytes: u64,
        quic_port: u16,
    },
    HelloAck {
        accepted: bool,
        reason: Option<String>,
        peer_id: PeerId,
        name: String,
        role: NodeRole,
        reserved_quota_bytes: u64,
        reserved_used_bytes: u64,
    },
    WatermarkExchange {
        watermarks: BTreeMap<PeerId, u64>,
    },
    CrdtDeltaBatch {
        ops: Vec<CrdtOp>,
    },
    HoldingsSync {
        peer_id: PeerId,
        full_replace: bool,
        storage_kind: StorageKind,
        added: Vec<ChunkHolding>,
        removed: Vec<ChunkHash>,
    },
    CapacityHeartbeat {
        reserved_quota_bytes: u64,
        reserved_used_bytes: u64,
        active_transfers: u32,
    },
    ReplicateHint {
        chunk_hash: ChunkHash,
        size: u32,
        source_peer_id: PeerId,
    },
    Ping(u64),
    Pong(u64),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum DataMsg {
    PullChunk {
        chunk_hash: ChunkHash,
    },
    ChunkResponse {
        found: bool,
        chunk_hash: ChunkHash,
        raw_size: u32,
        compressed: bool,
        payload: Vec<u8>,
    },
    PushBackupChunk {
        chunk_hash: ChunkHash,
        raw_size: u32,
        compressed: bool,
        payload: Vec<u8>,
        is_drain: bool,
    },
    PushAck {
        accepted: bool,
        reason: Option<String>,
    },
}

pub async fn write_frame<W, T>(writer: &mut W, msg: &T) -> Result<()>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let bytes = postcard::to_allocvec(msg)?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(HomeDriveError::Protocol(format!(
            "frame too large: {} bytes",
            bytes.len()
        )));
    }
    writer.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    writer.write_all(&bytes).await?;
    writer.flush().await?;
    Ok(())
}

pub async fn read_frame<R, T>(reader: &mut R) -> Result<T>
where
    R: AsyncRead + Unpin,
    T: for<'de> Deserialize<'de>,
{
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(HomeDriveError::Protocol(format!(
            "incoming frame too large: {len} bytes"
        )));
    }
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    let msg = postcard::from_bytes(&buf)?;
    Ok(msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frame_roundtrip() {
        let msg = ControlMsg::Ping(99);
        let mut buf = Vec::new();
        write_frame(&mut buf, &msg).await.unwrap();
        let mut cursor = std::io::Cursor::new(buf);
        let decoded: ControlMsg = read_frame(&mut cursor).await.unwrap();
        assert!(matches!(decoded, ControlMsg::Ping(99)));
    }
}
