use crate::model::{now_ms, CrdtOp, CrdtOpPayload, PeerId};
use crate::net::QuicTransport;
use crate::store::CatalogDb;
use crate::Result;

/// Explicitly evict a permanently dead/retired machine from the cluster.
/// Records a CRDT tombstone so the evicted peer cannot rejoin with stale metadata,
/// removes its chunk holdings so the replication planner heals under-replicated chunks immediately,
/// and disconnects it if currently connected.
pub fn evict_peer(
    local_peer_id: PeerId,
    target_peer_id: PeerId,
    db: &CatalogDb,
    transport: &QuicTransport,
) -> Result<CrdtOp> {
    if target_peer_id == local_peer_id {
        return Err(crate::HomeDriveError::InvalidPath(
            "cannot evict self".into(),
        ));
    }

    let ts = now_ms();
    db.mark_peer_evicted(&target_peer_id, ts)?;
    transport.disconnect_peer(&target_peer_id, "evicted by user");

    let seq = db.next_local_seq(&local_peer_id)?;
    let op = CrdtOp {
        origin_peer_id: local_peer_id,
        seq,
        payload: CrdtOpPayload::PeerEvicted {
            peer_id: target_peer_id,
            evicted_at_ms: ts,
        },
        timestamp_ms: ts,
    };
    db.record_crdt_op(&op)?;
    transport.broadcast_crdt_ops(vec![op.clone()]);
    Ok(op)
}
