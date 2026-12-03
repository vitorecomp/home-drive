use crate::service;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post};
use axum::{Json, Router};
use futures::StreamExt;
use homedrive_core::engine::HomeDriveEngine;
use homedrive_core::model::{
    AttachmentMode, ConflictResolution, FolderPolicy, LocalAttachment, PeerId, VersionReason,
};
use rust_embed::RustEmbed;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tower_http::cors::CorsLayer;
use uuid::Uuid;

#[derive(RustEmbed)]
#[folder = "../../web/dist"]
struct WebAssets;

#[derive(Clone)]
pub struct PeerAppState {
    pub engine: Arc<HomeDriveEngine>,
    pub ui_port: u16,
}

pub fn build_router(state: PeerAppState) -> Router {
    Router::new()
        .route("/api/info", get(get_info))
        .route("/api/status", get(get_status))
        .route("/api/network", get(get_network))
        .route("/api/network/trust", post(trust_current_network))
        .route("/api/network/trusted/{fp}", delete(untrust_network))
        .route("/api/folders", get(list_folders).post(create_folder))
        .route("/api/folders/{id}/policy", patch(update_folder_policy))
        .route(
            "/api/folders/{id}/ignore",
            get(get_folder_ignore).put(update_folder_ignore),
        )
        .route(
            "/api/folders/{id}/attach",
            post(attach_folder)
                .patch(update_attachment)
                .delete(detach_folder),
        )
        .route("/api/folders/{id}/download", post(download_folder))
        .route("/api/folders/{id}/scan", post(scan_folder))
        .route("/api/folders/{id}/tree", get(folder_tree))
        .route("/api/conflicts", get(list_conflicts))
        .route("/api/conflicts/{id}/diff", get(conflict_diff))
        .route("/api/conflicts/{id}/resolve", post(resolve_conflict))
        .route("/api/trash", get(list_trash).delete(empty_trash))
        .route("/api/versions", get(list_versions))
        .route("/api/trash/{id}/restore", post(restore_version))
        .route("/api/peers", get(list_peers))
        .route("/api/peers/{id}/evict", post(evict_peer))
        .route("/api/settings", get(get_settings).put(update_settings))
        .route("/api/fs/browse", get(browse_fs))
        .route("/api/events", get(ws_events))
        .fallback(serve_spa)
        .layer(CorsLayer::permissive())
        .with_state(state)
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

fn api_err(status: StatusCode, msg: impl ToString) -> (StatusCode, Json<ErrorBody>) {
    (status, Json(ErrorBody { error: msg.to_string() }))
}

async fn get_info(State(st): State<PeerAppState>) -> impl IntoResponse {
    Json(serde_json::json!({
        "mode": "peer",
        "role": st.engine.role(),
        "peer_id": st.engine.peer_id(),
        "name": st.engine.node_name(),
        "cluster_name": st.engine.cluster_name(),
        "quic_port": st.engine.local_addr().port(),
        "ui_port": st.ui_port,
        "auth_required": false,
        "autostart_enabled": service::is_autostart_enabled(),
    }))
}

async fn get_status(State(st): State<PeerAppState>) -> impl IntoResponse {
    let progress = st.engine.current_progress();
    let peers = st.engine.db().list_peers().unwrap_or_default();
    let mut cluster_quota_bytes: u64 = 0;
    let mut cluster_used_bytes: u64 = 0;
    for p in &peers {
        if !p.evicted {
            if p.reserved_quota_bytes < u64::MAX / 4 {
                cluster_quota_bytes = cluster_quota_bytes.saturating_add(p.reserved_quota_bytes);
            }
            cluster_used_bytes = cluster_used_bytes.saturating_add(p.reserved_used_bytes);
        }
    }

    Json(serde_json::json!({
        "progress": progress,
        "reserved_dir": st.engine.blobs().root(),
        "reserved_quota_bytes": st.engine.blobs().quota_bytes(),
        "reserved_used_bytes": st.engine.blobs().used_bytes(),
        "cluster_quota_bytes": cluster_quota_bytes,
        "cluster_used_bytes": cluster_used_bytes,
    }))
}

async fn get_network(State(st): State<PeerAppState>) -> impl IntoResponse {
    let current = st.engine.network_guard().current_state();
    let trusted = st
        .engine
        .db()
        .list_trusted_networks()
        .unwrap_or_default();
    Json(serde_json::json!({
        "current": current,
        "trusted_networks": trusted,
    }))
}

#[derive(Deserialize)]
struct TrustReq {
    label: Option<String>,
}

async fn trust_current_network(
    State(st): State<PeerAppState>,
    Json(req): Json<TrustReq>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let rec = st
        .engine
        .trust_current_network(req.label)
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(Json(rec))
}

async fn untrust_network(
    State(st): State<PeerAppState>,
    AxumPath(fp): AxumPath<String>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    st.engine
        .untrust_network(&fp)
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Serialize)]
struct FolderSummary {
    folder_id: Uuid,
    name: String,
    created_by: PeerId,
    policy: FolderPolicy,
    homedriveignore: String,
    updated_at_ms: i64,
    local_attachment: Option<LocalAttachment>,
    file_count: usize,
    total_bytes: u64,
    min_replicas: usize,
    unresolved_conflicts: usize,
}

async fn list_folders(
    State(st): State<PeerAppState>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let db = st.engine.db();
    let folders = db
        .list_folders()
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let attachments: HashMap<Uuid, LocalAttachment> = db
        .list_attachments()
        .unwrap_or_default()
        .into_iter()
        .map(|a| (a.folder_id, a))
        .collect();
    let conflicts = db.list_unresolved_conflicts().unwrap_or_default();
    let holdings = db.list_all_holdings().unwrap_or_default();

    let mut chunk_peers: HashMap<_, HashSet<PeerId>> = HashMap::new();
    for h in holdings {
        chunk_peers
            .entry(h.chunk_hash)
            .or_default()
            .insert(h.peer_id);
    }

    let mut out = Vec::with_capacity(folders.len());
    for f in folders {
        let files = db
            .list_files_in_folder(f.folder_id, false)
            .unwrap_or_default();
        let file_count = files.len();
        let total_bytes: u64 = files.iter().map(|m| m.size).sum();
        let mut min_replicas = usize::MAX;
        for m in &files {
            for c in &m.chunks {
                let cnt = chunk_peers.get(&c.hash).map(|s| s.len()).unwrap_or(0);
                min_replicas = min_replicas.min(cnt);
            }
        }
        if min_replicas == usize::MAX {
            min_replicas = 0;
        }
        let unresolved_conflicts = conflicts
            .iter()
            .filter(|c| c.folder_id == f.folder_id)
            .count();

        out.push(FolderSummary {
            folder_id: f.folder_id,
            name: f.name,
            created_by: f.created_by,
            policy: f.policy,
            homedriveignore: f.homedriveignore,
            updated_at_ms: f.updated_at_ms,
            local_attachment: attachments.get(&f.folder_id).cloned(),
            file_count,
            total_bytes,
            min_replicas,
            unresolved_conflicts,
        });
    }

    Ok(Json(out))
}

#[derive(Deserialize)]
struct CreateFolderReq {
    name: String,
    local_path: String,
    policy: Option<FolderPolicy>,
}

async fn create_folder(
    State(st): State<PeerAppState>,
    Json(req): Json<CreateFolderReq>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let folder = st
        .engine
        .create_folder(req.name, PathBuf::from(req.local_path), req.policy)
        .await
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok((StatusCode::CREATED, Json(folder)))
}

async fn update_folder_policy(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<Uuid>,
    Json(policy): Json<FolderPolicy>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let folder = st
        .engine
        .update_folder_policy(id, policy)
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(Json(folder))
}

async fn get_folder_ignore(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let folder = st
        .engine
        .db()
        .get_folder(id)
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e))?
        .ok_or_else(|| api_err(StatusCode::NOT_FOUND, "folder not found"))?;
    Ok(Json(serde_json::json!({ "content": folder.homedriveignore })))
}

#[derive(Deserialize)]
struct IgnoreReq {
    content: String,
}

async fn update_folder_ignore(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<Uuid>,
    Json(req): Json<IgnoreReq>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let folder = st
        .engine
        .update_folder_ignore(id, req.content)
        .await
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(Json(folder))
}

#[derive(Deserialize)]
struct AttachReq {
    local_path: String,
    mode: AttachmentMode,
}

async fn attach_folder(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<Uuid>,
    Json(req): Json<AttachReq>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    st.engine
        .attach_folder(id, PathBuf::from(req.local_path), req.mode)
        .await
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct UpdateAttachReq {
    mode: AttachmentMode,
    paused: bool,
}

async fn update_attachment(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<Uuid>,
    Json(req): Json<UpdateAttachReq>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    st.engine
        .set_attachment_mode(id, req.mode, req.paused)
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn detach_folder(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    st.engine
        .detach_folder(id)
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct DownloadReq {
    dest_path: String,
}

async fn download_folder(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<Uuid>,
    Json(req): Json<DownloadReq>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let count = st
        .engine
        .download_folder_once(id, std::path::Path::new(&req.dest_path))
        .await
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(Json(serde_json::json!({ "downloaded_files": count })))
}

async fn scan_folder(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    st.engine
        .scan_folder_now(id)
        .await
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Serialize)]
struct FileTreeItem {
    rel_path: String,
    size: u64,
    mtime_ms: i64,
    content_hash: String,
    chunk_count: usize,
    replicas: usize,
    updated_by: PeerId,
}

async fn folder_tree(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let db = st.engine.db();
    let files = db
        .list_files_in_folder(id, false)
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let holdings = db.list_all_holdings().unwrap_or_default();
    let mut chunk_peers: HashMap<_, HashSet<PeerId>> = HashMap::new();
    for h in holdings {
        chunk_peers
            .entry(h.chunk_hash)
            .or_default()
            .insert(h.peer_id);
    }

    let items: Vec<FileTreeItem> = files
        .into_iter()
        .map(|f| {
            let replicas = f
                .chunks
                .iter()
                .map(|c| chunk_peers.get(&c.hash).map(|s| s.len()).unwrap_or(0))
                .min()
                .unwrap_or(0);
            FileTreeItem {
                rel_path: f.rel_path,
                size: f.size,
                mtime_ms: f.mtime_ms,
                content_hash: f.content_hash.to_hex(),
                chunk_count: f.chunks.len(),
                replicas,
                updated_by: f.updated_by,
            }
        })
        .collect();
    Ok(Json(items))
}

async fn list_conflicts(
    State(st): State<PeerAppState>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let list = st
        .engine
        .db()
        .list_unresolved_conflicts()
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(list))
}

async fn conflict_diff(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let diff = st
        .engine
        .conflict_diff(id)
        .await
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(Json(diff))
}

#[derive(Deserialize)]
struct ResolveConflictReq {
    resolution: ConflictResolution,
}

async fn resolve_conflict(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<Uuid>,
    Json(req): Json<ResolveConflictReq>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    st.engine
        .resolve_conflict(id, req.resolution)
        .await
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_trash(
    State(st): State<PeerAppState>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let items = st
        .engine
        .db()
        .list_file_versions(None, Some(VersionReason::Delete))
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(items))
}

#[derive(Deserialize)]
struct VersionsQuery {
    folder_id: Option<Uuid>,
}

async fn list_versions(
    State(st): State<PeerAppState>,
    Query(q): Query<VersionsQuery>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let items = st
        .engine
        .db()
        .list_file_versions(q.folder_id, None)
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(items))
}

#[derive(Deserialize)]
struct RestoreReq {
    dest_path: Option<String>,
}

async fn restore_version(
    State(st): State<PeerAppState>,
    AxumPath(id): AxumPath<i64>,
    Json(req): Json<RestoreReq>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let dest = req.dest_path.as_deref().map(std::path::Path::new);
    st.engine
        .restore_version(id, dest)
        .await
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn empty_trash(
    State(st): State<PeerAppState>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let removed = st
        .engine
        .empty_trash()
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(serde_json::json!({ "removed": removed })))
}

#[derive(Serialize)]
struct PeerView {
    peer_id: PeerId,
    name: String,
    role: homedrive_core::model::NodeRole,
    last_addr: Option<String>,
    last_seen_ms: i64,
    reserved_quota_bytes: u64,
    reserved_used_bytes: u64,
    evicted: bool,
    evicted_at_ms: Option<i64>,
    online: bool,
    is_self: bool,
}

async fn list_peers(
    State(st): State<PeerAppState>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let connected: HashSet<PeerId> = st
        .engine
        .transport()
        .connected_peers()
        .into_iter()
        .collect();
    let self_id = st.engine.peer_id();
    let peers = st
        .engine
        .db()
        .list_peers()
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let out: Vec<PeerView> = peers
        .into_iter()
        .map(|p| {
            let is_self = p.peer_id == self_id;
            let online = is_self || connected.contains(&p.peer_id);
            PeerView {
                peer_id: p.peer_id,
                name: p.name,
                role: p.role,
                last_addr: p.last_addr,
                last_seen_ms: p.last_seen_ms,
                reserved_quota_bytes: p.reserved_quota_bytes,
                reserved_used_bytes: p.reserved_used_bytes,
                evicted: p.evicted,
                evicted_at_ms: p.evicted_at_ms,
                online,
                is_self,
            }
        })
        .collect();
    Ok(Json(out))
}

async fn evict_peer(
    State(st): State<PeerAppState>,
    AxumPath(id_hex): AxumPath<String>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let pid = PeerId::from_hex(&id_hex)
        .map_err(|_| api_err(StatusCode::BAD_REQUEST, "invalid peer_id hex"))?;
    st.engine
        .evict_peer(pid)
        .await
        .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_settings(State(st): State<PeerAppState>) -> impl IntoResponse {
    Json(serde_json::json!({
        "reserved_dir": st.engine.blobs().root(),
        "reserved_quota_bytes": st.engine.blobs().quota_bytes(),
        "reserved_used_bytes": st.engine.blobs().used_bytes(),
        "cluster_name": st.engine.cluster_name(),
        "static_seeds": st.engine.static_seeds(),
        "paused_by_user": st.engine.is_paused_by_user(),
        "autostart_enabled": service::is_autostart_enabled(),
    }))
}

#[derive(Deserialize)]
struct UpdateSettingsReq {
    reserved_dir: Option<String>,
    reserved_quota_bytes: Option<u64>,
    cluster_name: Option<String>,
    static_seeds: Option<Vec<SocketAddr>>,
    paused_by_user: Option<bool>,
    autostart_enabled: Option<bool>,
}

async fn update_settings(
    State(st): State<PeerAppState>,
    Json(req): Json<UpdateSettingsReq>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    if let Some(paused) = req.paused_by_user {
        st.engine.set_paused_by_user(paused);
    }
    if req.reserved_dir.is_some() || req.reserved_quota_bytes.is_some() {
        let quota = req
            .reserved_quota_bytes
            .unwrap_or_else(|| st.engine.blobs().quota_bytes());
        st.engine
            .update_reserved_storage(req.reserved_dir.map(PathBuf::from), quota)
            .await
            .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    }
    if req.cluster_name.is_some() || req.static_seeds.is_some() {
        st.engine
            .update_cluster_settings(req.cluster_name, req.static_seeds)
            .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    }
    if let Some(enable) = req.autostart_enabled {
        let res = if enable {
            service::install_service(st.ui_port, false)
        } else {
            service::uninstall_service()
        };
        if let Err(e) = res {
            return Err(api_err(StatusCode::INTERNAL_SERVER_ERROR, e));
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct BrowseQuery {
    path: Option<String>,
}

#[derive(Serialize)]
struct DirEntryInfo {
    name: String,
    path: String,
    is_dir: bool,
}

async fn browse_fs(
    Query(q): Query<BrowseQuery>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let dir = q
        .path
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            directories::UserDirs::new()
                .map(|u| u.home_dir().to_path_buf())
                .unwrap_or_else(|| PathBuf::from("/"))
        });

    let mut entries = Vec::new();
    let rd = std::fs::read_dir(&dir).map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    for e in rd.flatten() {
        let p = e.path();
        if p.is_dir() {
            if let Some(name) = p.file_name().and_then(|n| n.to_str()) {
                entries.push(DirEntryInfo {
                    name: name.to_string(),
                    path: p.to_string_lossy().into_owned(),
                    is_dir: true,
                });
            }
        }
    }
    entries.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));

    let parent = dir.parent().map(|p| p.to_string_lossy().into_owned());
    Ok(Json(serde_json::json!({
        "current": dir.to_string_lossy(),
        "parent": parent,
        "entries": entries,
    })))
}

async fn ws_events(
    ws: WebSocketUpgrade,
    State(st): State<PeerAppState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws(socket, st))
}

async fn handle_ws(mut socket: WebSocket, st: PeerAppState) {
    let mut rx = st.engine.subscribe_events();
    // Send immediate progress snapshot
    let initial = homedrive_core::model::EngineEvent::Progress(st.engine.current_progress());
    if let Ok(txt) = serde_json::to_string(&initial) {
        let _ = socket.send(Message::Text(txt.into())).await;
    }

    loop {
        tokio::select! {
            ev = rx.recv() => {
                match ev {
                    Ok(event) => {
                        if let Ok(txt) = serde_json::to_string(&event) {
                            if socket.send(Message::Text(txt.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                }
            }
            incoming = socket.next() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                }
            }
        }
    }
}

async fn serve_spa(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    let asset_path = if path.is_empty() { "index.html" } else { path };

    if let Some(file) = WebAssets::get(asset_path) {
        let mime = mime_guess::from_path(asset_path).first_or_octet_stream();
        return (
            [(header::CONTENT_TYPE, mime.as_ref().to_string())],
            file.data.into_owned(),
        )
            .into_response();
    }

    // SPA client-side routing fallback to index.html
    if let Some(index) = WebAssets::get("index.html") {
        return (
            [(header::CONTENT_TYPE, "text/html; charset=utf-8".to_string())],
            index.data.into_owned(),
        )
            .into_response();
    }

    (StatusCode::NOT_FOUND, "Web UI assets not built").into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use homedrive_core::engine::EngineConfig;
    use homedrive_core::net::MockNetworkProbe;
    use tempfile::TempDir;
    use tower::ServiceExt;

    #[tokio::test]
    async fn peer_api_info_network_and_folder_endpoints() {
        let tmp = TempDir::new().unwrap();
        let home = MockNetworkProbe::sample_home_wifi("Home", "aa:bb:cc:dd:ee:10", "192.168.1.0/24");
        let probe = Arc::new(MockNetworkProbe::new(Some(home)));
        let mut cfg = EngineConfig::default_peer(tmp.path().join("data"), "test-laptop".into());
        cfg.bind_addr = "127.0.0.1:0".parse().unwrap();
        cfg.enable_mdns = false;

        let engine = HomeDriveEngine::start(cfg, Some(probe)).await.unwrap();
        let app = build_router(PeerAppState {
            engine: engine.clone(),
            ui_port: 8384,
        });

        let resp = app
            .clone()
            .oneshot(Request::builder().uri("/api/info").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["mode"], "peer");
        assert_eq!(json["name"], "test-laptop");

        // Trust current network via API
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/network/trust")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"label":"My Home"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(engine.network_guard().is_trusted());

        // Create a backed-up folder via API
        let work = tmp.path().join("my-docs");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(work.join("hello.txt"), "hi").unwrap();
        let body = serde_json::json!({
            "name": "My Docs",
            "local_path": work.to_string_lossy(),
        });
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/folders")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        engine.shutdown();
    }
}
