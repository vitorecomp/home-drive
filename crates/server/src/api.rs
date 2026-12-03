use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path as AxumPath, Query, Request, State};
use axum::http::{header, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use futures::StreamExt;
use homedrive_core::engine::HomeDriveEngine;
use homedrive_core::model::{FolderPolicy, PeerId, VersionReason};
use rand::RngCore;
use rust_embed::RustEmbed;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use tower_http::cors::CorsLayer;
use uuid::Uuid;

#[derive(RustEmbed)]
#[folder = "../../web/dist"]
struct WebAssets;

#[derive(Clone)]
pub struct ServerAppState {
    pub engine: Arc<HomeDriveEngine>,
    pub ui_port: u16,
    pub ui_password: Option<String>,
    pub sessions: Arc<RwLock<HashSet<String>>>,
}

pub fn build_router(state: ServerAppState) -> Router {
    let protected_api = Router::new()
        .route("/api/status", get(get_status))
        .route("/api/folders", get(list_folders))
        .route("/api/folders/{id}/policy", patch(update_folder_policy))
        .route(
            "/api/folders/{id}/ignore",
            get(get_folder_ignore).put(update_folder_ignore),
        )
        .route("/api/folders/{id}/tree", get(folder_tree))
        .route("/api/conflicts", get(list_conflicts))
        .route("/api/trash", get(list_trash).delete(empty_trash))
        .route("/api/versions", get(list_versions))
        .route("/api/peers", get(list_peers))
        .route("/api/peers/{id}/evict", post(evict_peer))
        .route("/api/settings", get(get_settings).put(update_settings))
        .route("/api/events", get(ws_events))
        .layer(middleware::from_fn_with_state(state.clone(), require_auth));

    Router::new()
        .route("/api/info", get(get_info))
        .route("/api/auth/login", post(login))
        .merge(protected_api)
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

async fn require_auth(
    State(st): State<ServerAppState>,
    req: Request,
    next: Next,
) -> Response {
    if st.ui_password.is_none() {
        return next.run(req).await;
    }

    let token_from_header = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::to_string);

    let token_from_query = req.uri().query().and_then(|q| {
        q.split('&')
            .find_map(|kv| kv.strip_prefix("token="))
            .map(str::to_string)
    });

    let token = token_from_header.or(token_from_query);
    if let Some(tok) = token {
        if st.sessions.read().unwrap().contains(&tok) {
            return next.run(req).await;
        }
    }

    (
        StatusCode::UNAUTHORIZED,
        Json(ErrorBody {
            error: "authentication required".into(),
        }),
    )
        .into_response()
}

async fn get_info(State(st): State<ServerAppState>) -> impl IntoResponse {
    Json(serde_json::json!({
        "mode": "server",
        "role": st.engine.role(),
        "peer_id": st.engine.peer_id(),
        "name": st.engine.node_name(),
        "cluster_name": st.engine.cluster_name(),
        "quic_port": st.engine.local_addr().port(),
        "ui_port": st.ui_port,
        "auth_required": st.ui_password.is_some(),
        "autostart_enabled": false,
    }))
}

#[derive(Deserialize)]
struct LoginReq {
    password: String,
}

async fn login(
    State(st): State<ServerAppState>,
    Json(req): Json<LoginReq>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    match &st.ui_password {
        None => Ok(Json(serde_json::json!({ "token": "" }))),
        Some(expected) if expected == &req.password => {
            let mut buf = [0u8; 32];
            rand::rngs::OsRng.fill_bytes(&mut buf);
            let token = hex::encode(buf);
            st.sessions.write().unwrap().insert(token.clone());
            Ok(Json(serde_json::json!({ "token": token })))
        }
        Some(_) => Err(api_err(StatusCode::UNAUTHORIZED, "invalid password")),
    }
}

async fn get_status(State(st): State<ServerAppState>) -> impl IntoResponse {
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

#[derive(Serialize)]
struct FolderSummary {
    folder_id: Uuid,
    name: String,
    created_by: PeerId,
    policy: FolderPolicy,
    homedriveignore: String,
    updated_at_ms: i64,
    local_attachment: Option<serde_json::Value>,
    file_count: usize,
    total_bytes: u64,
    min_replicas: usize,
    unresolved_conflicts: usize,
}

async fn list_folders(
    State(st): State<ServerAppState>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let db = st.engine.db();
    let folders = db
        .list_folders()
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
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
        out.push(FolderSummary {
            folder_id: f.folder_id,
            name: f.name,
            created_by: f.created_by,
            policy: f.policy,
            homedriveignore: f.homedriveignore,
            updated_at_ms: f.updated_at_ms,
            local_attachment: None,
            file_count,
            total_bytes,
            min_replicas,
            unresolved_conflicts: 0,
        });
    }
    Ok(Json(out))
}

async fn update_folder_policy(
    State(st): State<ServerAppState>,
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
    State(st): State<ServerAppState>,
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
    State(st): State<ServerAppState>,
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
    State(st): State<ServerAppState>,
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

async fn list_conflicts(State(_st): State<ServerAppState>) -> impl IntoResponse {
    Json(Vec::<serde_json::Value>::new())
}

async fn list_trash(
    State(st): State<ServerAppState>,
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
    State(st): State<ServerAppState>,
    Query(q): Query<VersionsQuery>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    let items = st
        .engine
        .db()
        .list_file_versions(q.folder_id, None)
        .map_err(|e| api_err(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(Json(items))
}

async fn empty_trash(
    State(st): State<ServerAppState>,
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
    State(st): State<ServerAppState>,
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
    State(st): State<ServerAppState>,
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

async fn get_settings(State(st): State<ServerAppState>) -> impl IntoResponse {
    Json(serde_json::json!({
        "reserved_dir": st.engine.blobs().root(),
        "reserved_quota_bytes": st.engine.blobs().quota_bytes(),
        "reserved_used_bytes": st.engine.blobs().used_bytes(),
        "cluster_name": st.engine.cluster_name(),
        "static_seeds": st.engine.static_seeds(),
        "paused_by_user": st.engine.is_paused_by_user(),
        "autostart_enabled": false,
    }))
}

#[derive(Deserialize)]
struct UpdateSettingsReq {
    reserved_quota_bytes: Option<u64>,
    cluster_name: Option<String>,
    static_seeds: Option<Vec<SocketAddr>>,
    paused_by_user: Option<bool>,
}

async fn update_settings(
    State(st): State<ServerAppState>,
    Json(req): Json<UpdateSettingsReq>,
) -> Result<impl IntoResponse, (StatusCode, Json<ErrorBody>)> {
    if let Some(paused) = req.paused_by_user {
        st.engine.set_paused_by_user(paused);
    }
    if let Some(quota) = req.reserved_quota_bytes {
        st.engine
            .update_reserved_storage(None, quota)
            .await
            .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    }
    if req.cluster_name.is_some() || req.static_seeds.is_some() {
        st.engine
            .update_cluster_settings(req.cluster_name, req.static_seeds)
            .map_err(|e| api_err(StatusCode::BAD_REQUEST, e))?;
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn ws_events(
    ws: WebSocketUpgrade,
    State(st): State<ServerAppState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws(socket, st))
}

async fn handle_ws(mut socket: WebSocket, st: ServerAppState) {
    let mut rx = st.engine.subscribe_events();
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
    use tempfile::TempDir;
    use tower::ServiceExt;

    #[tokio::test]
    async fn server_api_enforces_optional_password_auth() {
        let tmp = TempDir::new().unwrap();
        let mut cfg = EngineConfig::default_server(tmp.path().join("data"), "home-nas".into());
        cfg.bind_addr = "127.0.0.1:0".parse().unwrap();
        cfg.enable_mdns = false;

        let engine = HomeDriveEngine::start(cfg, None).await.unwrap();
        let app = build_router(ServerAppState {
            engine: engine.clone(),
            ui_port: 8385,
            ui_password: Some("supersecret".into()),
            sessions: Arc::new(RwLock::new(HashSet::new())),
        });

        // /api/info is public and reports auth_required=true
        let resp = app
            .clone()
            .oneshot(Request::builder().uri("/api/info").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        let info: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(info["role"], "server");
        assert_eq!(info["auth_required"], true);

        // /api/status without token returns 401
        let resp = app
            .clone()
            .oneshot(Request::builder().uri("/api/status").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // Login returns bearer token
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/auth/login")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"password":"supersecret"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        let login_json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let token = login_json["token"].as_str().unwrap();

        // /api/status with Bearer token returns 200
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/status")
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        engine.shutdown();
    }
}
