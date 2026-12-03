use homedrive_core::engine::{EngineConfig, HomeDriveEngine};
use homedrive_core::model::{
    AttachmentMode, ConflictResolution, FolderPolicy, NodeRole, VersionReason,
};
use homedrive_core::net::MockNetworkProbe;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

async fn wait_until<F>(timeout_ms: u64, mut pred: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    while tokio::time::Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    pred()
}

async fn spawn_test_node(
    base: &Path,
    name: &str,
    role: NodeRole,
    quota_bytes: u64,
    probe: Arc<MockNetworkProbe>,
) -> Arc<HomeDriveEngine> {
    let data_dir = base.join(format!("{name}-data"));
    let reserved_dir = base.join(format!("{name}-reserved"));
    let cfg = EngineConfig {
        data_dir,
        reserved_dir,
        reserved_quota_bytes: quota_bytes,
        node_name: name.to_string(),
        role,
        cluster_name: "test-home".to_string(),
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        static_seeds: Vec::new(),
        enable_mdns: false,
        gc_grace_ms: 0,
        planner_interval: Duration::from_millis(150),
        network_poll_interval: Duration::from_millis(80),
    };
    let engine = HomeDriveEngine::start(cfg, Some(probe)).await.unwrap();
    if role == NodeRole::Peer {
        engine.trust_current_network(Some("Home".into())).unwrap();
    }
    engine
}

/// Scenario A: Serverless 3-peer backup (R=2) + strict dedup + GC when 2nd peer attaches 2-Way Sync.
#[tokio::test]
async fn scenario_a_serverless_backup_strict_dedup_and_overreplication_gc() {
    let tmp = TempDir::new().unwrap();
    let home = MockNetworkProbe::sample_home_wifi("Home", "aa:bb:cc:dd:ee:01", "192.168.1.0/24");

    let peer_a = spawn_test_node(
        tmp.path(),
        "peer-a",
        NodeRole::Peer,
        5 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home.clone()))),
    )
    .await;
    // Peer B has MORE free reserved space than Peer C -> should be selected as Copy #2!
    let peer_b = spawn_test_node(
        tmp.path(),
        "peer-b",
        NodeRole::Peer,
        20 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home.clone()))),
    )
    .await;
    let peer_c = spawn_test_node(
        tmp.path(),
        "peer-c",
        NodeRole::Peer,
        10 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home))),
    )
    .await;

    // Connect full mesh
    peer_a.connect_to(peer_b.local_addr()).await.unwrap();
    peer_a.connect_to(peer_c.local_addr()).await.unwrap();
    peer_b.connect_to(peer_c.local_addr()).await.unwrap();

    // Peer A creates a backed-up folder (R=2)
    let dir_a = tmp.path().join("folder-a");
    fs::create_dir_all(&dir_a).unwrap();
    let payload = b"important family document payload ".repeat(100);
    fs::write(dir_a.join("doc.txt"), &payload).unwrap();

    let folder = peer_a
        .create_folder("Docs".into(), dir_a.clone(), Some(FolderPolicy::default()))
        .await
        .unwrap();

    // Wait for Peer B (highest free reserved space) to receive Copy #2, while Peer C stays at 0!
    let replicated = wait_until(5000, || {
        let b_cnt = peer_b.blobs().list_hashes().len();
        let c_cnt = peer_c.blobs().list_hashes().len();
        b_cnt == 1 && c_cnt == 0
    })
    .await;
    assert!(replicated, "expected Peer B to hold Copy #2 and Peer C to hold 0 copies");
    assert_eq!(peer_a.blobs().list_hashes().len(), 0, "origin peer must not double-store in reserved space");

    // Wait for catalog to arrive on Peer C, then Peer C attaches in Two-Way Sync -> now A & C both hold live copies!
    assert!(wait_until(4000, || peer_c.db().get_folder(folder.folder_id).unwrap().is_some()).await);
    let dir_c = tmp.path().join("folder-c");
    peer_c
        .attach_folder(folder.folder_id, dir_c.clone(), AttachmentMode::TwoWaySync)
        .await
        .unwrap();
    assert_eq!(fs::read(dir_c.join("doc.txt")).unwrap(), payload);

    // Because A & C now both hold live copies (R=2 met!), Peer B MUST GC its redundant backup blob!
    let gced = wait_until(5000, || peer_b.blobs().list_hashes().is_empty()).await;
    assert!(gced, "expected Peer B to GC redundant backup blob once 2 live copies exist");

    peer_a.shutdown();
    peer_b.shutdown();
    peer_c.shutdown();
}

/// Scenario B: Server-present backup + offline owner + Peer B executes One-time Download & Read-Only Mirror.
#[tokio::test]
async fn scenario_b_server_present_offline_owner_download_and_mirror() {
    let tmp = TempDir::new().unwrap();
    let home = MockNetworkProbe::sample_home_wifi("Home", "aa:bb:cc:dd:ee:02", "192.168.1.0/24");

    let server = spawn_test_node(
        tmp.path(),
        "server",
        NodeRole::Server,
        50 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home.clone()))),
    )
    .await;
    let peer_a = spawn_test_node(
        tmp.path(),
        "peer-a",
        NodeRole::Peer,
        10 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home.clone()))),
    )
    .await;

    peer_a.connect_to(server.local_addr()).await.unwrap();

    let dir_a = tmp.path().join("photos-a");
    fs::create_dir_all(&dir_a).unwrap();
    fs::write(dir_a.join("vacation.txt"), b"sunset photo bytes").unwrap();

    let folder = peer_a
        .create_folder("Photos".into(), dir_a, Some(FolderPolicy::default()))
        .await
        .unwrap();

    // Wait for Server to hold Copy #2 + catalog metadata
    assert!(
        wait_until(5000, || {
            server.blobs().list_hashes().len() == 1
                && server.db().list_files_in_folder(folder.folder_id, false).unwrap().len() == 1
        })
        .await
    );

    // Peer A goes completely offline!
    peer_a.shutdown();
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Peer B comes online, connects ONLY to Server, browses catalog, and does One-time Download + Mirror!
    let peer_b = spawn_test_node(
        tmp.path(),
        "peer-b",
        NodeRole::Peer,
        10 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home))),
    )
    .await;
    peer_b.connect_to(server.local_addr()).await.unwrap();

    assert!(
        wait_until(4000, || {
            peer_b
                .db()
                .list_files_in_folder(folder.folder_id, false)
                .unwrap()
                .len()
                == 1
        })
        .await
    );

    // 1. One-time detached Download
    let dl_dir = tmp.path().join("one-time-dl");
    let n = peer_b
        .download_folder_once(folder.folder_id, &dl_dir)
        .await
        .unwrap();
    assert_eq!(n, 1);
    assert_eq!(fs::read(dl_dir.join("vacation.txt")).unwrap(), b"sunset photo bytes");
    assert!(peer_b.db().get_attachment(folder.folder_id).unwrap().is_none());

    // 2. Read-Only Mirror
    let mirror_dir = tmp.path().join("mirror-b");
    peer_b
        .attach_folder(folder.folder_id, mirror_dir.clone(), AttachmentMode::ReadOnlyMirror)
        .await
        .unwrap();
    assert_eq!(
        fs::read(mirror_dir.join("vacation.txt")).unwrap(),
        b"sunset photo bytes"
    );

    peer_b.shutdown();
    server.shutdown();
}

/// Scenario C: Peer eviction healing — Peer A goes offline permanently, user evicts Peer A,
/// Server immediately replicates Copy #2 into Peer B's reserved space restoring R=2.
#[tokio::test]
async fn scenario_c_peer_eviction_triggers_immediate_healing() {
    let tmp = TempDir::new().unwrap();
    let home = MockNetworkProbe::sample_home_wifi("Home", "aa:bb:cc:dd:ee:03", "192.168.1.0/24");

    let server = spawn_test_node(
        tmp.path(),
        "server",
        NodeRole::Server,
        50 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home.clone()))),
    )
    .await;
    let peer_a = spawn_test_node(
        tmp.path(),
        "peer-a",
        NodeRole::Peer,
        10 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home.clone()))),
    )
    .await;
    let peer_b = spawn_test_node(
        tmp.path(),
        "peer-b",
        NodeRole::Peer,
        10 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home))),
    )
    .await;

    peer_a.connect_to(server.local_addr()).await.unwrap();
    peer_b.connect_to(server.local_addr()).await.unwrap();

    let dir_a = tmp.path().join("src-a");
    fs::create_dir_all(&dir_a).unwrap();
    fs::write(dir_a.join("archive.dat"), b"precious data to survive disk failure").unwrap();

    peer_a
        .create_folder("Archive".into(), dir_a, Some(FolderPolicy::default()))
        .await
        .unwrap();

    // Server receives Copy #2; Peer B should NOT store Copy #3 yet!
    assert!(wait_until(5000, || server.blobs().list_hashes().len() == 1).await);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(peer_b.blobs().list_hashes().len(), 0);

    // Peer A dies permanently — while NOT evicted yet, temporary disconnect must NOT trigger churn!
    let dead_a_id = peer_a.peer_id();
    peer_a.shutdown();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        peer_b.blobs().list_hashes().len(),
        0,
        "temporary disconnect must not trigger premature re-replication"
    );

    // Now user explicitly evicts Peer A on Server -> Server heals Copy #2 onto Peer B!
    server.evict_peer(dead_a_id).await.unwrap();
    let healed = wait_until(5000, || peer_b.blobs().list_hashes().len() == 1).await;
    assert!(healed, "expected Server to heal Copy #2 into Peer B after Peer A eviction");

    peer_b.shutdown();
    server.shutdown();
}

/// Scenario D: Never-overwrite concurrent conflict detection, unified diff, and convergence.
#[tokio::test]
async fn scenario_d_never_overwrite_conflict_and_convergence() {
    let tmp = TempDir::new().unwrap();
    let home = MockNetworkProbe::sample_home_wifi("Home", "aa:bb:cc:dd:ee:04", "192.168.1.0/24");

    let peer_a = spawn_test_node(
        tmp.path(),
        "peer-a",
        NodeRole::Peer,
        10 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home.clone()))),
    )
    .await;
    let peer_b = spawn_test_node(
        tmp.path(),
        "peer-b",
        NodeRole::Peer,
        10 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home))),
    )
    .await;

    peer_a.connect_to(peer_b.local_addr()).await.unwrap();

    let dir_a = tmp.path().join("repo-a");
    let dir_b = tmp.path().join("repo-b");
    fs::create_dir_all(&dir_a).unwrap();
    fs::write(dir_a.join("README.md"), "# Project\ninitial line\n").unwrap();

    let folder = peer_a
        .create_folder("Repo".into(), dir_a.clone(), Some(FolderPolicy::default()))
        .await
        .unwrap();

    assert!(wait_until(4000, || peer_b.db().get_folder(folder.folder_id).unwrap().is_some()).await);
    peer_b
        .attach_folder(folder.folder_id, dir_b.clone(), AttachmentMode::TwoWaySync)
        .await
        .unwrap();
    assert_eq!(
        fs::read_to_string(dir_b.join("README.md")).unwrap(),
        "# Project\ninitial line\n"
    );

    // Disconnect both peers and edit README.md concurrently on BOTH machines!
    peer_a.transport().disconnect_all("offline simulation");
    tokio::time::sleep(Duration::from_millis(150)).await;

    fs::write(dir_a.join("README.md"), "# Project\nedited on A\n").unwrap();
    fs::write(dir_b.join("README.md"), "# Project\nedited on B\n").unwrap();
    peer_a.scan_folder_now(folder.folder_id).await.unwrap();
    peer_b.scan_folder_now(folder.folder_id).await.unwrap();

    // Reconnect -> BOTH peers must detect the conflict and NEVER overwrite either file!
    peer_a.connect_to(peer_b.local_addr()).await.unwrap();

    assert!(wait_until(5000, || !peer_b.db().list_unresolved_conflicts().unwrap().is_empty()).await);
    assert_eq!(
        fs::read_to_string(dir_a.join("README.md")).unwrap(),
        "# Project\nedited on A\n"
    );
    assert_eq!(
        fs::read_to_string(dir_b.join("README.md")).unwrap(),
        "# Project\nedited on B\n"
    );

    // Inspect inline text diff on Peer B and resolve with TakeRemote (adopting Peer A's edit)
    let conflicts = peer_b.db().list_unresolved_conflicts().unwrap();
    let diff = peer_b.conflict_diff(conflicts[0].id).await.unwrap();
    assert!(!diff.is_binary);
    assert!(diff.lines.iter().any(|l| l.content.contains("edited on A")));

    peer_b
        .resolve_conflict(conflicts[0].id, ConflictResolution::TakeRemote)
        .await
        .unwrap();

    assert_eq!(
        fs::read_to_string(dir_b.join("README.md")).unwrap(),
        "# Project\nedited on A\n"
    );
    assert!(peer_b.db().list_unresolved_conflicts().unwrap().is_empty());

    peer_a.shutdown();
    peer_b.shutdown();
}

/// Scenario E: Trusted-network gating drops connections immediately on unknown network
/// and resumes only after user explicitly trusts the new network.
#[tokio::test]
async fn scenario_e_trusted_network_gating_drops_and_resumes() {
    let tmp = TempDir::new().unwrap();
    let home = MockNetworkProbe::sample_home_wifi("HomeWiFi", "aa:bb:cc:dd:ee:05", "192.168.1.0/24");
    let cafe = MockNetworkProbe::sample_home_wifi("CafeWiFi", "11:22:33:44:55:99", "10.9.0.0/24");

    let probe_a = Arc::new(MockNetworkProbe::new(Some(home.clone())));
    let peer_a = spawn_test_node(tmp.path(), "peer-a", NodeRole::Peer, 10_000_000, probe_a.clone()).await;
    let peer_b = spawn_test_node(
        tmp.path(),
        "peer-b",
        NodeRole::Peer,
        10_000_000,
        Arc::new(MockNetworkProbe::new(Some(home))),
    )
    .await;

    peer_a.connect_to(peer_b.local_addr()).await.unwrap();
    assert_eq!(peer_a.transport().connected_peers().len(), 1);

    // Laptop moves to CafeWiFi -> MUST immediately disconnect & refuse new connections!
    probe_a.set(Some(cafe));
    peer_a.network_guard().refresh_now();
    assert!(wait_until(3000, || peer_a.transport().connected_peers().is_empty()).await);
    assert!(!peer_a.network_guard().is_trusted());
    assert!(peer_a.connect_to(peer_b.local_addr()).await.is_err());

    // User marks CafeWiFi trusted -> connection succeeds again!
    peer_a.trust_current_network(Some("Trusted Cafe".into())).unwrap();
    assert!(peer_a.network_guard().is_trusted());
    peer_a.connect_to(peer_b.local_addr()).await.unwrap();
    assert_eq!(peer_a.transport().connected_peers().len(), 1);

    peer_a.shutdown();
    peer_b.shutdown();
}

/// Scenario F: Quota shrink evicts Trash/old-version blobs first, then migrates active backup blobs
/// to Peer C before deleting locally.
#[tokio::test]
async fn scenario_f_quota_shrink_evicts_trash_and_drains_active_blobs() {
    let tmp = TempDir::new().unwrap();
    let home = MockNetworkProbe::sample_home_wifi("Home", "aa:bb:cc:dd:ee:06", "192.168.1.0/24");

    let peer_a = spawn_test_node(
        tmp.path(),
        "peer-a",
        NodeRole::Peer,
        5 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home.clone()))),
    )
    .await;
    let peer_b = spawn_test_node(
        tmp.path(),
        "peer-b",
        NodeRole::Peer,
        20 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home.clone()))),
    )
    .await;
    let peer_c = spawn_test_node(
        tmp.path(),
        "peer-c",
        NodeRole::Peer,
        10 * 1024 * 1024,
        Arc::new(MockNetworkProbe::new(Some(home))),
    )
    .await;

    peer_a.connect_to(peer_b.local_addr()).await.unwrap();
    peer_a.connect_to(peer_c.local_addr()).await.unwrap();
    peer_b.connect_to(peer_c.local_addr()).await.unwrap();

    let dir_a = tmp.path().join("work-a");
    fs::create_dir_all(&dir_a).unwrap();
    // High-entropy data so zstd doesn't compress it to tiny size
    let active_data: Vec<u8> = (0..4096u32)
        .map(|i| ((i.wrapping_mul(2654435761)) >> 24) as u8)
        .collect();
    fs::write(dir_a.join("active.bin"), &active_data).unwrap();
    let trash_data: Vec<u8> = (0..4096u32)
        .map(|i| ((i.wrapping_mul(1103515245).wrapping_add(12345)) >> 16) as u8)
        .collect();
    fs::write(dir_a.join("old.bin"), &trash_data).unwrap();

    let folder = peer_a
        .create_folder("Work".into(), dir_a.clone(), Some(FolderPolicy::default()))
        .await
        .unwrap();

    // Both active.bin and old.bin replicate to Peer B (highest free quota)
    assert!(wait_until(5000, || peer_b.blobs().list_hashes().len() == 2).await);

    // Delete old.bin on Peer A -> becomes Trash (version-only on Peer B)
    fs::remove_file(dir_a.join("old.bin")).unwrap();
    peer_a.scan_folder_now(folder.folder_id).await.unwrap();
    assert!(
        wait_until(4000, || {
            !peer_b
                .db()
                .list_file_versions(Some(folder.folder_id), Some(VersionReason::Delete))
                .unwrap()
                .is_empty()
        })
        .await
    );

    // Shrink Peer B's quota to 0 bytes -> Trash evicted AND active.bin migrated to Peer C!
    peer_b.update_reserved_storage(None, 0).await.unwrap();

    let drained = wait_until(5000, || {
        peer_b.blobs().list_hashes().is_empty() && peer_c.blobs().list_hashes().len() == 1
    })
    .await;
    assert!(
        drained,
        "expected Peer B to evict Trash and migrate active blob to Peer C (B={}, C={})",
        peer_b.blobs().list_hashes().len(),
        peer_c.blobs().list_hashes().len()
    );

    peer_a.shutdown();
    peer_b.shutdown();
    peer_c.shutdown();
}
