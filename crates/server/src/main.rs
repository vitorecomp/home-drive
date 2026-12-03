mod api;

use api::{build_router, ServerAppState};
use clap::Parser;
use homedrive_core::engine::{EngineConfig, HomeDriveEngine};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

#[derive(Parser, Debug)]
#[command(name = "homedrive-server", about = "HomeDrive P2P backup & catalog server")]
struct Cli {
    /// Persistent data directory (catalog DB + blobs)
    #[arg(long, env = "HOMEDRIVE_DATA_DIR", default_value = "/data")]
    data_dir: PathBuf,

    /// Friendly node name displayed in the cluster
    #[arg(long, env = "HOMEDRIVE_NODE_NAME", default_value = "homedrive-server")]
    name: String,

    /// Cluster name to join on LAN
    #[arg(long, env = "HOMEDRIVE_CLUSTER", default_value = "home-drive")]
    cluster: String,

    /// Optional maximum storage cap in GiB (omit or 0 for unlimited)
    #[arg(long, env = "HOMEDRIVE_MAX_STORAGE_GB")]
    max_storage_gb: Option<u64>,

    /// Web UI listen port (bound to 0.0.0.0)
    #[arg(long, env = "HOMEDRIVE_UI_PORT", default_value_t = 8385)]
    ui_port: u16,

    /// QUIC P2P UDP listen port
    #[arg(long, env = "HOMEDRIVE_QUIC_PORT", default_value_t = 22000)]
    quic_port: u16,

    /// Optional Web UI password (if unset, Web UI is open on LAN)
    #[arg(long, env = "HOMEDRIVE_UI_PASSWORD")]
    ui_password: Option<String>,

    /// Optional comma-separated static peer seed addresses (host:port)
    #[arg(long, env = "HOMEDRIVE_SEEDS", value_delimiter = ',')]
    seeds: Vec<SocketAddr>,

    /// Disable mDNS (for isolated bridge networks using static seeds)
    #[arg(long, env = "HOMEDRIVE_DISABLE_MDNS", default_value_t = false)]
    disable_mdns: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let mut cfg = EngineConfig::default_server(cli.data_dir, cli.name);
    cfg.cluster_name = cli.cluster;
    cfg.bind_addr = SocketAddr::from(([0, 0, 0, 0], cli.quic_port));
    cfg.static_seeds = cli.seeds;
    cfg.enable_mdns = !cli.disable_mdns;

    if let Some(gb) = cli.max_storage_gb {
        if gb > 0 {
            cfg.reserved_quota_bytes = gb.saturating_mul(1024 * 1024 * 1024);
        }
    }

    let ui_password = cli.ui_password.filter(|s| !s.trim().is_empty());

    let engine = HomeDriveEngine::start(cfg, None).await?;
    let ui_addr = SocketAddr::from(([0, 0, 0, 0], cli.ui_port));

    tracing::info!(
        peer_id = %engine.peer_id().short_hex(),
        quic_addr = %engine.local_addr(),
        ui_addr = %ui_addr,
        auth_enabled = ui_password.is_some(),
        "HomeDrive Server started"
    );

    let router = build_router(ServerAppState {
        engine: engine.clone(),
        ui_port: cli.ui_port,
        ui_password,
        sessions: Arc::new(RwLock::new(HashSet::new())),
    });

    let listener = tokio::net::TcpListener::bind(ui_addr).await?;
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    engine.shutdown();
    Ok(())
}
