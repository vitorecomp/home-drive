mod api;
mod service;
mod tray;

use api::{build_router, PeerAppState};
use clap::{Parser, Subcommand};
use homedrive_core::engine::{EngineConfig, HomeDriveEngine};
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "homedrive-peer", about = "HomeDrive P2P backup & sync peer daemon")]
struct Cli {
    /// Run without a system tray icon (for headless Linux servers/systemd)
    #[arg(long, default_value_t = false)]
    headless: bool,

    /// Configuration & catalog directory
    #[arg(long)]
    config: Option<PathBuf>,

    /// Local Web UI port (bound to 127.0.0.1)
    #[arg(long, default_value_t = 8384)]
    ui_port: u16,

    /// QUIC P2P UDP listen port (0 = automatic)
    #[arg(long, default_value_t = 0)]
    quic_port: u16,

    /// Friendly display name for this machine
    #[arg(long)]
    name: Option<String>,

    /// Cluster name to join on trusted LANs
    #[arg(long, default_value = "home-drive")]
    cluster: String,

    /// Optional static peer/server seed addresses (host:port)
    #[arg(long = "seed")]
    seeds: Vec<SocketAddr>,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Install background autostart service (Linux systemd --user or Windows startup)
    InstallService,
    /// Uninstall background autostart service
    UninstallService,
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

    if let Some(cmd) = cli.command {
        match cmd {
            Commands::InstallService => {
                match service::install_service(cli.ui_port, cli.headless) {
                    Ok(msg) => {
                        println!("{msg}");
                        return Ok(());
                    }
                    Err(e) => {
                        eprintln!("Failed to install service: {e}");
                        std::process::exit(1);
                    }
                }
            }
            Commands::UninstallService => match service::uninstall_service() {
                Ok(msg) => {
                    println!("{msg}");
                    return Ok(());
                }
                Err(e) => {
                    eprintln!("Failed to uninstall service: {e}");
                    std::process::exit(1);
                }
            },
        }
    }

    let data_dir = cli.config.unwrap_or_else(|| {
        directories::ProjectDirs::from("io", "homedrive", "HomeDrive")
            .map(|p| p.data_dir().to_path_buf())
            .unwrap_or_else(|| PathBuf::from("./homedrive-data"))
    });

    let node_name = cli.name.unwrap_or_else(default_hostname);
    let mut cfg = EngineConfig::default_peer(data_dir, node_name);
    cfg.cluster_name = cli.cluster;
    cfg.bind_addr = SocketAddr::from(([0, 0, 0, 0], cli.quic_port));
    cfg.static_seeds = cli.seeds;

    let engine = HomeDriveEngine::start(cfg, None).await?;
    let ui_addr = SocketAddr::from(([127, 0, 0, 1], cli.ui_port));
    let ui_url = format!("http://{ui_addr}");

    tracing::info!(
        peer_id = %engine.peer_id().short_hex(),
        quic_addr = %engine.local_addr(),
        ui_url = %ui_url,
        "HomeDrive Peer started"
    );

    let quit_notify = std::sync::Arc::new(tokio::sync::Notify::new());
    tray::spawn_tray(engine.clone(), ui_url, cli.headless, quit_notify.clone());

    let router = build_router(PeerAppState {
        engine: engine.clone(),
        ui_port: cli.ui_port,
    });
    let listener = tokio::net::TcpListener::bind(ui_addr).await?;

    let server_handle = axum::serve(listener, router).with_graceful_shutdown(async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = quit_notify.notified() => {}
        }
    });

    server_handle.await?;
    engine.shutdown();
    Ok(())
}

fn default_hostname() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .or_else(|_| std::fs::read_to_string("/etc/hostname").map(|s| s.trim().to_string()))
        .unwrap_or_else(|_| "homedrive-peer".to_string())
}
