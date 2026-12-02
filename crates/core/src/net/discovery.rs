use crate::model::{NetworkGuardState, NodeRole, PeerId};
use crate::Result;
use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

pub const MDNS_SERVICE_TYPE: &str = "_homedrive._udp.local.";

#[derive(Clone, Debug)]
pub struct DiscoveredPeer {
    pub peer_id: Option<PeerId>,
    pub addr: SocketAddr,
    pub role: Option<NodeRole>,
}

/// LAN mDNS-SD discovery + static seed peer list, strictly gated by `NetworkGuardState::Trusted`.
pub struct DiscoveryService {
    local_peer_id: PeerId,
    local_name: String,
    role: NodeRole,
    cluster_name: Arc<RwLock<String>>,
    quic_port: u16,
    static_seeds: Arc<RwLock<Vec<SocketAddr>>>,
    enable_mdns: bool,
}

impl DiscoveryService {
    pub fn new(
        local_peer_id: PeerId,
        local_name: String,
        role: NodeRole,
        cluster_name: String,
        quic_port: u16,
        static_seeds: Vec<SocketAddr>,
        enable_mdns: bool,
    ) -> Self {
        Self {
            local_peer_id,
            local_name,
            role,
            cluster_name: Arc::new(RwLock::new(cluster_name)),
            quic_port,
            static_seeds: Arc::new(RwLock::new(static_seeds)),
            enable_mdns,
        }
    }

    pub fn set_static_seeds(&self, seeds: Vec<SocketAddr>) {
        *self.static_seeds.write().unwrap() = seeds;
    }

    pub fn set_cluster_name(&self, cluster: String) {
        *self.cluster_name.write().unwrap() = cluster;
    }

    /// Spawn discovery loop strictly bound to `guard_rx`.
    /// When the network transitions away from `Trusted`, mDNS unregisters immediately and
    /// stops emitting peer addresses.
    pub fn spawn(
        self: Arc<Self>,
        mut guard_rx: watch::Receiver<NetworkGuardState>,
        out_tx: mpsc::UnboundedSender<DiscoveredPeer>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut active_mdns: Option<(ServiceDaemon, String)> = None;
            let mut seed_ticker = tokio::time::interval(Duration::from_secs(3));

            loop {
                let trusted = matches!(*guard_rx.borrow(), NetworkGuardState::Trusted { .. });

                if trusted && self.enable_mdns && active_mdns.is_none() {
                    if let Ok((daemon, fullname)) = self.start_mdns(out_tx.clone()) {
                        active_mdns = Some((daemon, fullname));
                    }
                } else if !trusted {
                    if let Some((daemon, fullname)) = active_mdns.take() {
                        let _ = daemon.unregister(&fullname);
                        let _ = daemon.shutdown();
                        tracing::info!("stopped mDNS discovery due to untrusted/offline network");
                    }
                }

                tokio::select! {
                    changed = guard_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                    _ = seed_ticker.tick() => {
                        if matches!(*guard_rx.borrow(), NetworkGuardState::Trusted { .. }) {
                            let seeds = self.static_seeds.read().unwrap().clone();
                            for addr in seeds {
                                let _ = out_tx.send(DiscoveredPeer {
                                    peer_id: None,
                                    addr,
                                    role: None,
                                });
                            }
                        }
                    }
                }
            }

            if let Some((daemon, fullname)) = active_mdns.take() {
                let _ = daemon.unregister(&fullname);
                let _ = daemon.shutdown();
            }
        })
    }

    fn start_mdns(
        &self,
        out_tx: mpsc::UnboundedSender<DiscoveredPeer>,
    ) -> Result<(ServiceDaemon, String)> {
        let daemon = ServiceDaemon::new()
            .map_err(|e| crate::HomeDriveError::Internal(format!("mdns init: {e}")))?;

        let cluster = self.cluster_name.read().unwrap().clone();
        let instance_name = format!("hd-{}", self.local_peer_id.short_hex());
        let host_name = format!("{}.local.", instance_name);

        let mut props = HashMap::new();
        props.insert("cluster".to_string(), cluster.clone());
        props.insert("peer_id".to_string(), self.local_peer_id.to_hex());
        props.insert("name".to_string(), self.local_name.clone());
        props.insert("role".to_string(), self.role.as_str().to_string());
        props.insert("quic_port".to_string(), self.quic_port.to_string());
        props.insert("proto_ver".to_string(), "1".to_string());

        // Advertise on non-loopback IPv4 address if available
        let ip_str = first_lan_ipv4().unwrap_or_else(|| "127.0.0.1".to_string());
        let service_info = ServiceInfo::new(
            MDNS_SERVICE_TYPE,
            &instance_name,
            &host_name,
            &ip_str,
            self.quic_port,
            props,
        )
        .map_err(|e| crate::HomeDriveError::Internal(format!("mdns service info: {e}")))?;

        let fullname = service_info.get_fullname().to_string();
        daemon
            .register(service_info)
            .map_err(|e| crate::HomeDriveError::Internal(format!("mdns register: {e}")))?;

        let browse_rx = daemon
            .browse(MDNS_SERVICE_TYPE)
            .map_err(|e| crate::HomeDriveError::Internal(format!("mdns browse: {e}")))?;

        let local_id = self.local_peer_id;
        let cluster_lock = self.cluster_name.clone();
        std::thread::spawn(move || {
            while let Ok(event) = browse_rx.recv() {
                if let ServiceEvent::ServiceResolved(info) = event {
                    let expected_cluster = cluster_lock.read().unwrap().clone();
                    let remote_cluster = info
                        .get_property_val_str("cluster")
                        .unwrap_or_default();
                    if remote_cluster != expected_cluster {
                        continue;
                    }
                    let peer_id = info
                        .get_property_val_str("peer_id")
                        .and_then(|s| PeerId::from_hex(s).ok());
                    if peer_id == Some(local_id) {
                        continue;
                    }
                    let role = info
                        .get_property_val_str("role")
                        .and_then(NodeRole::parse);
                    let port = info.get_port();
                    for ip in info.get_addresses() {
                        if ip.is_ipv4() && !ip.is_loopback() {
                            let _ = out_tx.send(DiscoveredPeer {
                                peer_id,
                                addr: SocketAddr::new(*ip, port),
                                role,
                            });
                            break;
                        }
                    }
                }
            }
        });

        Ok((daemon, fullname))
    }
}

fn first_lan_ipv4() -> Option<String> {
    let addrs = if_addrs::get_if_addrs().ok()?;
    for a in addrs {
        if !a.is_loopback() {
            if let if_addrs::IfAddr::V4(v4) = a.addr {
                return Some(v4.ip.to_string());
            }
        }
    }
    None
}
