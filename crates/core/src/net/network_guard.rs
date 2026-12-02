use crate::model::{now_ms, NetworkGuardState, NetworkInfo, TrustedNetworkRecord};
use crate::store::CatalogDb;
use crate::Result;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

/// Platform-abstracted network fingerprint probe (mockable in tests).
pub trait NetworkProbe: Send + Sync {
    fn probe(&self) -> Option<NetworkInfo>;
}

/// Deterministic mock probe for tests.
#[derive(Clone)]
pub struct MockNetworkProbe {
    inner: Arc<Mutex<Option<NetworkInfo>>>,
}

impl MockNetworkProbe {
    pub fn new(initial: Option<NetworkInfo>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(initial)),
        }
    }

    pub fn set(&self, info: Option<NetworkInfo>) {
        *self.inner.lock().unwrap() = info;
    }

    pub fn sample_home_wifi(name: &str, gw_mac: &str, subnet: &str) -> NetworkInfo {
        NetworkInfo {
            fingerprint: compute_fingerprint(gw_mac, subnet, Some(name)),
            ssid: Some(name.to_string()),
            gateway_mac: gw_mac.to_string(),
            subnet_cidr: subnet.to_string(),
            interface_name: "wlan0".to_string(),
        }
    }
}

impl NetworkProbe for MockNetworkProbe {
    fn probe(&self) -> Option<NetworkInfo> {
        self.inner.lock().unwrap().clone()
    }
}

/// Real OS network fingerprint probe (Linux / Windows).
pub struct SystemNetworkProbe;

impl NetworkProbe for SystemNetworkProbe {
    fn probe(&self) -> Option<NetworkInfo> {
        probe_system_network()
    }
}

pub fn compute_fingerprint(gateway_mac: &str, subnet_cidr: &str, ssid: Option<&str>) -> String {
    let mut h = blake3::Hasher::new();
    h.update(gateway_mac.to_lowercase().as_bytes());
    h.update(b"|");
    h.update(subnet_cidr.as_bytes());
    h.update(b"|");
    if let Some(s) = ssid {
        h.update(s.as_bytes());
    }
    hex::encode(&h.finalize().as_bytes()[..16])
}

/// Monitors active network fingerprint and strictly gates P2P discovery & transfers
/// whenever the machine switches to an untrusted network.
#[derive(Clone)]
pub struct NetworkGuard {
    db: CatalogDb,
    probe: Arc<dyn NetworkProbe>,
    always_trusted: bool,
    tx: Arc<watch::Sender<NetworkGuardState>>,
    rx: watch::Receiver<NetworkGuardState>,
}

impl NetworkGuard {
    pub fn new(
        db: CatalogDb,
        probe: Arc<dyn NetworkProbe>,
        always_trusted: bool,
    ) -> Self {
        let initial = evaluate_state(&db, probe.as_ref(), always_trusted);
        let (tx, rx) = watch::channel(initial);
        Self {
            db,
            probe,
            always_trusted,
            tx: Arc::new(tx),
            rx,
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<NetworkGuardState> {
        self.rx.clone()
    }

    pub fn current_state(&self) -> NetworkGuardState {
        self.rx.borrow().clone()
    }

    pub fn is_trusted(&self) -> bool {
        matches!(self.current_state(), NetworkGuardState::Trusted { .. })
    }

    /// Re-probe immediately and publish state change if any.
    pub fn refresh_now(&self) -> NetworkGuardState {
        let next = evaluate_state(&self.db, self.probe.as_ref(), self.always_trusted);
        if *self.rx.borrow() != next {
            let _ = self.tx.send(next.clone());
        }
        next
    }

    /// Mark the currently detected network as trusted and wake listeners immediately.
    pub fn trust_current_network(&self, label: Option<String>) -> Result<TrustedNetworkRecord> {
        let info = self.probe.probe().ok_or_else(|| {
            crate::HomeDriveError::NetworkPaused("no active network detected".into())
        })?;
        let label = label
            .filter(|s| !s.trim().is_empty())
            .or_else(|| info.ssid.clone())
            .unwrap_or_else(|| format!("LAN ({})", info.subnet_cidr));

        let rec = TrustedNetworkRecord {
            fingerprint: info.fingerprint.clone(),
            label,
            ssid: info.ssid,
            gateway_mac: info.gateway_mac,
            subnet_cidr: info.subnet_cidr,
            trusted_at_ms: now_ms(),
        };
        self.db.trust_network(&rec)?;
        self.refresh_now();
        Ok(rec)
    }

    pub fn untrust_network(&self, fingerprint: &str) -> Result<()> {
        self.db.untrust_network(fingerprint)?;
        self.refresh_now();
        Ok(())
    }

    /// Spawn background polling task (3s default).
    pub fn spawn_monitor(&self, interval: Duration) -> tokio::task::JoinHandle<()> {
        let guard = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                ticker.tick().await;
                guard.refresh_now();
            }
        })
    }
}

fn evaluate_state(
    db: &CatalogDb,
    probe: &dyn NetworkProbe,
    always_trusted: bool,
) -> NetworkGuardState {
    if always_trusted {
        let net = probe.probe().unwrap_or_else(|| NetworkInfo {
            fingerprint: "server-lan".into(),
            ssid: None,
            gateway_mac: "00:00:00:00:00:00".into(),
            subnet_cidr: "0.0.0.0/0".into(),
            interface_name: "host".into(),
        });
        return NetworkGuardState::Trusted {
            network: net,
            label: "Server LAN".into(),
        };
    }

    let Some(info) = probe.probe() else {
        return NetworkGuardState::Offline;
    };

    match db.get_trusted_network(&info.fingerprint) {
        Ok(Some(rec)) => NetworkGuardState::Trusted {
            network: info,
            label: rec.label,
        },
        _ => NetworkGuardState::UntrustedPaused { network: info },
    }
}

#[cfg(target_os = "linux")]
fn probe_system_network() -> Option<NetworkInfo> {
    use std::net::Ipv4Addr;

    // 1. Parse /proc/net/route for default route (Destination == 00000000)
    let route_txt = std::fs::read_to_string("/proc/net/route").ok()?;
    let mut default_iface = None;
    let mut gateway_ip: Option<Ipv4Addr> = None;

    for line in route_txt.lines().skip(1) {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() >= 3 && cols[1] == "00000000" {
            if let Ok(gw_hex) = u32::from_str_radix(cols[2], 16) {
                let ip = Ipv4Addr::from(gw_hex.to_le_bytes());
                if !ip.is_unspecified() {
                    default_iface = Some(cols[0].to_string());
                    gateway_ip = Some(ip);
                    break;
                }
            }
        }
    }

    let (iface, gw_ip) = match (default_iface, gateway_ip) {
        (Some(i), Some(g)) => (i, g),
        _ => return None,
    };

    // 2. Lookup gateway MAC from /proc/net/arp
    let mut gateway_mac = String::from("unknown");
    if let Ok(arp_txt) = std::fs::read_to_string("/proc/net/arp") {
        let gw_str = gw_ip.to_string();
        for line in arp_txt.lines().skip(1) {
            let cols: Vec<&str> = line.split_whitespace().collect();
            if cols.len() >= 4 && cols[0] == gw_str && cols[3] != "00:00:00:00:00:00" {
                gateway_mac = cols[3].to_lowercase();
                break;
            }
        }
    }

    // 3. Determine local IPv4 subnet CIDR on that interface via if-addrs
    let mut subnet_cidr = format!("{gw_ip}/24");
    if let Ok(addrs) = if_addrs::get_if_addrs() {
        for a in addrs {
            if a.name == iface {
                if let if_addrs::IfAddr::V4(v4) = a.addr {
                    let net_u32 = u32::from(v4.ip) & u32::from(v4.netmask);
                    let prefix = u32::from(v4.netmask).count_ones();
                    subnet_cidr = format!("{}/{}", Ipv4Addr::from(net_u32), prefix);
                    break;
                }
            }
        }
    }

    // 4. Optional Wi-Fi SSID detection (fails silently on Ethernet/minimal hosts)
    let ssid = detect_linux_ssid(&iface);
    let fingerprint = compute_fingerprint(&gateway_mac, &subnet_cidr, ssid.as_deref());

    Some(NetworkInfo {
        fingerprint,
        ssid,
        gateway_mac,
        subnet_cidr,
        interface_name: iface,
    })
}

#[cfg(target_os = "linux")]
fn detect_linux_ssid(iface: &str) -> Option<String> {
    // Check if interface is wireless first (/sys/class/net/<iface>/wireless)
    if !std::path::Path::new(&format!("/sys/class/net/{iface}/wireless")).exists() {
        return None;
    }
    if let Ok(out) = std::process::Command::new("iwgetid")
        .args(["-r", iface])
        .output()
    {
        if out.status.success() {
            let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !s.is_empty() {
                return Some(s);
            }
        }
    }
    if let Ok(out) = std::process::Command::new("nmcli")
        .args(["-t", "-f", "active,ssid", "dev", "wifi"])
        .output()
    {
        if out.status.success() {
            let txt = String::from_utf8_lossy(&out.stdout);
            for line in txt.lines() {
                if let Some(ssid) = line.strip_prefix("yes:") {
                    if !ssid.trim().is_empty() {
                        return Some(ssid.trim().to_string());
                    }
                }
            }
        }
    }
    None
}

#[cfg(target_os = "windows")]
fn probe_system_network() -> Option<NetworkInfo> {
    use std::net::Ipv4Addr;
    use windows_sys::Win32::NetworkManagement::IpHelper::{
        FreeMibTable, GetIpForwardTable2, SendARP, MIB_IPFORWARD_TABLE2,
    };
    use windows_sys::Win32::Networking::WinSock::AF_INET;

    unsafe {
        let mut table_ptr: *mut MIB_IPFORWARD_TABLE2 = std::ptr::null_mut();
        if GetIpForwardTable2(AF_INET, &mut table_ptr) != 0 || table_ptr.is_null() {
            return None;
        }
        let table = &*table_ptr;
        let rows = std::slice::from_raw_parts(table.Table.as_ptr(), table.NumEntries as usize);

        let mut gw_ip: Option<Ipv4Addr> = None;
        let mut iface_idx: u32 = 0;

        for row in rows {
            if row.DestinationPrefix.PrefixLength == 0 {
                let next_hop = row.NextHop.Ipv4.sin_addr.S_un.S_addr;
                let ip = Ipv4Addr::from(next_hop.to_ne_bytes());
                if !ip.is_unspecified() {
                    gw_ip = Some(ip);
                    iface_idx = row.InterfaceIndex;
                    break;
                }
            }
        }
        FreeMibTable(table_ptr as *const _);

        let gw_ip = gw_ip?;
        let mut mac_buf = [0u8; 6];
        let mut mac_len = 6u32;
        let dest_u32 = u32::from_ne_bytes(gw_ip.octets());
        let gateway_mac = if SendARP(dest_u32, 0, mac_buf.as_mut_ptr() as *mut _, &mut mac_len) == 0
            && mac_len == 6
        {
            format!(
                "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
                mac_buf[0], mac_buf[1], mac_buf[2], mac_buf[3], mac_buf[4], mac_buf[5]
            )
        } else {
            "unknown".to_string()
        };

        let mut subnet_cidr = format!("{gw_ip}/24");
        if let Ok(addrs) = if_addrs::get_if_addrs() {
            for a in addrs {
                if !a.is_loopback() {
                    if let if_addrs::IfAddr::V4(v4) = a.addr {
                        let net_u32 = u32::from(v4.ip) & u32::from(v4.netmask);
                        let prefix = u32::from(v4.netmask).count_ones();
                        subnet_cidr = format!("{}/{}", Ipv4Addr::from(net_u32), prefix);
                        break;
                    }
                }
            }
        }

        let ssid = detect_windows_ssid();
        let fingerprint = compute_fingerprint(&gateway_mac, &subnet_cidr, ssid.as_deref());
        Some(NetworkInfo {
            fingerprint,
            ssid,
            gateway_mac,
            subnet_cidr,
            interface_name: format!("if{iface_idx}"),
        })
    }
}

#[cfg(target_os = "windows")]
fn detect_windows_ssid() -> Option<String> {
    let out = std::process::Command::new("netsh")
        .args(["wlan", "show", "interfaces"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("SSID") && !trimmed.starts_with("BSSID") {
            if let Some((_, val)) = trimmed.split_once(':') {
                let ssid = val.trim();
                if !ssid.is_empty() {
                    return Some(ssid.to_string());
                }
            }
        }
    }
    None
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
fn probe_system_network() -> Option<NetworkInfo> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn network_guard_pauses_on_unknown_and_trusts_on_approval() {
        let db = CatalogDb::open_in_memory().unwrap();
        let home = MockNetworkProbe::sample_home_wifi("HomeWiFi", "aa:bb:cc:dd:ee:01", "192.168.1.0/24");
        let cafe = MockNetworkProbe::sample_home_wifi("CafeWiFi", "11:22:33:44:55:66", "10.0.0.0/24");
        let probe = Arc::new(MockNetworkProbe::new(Some(home)));
        let guard = NetworkGuard::new(db, probe.clone(), false);

        // Starts untrusted until user approves
        assert!(!guard.is_trusted());
        guard.trust_current_network(Some("Home".into())).unwrap();
        assert!(guard.is_trusted());

        // Switching to Cafe Wi-Fi immediately pauses sync!
        probe.set(Some(cafe));
        guard.refresh_now();
        assert!(!guard.is_trusted());
        assert!(matches!(
            guard.current_state(),
            NetworkGuardState::UntrustedPaused { .. }
        ));
    }
}
